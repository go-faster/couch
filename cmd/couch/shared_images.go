package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/containerd/platforms"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"golang.org/x/time/rate"

	"github.com/go-faster/couch/internal/containerdstore"
	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/imageplan"
	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/planner"
)

type sharedImage struct {
	job    jobs.Submission
	name   string
	blobs  []ocispec.Descriptor
	source *containerdstore.RegistryImage
}

func (s imageSource) resolveShared(job jobs.Submission) (*sharedImage, error) {
	req := job.Request
	if err := s.fleet.authorize(req.Agents, req.Registry); err != nil {
		return nil, err
	}
	platform, err := platforms.Parse(req.Platform)
	if err != nil {
		return nil, err
	}
	image := &sharedImage{job: job, name: req.Image}
	if !req.Registry {
		image.blobs, err = s.store.ResolveImage(job.Context, req.Image, platform)
		return image, err
	}
	image.source, err = s.store.ResolveRegistryImage(job.Context, s.registry, req.Image, platform, func(n uint64) {
		jobs.RecordOriginBytes(job.Context, n)
	})
	if err != nil {
		return nil, err
	}
	graph := image.source.Graph()
	image.name, image.blobs = graph.Pinned, graph.Descriptors()
	return image, nil
}

// prepareShared resolves the graphs before staging layers. Every job has a
// separate lease and an independent outcome, even when it shares a cast.
func (s imageSource) prepareShared(ctx context.Context, requests []jobs.Submission) (*jobs.BatchDelivery, error) {
	batch := &jobs.BatchDelivery{Jobs: make(map[string]*jobs.Delivery), Failed: make(map[string]error)}
	account := newSharedAccounting(ctx)
	s.registry.OnGet = account.recordGET
	batch.Work = func() jobs.SharedReport { return account.snapshot(nil) }
	var releases []func() error
	batch.Close = func() error {
		defer account.release()
		var err error
		for _, release := range releases {
			err = errors.Join(err, release())
		}
		return err
	}
	var images []*sharedImage
	for _, job := range requests {
		lease, release, err := s.store.Lease(job.Context)
		if err != nil {
			batch.Failed[job.ID] = err
			continue
		}
		releases = append(releases, release)
		job.Context = lease
		image, err := s.resolveShared(job)
		if err != nil {
			batch.Failed[job.ID] = err
			continue
		}
		images = append(images, image)
	}
	images = slices.DeleteFunc(images, func(image *sharedImage) bool {
		return image.job.Context.Err() != nil
	})
	if len(images) == 0 {
		return batch, nil
	}
	if err := s.planShared(ctx, images, batch, account); err != nil {
		for _, image := range images {
			if batch.Failed[image.job.ID] == nil {
				batch.Failed[image.job.ID] = err
			}
		}
	}
	return batch, nil
}

func (s imageSource) planShared(ctx context.Context, images []*sharedImage, batch *jobs.BatchDelivery, account *sharedAccounting) error {
	deadline, _ := ctx.Deadline()
	now := time.Now()
	var subscriptions planner.Subscriptions
	owners := make(map[digest.Digest][]*sharedImage)
	descriptors := make([]ocispec.Descriptor, 0)
	indices := make(map[digest.Digest]int)
	for _, image := range images {
		job := planner.Subscription{
			ID: image.job.ID, Receivers: image.job.Request.Agents, Deadline: deadline, RequireRegistration: true,
		}
		for _, desc := range image.blobs {
			job.Blobs = append(job.Blobs, planner.Descriptor{
				Blob: planner.Blob{Scope: "local", Digest: desc.Digest.String()}, Size: desc.Size, MediaType: desc.MediaType,
			})
		}
		if err := subscriptions.Subscribe(now, job); err != nil {
			batch.Failed[image.job.ID] = err
			continue
		}
		account.admit(image)
		for _, desc := range image.blobs {
			if _, ok := indices[desc.Digest]; !ok {
				indices[desc.Digest] = len(descriptors)
				descriptors = append(descriptors, desc)
			}
			owners[desc.Digest] = append(owners[desc.Digest], image)
		}
	}
	if len(descriptors) == 0 {
		return nil
	}
	last := descriptors[len(descriptors)-1]
	plan, err := imageplan.New(owners[last.Digest][0].name, s.group, s.profile, descriptors)
	if err != nil {
		return err
	}
	views := make(map[string]receiverPlan)
	for _, task := range subscriptions.Tasks(now, nil) {
		pos := indices[digest.Digest(task.Descriptor.Blob.Digest)]
		for _, need := range task.Missing {
			view := views[need.Receiver]
			view.positions = append(view.positions, pos)
			views[need.Receiver] = view
		}
	}
	for id, view := range views {
		slices.Sort(view.positions)
		view.plan = projectPlan(plan, view.positions, id, descriptors, owners)
		views[id] = view
	}
	var limiter *rate.Limiter
	if s.limitFallback {
		limiter = s.sender.newLimiter()
	}
	d, err := buildDelivery(plan, slices.Sorted(maps.Keys(views)), s.store, limiter, s.fleet, views)
	if err != nil {
		return err
	}
	d.account = account
	batch.Work = func() jobs.SharedReport { return account.snapshot(d.reports()) }
	for pos, desc := range descriptors {
		subscribers := owners[desc.Digest]
		d.blobs[pos].stage = func(queued time.Time) error {
			return account.acquire(desc, queued, func() error { return stageShared(desc, subscribers) })
		}
		d.blobs[pos].eligible = func(id string) bool {
			for _, image := range subscribers {
				if image.job.Context.Err() == nil && slices.Contains(image.job.Request.Agents, id) {
					return true
				}
			}
			return false
		}
	}
	for _, image := range images {
		if batch.Failed[image.job.ID] == nil {
			batch.Jobs[image.job.ID] = d.forImage(image, indices)
		}
	}
	batch.Run = func() error {
		// Transfer errors are evaluated against the individual target sets.
		_ = d.run(ctx, s.wait, s.sender)
		// Link complete images before releasing the wave's leases so a
		// later subscriber can reuse the committed layers.
		for _, image := range images {
			if image.source != nil && image.job.Context.Err() == nil && batch.Jobs[image.job.ID] != nil {
				batch.Failed[image.job.ID] = d.retainImage(image, indices)
			}
		}
		return nil
	}
	return nil
}

// Stage independent blobs while the channel carries earlier verified ones.
// The channel still has one writer and each receiver sees its own plan order.
func (d *imageDelivery) stageLayers(ctx context.Context, workers *sync.WaitGroup) {
	tasks := make(chan *imageSession, len(d.blobs))
	for i := range d.blobs {
		if d.channel.DispatchTo(i, d.blobs[i].eligible) == coordinator.AwaitCached {
			continue
		}
		session := &d.blobs[i]
		session.staged = make(chan error, 1)
		tasks <- session
	}
	close(tasks)
	d.account.queue(len(tasks))
	queued := time.Now()
	for range min(acquisitionSlots, len(tasks)) {
		workers.Go(func() {
			for session := range tasks {
				err := ctx.Err()
				if err == nil {
					err = session.stage(queued)
				}
				session.staged <- err
			}
		})
	}
}

func (d *imageDelivery) retainImage(image *sharedImage, indices map[digest.Digest]int) error {
	for _, desc := range image.blobs {
		m := d.plan.Transfers[indices[desc.Digest]]
		present, err := d.store.Has(image.job.Context, m.Digest, m.Size)
		if err != nil || !present {
			// A fully cached receiver can skip acquisition entirely.
			return err
		}
	}
	return d.store.RegisterImage(image.job.Context, image.name, image.blobs[len(image.blobs)-1])
}

func projectPlan(plan imageplan.Plan, positions []int, id string, descriptors []ocispec.Descriptor, owners map[digest.Digest][]*sharedImage) imageplan.Plan {
	view := imageplan.Plan{ProbeID: plan.ProbeID}
	registered := make(map[string]bool)
	for i, pos := range positions {
		view.Transfers = append(view.Transfers, plan.Transfers[pos])
		desc := descriptors[pos]
		for _, image := range owners[desc.Digest] {
			target := image.blobs[len(image.blobs)-1]
			if desc.Digest != target.Digest || registered[image.name] || !slices.Contains(image.job.Request.Agents, id) {
				continue
			}
			registered[image.name] = true
			view.Name, view.MediaType = image.name, desc.MediaType
			view.Registrations = append(view.Registrations, imageplan.Registration{Name: image.name, MediaType: desc.MediaType, Index: i})
		}
	}
	return view
}

func stageShared(desc ocispec.Descriptor, owners []*sharedImage) error {
	var last error
	for range 2 {
		for _, image := range owners {
			if image.job.Context.Err() != nil {
				continue
			}
			if image.source == nil {
				return nil
			}
			last = image.source.FetchBlob(image.job.Context, "local", desc)
			if last == nil {
				return nil
			}
			if image.job.Context.Err() == nil {
				break
			}
		}
	}
	if last == nil {
		return context.Canceled
	}
	return last
}

func (d *imageDelivery) forImage(image *sharedImage, indices map[digest.Digest]int) *jobs.Delivery {
	targets := image.job.Request.Agents
	project := func(report coordinator.StatusReport) coordinator.StatusReport {
		report.Agents = slices.DeleteFunc(report.Agents, func(agent coordinator.AgentStatus) bool {
			return !slices.Contains(targets, agent.ID)
		})
		report.FallbackBytes = 0
		for _, agent := range report.Agents {
			report.FallbackBytes += agent.FallbackBytes
		}
		return report
	}
	reports := func() []coordinator.StatusReport {
		var out []coordinator.StatusReport
		for _, desc := range image.blobs {
			pos := indices[desc.Digest]
			r := project(d.blobs[pos].control.StatusReport())
			for i, agent := range r.Agents {
				r.Agents[i].Cached = d.channel.Cached(pos, agent.ID)
			}
			r.Digest = desc.Digest.String()
			r.Work = d.account.blob(desc.Digest)
			out = append(out, r)
		}
		return out
	}
	return &jobs.Delivery{
		ResolvedImage: image.name, Handler: d.handler, Reports: reports,
		Shared:        func() jobs.SharedReport { return d.account.snapshot(d.reports()) },
		ChannelReport: func() coordinator.StatusReport { return project(d.channel.StatusReport()) },
		Outcome: func() error {
			for _, report := range reports() {
				for _, agent := range report.Agents {
					if agent.Result != coordinator.Complete {
						return fmt.Errorf("delivery of %s to %s did not complete", report.Digest, agent.ID)
					}
				}
			}
			return nil
		},
	}
}
