package planner

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// Source identifies one authorized origin and the distributor that stages
// its blobs. A scheduler owns one locality. Blob supplies scope and digest.
type Source struct {
	Owner    string
	Locality string
	Origin   string
	Rate     uint64 // Ingress bits per second per fetch.
	Lease    time.Duration
}

// Scheduler owns acquisitions and delivery reservations for one source.
// Callers supply time, authorized subscriptions and verified inventory.
type Scheduler struct {
	queue   *Queue
	ingress Budget
	active  map[uint64]deliveryState
}

// NewScheduler bounds concurrent acquisitions by both the staging queue and
// the owner's ingress slots and bandwidth.
func NewScheduler(config QueueConfig, source Source, ingress Budget) (*Scheduler, error) {
	if source.Owner == "" || source.Locality == "" || source.Origin == "" || source.Rate == 0 || source.Lease <= 0 {
		return nil, errors.New("acquisition requires an owner, locality, origin, rate and lease")
	}
	if !ingress.fits(source.Rate) {
		return nil, errors.New("insufficient ingress for one acquisition")
	}
	q, err := NewQueue(config)
	if err != nil {
		return nil, err
	}
	q.config.MaxFetches = int(min(uint64(config.MaxFetches), uint64(ingress.Slots), ingress.BitsPerSecond/source.Rate))
	q.source = source
	q.stopping = make(map[Blob]Fetch)
	return &Scheduler{queue: q, ingress: ingress, active: make(map[uint64]deliveryState)}, nil
}

// Subscribe attaches a job without changing any prepared or running cast.
func (s *Scheduler) Subscribe(now time.Time, job Subscription) error {
	return s.queue.Subscribe(now, job)
}

// Status evaluates one job against verified receiver inventory.
func (s *Scheduler) Status(id string, nodes map[string]Node) (JobStatus, bool) {
	return s.queue.Status(id, nodes)
}

// MarkRegistered records a runtime registration for one job target.
func (s *Scheduler) MarkRegistered(id, receiver string) error {
	return s.queue.MarkRegistered(id, receiver)
}

// Complete records a fetch outcome. Only a verified, committed copy may be
// reported with a nil error.
func (s *Scheduler) Complete(now time.Time, fetch Fetch, err error) error {
	return s.queue.Complete(now, fetch, err)
}

// AcknowledgeStop releases a canceled acquisition without publishing its bytes.
func (s *Scheduler) AcknowledgeStop(fetch Fetch) {
	q := s.queue
	q.subs.mu.Lock()
	defer q.subs.mu.Unlock()
	key := fetch.Descriptor.Blob
	if pending, ok := q.stopping[key]; ok && pending.matches(fetch) {
		q.releaseStop(key)
	}
}

// ScheduleBatch contains new fetches and preparations. Apply cancellations,
// stopped deliveries and evictions before dispatching new work.
type ScheduleBatch struct {
	Batch
	Preparing []Delivery
	Stopped   []Delivery
	Decisions []Decision
}

// Schedule plans one pass over the owner's multicast domain. The scheduler
// supplies Demands and Active. Wire sizes include framing and FEC. Only verified
// copies at the owner can authorize delivery, even if an origin is reachable.
func (s *Scheduler) Schedule(now time.Time, domain Snapshot, wireBytes map[Blob]uint64) (ScheduleBatch, error) {
	q := s.queue
	q.subs.mu.Lock()
	defer q.subs.mu.Unlock()
	if len(domain.Demands) != 0 || len(domain.Active) != 0 {
		return ScheduleBatch{}, errors.New("scheduler owns demands and active assignments")
	}
	owner := q.source.Owner
	sender, ok := domain.Nodes[owner]
	if !ok {
		return ScheduleBatch{}, fmt.Errorf("unknown acquisition owner %q", owner)
	}
	for _, channel := range domain.Channels {
		if channel.Distributor != owner {
			return ScheduleBatch{}, fmt.Errorf("channel belongs to another distributor %q", channel.Distributor)
		}
	}

	// Plan before committing changes so an invalid domain cannot strand a
	// fetch or consume a generation. Reuse this same demand snapshot below.
	tasks := q.subs.tasksAt(now, domain.Nodes)
	verified := q.verified(now, tasks, sender.Cached)
	for _, task := range tasks {
		for _, need := range task.Missing {
			if _, ok := domain.Nodes[need.Receiver]; !ok {
				return ScheduleBatch{}, fmt.Errorf("unknown receiver %q", need.Receiver)
			}
		}
		key := task.Descriptor.Blob
		if len(task.Missing) == 0 || !verified[key] {
			continue
		}
		if wireBytes[key] == 0 {
			return ScheduleBatch{}, fmt.Errorf("missing wire size for %v", key)
		}
		domain.Demands = append(domain.Demands, task.Demands(wireBytes[key])...)
	}
	domain.Nodes = maps.Clone(domain.Nodes)
	domain.Channels = maps.Clone(domain.Channels)
	domain.Nodes[owner] = Node{Egress: sender.Egress, Cached: slices.Collect(maps.Keys(verified))}
	var batch ScheduleBatch
	blocked := make(map[Blob]bool)
	for _, generation := range slices.Sorted(maps.Keys(s.active)) {
		state := s.active[generation]
		d := state.delivery
		_, connected := domain.Channels[d.Channel]
		if !state.stopping && s.authorized(now, d) && !d.satisfied(domain.Nodes) {
			if connected && verified[d.Blob] {
				domain.Active = append(domain.Active, d.Assignment)
				continue
			}
			if state.recovered {
				return ScheduleBatch{}, fmt.Errorf("%w: generation %d until %s", ErrUnverifiedDelivery, generation, d.ExpiresAt)
			}
		}
		batch.Stopped = append(batch.Stopped, d.clone())
		if state.running && now.Before(d.ExpiresAt) {
			blocked[d.Blob] = true
			// Keep the channel and target reservations even if the
			// canceled receiver has disappeared from the live fleet.
			if !connected {
				domain.Channels[d.Channel] = Channel{Distributor: d.Distributor}
			}
			for _, receiver := range d.Receivers {
				if _, ok := domain.Nodes[receiver]; !ok {
					domain.Nodes[receiver] = Node{}
				}
			}
			domain.Active = append(domain.Active, d.Assignment)
		}
	}
	result, err := Plan(now, domain)
	if err != nil {
		return ScheduleBatch{}, err
	}
	batch.Batch = q.schedule(now, tasks, verified, blocked)
	batch.Decisions = result.Decisions
	for _, d := range batch.Stopped {
		s.stopDelivery(now, s.active[d.Generation])
	}
	for _, assignment := range result.Assignments {
		q.sequence++
		d := Delivery{Generation: q.sequence, Assignment: assignment}
		s.active[d.Generation] = deliveryState{delivery: d}
		batch.Preparing = append(batch.Preparing, d.clone())
	}
	for id, state := range s.active {
		state.recovered = false
		s.active[id] = state
		batch.wake(state.delivery.ExpiresAt)
	}
	return batch, nil
}
