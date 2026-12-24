package planner

import (
	"cmp"
	"maps"
	"slices"
	"time"
)

// BlobTask is a snapshot of the live subscriptions to one descriptor.
type BlobTask struct {
	Descriptor  Descriptor
	FirstSeen   time.Time
	Subscribers []string
	Missing     []ReceiverDemand
	Urgent      bool
}

// ReceiverDemand combines live requests for a single receiver and blob.
type ReceiverDemand struct {
	Receiver string
	Priority int
	Deadline time.Time
}

// Demands converts missing receivers to planner inputs using the caller's
// wire estimate, including the selected framing and FEC overhead.
func (t BlobTask) Demands(wireBytes uint64) []Demand {
	out := make([]Demand, 0, len(t.Missing))
	for _, need := range t.Missing {
		out = append(out, Demand{
			Blob: t.Descriptor.Blob, Receiver: need.Receiver, WireBytes: wireBytes,
			Priority: need.Priority, Deadline: need.Deadline,
		})
	}
	return out
}

// Tasks returns the missing receiver union for each live blob in scope and
// digest order. Each receiver uses its highest priority and earliest deadline.
func (s *Subscriptions) Tasks(now time.Time, nodes map[string]Node) []BlobTask {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tasksAt(now, nodes)
}

func (s *Subscriptions) tasksAt(now time.Time, nodes map[string]Node) []BlobTask {
	var tasks []BlobTask
	for key, work := range s.tasks {
		task := BlobTask{Descriptor: work.descriptor, FirstSeen: work.firstSeen}
		missing := make(map[string]ReceiverDemand)
		for id := range work.jobs {
			job := s.jobs[id].job
			if !now.Before(job.Deadline) {
				continue
			}
			task.Subscribers = append(task.Subscribers, id)
			for _, receiver := range job.Receivers {
				if slices.Contains(nodes[receiver].Cached, key) {
					continue
				}
				task.Urgent = task.Urgent || job.Urgent
				need, exists := missing[receiver]
				if !exists {
					need = ReceiverDemand{Receiver: receiver, Priority: job.Priority, Deadline: job.Deadline}
				} else {
					need.Priority = max(need.Priority, job.Priority)
					if job.Deadline.Before(need.Deadline) {
						need.Deadline = job.Deadline
					}
				}
				missing[receiver] = need
			}
		}
		if len(task.Subscribers) == 0 {
			continue
		}
		slices.Sort(task.Subscribers)
		for _, id := range slices.Sorted(maps.Keys(missing)) {
			task.Missing = append(task.Missing, missing[id])
		}
		tasks = append(tasks, task)
	}
	slices.SortFunc(tasks, func(a, b BlobTask) int {
		return cmp.Or(cmp.Compare(a.Descriptor.Blob.Scope, b.Descriptor.Blob.Scope),
			cmp.Compare(a.Descriptor.Blob.Digest, b.Descriptor.Blob.Digest))
	})
	return tasks
}

// JobStatus describes independent completion against a verified inventory.
type JobStatus struct {
	Priority  int
	Urgent    bool
	Deadline  time.Time
	Receivers []ReceiverStatus
	Required  int
	Complete  bool
}

// ReceiverStatus separates verified content from runtime registration.
type ReceiverStatus struct {
	Receiver   string
	Missing    []Blob
	Registered bool
	Complete   bool
}

// Status evaluates one job against the caller's current verified inventory.
func (s *Subscriptions) Status(id string, nodes map[string]Node) (JobStatus, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sub := s.jobs[id]
	if sub == nil {
		return JobStatus{}, false
	}
	status := JobStatus{Priority: sub.job.Priority, Urgent: sub.job.Urgent, Deadline: sub.job.Deadline, Required: sub.job.MinComplete}
	complete := 0
	for _, receiver := range sub.job.Receivers {
		target := ReceiverStatus{Receiver: receiver, Registered: sub.registered[receiver]}
		for _, desc := range sub.job.Blobs {
			if !slices.Contains(nodes[receiver].Cached, desc.Blob) {
				target.Missing = append(target.Missing, desc.Blob)
			}
		}
		target.Complete = len(target.Missing) == 0 && (!sub.job.RequireRegistration || target.Registered)
		if target.Complete {
			complete++
		}
		status.Receivers = append(status.Receivers, target)
	}
	status.Complete = complete >= status.Required
	return status, true
}
