package planner

import (
	"errors"
	"maps"
	"slices"
	"time"
)

// Delivery reserves an immutable receiver set from preparation until release.
type Delivery struct {
	Generation uint64
	Assignment
}

func (d Delivery) clone() Delivery {
	d.Receivers = slices.Clone(d.Receivers)
	return d
}

func (d Delivery) satisfied(nodes map[string]Node) bool {
	for _, receiver := range d.Receivers {
		if !slices.Contains(nodes[receiver].Cached, d.Blob) {
			return false
		}
	}
	return true
}

type deliveryState struct {
	delivery  Delivery
	running   bool
	recovered bool
	stopping  bool
}

// ErrStaleDelivery indicates a superseded, expired or mismatched reservation.
var ErrStaleDelivery = errors.New("delivery is no longer active")

// ErrUnverifiedDelivery means a recovered lease still owns its receivers,
// but the current inventory cannot confirm its source or channel.
var ErrUnverifiedDelivery = errors.New("cannot verify recovered delivery")

// Start transitions a prepared delivery to running. Only the first caller
// gets true and may start the cast.
func (s *Scheduler) Start(now time.Time, d Delivery) (bool, error) {
	return s.StartVerified(now, d, nil)
}

// StartVerified also accepts fresh source inventory for a recovered preparation.
func (s *Scheduler) StartVerified(now time.Time, d Delivery, sources []Blob) (bool, error) {
	s.queue.subs.mu.Lock()
	defer s.queue.subs.mu.Unlock()
	if !s.matches(now, d) {
		return false, ErrStaleDelivery
	}
	state := s.active[d.Generation]
	if state.stopping {
		return false, ErrStaleDelivery
	}
	if state.running {
		return false, nil
	}
	if state.recovered && !slices.Contains(sources, d.Blob) {
		return false, ErrUnverifiedDelivery
	}
	state.running = true
	s.active[d.Generation] = state
	return true, nil
}

// Finish releases only this attempt, including a failed preparation or cast.
// The next pass uses verified inventory to decide which receivers still need
// the blob. Finishing a cast never invalidates its staged source.
func (s *Scheduler) Finish(now time.Time, d Delivery) error {
	s.queue.subs.mu.Lock()
	defer s.queue.subs.mu.Unlock()
	if !s.matches(now, d) {
		return ErrStaleDelivery
	}
	delete(s.active, d.Generation)
	return nil
}

func (s *Scheduler) matches(now time.Time, d Delivery) bool {
	state, ok := s.active[d.Generation]
	return ok && now.Before(state.delivery.ExpiresAt) && state.delivery.matches(d)
}

func (d Delivery) matches(other Delivery) bool {
	return d.Generation == other.Generation && d.Blob == other.Blob && d.Channel == other.Channel &&
		d.Distributor == other.Distributor && d.BitsPerSecond == other.BitsPerSecond &&
		d.ExpiresAt.Equal(other.ExpiresAt) && slices.Equal(d.Receivers, other.Receivers)
}

// Cancel detaches a job. A running cast with a newly unauthorized target
// keeps its reservations until Finish acknowledges the stop or it expires.
func (s *Scheduler) Cancel(now time.Time, id string) (Release, []Delivery) {
	q := s.queue
	q.subs.mu.Lock()
	defer q.subs.mu.Unlock()
	var release Release
	q.remove(now, id, &release)
	var stopped []Delivery
	for _, generation := range slices.Sorted(maps.Keys(s.active)) {
		state := s.active[generation]
		d := state.delivery
		if !state.stopping && !s.authorized(now, d) {
			stopped = append(stopped, d.clone())
			s.stopDelivery(now, state)
		}
	}
	return release, stopped
}

func (s *Scheduler) stopDelivery(now time.Time, state deliveryState) {
	d := state.delivery
	if !state.running || !now.Before(d.ExpiresAt) {
		delete(s.active, d.Generation)
		return
	}
	state.stopping = true
	s.active[d.Generation] = state
}

func (s *Scheduler) authorized(now time.Time, d Delivery) bool {
	subs := &s.queue.subs
	task := subs.tasks[d.Blob]
	if task == nil || !now.Before(d.ExpiresAt) {
		return false
	}
	for _, receiver := range d.Receivers {
		allowed := false
		for id := range task.jobs {
			job := subs.jobs[id].job
			if _, ok := slices.BinarySearch(job.Receivers, receiver); ok && now.Before(job.Deadline) {
				allowed = true
				break
			}
		}
		if !allowed {
			return false
		}
	}
	return true
}
