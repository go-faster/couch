package coordinator

import "time"

// Timing measures coordinator phases in nanoseconds.
type Timing struct {
	Readiness  time.Duration `json:"readiness_ns,omitempty"`
	Multicast  time.Duration `json:"multicast_ns,omitempty"`
	Completion time.Duration `json:"completion_ns,omitempty"`
	Fallback   time.Duration `json:"fallback_ns,omitempty"`
}

func (t Timing) advance(phase Phase, duration time.Duration) Timing {
	switch phase {
	case Preparing:
		t.Readiness += duration
	case Casting:
		t.Multicast += duration
	case Collecting:
		t.Completion += duration
	}
	return t
}

func (s *Session) transition(phase Phase, now time.Time) {
	if !s.phaseSince.IsZero() {
		s.timing = s.timing.advance(s.phase, now.Sub(s.phaseSince))
	}
	s.phase = phase
	s.phaseSince = now
}

func (s *Session) beginFallback() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fallbackActive == 0 {
		s.fallbackSince = time.Now()
	}
	s.fallbackActive++
}

func (s *Session) endFallback() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fallbackActive--
	if s.fallbackActive == 0 {
		s.timing.Fallback += time.Since(s.fallbackSince)
	}
}

func (s *Session) timingAt(now time.Time) Timing {
	timing := s.timing.advance(s.phase, now.Sub(s.phaseSince))
	if s.fallbackActive > 0 {
		timing.Fallback += now.Sub(s.fallbackSince)
	}
	return timing
}
