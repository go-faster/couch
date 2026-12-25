package coordinator

import (
	"context"
	"time"

	"github.com/go-faster/couch/internal/protocol"
)

const (
	probeCount  = 3
	probeWindow = 300 * time.Millisecond
)

func (s *Session) waitForProbes(ctx context.Context, timeout time.Duration, send func(context.Context, protocol.Probe) error) {
	if timeout == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	window := min(probeWindow, timeout/2)
	// Reserve part of the existing preparation budget for a short probe burst.
	_ = waitUntil(ctx, s.allReady, timeout-window)
	select {
	case <-s.firstJoin:
	case <-s.allProbed:
		return
	case <-ctx.Done():
		return
	}

	for seq := range uint32(probeCount) {
		select {
		case <-s.allProbed:
			return
		case <-ctx.Done():
			return
		default:
		}
		p := protocol.Probe{TransferID: s.id, Sequence: seq, Challenge: s.challenge}
		s.mu.Lock()
		s.probeAttempts++
		s.mu.Unlock()
		err := send(ctx, p)
		s.mu.Lock()
		if err != nil {
			s.probeError = err.Error()
		} else {
			s.probesSent++
			s.lastProbeSent = seq + 1
		}
		s.mu.Unlock()
		if seq+1 < probeCount && waitUntil(ctx, s.allProbed, window/probeCount) == nil {
			return
		}
	}
	select {
	case <-s.allProbed:
	case <-ctx.Done():
	}
}

func (s *Session) markProbe(index int, sequence uint32, challenge [16]byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.dispatched:
		return false
	default:
	}
	agent := &s.agents[index]
	if !agent.Prepared || sequence >= s.probeAttempts || challenge != s.challenge {
		return false
	}
	if !agent.ProbeReceived {
		agent.ProbeReceived = true
		if agent.Result != Complete {
			s.markProbed()
		}
	}
	return true
}
