// Package planner places scoped blob demands on measured multicast paths.
package planner

import (
	"cmp"
	"errors"
	"math/bits"
	"slices"
	"time"
)

// Blob identifies content within an authorization scope.
type Blob struct {
	Scope  string
	Digest string
}

// Demand is one receiver's need for a blob. WireBytes includes FEC and framing.
type Demand struct {
	Blob      Blob
	Receiver  string
	WireBytes uint64
	Priority  int
	Deadline  time.Time
}

// Budget is a node's total capacity in one direction. Zero disables new work.
type Budget struct {
	BitsPerSecond uint64
	Slots         uint
}

// Node describes capacity and scoped, authorized sources for a node.
type Node struct {
	Ingress Budget
	Egress  Budget
	Cached  []Blob
	Origin  []Blob
}

// Channel identifies one reservable multicast channel on a specific sender.
// Reachable maps receivers to the expiry of a positive observation on that channel.
type Channel struct {
	Distributor string
	Link        string
	Reachable   map[string]time.Time
}

// Assignment reserves one sender, one channel, and the listed receivers.
// ExpiresAt bounds the reservation. Remove finished assignments before replanning.
type Assignment struct {
	Blob          Blob
	Distributor   string
	Channel       string
	Receivers     []string
	BitsPerSecond uint64
	ExpiresAt     time.Time
}

// Snapshot contains the demands, capacities, and committed assignments for a pass.
// Rate is the configured wire rate in bits per second for each new multicast stream.
// Links optionally bounds aggregate bandwidth on named shared links.
type Snapshot struct {
	Rate     uint64
	Nodes    map[string]Node
	Channels map[string]Channel
	Links    map[string]uint64
	Demands  []Demand
	Active   []Assignment
}

// Disposition describes the outcome of planning for a receiver and blob.
type Disposition string

const (
	Cached   Disposition = "cached"
	InFlight Disposition = "in_flight"
	Assigned Disposition = "assigned"
	// Deferred means a usable channel or its capacity is currently reserved.
	Deferred Disposition = "deferred"
	// Fallback means multicast has no feasible path for this demand.
	Fallback Disposition = "fallback"
	Expired  Disposition = "expired"
)

// Decision records a receiver's disposition and any multicast channel reserved for it.
type Decision struct {
	Blob        Blob
	Receiver    string
	Disposition Disposition
	Channel     string
}

// Result contains new assignment proposals and one decision per scoped demand.
type Result struct {
	Assignments []Assignment
	Decisions   []Decision
}

// Plan computes one deterministic pass without modifying the snapshot.
// The caller must commit proposals against the same snapshot before dispatch.
func Plan(now time.Time, snapshot Snapshot) (Result, error) {
	if now.IsZero() || snapshot.Rate == 0 {
		return Result{}, errors.New("planning time and wire rate are required")
	}
	demands, err := collectDemands(now, snapshot)
	if err != nil {
		return Result{}, err
	}
	state, err := newReservations(now, snapshot)
	if err != nil {
		return Result{}, err
	}

	var result Result
	decisions := make(map[demandKey]Decision, len(demands))
	pending := make(map[Blob][]Demand)
	for _, d := range demands {
		key := keyFor(d)
		switch {
		case !now.Before(d.Deadline):
			decisions[key] = decision(d, Expired, "")
		case slices.Contains(snapshot.Nodes[d.Receiver].Cached, d.Blob):
			decisions[key] = decision(d, Cached, "")
		case state.claims[key] != "":
			decisions[key] = decision(d, InFlight, state.claims[key])
		case !fitsDeadline(snapshot.Rate, d.WireBytes, d.Deadline.Sub(now)):
			decisions[key] = decision(d, Fallback, "")
		default:
			pending[d.Blob] = append(pending[d.Blob], d)
		}
	}

	for _, d := range demands {
		key := keyFor(d)
		if _, ok := decisions[key]; ok {
			continue
		}
		assignment, alternate := choose(now, snapshot, state, d, pending[d.Blob], decisions)
		if assignment.Channel == "" {
			decisions[key] = decision(d, alternate, "")
			continue
		}
		state.reserve(assignment, snapshot.Channels[assignment.Channel].Link)
		result.Assignments = append(result.Assignments, assignment)
		for _, receiver := range assignment.Receivers {
			key := demandKey{blob: d.Blob, receiver: receiver}
			decisions[key] = Decision{Blob: d.Blob, Receiver: receiver, Disposition: Assigned, Channel: assignment.Channel}
		}
	}
	for _, d := range demands {
		result.Decisions = append(result.Decisions, decisions[keyFor(d)])
	}
	return result, nil
}

type demandKey struct {
	blob     Blob
	receiver string
}

func keyFor(d Demand) demandKey {
	return demandKey{blob: d.Blob, receiver: d.Receiver}
}

func decision(d Demand, disposition Disposition, channel string) Decision {
	return Decision{Blob: d.Blob, Receiver: d.Receiver, Disposition: disposition, Channel: channel}
}

func compareDemand(a, b Demand) int {
	return cmp.Or(
		cmp.Compare(b.Priority, a.Priority),
		a.Deadline.Compare(b.Deadline),
		cmp.Compare(a.Blob.Scope, b.Blob.Scope),
		cmp.Compare(a.Blob.Digest, b.Blob.Digest),
		cmp.Compare(a.Receiver, b.Receiver),
	)
}

func fitsDeadline(rate, wireBytes uint64, remaining time.Duration) bool {
	hi, lo := bits.Mul64(rate, uint64(remaining))
	const bitNanosecondsPerByte = 8 * uint64(time.Second)
	if hi >= bitNanosecondsPerByte {
		return true
	}
	available, _ := bits.Div64(hi, lo, bitNanosecondsPerByte)
	return wireBytes <= available
}
