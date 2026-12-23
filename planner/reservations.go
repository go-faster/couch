package planner

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

type reservations struct {
	ingress  map[string]Budget
	egress   map[string]Budget
	links    map[string]uint64
	channels map[string]bool
	claims   map[demandKey]string
}

func newReservations(now time.Time, snapshot Snapshot) (*reservations, error) {
	state := &reservations{
		ingress:  make(map[string]Budget, len(snapshot.Nodes)),
		egress:   make(map[string]Budget, len(snapshot.Nodes)),
		links:    maps.Clone(snapshot.Links),
		channels: make(map[string]bool, len(snapshot.Channels)),
		claims:   make(map[demandKey]string),
	}
	if _, ok := snapshot.Nodes[""]; ok {
		return nil, errors.New("node ID must be nonempty")
	}
	for id, node := range snapshot.Nodes {
		state.ingress[id], state.egress[id] = node.Ingress, node.Egress
	}
	for _, id := range slices.Sorted(maps.Keys(snapshot.Channels)) {
		if err := validateChannel(id, snapshot); err != nil {
			return nil, err
		}
	}
	for i, assignment := range snapshot.Active {
		if assignment.ExpiresAt.IsZero() {
			return nil, fmt.Errorf("active assignment %d has no expiry", i)
		}
		if !assignment.ExpiresAt.After(now) {
			continue
		}
		channel, ok := snapshot.Channels[assignment.Channel]
		if !ok || channel.Distributor != assignment.Distributor || state.channels[assignment.Channel] ||
			assignment.BitsPerSecond == 0 || !assignment.Blob.valid() || len(assignment.Receivers) == 0 {
			return nil, fmt.Errorf("invalid active assignment %d on channel %q", i, assignment.Channel)
		}
		for _, id := range assignment.Receivers {
			key := demandKey{blob: assignment.Blob, receiver: id}
			if _, ok := snapshot.Nodes[id]; !ok || id == assignment.Distributor || state.claims[key] != "" {
				return nil, fmt.Errorf("invalid or duplicate active claim for receiver %q of blob %v", id, assignment.Blob)
			}
			state.claims[key] = assignment.Channel
		}
		state.reserve(assignment, channel.Link)
	}
	return state, nil
}

func validateChannel(id string, snapshot Snapshot) error {
	channel := snapshot.Channels[id]
	if _, ok := snapshot.Nodes[channel.Distributor]; !ok || id == "" {
		return fmt.Errorf("invalid channel %q with distributor %q", id, channel.Distributor)
	}
	if _, ok := snapshot.Links[channel.Link]; channel.Link != "" && !ok {
		return fmt.Errorf("channel %q uses unknown link %q", id, channel.Link)
	}
	for _, receiver := range slices.Sorted(maps.Keys(channel.Reachable)) {
		if _, ok := snapshot.Nodes[receiver]; !ok || receiver == channel.Distributor {
			return fmt.Errorf("channel %q has invalid receiver %q", id, receiver)
		}
	}
	return nil
}

func (s *reservations) reserve(a Assignment, link string) {
	s.channels[a.Channel] = true
	s.egress[a.Distributor] = s.egress[a.Distributor].reserve(a.BitsPerSecond)
	for _, receiver := range a.Receivers {
		s.ingress[receiver] = s.ingress[receiver].reserve(a.BitsPerSecond)
	}
	if link != "" {
		s.links[link] -= min(s.links[link], a.BitsPerSecond)
	}
}

func (b Budget) fits(rate uint64) bool {
	return b.Slots > 0 && b.BitsPerSecond >= rate
}

func (b Budget) reserve(rate uint64) Budget {
	// Previously committed work may exceed a reduced capacity.
	b.BitsPerSecond -= min(b.BitsPerSecond, rate)
	b.Slots -= min(b.Slots, 1)
	return b
}
