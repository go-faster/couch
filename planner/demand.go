package planner

import (
	"fmt"
	"maps"
	"slices"
	"time"
)

func collectDemands(now time.Time, snapshot Snapshot) ([]Demand, error) {
	byKey := make(map[demandKey]Demand, len(snapshot.Demands))
	sizes := make(map[Blob]uint64)
	for _, d := range snapshot.Demands {
		if !d.Blob.valid() || d.Receiver == "" || d.Deadline.IsZero() {
			return nil, fmt.Errorf("invalid demand for receiver %q and blob %v", d.Receiver, d.Blob)
		}
		if _, ok := snapshot.Nodes[d.Receiver]; !ok {
			return nil, fmt.Errorf("demand refers to unknown receiver %q", d.Receiver)
		}
		d.Deadline = d.Deadline.UTC()
		if size, ok := sizes[d.Blob]; ok && size != d.WireBytes {
			return nil, fmt.Errorf("conflicting wire sizes for blob %v", d.Blob)
		}
		sizes[d.Blob] = d.WireBytes

		key := keyFor(d)
		if prev, ok := byKey[key]; ok {
			d = mergeDemand(now, prev, d)
		}
		byKey[key] = d
	}
	demands := slices.Collect(maps.Values(byKey))
	slices.SortFunc(demands, compareDemand)
	return demands, nil
}

func mergeDemand(now time.Time, a, b Demand) Demand {
	aLive, bLive := a.Deadline.After(now), b.Deadline.After(now)
	if !aLive && bLive {
		return b
	}
	if aLive && !bLive {
		return a
	}
	a.Priority = max(a.Priority, b.Priority)
	if b.Deadline.Before(a.Deadline) {
		a.Deadline = b.Deadline
	}
	return a
}

func (b Blob) valid() bool {
	return b.Scope != "" && b.Digest != ""
}
