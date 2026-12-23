package planner

import (
	"slices"
	"time"
)

func choose(
	now time.Time,
	snapshot Snapshot,
	state *reservations,
	target Demand,
	pending []Demand,
	decisions map[demandKey]Decision,
) (Assignment, Disposition) {
	var best Assignment
	bestCached := false
	alternate := Fallback
	rate := snapshot.Rate

	for id, channel := range snapshot.Channels {
		if !channel.Reachable[target.Receiver].After(now) {
			continue
		}
		sender := snapshot.Nodes[channel.Distributor]
		receiver := snapshot.Nodes[target.Receiver]
		cached := slices.Contains(sender.Cached, target.Blob)
		if !cached && !slices.Contains(sender.Origin, target.Blob) {
			continue
		}
		if !sender.Egress.fits(rate) || !receiver.Ingress.fits(rate) ||
			(channel.Link != "" && snapshot.Links[channel.Link] < rate) {
			continue
		}
		alternate = Deferred
		if state.channels[id] || !state.egress[channel.Distributor].fits(rate) ||
			!state.ingress[target.Receiver].fits(rate) || (channel.Link != "" && state.links[channel.Link] < rate) {
			continue
		}

		candidate := Assignment{
			Blob:          target.Blob,
			Distributor:   channel.Distributor,
			Channel:       id,
			BitsPerSecond: rate,
			ExpiresAt:     target.Deadline,
		}
		for _, d := range pending {
			if _, decided := decisions[keyFor(d)]; decided ||
				!channel.Reachable[d.Receiver].After(now) || !state.ingress[d.Receiver].fits(rate) {
				continue
			}
			candidate.Receivers = append(candidate.Receivers, d.Receiver)
			if d.Deadline.Before(candidate.ExpiresAt) {
				candidate.ExpiresAt = d.Deadline
			}
		}
		if better(candidate, cached, best, bestCached) {
			best, bestCached = candidate, cached
		}
	}
	slices.Sort(best.Receivers)
	return best, alternate
}

func better(candidate Assignment, cached bool, best Assignment, bestCached bool) bool {
	if len(candidate.Receivers) != len(best.Receivers) {
		return len(candidate.Receivers) > len(best.Receivers)
	}
	if cached != bestCached {
		return cached
	}
	if candidate.Distributor != best.Distributor {
		return candidate.Distributor < best.Distributor
	}
	return candidate.Channel < best.Channel
}
