package planner_test

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/planner"
)

func TestSharedBlobSubscriptions(t *testing.T) {
	t.Parallel()

	x, y := descriptor("x"), descriptor("y")
	a, b, c := descriptor("a"), descriptor("b"), descriptor("c")
	jobs := []planner.Subscription{
		subscription("A", []string{"vm01", "vm02"}, x, y, a),
		subscription("B", []string{"vm02", "vm03"}, x, y, b),
		subscription("C", []string{"vm04", "vm05"}, x, y, c),
	}
	jobs[1].Priority = 4
	jobs[1].Deadline = now.Add(15 * time.Second)
	jobs[1].MinComplete = 1
	var subscriptions planner.Subscriptions
	for _, job := range jobs {
		require.NoError(t, subscriptions.Subscribe(now, job))
	}
	tasks := subscriptions.Tasks(now, nil)
	require.Len(t, tasks, 5)
	for _, shared := range []planner.Descriptor{x, y} {
		task := taskFor(t, tasks, shared.Blob)
		require.Equal(t, []string{"A", "B", "C"}, task.Subscribers)
		require.Equal(t, nodes[:5], receivers(task))
		require.Equal(t, planner.ReceiverDemand{
			Receiver: "vm02", Priority: 4, Deadline: jobs[1].Deadline,
		}, task.Missing[1])
	}
	require.Equal(t, []string{"vm01", "vm02"}, receivers(taskFor(t, tasks, a.Blob)))
	require.Equal(t, []string{"vm02", "vm03"}, receivers(taskFor(t, tasks, b.Blob)))
	require.Equal(t, []string{"vm04", "vm05"}, receivers(taskFor(t, tasks, c.Blob)))

	inventory := map[string]planner.Node{
		"vm02": {Cached: []planner.Blob{x.Blob}},
		"vm03": {Cached: []planner.Blob{y.Blob}},
	}
	tasks = subscriptions.Tasks(now, inventory)
	require.Equal(t, []string{"vm01", "vm03", "vm04", "vm05"}, receivers(taskFor(t, tasks, x.Blob)))
	require.Equal(t, []string{"vm01", "vm02", "vm04", "vm05"}, receivers(taskFor(t, tasks, y.Blob)))

	// Each layer gets a single cast to the missing receiver union.
	budget := planner.Budget{BitsPerSecond: 1_000_000_000, Slots: 5}
	inventory["origin"] = planner.Node{Egress: budget, Origin: []planner.Blob{x.Blob, y.Blob, a.Blob, b.Blob, c.Blob}}
	for _, id := range nodes[:5] {
		node := inventory[id]
		node.Ingress = budget
		inventory[id] = node
	}
	snapshot := planner.Snapshot{
		Rate: 100_000_000, Nodes: inventory, Channels: make(map[string]planner.Channel),
	}
	for i, task := range tasks {
		snapshot.Channels[fmt.Sprint(i)] = planner.Channel{Distributor: "origin", Reachable: paths(nodes[:5]...)}
		snapshot.Demands = append(snapshot.Demands, task.Demands(1_100_000)...)
	}
	result, err := planner.Plan(now, snapshot)
	require.NoError(t, err)
	require.Len(t, result.Assignments, 5)
	require.Len(t, result.Decisions, 14)
	for _, assignment := range result.Assignments {
		require.Equal(t, receivers(taskFor(t, tasks, assignment.Blob)), assignment.Receivers)
	}
	dispositions(t, result, planner.Assigned)

	for _, id := range jobs[0].Receivers {
		inventory[id] = planner.Node{Cached: []planner.Blob{x.Blob, y.Blob, a.Blob}}
		require.NoError(t, subscriptions.MarkRegistered("A", id))
	}
	require.True(t, statusFor(t, &subscriptions, "A", inventory).Complete)
	require.False(t, statusFor(t, &subscriptions, "B", inventory).Complete)
	require.False(t, statusFor(t, &subscriptions, "C", inventory).Complete)
	inventory["vm02"] = planner.Node{Cached: []planner.Blob{x.Blob, y.Blob, a.Blob, b.Blob}}
	require.False(t, statusFor(t, &subscriptions, "B", inventory).Complete)
	require.NoError(t, subscriptions.MarkRegistered("B", "vm02"))
	status := statusFor(t, &subscriptions, "B", inventory)
	require.True(t, status.Complete)
	require.Equal(t, jobs[1].Priority, status.Priority)
	require.Equal(t, jobs[1].Deadline, status.Deadline)
	require.False(t, status.Receivers[1].Complete)
	require.ElementsMatch(t, []planner.Blob{b.Blob, x.Blob}, status.Receivers[1].Missing)
}

func TestSubscriptionCancellation(t *testing.T) {
	t.Parallel()

	x, a := descriptor("x"), descriptor("a")
	first := subscription("A", []string{"vm01", "vm02"}, x, a)
	first.Priority = 9
	first.Deadline = now.Add(time.Second)
	second := subscription("B", []string{"vm02", "vm03"}, x)
	var subscriptions planner.Subscriptions
	require.NoError(t, subscriptions.Subscribe(now, first))
	require.NoError(t, subscriptions.Subscribe(now, second))
	require.NoError(t, subscriptions.MarkRegistered("B", "vm02"))
	verified := map[string]planner.Node{"vm02": {Cached: []planner.Blob{x.Blob}}}
	require.Equal(t, []planner.Blob{a.Blob}, subscriptions.Cancel("A"))
	require.Empty(t, subscriptions.Cancel("A"))
	_, ok := subscriptions.Status("A", verified)
	require.False(t, ok)
	tasks := subscriptions.Tasks(now, verified)
	require.Len(t, tasks, 1)
	require.Equal(t, []string{"B"}, tasks[0].Subscribers)
	require.Equal(t, []planner.ReceiverDemand{{Receiver: "vm03", Deadline: second.Deadline}}, tasks[0].Missing)
	require.True(t, statusFor(t, &subscriptions, "B", verified).Receivers[0].Complete)
	require.Equal(t, []planner.Blob{x.Blob}, subscriptions.Cancel("B"))
	require.Empty(t, subscriptions.Tasks(now, verified))
	require.Equal(t, []planner.Blob{x.Blob}, verified["vm02"].Cached)
}

func TestSubscriptionScopesAndExpiry(t *testing.T) {
	t.Parallel()

	x := descriptor("x")
	other := x
	other.Blob.Scope = "other"
	first := subscription("A", []string{"vm01"}, x)
	first.Deadline = now.Add(time.Second)
	first.Priority = 9
	second := subscription("B", []string{"vm01"}, x)
	second.RequireRegistration = false
	third := subscription("C", []string{"vm01"}, other)
	var subscriptions planner.Subscriptions
	for _, job := range []planner.Subscription{first, second, third} {
		require.NoError(t, subscriptions.Subscribe(now, job))
	}
	require.Len(t, subscriptions.Tasks(now, nil), 2)
	live := taskFor(t, subscriptions.Tasks(first.Deadline, nil), x.Blob)
	require.Equal(t, []string{"B"}, live.Subscribers)
	require.Equal(t, []planner.ReceiverDemand{{Receiver: "vm01", Deadline: second.Deadline}}, live.Missing)
	require.Error(t, subscriptions.MarkRegistered("B", "vm02"))
	require.Error(t, subscriptions.MarkRegistered("unknown", "vm01"))
	require.NoError(t, subscriptions.MarkRegistered("C", "vm01"))
	verified := map[string]planner.Node{"vm01": {Cached: []planner.Blob{x.Blob}}}
	require.True(t, statusFor(t, &subscriptions, "B", verified).Complete)
	require.False(t, statusFor(t, &subscriptions, "C", verified).Complete)
	require.Equal(t, []string{"vm01"}, receivers(taskFor(t, subscriptions.Tasks(now, verified), other.Blob)))
	require.Empty(t, taskFor(t, subscriptions.Tasks(now, verified), x.Blob).Missing)
}

func TestSubscriptionValidation(t *testing.T) {
	t.Parallel()

	x := descriptor("x")
	for _, tt := range []struct {
		name   string
		change func(*planner.Subscription)
	}{
		{name: "negative size", change: func(j *planner.Subscription) { j.Blobs[1].Size = -1 }},
		{name: "mutable reference", change: func(j *planner.Subscription) { j.Blobs[1].Blob.Digest = "latest" }},
		{name: "empty media type", change: func(j *planner.Subscription) { j.Blobs[1].MediaType = "" }},
		{name: "conflicting size", change: func(j *planner.Subscription) { j.Blobs[1].Size++ }},
		{name: "conflicting media type", change: func(j *planner.Subscription) { j.Blobs[1].MediaType = "text/plain" }},
		{name: "missing scope", change: func(j *planner.Subscription) { j.Blobs[1].Blob.Scope = "" }},
		{name: "multiple scopes", change: func(j *planner.Subscription) { j.Blobs[1].Blob.Scope = "other" }},
		{name: "duplicate target", change: func(j *planner.Subscription) { j.Receivers = []string{"vm01", "vm01"} }},
		{name: "expired deadline", change: func(j *planner.Subscription) { j.Deadline = now }},
		{name: "invalid coverage", change: func(j *planner.Subscription) { j.MinComplete = 2 }},
		{name: "conflicting job ID", change: func(j *planner.Subscription) { j.ID = "A" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var subscriptions planner.Subscriptions
			require.NoError(t, subscriptions.Subscribe(now, subscription("A", []string{"vm01"}, x)))
			before := subscriptions.Tasks(now, nil)
			job := subscription("B", []string{"vm01"}, descriptor("new"), x)
			tt.change(&job)
			require.Error(t, subscriptions.Subscribe(now, job))
			require.Equal(t, before, subscriptions.Tasks(now, nil))
		})
	}
}

func TestLateSubscriptionReusesVerifiedContent(t *testing.T) {
	t.Parallel()

	x := descriptor("x")
	var subscriptions planner.Subscriptions
	require.NoError(t, subscriptions.Subscribe(now, subscription("A", []string{"vm01"}, x)))
	require.NoError(t, subscriptions.MarkRegistered("A", "vm01"))
	verified := map[string]planner.Node{"vm01": {Cached: []planner.Blob{x.Blob}}}
	require.NoError(t, subscriptions.Subscribe(now.Add(time.Second), subscription("B", []string{"vm01", "vm02"}, x)))
	task := taskFor(t, subscriptions.Tasks(now.Add(time.Second), verified), x.Blob)
	require.Equal(t, now, task.FirstSeen)
	require.Equal(t, []string{"vm02"}, receivers(task))
	require.True(t, statusFor(t, &subscriptions, "A", verified).Complete)
	require.False(t, statusFor(t, &subscriptions, "B", verified).Receivers[0].Complete)
}

func TestSubscriptionReplayAndIsolation(t *testing.T) {
	t.Parallel()

	x, y := descriptor("x"), descriptor("y")
	job := subscription("A", []string{"vm02", "vm01"}, x, y, x)
	var subscriptions planner.Subscriptions
	require.NoError(t, subscriptions.Subscribe(now, job))
	require.NoError(t, subscriptions.MarkRegistered("A", "vm01"))
	before := subscriptions.Tasks(now, nil)
	slices.Reverse(job.Receivers)
	job.Blobs = []planner.Descriptor{y, x}
	require.NoError(t, subscriptions.Subscribe(now.Add(time.Second), job))
	job.Receivers[0] = "unknown"
	job.Blobs[0] = descriptor("unrelated")
	require.Equal(t, before, subscriptions.Tasks(now, nil))
	require.True(t, statusFor(t, &subscriptions, "A", nil).Receivers[0].Registered)
	require.Len(t, before, 2)
	before[0].Missing[0].Receiver = "unknown"
	require.Equal(t, "vm01", subscriptions.Tasks(now, nil)[0].Missing[0].Receiver)
}

func TestConcurrentSubscriptions(t *testing.T) {
	t.Parallel()

	var subscriptions planner.Subscriptions
	var group sync.WaitGroup
	x := descriptor("x")
	var errs [12]error
	for i := range errs {
		group.Go(func() {
			job := subscription(fmt.Sprint(i), []string{"vm01"}, x)
			errs[i] = subscriptions.Subscribe(now, job)
		})
	}
	group.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	tasks := subscriptions.Tasks(now, nil)
	require.Len(t, tasks, 1)
	require.Len(t, tasks[0].Subscribers, 12)
	require.Equal(t, []string{"vm01"}, receivers(tasks[0]))
}

func descriptor(name string) planner.Descriptor {
	return planner.Descriptor{
		Blob: planner.Blob{Scope: "platform", Digest: digest.FromString(name).String()},
		Size: 1 << 20, MediaType: "application/vnd.oci.image.layer.v1.tar+gzip",
	}
}

func subscription(id string, receivers []string, blobs ...planner.Descriptor) planner.Subscription {
	return planner.Subscription{
		ID: id, Receivers: receivers, Blobs: blobs,
		Deadline: now.Add(time.Minute), RequireRegistration: true,
	}
}

func taskFor(t *testing.T, tasks []planner.BlobTask, blob planner.Blob) planner.BlobTask {
	t.Helper()
	index := slices.IndexFunc(tasks, func(task planner.BlobTask) bool { return task.Descriptor.Blob == blob })
	require.GreaterOrEqual(t, index, 0)
	return tasks[index]
}

func receivers(task planner.BlobTask) []string {
	var ids []string
	for _, need := range task.Missing {
		ids = append(ids, need.Receiver)
	}
	return ids
}

func statusFor(t *testing.T, s *planner.Subscriptions, jobID string, nodes map[string]planner.Node) planner.JobStatus {
	t.Helper()
	status, ok := s.Status(jobID, nodes)
	require.True(t, ok)
	return status
}
