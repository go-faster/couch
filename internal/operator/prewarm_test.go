package operator

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/go-faster/couch/internal/jobs"
)

type workers []corev1.Node

func (w workers) List(context.Context, metav1.ListOptions) (*corev1.NodeList, error) {
	return &corev1.NodeList{Items: w}, nil
}

func worker(name string) corev1.Node {
	return corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{
			agentLabel: "true", corev1.LabelOSStable: "linux", corev1.LabelArchStable: "amd64", "pool": "blue",
		}},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
}

type coordinatorStub struct {
	key       string
	request   jobs.Request
	job       jobs.Status
	lostReply bool
}

func (s *coordinatorStub) SubmitID(_ context.Context, _ string, request jobs.Request, key string) (string, error) {
	if s.key == "" {
		s.key = key
		s.request = request
		s.job = jobs.Status{ID: "job", Request: request, Phase: jobs.Queued}
	} else if key != s.key || !slices.Equal(s.request.Agents, request.Agents) {
		return "", errors.New("submit changed after a lost response")
	}
	if s.lostReply {
		s.lostReply = false
		return "", errors.New("lost submission response")
	}
	return s.job.ID, nil
}

func (s *coordinatorStub) Status(_ context.Context, _, id string) (jobs.Status, error) {
	if id != s.job.ID {
		return jobs.Status{}, jobs.ErrJobNotFound
	}
	return s.job, nil
}

func TestPrewarmRecovery(t *testing.T) {
	t.Parallel()

	other, unready, cordoned := worker("other"), worker("unready"), worker("cordoned")
	other.Labels["pool"] = "red"
	unready.Status.Conditions[0].Status = corev1.ConditionFalse
	cordoned.Spec.Unschedulable = true
	stub := &coordinatorStub{lostReply: true}
	r := reconciler{nodes: workers{worker("b"), other, unready, worker("a"), cordoned}, jobs: stub}
	p := prewarm{
		ObjectMeta: metav1.ObjectMeta{UID: "uid", Generation: 1},
		Spec:       Spec{Image: "registry.test/app:v1", Platform: "linux/amd64", NodeSelector: map[string]string{"pool": "blue"}},
	}
	delay, err := r.reconcile(t.Context(), &p)
	require.NoError(t, err)
	require.Positive(t, delay)
	require.Equal(t, []string{"a", "b"}, p.Status.Nodes)
	require.Empty(t, stub.key)

	_, err = r.reconcile(t.Context(), &p)
	require.ErrorContains(t, err, "lost submission response")
	require.Empty(t, p.Status.JobID)
	require.Equal(t, "prewarm-uid-1", stub.key)
	require.True(t, stub.request.Registry)
	require.Equal(t, []string{"a", "b"}, stub.request.Agents)

	// A replacement operator sees different nodes but recovers the same job.
	r = reconciler{nodes: workers{worker("new")}, jobs: stub}
	delay, err = r.reconcile(t.Context(), &p)
	require.NoError(t, err)
	require.Positive(t, delay)
	require.Equal(t, stub.job.ID, p.Status.JobID)
	require.Equal(t, "Queued", p.Status.Phase)

	stub.job.Phase = jobs.Complete
	stub.job.ResolvedImage = "registry.test/app@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	delay, err = r.reconcile(t.Context(), &p)
	require.NoError(t, err)
	require.Zero(t, delay)
	require.Equal(t, stub.job.ResolvedImage, p.Status.ResolvedImage)
	require.True(t, meta.IsStatusConditionTrue(p.Status.Conditions, "Ready"))
}

func TestPrewarmSelection(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name  string
		alter func(*corev1.Node)
	}{
		{"unlabeled", func(n *corev1.Node) { delete(n.Labels, agentLabel) }},
		{"wrong architecture", func(n *corev1.Node) { n.Labels[corev1.LabelArchStable] = "arm64" }},
		{"wrong OS", func(n *corev1.Node) { n.Labels[corev1.LabelOSStable] = "windows" }},
		{"deleting", func(n *corev1.Node) { n.DeletionTimestamp = &metav1.Time{} }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			node := worker("a")
			tt.alter(&node)
			p := prewarm{Spec: Spec{Image: "registry.test/app:v1", Platform: "linux/amd64"}}
			delay, err := (reconciler{nodes: workers{node}}).reconcile(t.Context(), &p)
			require.NoError(t, err)
			require.Positive(t, delay)
			require.Empty(t, p.Status.Nodes)
			require.Equal(t, "Pending", p.Status.Phase)
			require.Equal(t, "NoWorkers", p.Status.Conditions[0].Reason)
		})
	}
}

func TestPrewarmJobFailure(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name   string
		job    jobs.Status
		reason string
	}{
		{"missing", jobs.Status{}, "JobNotFound"},
		{"mismatch", jobs.Status{ID: "job", Phase: jobs.Complete}, "JobMismatch"},
		{"failed", jobs.Status{
			ID: "job", Phase: jobs.Failed, Request: jobs.Request{
				Image: "registry.test/app:v1", Platform: "linux/amd64", Agents: []string{"a"}, Registry: true,
			},
		}, "DeliveryFailed"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := prewarm{
				Spec:   Spec{Image: "registry.test/app:v1", Platform: "linux/amd64"},
				Status: Status{Nodes: []string{"a"}, JobID: "job"},
			}
			r := reconciler{jobs: &coordinatorStub{job: tt.job}}
			delay, err := r.reconcile(t.Context(), &p)
			require.NoError(t, err)
			require.Zero(t, delay)
			require.Equal(t, "Failed", p.Status.Phase)
			require.Equal(t, tt.reason, p.Status.Conditions[0].Reason)
			require.True(t, meta.IsStatusConditionFalse(p.Status.Conditions, "Ready"))
		})
	}
}
