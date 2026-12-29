// Package operator reconciles namespaced image requests with a Couch coordinator.
package operator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/containerd/platforms"
	"github.com/distribution/reference"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/jobs"
)

var prewarms = schema.GroupVersionResource{
	Group: "couch.go-faster.org", Version: "v1alpha1", Resource: "imageprewarms",
}

const (
	agentLabel   = "couch.go-faster.org/agent"
	pollInterval = 2 * time.Second
)

// Spec selects an image and a subset of the Couch workers.
type Spec struct {
	Image        string            `json:"image"`
	Platform     string            `json:"platform"`
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
}

// Status records the target snapshot before the first submission.
type Status struct {
	Phase         string             `json:"phase,omitempty"`
	Nodes         []string           `json:"nodes,omitempty"`
	JobID         string             `json:"jobID,omitempty"`
	ResolvedImage string             `json:"resolvedImage,omitempty"`
	Conditions    []metav1.Condition `json:"conditions,omitempty"`
}

type prewarm struct {
	metav1.ObjectMeta `json:"metadata"`
	Spec              Spec   `json:"spec"`
	Status            Status `json:"status,omitempty"`
}

type nodeLister interface {
	List(context.Context, metav1.ListOptions) (*corev1.NodeList, error)
}

type jobClient interface {
	SubmitID(context.Context, string, jobs.Request, string) (string, error)
	Status(context.Context, string, string) (jobs.Status, error)
}

type reconciler struct {
	nodes   nodeLister
	jobs    jobClient
	address string
}

func (p *prewarm) setPhase(phase string, ready metav1.ConditionStatus, reason, message string) {
	p.Status.Phase = phase
	meta.SetStatusCondition(&p.Status.Conditions, metav1.Condition{
		Type: "Ready", Status: ready, ObservedGeneration: p.Generation,
		Reason: reason, Message: message,
	})
}

func (p *prewarm) key() string {
	return "prewarm-" + string(p.UID) + "-" + strconv.FormatInt(p.Generation, 10)
}

func (r reconciler) reconcile(ctx context.Context, p *prewarm) (time.Duration, error) {
	if p.DeletionTimestamp != nil || p.Status.Phase == "Complete" || p.Status.Phase == "Failed" {
		return 0, nil
	}
	if len(p.Status.Nodes) == 0 {
		return r.selectNodes(ctx, p)
	}
	req := jobs.Request{Image: p.Spec.Image, Platform: p.Spec.Platform, Agents: p.Status.Nodes, Registry: true}
	if p.Status.JobID == "" {
		id, err := r.jobs.SubmitID(ctx, r.address, req, p.key())
		if err != nil {
			return 0, fmt.Errorf("submit image job: %w", err)
		}
		p.Status.JobID = id
		p.setPhase("Queued", metav1.ConditionFalse, "Submitted", "The coordinator accepted the image job.")
		return pollInterval, nil
	}
	job, err := r.jobs.Status(ctx, r.address, p.Status.JobID)
	if errors.Is(err, jobs.ErrJobNotFound) {
		p.setPhase("Failed", metav1.ConditionFalse, "JobNotFound", "The coordinator no longer has this job.")
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read image job: %w", err)
	}
	if job.Request.Image != req.Image || job.Request.Platform != req.Platform ||
		!job.Request.Registry || !slices.Equal(job.Request.Agents, req.Agents) {
		p.setPhase("Failed", metav1.ConditionFalse, "JobMismatch", "The job does not match the saved request.")
		return 0, nil
	}
	p.Status.ResolvedImage = job.ResolvedImage
	switch job.Phase {
	case jobs.Complete:
		if job.ResolvedImage == "" {
			return 0, errors.New("completed job has no resolved image")
		}
		p.setPhase("Complete", metav1.ConditionTrue, "Delivered", "All selected workers registered the image.")
	case jobs.Failed, jobs.Canceled:
		p.setPhase("Failed", metav1.ConditionFalse, "DeliveryFailed", "The coordinator did not complete delivery.")
	case jobs.Queued, jobs.Preparing, jobs.Running:
		p.setPhase("Running", metav1.ConditionFalse, "Delivering", "Waiting for the coordinator to finish delivery.")
		return pollInterval, nil
	default:
		return 0, fmt.Errorf("unknown job phase %q", job.Phase)
	}
	return 0, nil
}

func (r reconciler) selectNodes(ctx context.Context, p *prewarm) (time.Duration, error) {
	platform, err := platforms.Parse(p.Spec.Platform)
	if err != nil || platform.OS != "linux" || platform.Architecture == "" {
		p.setPhase("Failed", metav1.ConditionFalse, "InvalidPlatform", "Set a Linux platform such as linux/amd64.")
		return 0, nil
	}
	if _, err := reference.ParseNormalizedNamed(p.Spec.Image); err != nil {
		p.setPhase("Failed", metav1.ConditionFalse, "InvalidImage", "Set a valid OCI image reference.")
		return 0, nil
	}
	selector, err := labels.ValidatedSelectorFromSet(p.Spec.NodeSelector)
	if err != nil {
		p.setPhase("Failed", metav1.ConditionFalse, "InvalidSelector", "Set valid node labels.")
		return 0, nil
	}
	nodes, err := r.nodes.List(ctx, metav1.ListOptions{LabelSelector: agentLabel + "=true"})
	if err != nil {
		return 0, fmt.Errorf("list Couch workers: %w", err)
	}
	for _, node := range nodes.Items {
		if node.DeletionTimestamp != nil || node.Spec.Unschedulable || node.Labels[agentLabel] != "true" ||
			node.Labels[corev1.LabelOSStable] != platform.OS || node.Labels[corev1.LabelArchStable] != platform.Architecture ||
			!selector.Matches(labels.Set(node.Labels)) {
			continue
		}
		for _, condition := range node.Status.Conditions {
			if condition.Type == corev1.NodeReady && condition.Status == corev1.ConditionTrue {
				p.Status.Nodes = append(p.Status.Nodes, node.Name)
				break
			}
		}
	}
	if len(p.Status.Nodes) == 0 {
		p.setPhase("Pending", metav1.ConditionFalse, "NoWorkers", "Waiting for a ready worker matching the selector and platform.")
		return 15 * time.Second, nil
	}
	if err := coordinator.ValidateAgents(p.Status.Nodes); err != nil {
		p.Status.Nodes = nil
		p.setPhase("Failed", metav1.ConditionFalse, "InvalidWorkers", "Selected node names must be valid Couch agent IDs.")
		return 0, nil
	}
	slices.Sort(p.Status.Nodes)
	p.setPhase("Submitting", metav1.ConditionFalse, "Selected", "Worker selection saved for submission.")
	return pollInterval, nil
}
