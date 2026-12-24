// Package jobskube stores Couch's job and scheduler journals in Kubernetes.
package jobskube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/go-faster/couch/internal/jobs"
)

const journalKey = "journal.json"

// Journal persists jobs in one dedicated, pre-existing ConfigMap.
type Journal struct {
	maps dynamic.ResourceInterface
	name string
}

// Open uses an explicit kubeconfig file or the daemon's in-cluster credentials.
func Open(kubeconfig, namespace, name string) (*Journal, error) {
	if namespace == "" || name == "" {
		return nil, errors.New("journal requires a Kubernetes namespace and ConfigMap name")
	}
	var (
		config *rest.Config
		err    error
	)
	if kubeconfig == "" {
		config, err = rest.InClusterConfig()
	} else {
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	if err != nil {
		return nil, fmt.Errorf("load Kubernetes journal credentials: %w", err)
	}
	config.Timeout = 5 * time.Second
	client, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("create Kubernetes journal client: %w", err)
	}
	resource := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	return &Journal{maps: client.Resource(resource).Namespace(namespace), name: name}, nil
}

// Load reads a consistent snapshot of journal data and its resource version.
func (j *Journal) Load(ctx context.Context) (jobs.Checkpoint, error) {
	obj, err := j.maps.Get(ctx, j.name, metav1.GetOptions{})
	if err != nil {
		return jobs.Checkpoint{}, fmt.Errorf("get Kubernetes job journal: %w", err)
	}
	raw, found, err := unstructured.NestedString(obj.Object, "data", journalKey)
	if err != nil {
		return jobs.Checkpoint{}, fmt.Errorf("read Kubernetes job journal: %w", err)
	}
	var state jobs.Checkpoint
	if found {
		if err := json.Unmarshal([]byte(raw), &state); err != nil {
			return jobs.Checkpoint{}, fmt.Errorf("decode Kubernetes job journal: %w", err)
		}
	}
	state.Version = obj.GetResourceVersion()
	return state, nil
}

// Save updates the snapshot only if the previous resource version still owns it.
func (j *Journal) Save(ctx context.Context, state jobs.Checkpoint) error {
	if state.Version == "" {
		return errors.New("job journal is missing a Kubernetes resource version")
	}
	obj, err := j.maps.Get(ctx, j.name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get Kubernetes job journal: %w", err)
	}
	if obj.GetResourceVersion() != state.Version {
		return jobs.ErrConflict
	}
	raw, err := encode(state)
	if err != nil {
		return err
	}
	if err := unstructured.SetNestedField(obj.Object, string(raw), "data", journalKey); err != nil {
		return fmt.Errorf("set Kubernetes job journal: %w", err)
	}
	_, err = j.maps.Update(ctx, obj, metav1.UpdateOptions{})
	if apierrors.IsConflict(err) {
		return jobs.ErrConflict
	}
	if err != nil {
		return fmt.Errorf("save Kubernetes job journal: %w", err)
	}
	return nil
}

func encode(state jobs.Checkpoint) ([]byte, error) {
	// Kubernetes caps ConfigMap data at 1 MiB. Keep durable nonterminal jobs
	// and free older terminal status first if the journal grows.
	for {
		data, err := json.Marshal(state)
		if err != nil {
			return nil, err
		}
		if len(data) <= 1<<20 {
			return data, nil
		}
		terminal := slices.IndexFunc(state.Jobs, func(r jobs.Record) bool {
			return r.Status.Phase == jobs.Complete || r.Status.Phase == jobs.Failed
		})
		if terminal < 0 || state.Shared != nil {
			return nil, errors.New("active Kubernetes job journal exceeds the ConfigMap data limit")
		}
		state.Jobs = slices.Delete(slices.Clone(state.Jobs), terminal, terminal+1)
	}
}
