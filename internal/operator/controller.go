package operator

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"github.com/go-faster/sdk/zctx"
	"go.uber.org/zap"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"
	core "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"github.com/go-faster/couch/internal/jobs"
)

type controller struct {
	reconciler
	requests dynamic.ResourceInterface
}

// Run watches one namespace. The coordinator owns scheduling and delivery.
func Run(ctx context.Context, config *rest.Config, namespace, address string, client jobs.Client) error {
	dynamicClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("create prewarm client: %w", err)
	}
	coreClient, err := core.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("create node client: %w", err)
	}
	c := controller{
		reconciler: reconciler{nodes: coreClient.Nodes(), jobs: client, address: address},
		requests:   dynamicClient.Resource(prewarms).Namespace(namespace),
	}
	return c.run(ctx)
}

func (c controller) run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Second, time.Minute))
	defer queue.ShutDown()
	feed := &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			return c.requests.List(ctx, opts)
		},
		WatchFuncWithContext: c.requests.Watch,
	}
	informer := cache.NewSharedIndexInformer(feed, &unstructured.Unstructured{}, 0, nil)
	enqueue := func(obj any) {
		queue.Add(obj.(*unstructured.Unstructured).GetName())
	}
	_, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    enqueue,
		UpdateFunc: func(_, current any) { enqueue(current) },
	})
	if err != nil {
		return fmt.Errorf("watch image prewarms: %w", err)
	}
	go informer.RunWithContext(ctx)
	go func() {
		<-ctx.Done()
		queue.ShutDown()
	}()
	for {
		name, stopped := queue.Get()
		if stopped || ctx.Err() != nil {
			return nil
		}
		delay, err := c.sync(ctx, name)
		if err != nil {
			zctx.From(ctx).Warn("Image prewarm reconciliation failed", zap.String("name", name), zap.Error(err))
			queue.AddRateLimited(name)
		} else {
			queue.Forget(name)
			if delay > 0 {
				queue.AddAfter(name, delay)
			}
		}
		queue.Done(name)
	}
}

func (c controller) sync(ctx context.Context, name string) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	// Read the latest resource version before any external side effect.
	obj, err := c.requests.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var p prewarm
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &p); err != nil {
		return 0, fmt.Errorf("decode image prewarm: %w", err)
	}
	delay, err := c.reconcile(ctx, &p)
	if err != nil {
		return 0, err
	}
	status, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&p.Status)
	if err != nil {
		return 0, fmt.Errorf("encode image prewarm status: %w", err)
	}
	if len(status) == 0 || reflect.DeepEqual(obj.Object["status"], status) {
		return delay, nil
	}
	obj.Object["status"] = status
	if _, err := c.requests.UpdateStatus(ctx, obj, metav1.UpdateOptions{}); err != nil {
		return 0, fmt.Errorf("update image prewarm status: %w", err)
	}
	return delay, nil
}
