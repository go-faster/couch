# Keep the job queue across coordinator restarts

Apply [the journal and RBAC manifest](../deploy/kubernetes/journal.yaml) to a test cluster.
Point a single Couch daemon at the dedicated ConfigMap.

```sh
kubectl --kubeconfig ./test.kubeconfig apply -f deploy/kubernetes/journal.yaml
/tmp/couch daemon -kubeconfig ./test.kubeconfig \
  -kube-namespace couch-system -kube-journal couch-jobs
```

In a cluster, run the daemon with the `couch` service account and omit
`-kubeconfig`. Only one active daemon should use a journal. The daemon
still accesses its local containerd socket and serves agent control.

The daemon persists the job before accepting it and persists the assignment
before offering it to agents or casting. The ConfigMap resource version guards
each update. After a lost write response, the daemon reads back the commit
ID. If it cannot confirm the reservation, it stops dispatching work.
If admission is uncertain, the worker checks the journal again when the API
recovers. It restores a committed job before accepting later submissions.

Retry a lost submission response with the same `couch submit -idempotency-key`
and identical arguments. The daemon returns the existing job URL while the
job remains in the journal. Keys are scoped to the authenticated operator,
or shared across callers when mTLS is disabled. A different request with the
same key returns HTTP 409. Use 1–128 letters, digits, dots, underscores or
hyphens. The CLI generates a key when omitted and reports it on failure.

On restart, queued jobs resume in order. Preparation consumes a run before
fetching starts. A job gets one restart retry across preparation and delivery.
For a registry job, the daemon saves the selected platform manifest in
`resolved_image` before fetching layers. Once pinned, a retry uses that
digest even if the original tag moves. The original request stays available
for idempotent submission.

An interrupted assignment reserves the distributor until its deadline.
The daemon then checks the blob sequence and retries with fresh transfer IDs.
Persistent mTLS agents keep polling and accept the new attempt. If the
image-plan request fails before the agent starts delivery, the next poll can
return the same offer. Requests using an old offer get HTTP 410. Agents can
reuse content already committed to containerd.

The journal retains job outcomes, resolved images, and compact attempt
accounting. The daemon saves the counters at assignment time, periodically
in the background, and at completion. An interrupted attempt shows its last checkpoint. The retry
has its own attempt ID and counters. Detailed receiver and transfer reports
stay in the running daemon. Configure credentials separately on the daemon
and agents.

## Shared scheduler

The [scheduler library](../internal/jobscheduler/scheduler.go) uses a dedicated
ConfigMap per source locality. Open it with `jobskube.OpenScheduler` and the
same queue limits, source and ingress budget on every restart. The serial
daemon and the shared scheduler require separate journals.

Submit authorized jobs through `Subscribe`. A [driver](../internal/jobscheduler/reconcile.go)
can run the reconciliation loop with `Run`. Its first observation includes
the recovered fetches and casts. Check node state against their generations,
report finished attempts and supply fresh verified inventory. Call `Notify`
when inventory or results change. The loop also wakes on queue and lease
deadlines.

Apply cancellations and evictions before new commands. Check `Start` with
fresh source inventory before casting. Only the first successful transition
returns true. After a lost command response, inspect the existing generation.
Canceled fetches and running casts retain their reservations until the node
acknowledges the stop or the lease expires. Report those acknowledgments in
`StoppedFetches` and `Finished`. The scheduler replays pending stops on
restart. Reopen the journal after an unconfirmed write to recover the
authoritative state.

The integration tests accept a kubeconfig for a disposable cluster.

```sh
COUCH_TEST_KUBECONFIG=./test.kubeconfig go test -race -tags=integration ./internal/jobskube
```
