# Keep the job queue across coordinator restarts

Apply [the journal and RBAC example](kubernetes-journal.yaml) to a test cluster.
Point a single Couch daemon at the dedicated ConfigMap.

```sh
kubectl --kubeconfig ./test.kubeconfig apply -f examples/kubernetes-journal.yaml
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
An interrupted assignment continues
to reserve the distributor until its deadline. The daemon then retries once
with fresh transfer IDs after checking that the blob sequence is unchanged.
Registry jobs retry the pinned image reference. Agent offers include an
attempt ID. A request using an old offer gets HTTP 410. Agents can reuse content
already committed to containerd.

The journal retains job outcomes, resolved images, and compact attempt
accounting. The daemon saves the counters at assignment time, periodically
in the background, and at completion. An interrupted attempt shows its last checkpoint. The retry
has its own attempt ID and counters. Detailed receiver and transfer reports
stay in the running daemon. Configure credentials separately on the daemon
and agents.

The backend integration test accepts a kubeconfig for a disposable cluster.

```sh
COUCH_TEST_KUBECONFIG=./test.kubeconfig go test -race -tags=integration ./internal/jobskube
```
