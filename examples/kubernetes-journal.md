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
each update. If an assignment update fails, the daemon stops dispatching work.

On restart, queued jobs resume in order. An interrupted assignment continues
to reserve the distributor until its deadline. The daemon then retries once
with fresh transfer IDs after checking that the blob sequence is unchanged.
Registry jobs retry the pinned image reference. Agents can reuse content
already committed to containerd.

The journal retains coarse job status, including outcomes and resolved
images. Detailed probe and transfer reports are kept in the running daemon.
The ConfigMap stores job and assignment metadata. Configure credentials
separately on the daemon and agents.

The backend integration test accepts a kubeconfig for a disposable cluster.

```sh
COUCH_TEST_KUBECONFIG=./test.kubeconfig go test -race -tags=integration ./internal/jobskube
```
