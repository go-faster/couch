# Prewarm Kubernetes nodes with Couch

The operator watches `ImagePrewarm` requests in one namespace and submits
one registry job per request. Install the [coordinator and agents](kubernetes.md)
first. Run the operator with a separate mTLS client certificate such as
`spiffe://couch/operator/prewarm`.

## Access

Use a trusted namespace. Anyone who can create requests there can prewarm
images from registries permitted by the coordinator. The operator needs
`get`, `list` and `watch` on `imageprewarms` and `update` on
`imageprewarms/status` in that namespace. It also needs cluster-wide
`list` on nodes. Mount the client certificate, key and CA as files.

Install the [CRD](../deploy/helm/couch-operator/crds/imageprewarm.yaml) and
start the operator with the service account's in-cluster credentials. For
a local process, pass the path to a restricted kubeconfig.

```sh
kubectl apply -f deploy/helm/couch-operator/crds/imageprewarm.yaml
couch-operator -namespace couch-system -coordinator "$COORDINATOR" \
  -tls-cert operator.pem -tls-key operator.key -tls-ca ca.pem
```

## Request an image

Edit [the example](../examples/image-prewarm.yaml) to use an allowed image
and the workers' platform, then submit it.

```sh
kubectl apply -f examples/image-prewarm.yaml
kubectl -n couch-system get imageprewarm example -o yaml
kubectl -n couch-system wait --for=condition=Ready imageprewarm/example --timeout=10m
```

The operator selects ready, schedulable Linux nodes with the matching
architecture and `couch.go-faster.org/agent=true`. The optional
`nodeSelector` narrows this set by exact label matches. A request without
matching workers stays pending. Once workers match, the operator records
their names in `status.nodes` before submitting.

The spec is immutable. A retry uses the same worker list and a key derived
from the resource UID and generation. Keep the same operator identity
across restarts and use the durable coordinator. Once the coordinator
accepts a request, `status.jobID` identifies the job. The operator polls
until delivery completes or fails. Deleting a request stops tracking it.
The coordinator can still finish an accepted job.

When `Ready` is true, use `status.resolvedImage` and `IfNotPresent` on
the selected nodes. See the [kubelet guide](kubelet.md) for pull policies.
Create a new request to prewarm a changed tag or newly added workers.
