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

## Install with Helm

The [chart](../deploy/helm/couch-operator/) installs the operator in its
release namespace. It uses the existing coordinator and a Secret containing
the operator's certificate, key and CA. Use the same namespace for requests.

```sh
kubectl -n couch-system create secret generic couch-operator-tls \
  --from-file=tls.crt=operator.pem --from-file=tls.key=operator.key --from-file=ca.crt=ca.pem
helm upgrade --install couch-operator oci://ghcr.io/go-faster/charts/couch-operator \
  --version 0.1.0 \
  --namespace couch-system --wait --timeout 2m \
  --set-string coordinator.url="$COORDINATOR" \
  --set-string tls.secretName=couch-operator-tls
```

The packaged chart defaults to the matching Couch image tag. To install
from the [GitHub release archive](https://github.com/go-faster/couch/releases/download/v0.1.0/couch-operator-0.1.0.tgz),
use its URL in place of the OCI reference and omit `--version`. For a source
checkout, use `deploy/helm/couch-operator` and set `image.tag` to a version
containing `/usr/local/bin/couch-operator`. To pin the image by digest, set
`image.digest=sha256:…`. For a private registry, set `image.repository` and
`imagePullSecrets` in a values file. The chart creates its own service account
and RBAC by default. To use an existing account, set
`serviceAccount.create=false` and `serviceAccount.name`. Set
`rbac.create=false` if you manage its permissions separately.

For the [Grafana dashboard](telemetry.md#grafana-dashboard), add
`--set grafanaDashboard.enabled=true` to the Helm command.

Upgrade with the same command and a new chart version. Helm installs the
CRD on first install. Apply any later CRD changes separately before upgrading.
The operator picks up renewed credentials on its next request after the
Secret volume updates.

```sh
helm uninstall couch-operator --namespace couch-system --wait
```

Uninstall removes the operator and its chart-managed RBAC and service
account. The CRD, requests, external Secret, coordinator journal and
prewarmed images remain. Reinstalling the operator resumes existing requests.
Deleting the CRD removes all ImagePrewarm objects in every namespace.

## Use cert-manager

With the [coordinator overlay](kubernetes.md#issue-the-coordinator-certificate-with-cert-manager),
install the chart from this checkout and set the issuer and trust bundle.
The chart requests a client certificate for `spiffe://couch/operator/prewarm`
and mounts it from the resulting Secret. Set `tls.operatorID` to preserve an
existing identity when changing the Helm release name.

```sh
helm upgrade --install prewarm deploy/helm/couch-operator \
  --namespace couch-system --wait --timeout 2m \
  --set-string image.tag="$COUCH_TAG" \
  --set-string coordinator.url="$COORDINATOR" \
  --set-string tls.issuerRef.name=couch-issuer \
  --set-string tls.caConfigMap=couch-ca
```

For a cluster-wide issuer set `tls.issuerRef.kind=ClusterIssuer`. Use a
dedicated issuer and limit who can request Couch identities. For external
credentials, leave `tls.issuerRef.name` empty and supply `tls.secretName`.
The optional `tls.caConfigMap` also works with an existing Secret.

## Run the operator directly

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
