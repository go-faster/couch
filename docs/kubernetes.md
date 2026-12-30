# Install Couch on Kubernetes

The [Kustomize base](../deploy/kubernetes/) runs one coordinator and one
agent per selected Linux worker. Start with a disposable kind cluster using
the [installation test](../test/e2e/README.md). For an existing cluster,
choose one coordinator node and the workers you want to prewarm.

The coordinator uses a [Kubernetes journal](kubernetes-journal.md) and
processes one job at a time. Its Deployment uses `Recreate` so a rollout
replaces the single writer. The agent DaemonSet uses the node name as its
identity and registers verified images in containerd's `k8s.io` namespace.

## Prepare the nodes

Use nodes with containerd at `/run/containerd/containerd.sock`. The pods
run as UID 65532 with supplemental group 0 for the socket. Check the socket
permissions on each node. Socket access grants control of the host runtime,
so restrict who can change these workloads or their configuration.

The pods use host networking. Choose an IPv4 interface shared by the nodes
and a stable coordinator address reachable from the workers and operator.
Allow TCP 8443 for authenticated control and repair. For multicast, allow
UDP to `239.255.42.99:5000` on that network. Couch probes before casting and
uses HTTPS for receivers that miss the probe.

The coordinator encrypts multicast and signs each transfer announcement.
The agents require protected image jobs. Only the assigned agents receive
the transfer key over mTLS. Use a server certificate with a signing key.

Issue a server certificate with a DNS or IP SAN matching the coordinator
address. Issue separate client certificates from the same Couch CA.

| Holder | URI SAN |
| --- | --- |
| Operator | `spiffe://couch/operator/deployer` |
| Each worker | `spiffe://couch/agent/<node-name>` |

Use the exact Kubernetes node name, up to 63 characters. On each worker,
install its certificate, key and CA as `tls.crt`, `tls.key` and `ca.crt` in
`/etc/couch/agent`. Keep each private key on its own node. For example, run
these commands as root on the worker with its own files.

```sh
install -d -o 65532 -g 65532 -m 0700 /etc/couch/agent
install -o 65532 -g 65532 -m 0400 agent.key /etc/couch/agent/tls.key
install -o 65532 -g 65532 -m 0444 agent.pem /etc/couch/agent/tls.crt
install -o 65532 -g 65532 -m 0444 ca.pem /etc/couch/agent/ca.crt
```

## Choose the Couch image

The [Kustomization](../deploy/kubernetes/kustomization.yaml) sets the image
for both workloads. The base uses the `local` tag for a build you load onto
the nodes yourself. For a disposable kind cluster, build and load the image
from the repository root.

```sh
platform="linux/$(go env GOARCH)"
build=$(mktemp -d)
mkdir -p "$build/$platform"
CGO_ENABLED=0 go build -trimpath -o "$build/$platform/" ./cmd/couch ./cmd/couch-operator
docker build -f release.Dockerfile --build-arg TARGETPLATFORM="$platform" \
  -t ghcr.io/go-faster/couch:local "$build"
kind load docker-image ghcr.io/go-faster/couch:local --name "$CLUSTER"
```

For a registry deployment, set `images[0].newTag` to an available version or
replace `newTag` with `digest: sha256:…` to pin the exact image. Both workloads
use `IfNotPresent`, so use a new tag for each build. Check the rendered images
before applying the manifests.

```sh
kubectl kustomize deploy/kubernetes | grep 'image:'
```

To keep a cluster-specific version outside the base, save an overlay as
`deploy/local/kustomization.yaml` and use `kubectl apply -k deploy/local`
in place of `kubectl apply -k deploy/kubernetes`. This example uses a
private registry and a commit-specific tag.

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - ../kubernetes
images:
  - name: ghcr.io/go-faster/couch
    newName: registry.example/couch
    newTag: git-9b0d36f
```

## Deploy

Set `COORDINATOR` to the HTTPS URL including port 8443, `INTERFACE` to the
node interface, and `REGISTRY_HOSTS` to a comma-separated list of allowed
HTTPS registries. The example uses an anonymous registry. For a private
registry, see [registry credentials](containerd-image.md#fetch-from-an-oci-registry).

```sh
kubectl apply -f deploy/kubernetes/journal.yaml
kubectl -n couch-system create secret generic couch-coordinator-tls \
  --from-file=tls.crt=daemon.pem --from-file=tls.key=daemon.key --from-file=ca.crt=ca.pem
kubectl -n couch-system create configmap couch-config \
  --from-literal=COORDINATOR="$COORDINATOR" \
  --from-literal=INTERFACE="$INTERFACE" \
  --from-literal=REGISTRY_HOSTS="$REGISTRY_HOSTS" \
  --from-literal=REGISTRY_HTTP_HOST=
kubectl label node "$SENDER" couch.go-faster.org/coordinator=true
kubectl label node "$WORKER_A" "$WORKER_B" couch.go-faster.org/agent=true
kubectl apply -k deploy/kubernetes
kubectl -n couch-system rollout status deployment/couch-coordinator
kubectl -n couch-system rollout status daemonset/couch-agent
```

Mount the TLS directory as a whole so projected Secret updates reach the
pods. The coordinator reloads certificates and trust roots on new TLS
connections. Agents and operators check the files before each request and
open a fresh connection after a change. A partially written key pair leaves
the previous credentials in use until the replacement is readable.

Restart workloads to change environment variables. Keep the `couch-jobs`
ConfigMap across coordinator restarts.

## Issue the coordinator certificate with cert-manager

The [cert-manager overlay](../deploy/kubernetes-cert-manager/) adds a
Service and a server Certificate. Use a private `Issuer` named
`couch-issuer` in `couch-system`. Give the coordinator, operator and agents
the same trust bundle. The issuer must support client and server
certificates and the Couch URI identities.

```sh
kubectl apply -f deploy/kubernetes/journal.yaml
kubectl -n couch-system create configmap couch-ca --from-file=ca.crt=ca.pem
kubectl -n couch-system wait --for=condition=Ready issuer/couch-issuer --timeout=60s
export COORDINATOR=https://couch-coordinator.couch-system.svc:8443
```

Use this address when creating `couch-config`. Provision the worker
identities and node labels as above. Apply the overlay in place of the
base and use the same image tag override.

```sh
kubectl apply -k deploy/kubernetes-cert-manager
kubectl -n couch-system wait --for=condition=Ready certificate/couch-coordinator --timeout=90s
kubectl -n couch-system rollout status deployment/couch-coordinator
```

The Service DNS name works inside the cluster. For an external address,
include its DNS name or IP in the [Certificate](../deploy/kubernetes-cert-manager/certificate.yaml).
The Secret supplies the leaf and private key. The `couch-ca` ConfigMap
supplies trust independently, so it can contain both roots during a CA
rotation. The [operator chart](operator.md#use-cert-manager) can use the
same issuer and trust bundle.

## Prewarm a workload

From the operator machine, submit an image for the selected workers.

```sh
job=$(couch submit -coordinator "$COORDINATOR" \
  -tls-cert operator.pem -tls-key operator.key -tls-ca ca.pem \
  -registry -image "$IMAGE" -platform linux/amd64 -agents "$WORKER_A,$WORKER_B")
couch status -job "$job" -tls-cert operator.pem -tls-key operator.key -tls-ca ca.pem
```

Wait for `phase` to become `complete`. Use the reported `resolved_image` and
`imagePullPolicy: IfNotPresent` on the targeted nodes. See the [kubelet
guide](kubelet.md) for pull policies and multi-platform images.
