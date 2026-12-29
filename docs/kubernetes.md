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
the transfer key over mTLS. Use a server certificate with a signing key
and keep the same certificate throughout an active job.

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

The base uses `ghcr.io/go-faster/couch:latest`. To install your own build,
use a Kustomize overlay with an image from the same revision as the
manifests. For example, save this as `deploy/local/kustomization.yaml`
and apply `kubectl apply -k deploy/local` in place of the base.

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - ../kubernetes
images:
  - name: ghcr.io/go-faster/couch
    newName: registry.example/couch
    newTag: my-build
```

After updating certificates or configuration, restart the affected workload
to reload its files and environment. Keep the `couch-jobs` ConfigMap across
coordinator restarts.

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
