# Prewarm a Kubernetes workload

Run the [ordinary mTLS daemon and agent](containerd-image.md#run-a-persistent-agent-with-mtls).
Point the agent at the worker's containerd socket and use the namespace
managed by its CRI plugin.

```sh
couch agent -follow -id worker-a -coordinator https://192.0.2.10:8443 \
  -tls-cert worker.pem -tls-key worker-key.pem -tls-ca fleet-ca.pem \
  -interface eth0 -containerd-socket /run/containerd/containerd.sock \
  -containerd-namespace k8s.io
```

Submit an image from an allowed registry for the worker's platform. Wait
for `phase` to become `complete` and copy `resolved_image` from the status.

```sh
job=$(couch submit -coordinator https://192.0.2.10:8443 \
  -tls-cert operator.pem -tls-key operator-key.pem -tls-ca fleet-ca.pem \
  -registry -image registry.example/app:release -platform linux/amd64 -agents worker-a)
couch status -job "$job" \
  -tls-cert operator.pem -tls-key operator-key.pem -tls-ca fleet-ca.pem
```

Use the returned platform manifest reference in the pod. For example, set
`image` to the exact `registry.example/app@sha256:…` value from the job.

```yaml
image: registry.example/app@sha256:REPLACE_WITH_RESOLVED_DIGEST
imagePullPolicy: IfNotPresent
```

The agent registers a selected platform manifest and links its config and
layers before releasing the ingest lease. Use `crictl inspecti` on the worker
with the resolved reference to check CRI visibility. CRI uses the config
digest as its image ID. For an index request, the pod's
`status.containerStatuses[].imageID` can show the index or the selected
manifest. Check the CRI config digest to identify the running platform.

| Workload reference | Behavior in the kind lab |
| --- | --- |
| Selected manifest with `IfNotPresent` | Starts locally after prewarming. A miss triggers a normal registry pull. |
| Selected manifest with `Never` | Uses local content and requires a cache hit. |
| Tag with `IfNotPresent` | Uses the existing local tag, even when it points to an older image. A missing tag triggers a registry lookup. |
| Tag or digest with `Always` | Resolves the reference at the registry and reuses committed layers. |
| Multi-platform index digest | Couch resolves the selected platform manifest. A pod requesting the index itself can still contact the registry to resolve it. |

For mixed architectures, prewarm each platform separately and schedule
the corresponding manifest on matching workers.

## Run the acceptance test

The disposable lab starts actual pods on kind workers. It checks the
runtime output and digests, forces synchronous containerd garbage
collection, and records registry requests and response bytes per step.

```sh
COUCH_E2E=1 go test -tags=integration -run '^TestKubeletImageDelivery$' -v -count=1 -timeout=10m ./test/e2e
```
