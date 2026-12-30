# Couch image delivery acceptance test

Run on a disposable Linux Docker host with Go, kind, and kubectl.

## Install Couch on a fresh cluster

```sh
COUCH_E2E=1 go test -tags=integration -run '^TestKindInstall$' -v -count=1 -timeout=10m ./test/e2e
```

The test builds the release container locally, loads it into kind and applies
the [Kustomize base](../../deploy/kubernetes/) with the local image tag. It
provisions a coordinator certificate, separate node identities and a test
registry. The lab uses the kind control-plane API address directly for the
journal. See the [installation guide](../../docs/kubernetes.md).

The coordinator and both agents use the nodes' containerd sockets. The test
submits an image and checks that both workers confirm the multicast probe
and that all transfers use encrypted multicast.
Pods on each worker start from the resolved manifest without registry
requests. A coordinator rollout preserves the completed job in the journal.
The warm repeat uses no registry, multicast or fallback bytes. A second
image exercises the mixed path with UDP blocked on one worker.

## Verify the operator

```sh
COUCH_E2E=1 go test -tags=integration -run '^TestOperator$' -v -count=1 -timeout=10m ./test/e2e
```

The test installs Couch and the ImagePrewarm CRD, then runs the operator
with its own mTLS credentials and restricted service account. It checks
that a pending request selects two workers once they match the selector,
creates one job and starts both pods without registry traffic. An image
from an unlisted registry must fail. The test also checks that the operator
cannot modify nodes or requests, read Secrets or list requests elsewhere.

## Install and upgrade with Helm

```sh
COUCH_E2E=1 go test -tags=integration -run '^TestHelmOperator$' -v -count=1 -timeout=10m ./test/e2e
```

This test also requires Helm. It installs the [operator chart](../../deploy/helm/couch-operator/)
with a locally built image, runs the same prewarm checks, upgrades to a second
image tag and submits another request. It verifies that uninstall removes
the operator and its RBAC while retaining requests, the CRD, the TLS Secret
and the coordinator journal.

## Verify cert-manager issuance and renewal

Download the cert-manager v1.22.0 release manifest and preload the matching
controller, webhook and cainjector images on the Docker host. The test
installs them into an isolated kind cluster, creates a disposable issuer
and checks image prewarming before and after certificate renewal.

```sh
COUCH_E2E=1 COUCH_TEST_CERT_MANAGER=/path/to/cert-manager.yaml \
  go test -tags=integration -run '^TestCertManager$' -v -count=1 -timeout=15m ./test/e2e
```

## Verify etcd failover

Provide the Linux `etcd` and `etcdctl` binaries in the same directory.
The lab runs a separate etcd process on the sender's loopback interface.

```sh
COUCH_E2E=1 COUCH_TEST_ETCD_BIN=/opt/etcd/etcd \
  go test -tags=integration -run '^TestEtcdImageDelivery$' -v -count=1 -timeout=10m ./test/e2e
```

Two daemons share a control address and a source cache. The test waits for
the standby to campaign, kills the active daemon, then checks recovery on
both receivers. It interrupts an encrypted multicast cast and a registry
layer fetch in separate runs. See [etcd coordination](../../docs/etcd.md)
for the independent cluster tests.

## Compare delivery paths

```sh
COUCH_E2E=1 go test -tags=integration -run '^TestImageDeliveryLab$' -v -count=1 -timeout=10m ./test/e2e
```

The runner creates a private Docker bridge, a local OCI registry, and a
three-node kind cluster. It builds Couch, publishes a runnable image, and
starts a distributor and two persistent mTLS agents. Each cold scenario
gets independent containerd stores. Cleanup removes the cluster, bridge,
registry, and temporary image tag.

The test starts the same image digest on both receivers in each scenario.

| Scenario | What it verifies |
| --- | --- |
| Direct registry | Concurrent pulls into two cold receivers |
| HTTP-only | Registry ingestion and delivery through authenticated HTTP |
| Multicast | Both receivers confirm the probe and receive the image |
| Warm repeat | Both receivers complete from cache without probes or registry downloads |
| Mixed | One job probe confirms the multicast receiver and the blocked receiver uses HTTP for every missing blob |
| Restart | A killed daemon rejects the stale offer and recovers the pinned job through Kubernetes with one new attempt and fresh transfer IDs |
| Restart during preparation | The first layer request stalls, the daemon dies and the registry tag moves. The retry starts the original image on both receivers. |

Each scenario prints elapsed seconds, successful registry GET response bytes,
bulk UDP payload bytes, and HTTP fallback body bytes. For Couch jobs the
output also includes attempt IDs, origin bytes, data and parity bytes, and
phase timings. The lab checks origin accounting against registry access logs
and HTTP bytes against the reports for individual receivers. Elapsed time
includes container startup. After a restart, the attempt reports distinguish
checkpointed bytes from bytes on the recovered attempt.

These measurements characterize a software bridge on one host. The
[physical multicast benchmark](https://github.com/go-faster/couch/issues/9)
tracks cross-host measurements.

## Shared layers across three images

This suite requires encrypted multicast on the daemon and agents.

```sh
COUCH_E2E=1 go test -tags=integration -run '^TestSharedImageDelivery$' -v -count=1 -timeout=10m ./test/e2e
```

The four-node lab builds three runnable images from a common two-layer
parent. A targets receivers 1 and 2, B targets receiver 2, and C targets
receiver 3. The cold run checks nine layer references, five layer GETs and
five casts. Configs and manifests are counted separately. The test starts
every requested image and checks that unrelated images are absent.

The independent baseline pulls one image per cold store. The shared run
compares its registry bytes with that baseline and counts shared layers
once per wave. A warm repeat checks that both registry and multicast
payloads are zero. A separate pair of unrelated images has zero coalesced
bytes.

The other runs cover a prewarmed receiver, cancellation before dispatch,
a late subscriber, a truncated registry response and a blocked multicast
path. Each run reports GETs, bytes, casts and repair by digest, along with
elapsed time from submission through the runtime check.

## Verify SDK telemetry

Set `COUCH_E2E_COLLECTOR_IMAGE` to a local OpenTelemetry Collector image.
The test starts the [example collector](../../examples/otel-collector.yaml)
on the private bridge and checks a mixed multicast and HTTP job for metrics,
correlated traces and logs, and omission of image and agent identifiers.

```sh
COUCH_E2E=1 COUCH_E2E_COLLECTOR_IMAGE=otel/opentelemetry-collector:latest \
  go test -tags=integration -run '^TestTelemetry$' -v -count=1 -timeout=10m ./test/e2e
```

## Compare prefetched HTTP and multicast

```sh
COUCH_E2E=1 go test -tags=integration -run '^TestPrefetchedDelivery$' -v -count=1 -timeout=15m ./test/e2e
```

The comparison uses ten receivers with fresh containerd stores. It fetches
the same image digest into each sender before timing starts. Each job uses
one aggregate 24 MiB/s sender cap across bulk UDP payloads and HTTP fallback
bodies through `couch daemon -rate 24 -limit-fallback`. The test requires
zero registry bytes during the timed window. Both modes use
mTLS and the same job journal. The test runs three pairs and changes their
order. It measures submission through container startup.

`COUCH_E2E_NODE_IMAGE` changes the kind node image and
`COUCH_E2E_FIXTURE_IMAGE` supplies an Alpine-compatible base image.
`COUCH_E2E_TMPDIR` puts Go build files and temporary lab data on a selected
filesystem.
