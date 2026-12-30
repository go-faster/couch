# couch [![alpha][alpha-badge]][alpha] [![CI][ci-badge]][ci] [![fuzz][fuzz-badge]][fuzz] [![MIT][license-badge]](LICENSE)

Couch distributes immutable blobs to many receivers over UDP multicast. The
protocol carries opaque bytes, including OCI layers, Nix build outputs, DEB
packages, OS images, and static files. Receivers verify the SHA-256 digest
before publishing content.

![Idealized comparison of unicast, peer-to-peer, and Couch multicast as the receiver count grows](assets/couch-full.gif)

## Distribute a file

For Linux packages and OCI images, see the [release guide](docs/release.md).

Run the coordinator in one terminal on Linux.

```sh
go build -o /tmp/couch ./cmd/couch
printf 'hello from Couch\n' > blob.bin
/tmp/couch prepare -file blob.bin -fec > transfer.json
/tmp/couch coordinator -file blob.bin -manifest transfer.json \
  -agents alice,bob -interface lo
```

Run the agents in separate terminals. Each output path must be unused.

```sh
/tmp/couch agent -coordinator http://127.0.0.1:8080 -id alice \
  -output alice.bin -interface lo
/tmp/couch agent -coordinator http://127.0.0.1:8080 -id bob \
  -output bob.bin -interface lo
```

Verify the results with `cmp blob.bin alice.bin && cmp blob.bin bob.bin`.
For a LAN test, set `-listen` to an address the agents can reach and select
each host's multicast interface. Run the built-in HTTP endpoints on a
trusted network.

The coordinator probes from the multicast sender's socket. Casting starts
when all pending agents confirm a probe, or at the readiness deadline if at
least one pending agent confirmed. With zero confirmations, agents switch
directly to HTTP. Use `-ready-timeout 0s` for an HTTP-only run. Inspect
preparation, probe reception, and outcome at `GET /v1/status`.

## Distribute a container image

Start `couch daemon` with a source containerd namespace. To use an existing
image there, run `couch submit`. To fetch an image from an allowed OCI registry
first, configure `-registry-hosts` on the daemon and use `couch submit -registry`.
Pass the job URL to each `couch agent` and inspect results with `couch status`.
Agents reuse cached blobs and register verified content in local containerd.
Image jobs probe the multicast channel once. Receivers that confirm the
probe share subsequent blob casts. Other receivers use HTTP immediately.
Use `couch agent -follow` with mTLS to receive jobs continuously.
For [encrypted multicast](docs/multicast-security.md), set
`-encrypt-multicast` on the daemon and `-require-encryption` on agents.
Set `-coalesce-window 500ms` on the mTLS daemon to share layers across
overlapping jobs. See the [three-image lab](test/e2e/README.md).
See the [containerd walkthrough](docs/containerd-image.md).
For Kubernetes, [install the coordinator and agents](docs/kubernetes.md)
and see the [kubelet and CRI walkthrough](docs/kubelet.md).
The [operator](docs/operator.md) turns an ImagePrewarm request into one
coordinator job for the selected workers.
Use the [fleet policy](docs/fleet.md) to authorize node roles and inspect
directed multicast paths.
For metrics, traces, and structured logs, see [Couch telemetry](docs/telemetry.md).
The [Grafana dashboard](docs/telemetry.md#grafana-dashboard) is available
through the operator Helm chart.

## Protocol

A v1 manifest describes one blob with its SHA-256 digest, size, multicast
address and port, transfer ID, and optional FEC profile. Datagram payloads
fit in 1,200 bytes.

| UDP payload offset | Field |
| --- | --- |
| 0 | Marker 1 for data, 2 for parity, or 3 for a multicast probe |
| 1–16 | Transfer ID |
| 17–20 | Zero-based sequence per marker, unsigned 32-bit big endian |
| 21 onward | Up to 1,179 data bytes, a full parity shard, or a 16-byte challenge |

Data offsets are `sequence × 1179`. The `rs32-4` profile sends four
Reed–Solomon parity shards per 32 data chunks, with zero padding in the
final block. The agent reconstructs erasures before requesting missing byte
ranges via HTTP. A digest mismatch after multicast can trigger one full
HTTP fetch.

For a manually distributed manifest, use `couch distributor` to cast and
`couch serve` to serve the source. Set `-fallback-url` on the agent to
enable HTTP repair and `-multicast-idle` to adjust when it begins.

## Planner and development

The [shared subscription model](planner/subscriptions.go) groups authorized
jobs by scoped blob digest. It derives missing receivers from verified cache
inventory and tracks runtime registration for each job independently.
The [three-image test](planner/subscriptions_test.go) turns nine layer
references into five tasks and feeds them to the planner.

The [staging queue](planner/queue.go) shares one fetch per scoped blob.
Urgent jobs can skip coalescing. After a configurable wait, older blobs
take precedence in FIFO order. The caller drives `Schedule` with verified
inventory, applies releases before starting fetches, and reports verified
staging results through `Complete`. [Queue tests](planner/queue_test.go)
use a virtual clock to exercise retries, expiry, and staging pressure.

The [in-memory scheduler](planner/scheduler.go) owns acquisition leases for
one source locality. It reserves ingress and staging space for each fetch
and prepares casts only from verified copies. Each cast keeps its receiver
set through preparation and delivery. A late receiver can join a later wave
using the same staged bytes. [Scheduler tests](planner/scheduler_test.go)
cover concurrent submissions, stale generations, and retries.

The standalone [blob planner](planner/) computes deterministic assignments
from verified caches, observed paths, and bandwidth, slot, and channel
budgets. Its tests model overlapping coverage and distributor failure and
run planned delivery over real UDP and HTTP on Linux loopback.

```sh
go test -race ./...
go test -race -tags=integration ./...
make fuzz
```

For restart recovery, see the [Kubernetes journal](docs/kubernetes-journal.md)
or [etcd coordinator failover](docs/etcd.md) with one elected replica.
The opt-in [image delivery acceptance test](test/e2e/README.md) runs the full
stack on isolated Linux nodes.

[alpha-badge]: https://img.shields.io/badge/-alpha-orange
[alpha]: https://go-faster.org/docs/projects/status#alpha
[ci-badge]: https://github.com/go-faster/couch/actions/workflows/x.yml/badge.svg?branch=main
[ci]: https://github.com/go-faster/couch/actions/workflows/x.yml
[fuzz-badge]: https://github.com/go-faster/couch/actions/workflows/fuzz.yml/badge.svg?branch=main
[fuzz]: https://github.com/go-faster/couch/actions/workflows/fuzz.yml
[license-badge]: https://img.shields.io/badge/license-MIT-blue
