# Coordinator failover with etcd

Run two or more Couch daemons against an independent three- or five-member
etcd cluster. Each prefix elects one active coordinator. Standbys campaign
without opening the control or repair listener. The daemon runs one image
job at a time.

## Run the replicas

Give each replica a containerd socket, registry access and an interface on
the receivers' multicast network. Use the same group, rate, credentials
policy and dedicated etcd prefix on every replica. Give the etcd identity
read, write and watch access under that prefix and permission to manage
leases. Use separate certificates for etcd and Couch. The daemon checks
the etcd TLS files once per second while connected. A valid replacement
reopens the gRPC connection with the new credentials.

```sh
couch daemon -listen 0.0.0.0:8443 -interface eth0 \
  -registry-hosts docker.io -rate 24 -limit-fallback \
  -fec -encrypt-multicast -job-timeout 2m \
  -tls-ca fleet-ca.pem -tls-cert daemon.pem -tls-key daemon-key.pem \
  -etcd-endpoints https://etcd1:2379,https://etcd2:2379,https://etcd3:2379 \
  -etcd-ca etcd-ca.pem -etcd-cert etcd-client.pem -etcd-key etcd-client-key.pem \
  -etcd-prefix /couch/lan-a -etcd-ttl 5
```

Route one stable HTTPS address to the listening replica using a TCP load
balancer with health checks and TLS passthrough. Each server certificate
must cover that address. Point [agents and operators](containerd-image.md)
there. The agent's `-follow` loop reconnects automatically. Reuse the
submission's idempotency key after a lost response.

The lease TTL defaults to five seconds and accepts 3–60 seconds. Local
tests can use HTTP on a literal loopback address. The daemon requires
Couch mTLS with etcd. Choose one journal backend and leave
`-coalesce-window` at zero.

## Recovery and bandwidth

The lease owns an election key. The durable checkpoint survives lease loss.
Each write compares both the elected key's revision and the checkpoint
revision. A commit ID resolves a lost transaction response. The coordinator
checks its authority on each HTTP request and before dispatch. Losing the
lease cancels the worker and closes its listener.

The replacement restores queued jobs, pinned registry digests and attempts.
It can retry interrupted preparation immediately. For an interrupted cast,
it waits until the previous assignment expires, then uses a new attempt and
transfer IDs. Agents reject expired offers and the coordinator rejects old
attempt URLs. The serial worker allows two runs per job. A cold replacement
needs access to the pinned image or the preloaded content.

An isolated sender can continue sending until its local job deadline.
Synchronize replica clocks and size `-job-timeout` for the longest expected
transfer. A shorter election TTL does not shorten that reservation.
Each prefix has its own rate limit. Use a single prefix for replicas sharing
the same link budget, or allocate separate budgets within the link capacity.

The checkpoint is one atomic JSON value capped at 1 MiB. Keep the queue
and target sets within that limit. A write exceeding the limit fails before
dispatch. Reserve separate prefixes for serial jobs and shared scheduling.

## Shared scheduler library

Use [jobsetcd.Run](../internal/jobsetcd/election.go) with an official etcd
client. The elected callback opens [jobscheduler.OpenScheduler](../internal/jobscheduler/scheduler.go)
with its journal and consistent queue, source and ingress settings.
Run the [driver](../internal/jobscheduler/reconcile.go) in the term context
and stop its workers before returning.

Carry the journal's `Epoch()` with each command. Check `CheckFetch` before
acquisition and `CheckCast` after a successful `Start` at the sender.
Use the full claim and enforce its expiry locally. Deduplicate commands by
fetch ID or delivery generation. On reconnect, report surviving claims and
verified inventory through `Observe`. The scheduler retains reservations
until completion, acknowledged stop or expiry. A stale report cannot
release a replacement generation.

## Test against an independent cluster

```sh
COUCH_TEST_ETCD_ENDPOINTS=http://127.0.0.1:2379,http://127.0.0.1:3379,http://127.0.0.1:4379 \
  go test -race -tags=integration -count=1 ./internal/jobsetcd
```

Use a disposable cluster. Tests create unique prefixes and remove them
afterward. They cover concurrent claims, a lost commit response, lease
revocation, election key deletion, surviving fetches and cast expiry.
`TestEtcdCrashDuringStart` kills a separate scheduler after etcd commits
the cast but before `Start` returns. The standby recovers the reservation
after lease expiry and refuses a duplicate start.
The [image delivery lab](../test/e2e/README.md#verify-etcd-failover)
also kills a live coordinator during acquisition and multicast.
