# couch

`github.com/go-faster/couch` distributes immutable blobs to many receivers over
UDP multicast. Payload bytes are opaque. Examples include Nix derivations and
build outputs, DEB packages, OS images, static files, and OCI layers.

## Commands

```console
go build ./...
make test                                           # unit and race tests
go test -race -tags=integration ./internal/multicast # real UDP on Linux loopback
make fuzz                                           # packet and manifest parsers
golangci-lint fmt ./...
golangci-lint run --build-tags integration ./...
```

Keep unit tests deterministic. Seed parser fuzzers with the table cases. Put
tests that require real multicast behind the `integration` build tag.

## Layout

- `cmd/couch` — blob commands and the image job daemon, client, and agent.
- `planner` — shared subscriptions, staging queue, acquisition leases, and multicast reservations.
- `internal/coordinator` — HTTP announcements, best-effort readiness, and results.
- `internal/jobs` — image job queue, HTTP API, and durable assignment contract.
- `internal/jobskube` — Kubernetes ConfigMap job journal.
- `internal/mtls` — certificate-bound operator and agent identities.
- `internal/imageplan` — one platform image as a sequence of blob sessions.
- `internal/protocol` — JSON manifest, binary datagrams, and FEC profile.
- `internal/multicast` — IPv4 UDP sockets and group membership.
- `internal/transfer` — send, staging, FEC, fallback interface, and publication.
- `internal/containerdstore` — blob storage and image registration via containerd.
- `internal/repairhttp` — digest-based HTTP byte-range client and server.

## Protocol invariants

- **One blob per v1 session.** The out-of-band manifest supplies the trusted
  SHA-256 digest and size, a 16-byte transfer ID, the multicast group, and an
  optional FEC profile.
- **Preserve wire compatibility.** Datagrams have a 21-byte header and stay
  within 1,200 bytes. Data uses marker 1 and a zero-based chunk sequence.
- **FEC is opt-in.** `rs32-4` sends four parity shards per 32 data chunks.
  Parity uses marker 2 and its own sequence space. The final block is zero-padded.
- **Probes use the cast socket.** Marker 3 carries the session challenge.
  Image jobs probe once and reuse the sender and receiver sockets.
- **Repair only what is missing.** Reconstruct with FEC first. `transfer.Fallback`
  fetches exact byte ranges by digest. HTTP uses `206` with a matching
  `Content-Range`. A digest mismatch after multicast can trigger a full fetch.
- **Publish only verified bytes.** Stage out-of-order chunks, ignore duplicates,
  and verify the whole blob before publishing. Preserve any existing output.
- **Lease containerd ingests.** Standalone blobs get a 24-hour lease. Image
  transfers lease content until registration links the manifest to its children.
- **Bound the readiness wait.** Cast when all pending targets confirm a probe.
  At the deadline, require at least one confirmation or use origin fallback.
  Image agents use the job decision for all blobs. Skip casts when verified
  cache inventory covers every target.

## Direction

Keep coordination and transfers format-independent. Artifact resolution,
storage backends, and installation belong in optional integrations.

See [README.md](README.md) for the current CLI, wire format, and roadmap.
Keep guides in `docs/` and runnable configurations in `examples/`.
Local planning notes may be available in `_ref/rnd.md` and `_ref/test.md`.
