# Couch

Couch is a general-purpose protocol for distributing immutable blobs over UDP multicast. A blob can be a Nix derivation or build output, a DEB package, an OS image, a static file, or an OCI layer. The current CLI transfers one file per session.

## Run a transfer

Build the CLI and create a manifest from the source file. Each call to `prepare` generates a fresh transfer ID.

```sh
go build -o /tmp/couch ./cmd/couch
/tmp/couch prepare -file blob.bin > transfer.json
```

Give each agent the manifest over a trusted channel. Start the agents and wait for each to print `ready`.

```sh
/tmp/couch agent -manifest transfer.json -output received.bin -interface lo
```

Start the distributor with the same manifest and source file.

```sh
/tmp/couch distributor -manifest transfer.json -file blob.bin -interface lo
```

Use `lo` for a Linux single-host test. For a LAN transfer, select the interface connected to the same multicast-capable network on each machine. Use `prepare -group` to choose another IPv4 multicast address and UDP port. The distributor uses TTL 1 and defaults to 10 MiB/s of UDP payload. Set `-rate` on the distributor and `-timeout` on the agent to suit the link and blob size.

The agent creates the output only after verifying the complete SHA-256 digest. The destination directory must support hard links, and the output path must be unused.

## Coordinated transfer

Build the CLI as above. Create a sample file and start a coordinator for both agents.

```sh
printf 'hello from Couch\n' > blob.bin
/tmp/couch prepare -file blob.bin > transfer.json
/tmp/couch coordinator -file blob.bin -manifest transfer.json \
  -agents alice,bob -interface lo -ready-timeout 10s
```

Run the agents in separate terminals, using a distinct output path on the same host.

```sh
/tmp/couch agent -coordinator http://127.0.0.1:8080 -id alice \
  -output alice.bin -interface lo
/tmp/couch agent -coordinator http://127.0.0.1:8080 -id bob \
  -output bob.bin -interface lo
```

After both agents finish, run `cmp blob.bin alice.bin && cmp blob.bin bob.bin`.

Agents fetch the manifest and report preparation after joining the group. The
coordinator sends a brief numbered probe burst from the same socket it uses
for data. Agents echo a received probe's challenge over HTTP, confirming that
the multicast path worked for this transfer.

The coordinator starts casting when all pending targets confirm a probe or the
readiness timeout expires, even with zero confirmations. Already completed
targets count toward readiness. Use `-ready-timeout 0s` to start immediately.

The coordinator serves HTTP repair for missing data, including for late agents. After casting, it waits up to `-completion-timeout` for results and prints each target's outcome. It exits with an error if sending fails or any target fails or stays pending.

The coordinator defaults to `127.0.0.1:8080`. Use `-listen` to bind a reachable address for a LAN transfer and run this single-transfer service on a trusted network.

While the coordinator is running, `GET /v1/status` returns the transfer phase,
probe send count, and each target's preparation, probe reception, and result.
The image coordinator returns one status report per blob at the same endpoint.

## Containerd

To commit a received blob to the local containerd content store, use
`-containerd-socket` in place of `-output`. The agent checks the selected
namespace for the digest before joining multicast. A cache hit completes
locally. Newly committed blobs are held by a 24-hour containerd lease.

```sh
/tmp/couch agent -coordinator http://127.0.0.1:8080 -id alice \
  -interface lo -containerd-socket /run/containerd/containerd.sock \
  -containerd-namespace default
```

Use `-staging-dir` to put temporary transfer data on a filesystem with enough
space for the blob. For a full image, see [the OCI image walkthrough](examples/containerd-image.md).

## Reed–Solomon loss recovery

Use `couch prepare -fec -file blob.bin > transfer.json` to enable forward error correction for a transfer. The distributor sends four parity packets per 32 data chunks, adding 12.5% more packets for full blocks. The agent can recover missing data when a block loses up to four packets across data and parity. It uses its configured HTTP fallback for chunks that remain missing. SHA-256 verification still covers the whole blob.

## HTTP fallback

Start a fallback server with the source file and its manifest. Keep the source unchanged while it is being served.

```sh
/tmp/couch serve -file blob.bin -manifest transfer.json -listen 127.0.0.1:8080
```

Give agents the server's base URL. Start the distributor as above.

```sh
/tmp/couch agent -manifest transfer.json -output received.bin -interface lo \
  -fallback-url http://127.0.0.1:8080
```

With fallback enabled, the agent switches to HTTP after five seconds without a new multicast chunk, or immediately if joining the group fails. It requests adjacent missing chunks as byte ranges from `/blobs/sha256:<digest>`. If no chunks arrive, it requests the full blob. If the assembled digest fails verification after receiving multicast data, the agent retries once with a full HTTP read.

Use `-multicast-idle` to change when fallback starts, or `-no-multicast` to use HTTP immediately. The agent's `-timeout` covers the entire transfer, including fallback and verification. Without a fallback URL, the agent reports missing chunks when the transfer times out.

For agents on other hosts, listen on a reachable address and use that address in the fallback URL. The built-in server serves plain HTTP. Agents also accept HTTPS URLs.

## Wire format

The JSON manifest gives the version, a hex-encoded 16-byte transfer ID, the multicast address and port, the blob size in bytes, and the hex-encoded SHA-256 digest.

| UDP payload offset | Field |
| --- | --- |
| 0 | Packet marker, 1 for data, 2 for parity, or 3 for a multicast probe |
| 1–16 | Transfer ID |
| 17–20 | Zero-based sequence number within the packet type, unsigned 32-bit big endian |
| 21 onward | Blob fragment up to 1,179 bytes, full 1,179-byte parity shard, or 16-byte probe challenge |

Each fragment starts at `sequence × 1179` in the blob. The size in the manifest determines the expected fragment count and final fragment length. An empty blob needs zero datagrams. The agent ignores malformed datagrams, other transfers, and duplicate sequences.

The optional manifest field `"fec":"rs32-4"` selects systematic Reed–Solomon encoding over GF(256) using the [klauspost/reedsolomon default matrix](https://pkg.go.dev/github.com/klauspost/reedsolomon@v1.14.2). A block contains 32 consecutive data chunks. Its four parity packets use sequences `block × 4 + parity index` and follow the block's data packets. Encoding zero-pads a short final fragment and any unused positions in the final block. The agent keeps parity for a bounded number of blocks and reads received data from the staging file when reconstructing. Older receivers can read the original data packets from these transfers.

This version uses an out-of-band manifest, a single multicast pass, optional FEC, and HTTP fallback.

## Roadmap

The [one-shot image walkthrough](examples/containerd-image.md) exercises the
verified transfer and registration path. The deployment MVP adds three pieces.

1. A long-running distributor and coordinator that accepts image jobs, fetches
   the selected platform from an OCI registry, and tracks results by node.
2. A long-running agent on each node that accepts jobs and registers verified
   images through the local containerd socket and configured namespace.
3. A CLI command that submits a registry reference, platform, and target nodes,
   then shows progress and the final result for each node.

The acceptance test starts the services once and submits an image from a
test registry. One cold receiver gets a complete image and one warm receiver
reuses its cached content. A repeat job reuses the completed content on both
nodes. Registry access is required on the distributor. HTTP provides origin
fallback. Also test a receiver with multicast blocked and control and origin
HTTP reachable. Peer repair is follow-up work.

## Tests

```sh
go test -race ./...
go test -tags=integration -race ./internal/multicast
make fuzz
```

The integration test delivers the same blob to two Linux loopback sockets. Deterministic fixtures exercise packet loss, reordering, duplication, corruption, FEC reconstruction, and HTTP range handling.
