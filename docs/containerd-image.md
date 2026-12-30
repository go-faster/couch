# Distribute a container image

Build Couch with `go build -o /tmp/couch ./cmd/couch`. This example uses one
machine and two containerd namespaces. Choose an image already present in the
source namespace and a platform it contains.

Start the coordinator daemon in one terminal.

```sh
/tmp/couch daemon -containerd-namespace default \
  -interface lo -fec -ready-timeout 10s
```

In another terminal, submit a job, then receive and register the image.

```sh
job=$(/tmp/couch submit -image docker.io/library/alpine:latest \
  -platform linux/amd64 -agents receiver)
/tmp/couch agent -job "$job" -id receiver \
  -interface lo -containerd-namespace couch-demo
/tmp/couch status -job "$job"
ctr --namespace couch-demo images check
```

Couch registers the selected platform manifest under the source image name
after verifying its config and layers. `ctr images check` should report
`complete`. Containerd can unpack the image when needed.

Submit another job to the same daemon to see cache reuse. When all targets
already have a verified blob, the coordinator skips its multicast pass.

The daemon queues jobs in memory, runs one at a time, and retains the most
recent terminal results. `couch status` includes the per-blob reports.

For a LAN transfer, set `-listen` to a reachable address and use each host's
multicast interface. Use `-containerd-socket` when the socket differs from
`/run/containerd/containerd.sock`. The receiver's `-staging-dir` selects a
filesystem for temporary blob data.

## Fetch from an OCI registry

Start the daemon with `-registry-hosts docker.io`. The source namespace can
start empty. Add `-registry` when submitting the job.

```sh
/tmp/couch submit -registry -image docker.io/library/alpine:latest \
  -platform linux/amd64 -agents receiver
```

The daemon resolves the tag and fetches the selected manifest, config, and
compressed layers under a lease. Existing verified blobs are reused. The
receiver registers the canonical platform manifest reference reported by
`couch status` in `resolved_image`.

The [source adapter](../internal/containerdstore/registry.go) exposes the
pinned platform graph through `ResolveRegistryImage` before downloading
layers. `FetchBlob` stages one selected descriptor. Within a store, requests
with the same scope, repository, credentials and descriptor share one active
download. Each caller holds its own containerd lease.

For an authenticated registry, configure a single HTTPS registry host and
pass `-registry-user` and `-registry-password-file` to the daemon.
`-registry-http-host` enables plaintext for one explicitly allowed test
registry.

## Run a persistent agent with mTLS

See [certificate generation](certificates.md) for a standalone CA or
per-node cert-manager requests.

Use a fleet CA to issue the daemon a server certificate for its HTTPS host.
Issue client certificates with a Couch URI SAN for each role. A receiver
named `receiver` uses `spiffe://couch/agent/receiver`. An operator uses a
URI such as `spiffe://couch/operator/deployer`.

```sh
/tmp/couch daemon -listen 192.0.2.10:8443 -interface eth0 \
  -tls-cert daemon.pem -tls-key daemon-key.pem -tls-ca fleet-ca.pem
```

```sh
/tmp/couch agent -follow -id receiver -coordinator https://192.0.2.10:8443 \
  -tls-cert receiver.pem -tls-key receiver-key.pem -tls-ca fleet-ca.pem \
  -interface eth0 -containerd-namespace k8s.io
```

Use the operator certificate with `couch submit` and `couch status` and pass
the same three TLS flags. The agent polls for its active assignment and uses
the same client identity for control and HTTP fallback. To protect bulk UDP,
enable [encrypted multicast](multicast-security.md) on the daemon and
require it on each agent.

## Share layers across image jobs

Add `-coalesce-window 500ms` to the mTLS daemon command. This selects the
in-memory scheduler for one distributor. Submit each image normally with
`couch submit -registry` and keep its job URL. The daemon groups up to 16 jobs
per window. A later submission joins the next wave and can reuse the sender's
verified content.

Each agent receives only the descriptors for its requested images. The daemon
probes the channel once per wave and stages up to two blobs concurrently.
Agents register each image after receiving its manifest and dependencies.
Use `couch cancel -job <url>` with the operator TLS flags to cancel one
subscription. A cast already underway may finish for other subscribers.

In shared mode, `couch status` includes the digest, transfer ID and per-agent
cache hits. Count each transfer ID once across jobs to measure physical casts.
The [lab](../test/e2e/README.md) checks those counts against registry reads.

## Read delivery accounting

`couch status -job <url>` includes the `channel_probe`, per-blob `transfers`,
and per-attempt `attempts`. A registry-backed attempt counts bytes read from
successful registry GET bodies, including OCI metadata and layers. Registry
authentication responses and HEAD requests are outside that count.

Multicast data and parity counters include Couch headers and add up to
`multicast_bytes`. HTTP fallback counters measure successful full and range
response bodies. With mTLS, each receiver report also shows its share of
fallback bytes.

Durations use nanoseconds. Source preparation includes fetching or resolving
the image and preparing its blob sessions. Readiness covers the single
job-level probe window. Multicast covers the send phase, and completion
covers the interval from dispatch or the end of casting to receiver results. Fallback time
measures intervals when successful HTTP fallback requests are active.
Concurrent HTTP requests count once per blob, and fallback can overlap the
other phases.
