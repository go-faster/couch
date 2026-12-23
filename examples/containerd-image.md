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
