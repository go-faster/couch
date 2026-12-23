# Distribute a container image

Build Couch with `go build -o /tmp/couch ./cmd/couch`. This example uses one
machine and two containerd namespaces. Choose an image already present in the
source namespace and a platform it contains.

Start the sender in one terminal. It serves the image plan and coordinates
one multicast transfer per missing blob.

```sh
/tmp/couch image-send -image docker.io/library/alpine:latest \
  -platform linux/amd64 -containerd-namespace default \
  -agents receiver -interface lo -fec -ready-timeout 10s
```

In another terminal, receive and register the image.

```sh
/tmp/couch image-receive -coordinator http://127.0.0.1:8080 \
  -id receiver -interface lo -containerd-namespace couch-demo
ctr --namespace couch-demo images check
```

Couch registers the selected platform manifest under the source image name
after verifying its config and layers. `ctr images check` should report
`complete`. Containerd can unpack the image when needed.

Repeat both commands to see cache reuse. When all targets already have a
verified blob, the coordinator skips its multicast pass.

For a LAN transfer, set `-listen` to a reachable address and use each host's
multicast interface. Use `-containerd-socket` when the socket differs from
`/run/containerd/containerd.sock`. The receiver's `-staging-dir` selects a
filesystem for temporary blob data.
