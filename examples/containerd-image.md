# Distribute a container image

This example uses one machine and two containerd namespaces. Couch transfers
the image's manifest, config, and layers as individual blobs. Then `ctr`
registers the image using the OCI layout metadata and the blobs already in
the receiving namespace.

Build Couch with `go build -o /tmp/couch ./cmd/couch`. Run the following in
Bash with access to containerd, `ctr`, `tar`, and `curl`. Choose an image
already present in the source namespace and a platform it contains.

```bash
set -euo pipefail

couch=/tmp/couch
socket=/run/containerd/containerd.sock
source_ns=default
target_ns=couch-demo
image=docker.io/library/alpine:latest
platform=linux/amd64
coordinator=http://127.0.0.1:8080

work=$(mktemp -d)
pid=
trap 'if [ -n "$pid" ]; then kill "$pid" 2>/dev/null || true; fi; rm -rf -- "$work"' EXIT

mkdir "$work/layout"
ctr --address "$socket" --namespace "$source_ns" images export \
  --local --platform "$platform" --skip-manifest-json "$work/image.tar" "$image"
tar -xf "$work/image.tar" -C "$work/layout"

for blob in "$work"/layout/blobs/sha256/*; do
  "$couch" prepare -fec -file "$blob" > "$work/transfer.json"
  "$couch" coordinator -file "$blob" -manifest "$work/transfer.json" \
    -agents receiver -listen 127.0.0.1:8080 -interface lo \
    -ready-timeout 10s &
  pid=$!
  curl -fsS --retry 60 --retry-connrefused --retry-delay 1 --max-time 2 \
    "$coordinator/v1/agents/receiver/manifest" -o /dev/null
  "$couch" agent -coordinator "$coordinator" -id receiver -interface lo \
    -containerd-socket "$socket" -containerd-namespace "$target_ns" \
    -staging-dir "$work"
  wait "$pid"
  pid=
done

tar -cf "$work/index.tar" -C "$work/layout" oci-layout index.json
ctr --address "$socket" --namespace "$target_ns" images import \
  --local --no-unpack --platform "$platform" "$work/index.tar"
ctr --address "$socket" --namespace "$target_ns" images check
```

The final archive contains only `oci-layout` and `index.json`. The image
manifest, config, and layers are read from the receiving namespace. Use that
same namespace when importing the image.

For a LAN run, bind the coordinator to a reachable address and use each host's
multicast interface. Run the agent on the receiving host for each blob, then
copy the small index archive there and run the same import.
