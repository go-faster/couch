#!/usr/bin/env bash
set -euo pipefail

cd dist
version=$(jq -er .version metadata.json)
native=$(jq -er .runtime.goarch metadata.json)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

chart="couch-operator-${version}.tgz"
# GoReleaser requires an empty dist directory after the before hooks.
cp "../$chart" "$chart"
sha256sum --check --strict checksums.txt
test -s "$chart"
helm lint --strict "$chart" --set-string coordinator.url=https://coordinator.example:8443
helm template couch-operator "$chart" --set-string coordinator.url=https://coordinator.example:8443 \
  --set grafanaDashboard.enabled=true > "$scratch/manifest.yaml"
grep -Fq "ghcr.io/go-faster/couch:v$version" "$scratch/manifest.yaml"
grep -Fq 'grafana_dashboard: "1"' "$scratch/manifest.yaml"

for arch in amd64 arm64; do
  prefix="couch_${version}_linux_${arch}"
  for format in tar.gz deb rpm apk pkg.tar.zst; do
    test -s "$prefix.$format"
  done
  image="ghcr.io/go-faster/couch:v${version}-${arch}"
  test "$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$image")" = "linux/$arch"
done

prefix="couch_${version}_linux_${native}"
image="ghcr.io/go-faster/couch:v${version}-${native}"
tar -xzf "$prefix.tar.gz" -C "$scratch" couch couch-operator
ar p "$prefix.deb" data.tar.gz | tar -xzf - -C "$scratch" ./usr/bin/couch ./usr/bin/couch-operator
for binary in couch couch-operator; do
  cmp "$scratch/$binary" "$scratch/usr/bin/$binary"
  test "$("$scratch/usr/bin/$binary" version)" = "v$version"
done
test "$(docker run --rm "$image" version)" = "v$version"
test "$(docker run --rm --entrypoint /usr/local/bin/couch-operator "$image" version)" = "v$version"
