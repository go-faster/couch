#!/usr/bin/env bash
set -euo pipefail

cd dist
sha256sum --check --strict checksums.txt
version=$(jq -er .version metadata.json)
native=$(jq -er .runtime.goarch metadata.json)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

for arch in amd64 arm64; do
  prefix="couch_${version}_linux_${arch}"
  for format in tar.gz deb rpm apk pkg.tar.zst; do
    test -s "$prefix.$format"
  done
  image="ghcr.io/go-faster/couch:v${version}-${arch}"
  test "$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$image")" = "linux/$arch"
done

prefix="couch_${version}_linux_${native}"
tar -xzf "$prefix.tar.gz" -C "$scratch" couch
ar p "$prefix.deb" data.tar.gz | tar -xzf - -C "$scratch" ./usr/bin/couch
cmp "$scratch/couch" "$scratch/usr/bin/couch"
test "$("$scratch/usr/bin/couch" version)" = "v$version"
test "$(docker run --rm "ghcr.io/go-faster/couch:v${version}-${native}" version)" = "v$version"
