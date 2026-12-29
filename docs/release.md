# Couch releases

The [release workflow](../.github/workflows/release.yml) publishes on a Git
tag such as `v0.1.0`. It builds Linux amd64 and arm64 archives and packages
for Debian, RPM, Alpine and Arch Linux. The GitHub release includes
`checksums.txt` with SHA-256 checksums for all downloads.

The release also includes `couch-operator-0.1.0.tgz` for `v0.1.0`.
After publication, the chart job downloads that archive, verifies its
checksum and pushes it to `oci://ghcr.io/go-faster/charts/couch-operator`.
The chart version drops the leading `v` from the Git tag.
The chart defaults to the matching Couch image tag. See the [operator guide](operator.md)
and the [optional Grafana dashboard](telemetry.md#grafana-dashboard).

The multi-platform image is `ghcr.io/go-faster/couch:v0.1.0`. Stable releases
also update `latest`. A prerelease such as `v0.1.0-rc.1` gets its own version
tag. Package filenames use the version without the leading `v`.

The archives, packages and image include both `couch` and `couch-operator`.
The image defaults to `/usr/local/bin/couch`. Set the container command to
`/usr/local/bin/couch-operator` to run the operator. Both run as a non-root
user. Provide access to the containerd socket for the daemon and image agents.

## Test a snapshot

Use GoReleaser v2.20.7, Helm v4.3.3, Docker with Buildx, and the Go version from
`go.mod`. Run these commands from the repository root.

```sh
goreleaser check
goreleaser release --snapshot --clean
bash release.test.sh
```

Snapshots use `<version>-snapshot.<short commit>` and load separate local
images with `-amd64` and `-arm64` suffixes. The smoke test checks the
downloads, compares the native archive and Debian binaries, and runs
both version commands from the package and image. The workflow also runs this
check on release-related pull requests and manual dispatches.

GoReleaser packages the chart in the repository root before creating
`dist/`. The smoke test copies the chart into `dist/`, verifies its
checksum, runs Helm lint and renders the matching image and dashboard.
