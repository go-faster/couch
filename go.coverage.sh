#!/usr/bin/env bash

set -e

tags=()
if [[ ${1:-} == --etcd ]]; then
    dir=$(mktemp -d)
    cleanup() {
        if [[ -n ${etcd_pid:-} ]]; then
            kill "$etcd_pid" 2>/dev/null || true
            wait "$etcd_pid" || true
        fi
        rm -rf "$dir"
    }
    trap cleanup EXIT
    archive=etcd-v3.7.5-linux-amd64.tar.gz
    curl -fsSL --retry 3 "https://github.com/etcd-io/etcd/releases/download/v3.7.5/$archive" -o "$dir/$archive"
    echo "c94423a71b2fd7ce4f291968ae7d7bc76194ee16b99d2d8a83001f25f64712b4  $dir/$archive" | sha256sum -c -
    tar -xzf "$dir/$archive" --strip-components=1 -C "$dir"
    export COUCH_TEST_ETCD_ENDPOINTS=http://127.0.0.1:23790
    "$dir/etcd" --data-dir "$dir/data" --log-level error \
        --listen-client-urls "$COUCH_TEST_ETCD_ENDPOINTS" --advertise-client-urls "$COUCH_TEST_ETCD_ENDPOINTS" \
        --listen-peer-urls http://127.0.0.1:23791 --initial-advertise-peer-urls http://127.0.0.1:23791 \
        --initial-cluster default=http://127.0.0.1:23791 >"$dir/etcd.log" 2>&1 &
    etcd_pid=$!
    "$dir/etcdctl" --endpoints "$COUCH_TEST_ETCD_ENDPOINTS" --command-timeout 15s endpoint health || {
        cat "$dir/etcd.log"
        exit 1
    }
    tags=(-tags=integration)
fi

go test -race -v "${tags[@]}" -coverpkg=./... -coverprofile=profile.out ./...
go tool cover -func profile.out
