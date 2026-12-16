#!/usr/bin/env bash
# Drive the 3-node stalwart-rqlite test cluster on a Docker host.
#
#   ./cluster.sh build      build the stalwart binary (in a rust container) and images
#   ./cluster.sh up         start rqlite + sidecars, bootstrap Stalwart, start all nodes
#   ./cluster.sh test [t..] run the end-to-end tests (all, or the named ones)
#   ./cluster.sh logs [svc] show logs
#   ./cluster.sh down       stop everything and delete all cluster state
set -euo pipefail
cd "$(dirname "$0")"
SRC=$(cd ../.. && pwd)
TARGET=${TARGET_DIR:-$HOME/stalwart-target}
FEATURES=${FEATURES:-"rocks rqlite redis enterprise keep exchange"}
DC=(docker compose --profile stalwart)

case "${1:-}" in
build)
    mkdir -p "$TARGET" bin
    docker run --rm \
        -v "$SRC":/src -v "$TARGET":/target -v stalwart-cargo-registry:/usr/local/cargo/registry \
        -e CARGO_TARGET_DIR=/target -e CARGO_PROFILE_RELEASE_LTO=false -e CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
        -w /src docker.io/library/rust:latest bash -c "
            apt-get update -qq && apt-get install -yq --no-install-recommends clang libclang-dev cmake >/dev/null
            cargo build --release -p stalwart --no-default-features --features '$FEATURES'"
    "$0" image
    ;;
image)
    # Rebuild only the images (binary already in $TARGET)
    mkdir -p bin && cp "$TARGET/release/stalwart" bin/stalwart
    docker build -q -t stalwart-rqlite:test -f Dockerfile.stalwart .
    docker build -q -t stalwart-rqlite-sidecar:test sidecar
    ;;
up)
    python3 cluster_test.py bootstrap
    ;;
test)
    shift
    python3 cluster_test.py test "$@"
    ;;
logs)
    shift
    "${DC[@]}" logs --no-color --timestamps "$@"
    ;;
down)
    "${DC[@]}" down -v --remove-orphans
    # state/ holds root-owned files written by the containers
    docker run --rm -v "$PWD":/w docker.io/library/alpine rm -rf /w/state
    ;;
*)
    sed -n '2,9p' "$0"
    exit 2
    ;;
esac
