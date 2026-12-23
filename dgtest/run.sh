#!/usr/bin/env bash
set -euo pipefail

host=${DOCKER_HOST:-}
if [[ -z $host || -n ${DOCKER_CONTEXT:-} ]]; then
    host=$(docker context inspect --format '{{.Endpoints.docker.Host}}')
fi
if [[ $host != unix:///* ]]; then
    echo "Integration tests require a local Docker daemon (Unix socket)" >&2
    exit 1
fi
unset DOCKER_CONTEXT
export DOCKER_HOST="$host"

dir=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
DGDAO_TEST_PROJECT="dgdao-$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')"
export DGDAO_TEST_PROJECT
compose=(docker compose -p "$DGDAO_TEST_PROJECT" -f "$dir/compose.yaml")
cleanup() {
    local status=$?
    trap - EXIT INT TERM HUP
    if ! "${compose[@]}" down --volumes --remove-orphans; then
        echo "Failed to remove $DGDAO_TEST_PROJECT" >&2
        if ((status == 0)); then status=1; fi
    fi
    rm -rf "$work" || echo "Failed to remove $work" >&2
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

"${compose[@]}" up -d
DGDAO_TEST_ADDR=$("${compose[@]}" port alpha 9080)
DGDAO_TEST_ALPHA=$("${compose[@]}" ps -q alpha)
export DGDAO_TEST_ADDR DGDAO_TEST_ALPHA DGDAO_TEST_SERVER=1
echo "Testing $DGDAO_TEST_PROJECT at $DGDAO_TEST_ADDR"
go run github.com/dgraph-io/dgdao/dgtest/ready
go test -count=1 -race -p 1 -parallel 1 -v ./... "$@" | tee "$work/tests.log"
for name in ${DGDAO_ROLLBACK_TESTS:-}; do
    if ! grep -Fq -- "--- PASS: $name (" "$work/tests.log"; then
        echo "No passing result for $name" >&2
        exit 1
    fi
done
