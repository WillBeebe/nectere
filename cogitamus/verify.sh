#!/usr/bin/env bash
# Exercise the three local Go modules together, without changing their go.mod.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
MEMORIA=$(cd "${MEMORIA:-$root/../memoria}" && pwd)
COGITAMUS=$(cd "${COGITAMUS:-$root/../cogitamus}" && pwd)
export MEMORIA COGITAMUS
export CGO_ENABLED=0 GOPROXY=off GOWORK=off
if [[ $# -gt 1 || ( $# -eq 1 && $1 != --full ) ]]; then
    echo "usage: $0 [--full]" >&2
    exit 2
fi
(
    cd "$MEMORIA"
    go run -mod=readonly ./cmd/lessons -audit -verify "memoria=$MEMORIA" -verify "nectere=$root" -verify "cogitamus=$COGITAMUS"
)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
(
    cd "$work"
    go mod init local.test/transfer
    # The local Nectere module has a v2 import path. Its v1 dependency
    # must keep resolving separately for legacy helper compatibility.
    go mod edit \
        -require=github.com/WillBeebe/nectere/v2@v2.0.0 "-replace=github.com/WillBeebe/nectere/v2=$root" \
        -require=github.com/WillBeebe/memoria@v0.0.0 "-replace=github.com/WillBeebe/memoria=$MEMORIA" \
        -require=github.com/WillBeebe/cogitamus@v0.0.0 "-replace=github.com/WillBeebe/cogitamus=$COGITAMUS"
    go test -mod=mod -count=1 "$root/cogitamus/testdata/transfer_test.go"
)
if [[ ${1:-} == --full ]]; then
    if command -v faric >/dev/null; then
        check_fari() (
            cd "$1"
            faric go -package "$2" "$3.fari" | cmp - "internal/$2/${3}_gen.go"
        )
        check_fari "$root/cogitamus/meaning" rules policy
        check_fari "$root/cogitamus/recall" policy policy
        check_fari "$root/cogitamus/draft" policy policy
        check_fari "$root/cogitamus/forgetting" rules policy
        check_fari "$root/internal/cogitamus/rework" pace pace
        check_fari "$root/cogitamus/graph" policy policy
        check_fari "$root/cogitamus/graph" shortcut shortcut
        check_fari "$root/cogitamus/search" rules policy
        check_fari "$root/cogitamus/turn" rules policy
        check_fari "$COGITAMUS/review" policy policy
        check_fari "$MEMORIA/lessons" policy policy
        check_fari "$MEMORIA/routing" rules policy
        check_fari "$root/experiments/latent-coordination/cogito/continuum/scale" policy policy
        check_fari "$root/cogitamus/lookahead" policy policy
        check_fari "$root/cogitamus/reconsider" policy policy
        check_fari "$root/cogitamus/parallel" policy policy
        echo "All sixteen Fari sources match their generated Go."
    fi
    "$root/experiments/latent-coordination/cogito/verify.sh" --native
    # The verifier takes a checkout path, but Cogitamus tests run the publisher.
    (
        cd "$MEMORIA"
        go build -mod=readonly -o "$work/memoria" ./cmd/memoria
    )
    (
        cd "$COGITAMUS"
        go run -mod=readonly ./lab/check
        MEMORIA="$work/memoria" go test -mod=readonly -count=1 ./base/... ./teaching/... ./review/... ./lab/...
        go vet -mod=readonly ./base/... ./teaching/... ./review/... ./lab/...
    )
    (
        cd "$MEMORIA"
        go test -mod=readonly -count=1 ./...
        go vet -mod=readonly ./...
        go test -mod=readonly -count=1 -v ./routing -run '^TestAdaptivePanel$' -args -full-panel
    )
fi
