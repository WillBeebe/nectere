#!/bin/sh
set -eu
SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
REPO_DIR="$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)"
export PATH="$PATH:/usr/local/go/bin"
case "$(go version 2>/dev/null || true)" in
  *"go1.26."* | *"go1.27."*) ;;
  *)
    case "$(uname -m)" in
      aarch64|arm64) arch=arm64 ;;
      *) arch=amd64 ;;
    esac
    rm -rf /tmp/go-toolchain
    mkdir -p /tmp/go-toolchain
    curl -fsSL "https://go.dev/dl/go1.26.0.linux-${arch}.tar.gz" | tar -C /tmp/go-toolchain -xz
    export PATH="/tmp/go-toolchain/go/bin:$PATH"
    ;;
esac
export GOTOOLCHAIN=auto
export GOPROXY=off
export GOWORK=off
MOD_DIR="$(mktemp -d)"
trap 'rm -rf "$MOD_DIR"' EXIT
cat >"$MOD_DIR/site.mod" <<'EOF'
module github.com/WillBeebe/nectere/v2

go 1.26.0
EOF
cd "$REPO_DIR"
go run -modfile="$MOD_DIR/site.mod" ./cmd/nectere-site "$@"
