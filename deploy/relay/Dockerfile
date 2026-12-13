# syntax=docker/dockerfile:1

# Multi-stage static build for nectere-relay (pure Go + modernc.org/sqlite, CGO_ENABLED=0).
# Build from the repository root:
#   docker build -f deploy/relay/Dockerfile -t nectere-relay:latest .
FROM golang:1.26-alpine AS builder

ARG TARGETOS=linux
ARG TARGETARCH

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/nectere-relay ./cmd/nectere-relay \
 && install -d -m 0700 /rootfs/var/lib/nectere-relay /rootfs/etc/nectere-relay

# Minimal non-root runtime image with root CA certificates for OIDC / GitHub / Comlink TLS.
FROM gcr.io/distroless/static-debian12:nonroot

LABEL org.opencontainers.image.title="nectere-relay" \
      org.opencontainers.image.description="Nectere HTTPS Streamable MCP OAuth 2.1 Relay" \
      org.opencontainers.image.source="https://github.com/WillBeebe/nectere"

COPY --from=builder /out/nectere-relay /usr/local/bin/nectere-relay
COPY --from=builder --chown=65532:65532 /rootfs/var/lib/nectere-relay /var/lib/nectere-relay
COPY --from=builder --chown=65532:65532 /rootfs/etc/nectere-relay /etc/nectere-relay

USER 65532:65532
WORKDIR /var/lib/nectere-relay

EXPOSE 8787
VOLUME ["/var/lib/nectere-relay"]

ENTRYPOINT ["/usr/local/bin/nectere-relay"]
CMD ["--config", "/etc/nectere-relay/policy.json", "--state-db", "/var/lib/nectere-relay/nectere-relay.db"]
