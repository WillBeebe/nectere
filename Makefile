GOCACHE ?= /tmp/go-build
PLUGIN_NAME := nectere
PLUGIN_LINK := $(HOME)/.gemini/config/plugins/$(PLUGIN_NAME)
DIST_DIR := dist

.PHONY: all tidy build test test-race install validate \
	dist-darwin-arm64 dist-darwin-amd64 dist-linux-amd64 dist-linux-arm64 dist-all clean

all: build

tidy:
	GOCACHE=$(GOCACHE) go mod tidy

build:
	mkdir -p sidecars/dag_runner bin
	GOCACHE=$(GOCACHE) go build -o sidecars/dag_runner/dag-runner ./cmd/dag-runner
	GOCACHE=$(GOCACHE) go build -o bin/dag-ctl ./cmd/dag-ctl
	GOCACHE=$(GOCACHE) go build -o bin/nectere-mcp ./cmd/nectere-mcp
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-hook ./cmd/nectere-hook
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-gate-witness ./cmd/nectere-gate-witness
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-proof-verifier ./cmd/nectere-proof-verifier
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-pacer ./cmd/nectere-pacer
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-budget-treasurer ./cmd/nectere-budget-treasurer
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-liveness-detector ./cmd/nectere-liveness-detector
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-actuator ./cmd/nectere-actuator
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-mesh-broker ./cmd/nectere-mesh-broker
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-event-sentinel ./cmd/nectere-event-sentinel

test:
	GOCACHE=$(GOCACHE) go test -v ./...

test-race:
	GOCACHE=$(GOCACHE) go test -race -v ./...

install: build
	mkdir -p $(dir $(PLUGIN_LINK))
	ln -sfn $(CURDIR) $(PLUGIN_LINK)
	@echo "Installed symlink: $(PLUGIN_LINK) -> $(CURDIR)"

validate:
	agy plugin validate --strict .

define package_target
	@STAGE="$(DIST_DIR)/staging/$(1)-$(2)/$(PLUGIN_NAME)"; \
	TARBALL="$(DIST_DIR)/$(PLUGIN_NAME)-$(1)-$(2).tar.gz"; \
	ZIPFILE="$(DIST_DIR)/$(PLUGIN_NAME)-$(1)-$(2).zip"; \
	rm -rf "$(DIST_DIR)/staging/$(1)-$(2)" "$$TARBALL" "$$ZIPFILE"; \
	mkdir -p "$$STAGE/sidecars/dag_runner" "$$STAGE/bin" "$$STAGE/agents"; \
	CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) GOCACHE=$(GOCACHE) go build -o "$$STAGE/sidecars/dag_runner/dag-runner" ./cmd/dag-runner; \
	CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) GOCACHE=$(GOCACHE) go build -o "$$STAGE/bin/dag-ctl" ./cmd/dag-ctl; \
	CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) GOCACHE=$(GOCACHE) go build -o "$$STAGE/bin/nectere-mcp" ./cmd/nectere-mcp; \
	CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o "$$STAGE/bin/nectere-hook" ./cmd/nectere-hook; \
	CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o "$$STAGE/bin/nectere-gate-witness" ./cmd/nectere-gate-witness; \
	CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o "$$STAGE/bin/nectere-proof-verifier" ./cmd/nectere-proof-verifier; \
	CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o "$$STAGE/bin/nectere-pacer" ./cmd/nectere-pacer; \
	CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o "$$STAGE/bin/nectere-budget-treasurer" ./cmd/nectere-budget-treasurer; \
	CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o "$$STAGE/bin/nectere-liveness-detector" ./cmd/nectere-liveness-detector; \
	CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o "$$STAGE/bin/nectere-actuator" ./cmd/nectere-actuator; \
	CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o "$$STAGE/bin/nectere-mesh-broker" ./cmd/nectere-mesh-broker; \
	CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o "$$STAGE/bin/nectere-event-sentinel" ./cmd/nectere-event-sentinel; \
	chmod +x "$$STAGE/sidecars/dag_runner/dag-runner" "$$STAGE/bin/dag-ctl" "$$STAGE/bin/nectere-mcp" "$$STAGE/bin/nectere-hook" "$$STAGE/bin/nectere-gate-witness" "$$STAGE/bin/nectere-proof-verifier" "$$STAGE/bin/nectere-pacer" "$$STAGE/bin/nectere-budget-treasurer" "$$STAGE/bin/nectere-liveness-detector" "$$STAGE/bin/nectere-actuator" "$$STAGE/bin/nectere-mesh-broker" "$$STAGE/bin/nectere-event-sentinel"; \
	cp plugin.json README.md LICENSE mcp_config.json hooks.json .runtime_version "$$STAGE/"; \
	cp sidecars/dag_runner/sidecar.json "$$STAGE/sidecars/dag_runner/"; \
	cp -R assets rules skills pipelines "$$STAGE/"; \
	for d in agents/*/; do \
		[ -d "$$d" ] || continue; \
		name=$$(basename "$$d"); \
		if [ -f "$$d/agent.md" ]; then \
			mkdir -p "$$STAGE/agents/$$name"; \
			cp "$$d/agent.md" "$$STAGE/agents/$$name/agent.md"; \
		elif [ -f "$$d/agent.json" ]; then \
			mkdir -p "$$STAGE/agents/$$name"; \
			cp "$$d/agent.json" "$$STAGE/agents/$$name/agent.json"; \
		fi; \
	done; \
	tar -czf "$$TARBALL" -C "$(DIST_DIR)/staging/$(1)-$(2)" "$(PLUGIN_NAME)"; \
	if command -v zip >/dev/null 2>&1; then \
		(cd "$(DIST_DIR)/staging/$(1)-$(2)" && zip -rq "../../../$$ZIPFILE" "$(PLUGIN_NAME)"); \
	else \
		python3 -c 'import os, sys, zipfile; src, out = sys.argv[1], sys.argv[2]; zf = zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED); [zf.write(os.path.join(r, f), os.path.relpath(os.path.join(r, f), os.path.dirname(src))) for r, _, fs in os.walk(src) for f in fs]; zf.close()' "$$STAGE" "$$ZIPFILE"; \
	fi; \
	echo "Packaged $(1)/$(2) Antigravity plugin bundle: $$TARBALL & $$ZIPFILE"
endef

dist-darwin-arm64:
	$(call package_target,darwin,arm64)

dist-darwin-amd64:
	$(call package_target,darwin,amd64)

dist-linux-amd64:
	$(call package_target,linux,amd64)

dist-linux-arm64:
	$(call package_target,linux,arm64)

dist-all: dist-darwin-arm64 dist-darwin-amd64 dist-linux-amd64 dist-linux-arm64
	@rm -f $(DIST_DIR)/SHA256SUMS
	@if command -v sha256sum >/dev/null 2>&1; then \
		(cd $(DIST_DIR) && sha256sum $(PLUGIN_NAME)-*.tar.gz $(PLUGIN_NAME)-*.zip > SHA256SUMS); \
	else \
		(cd $(DIST_DIR) && shasum -a 256 $(PLUGIN_NAME)-*.tar.gz $(PLUGIN_NAME)-*.zip > SHA256SUMS); \
	fi
	@echo "Generated $(DIST_DIR)/SHA256SUMS"

clean:
	rm -rf sidecars/dag_runner/dag-runner bin/dag-ctl bin/nectere-mcp bin/nectere-hook bin/nectere-gate-witness bin/nectere-proof-verifier bin/nectere-pacer bin/nectere-budget-treasurer bin/nectere-liveness-detector bin/nectere-actuator bin/nectere-mesh-broker bin/nectere-event-sentinel $(DIST_DIR)
