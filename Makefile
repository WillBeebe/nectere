GOCACHE ?= $(HOME)/.cache/go-build
PLUGIN_LINK := $(HOME)/.gemini/config/plugins/nectere
DARWIN_ARCH ?= arm64
TARGET_OS ?= darwin
TARGET_ARCH ?= $(DARWIN_ARCH)
DIST_DIR := dist
DIST_STAGE := $(DIST_DIR)/staging/nectere
BUNDLE_DOCS := docs/first-swarm.md docs/images docs/FIDES.md
DIST_TARBALL := $(DIST_DIR)/nectere-$(TARGET_OS)-$(TARGET_ARCH).tar.gz
DIST_PLATFORMS := darwin-arm64 darwin-amd64 linux-amd64 linux-arm64
DIST_ARCHIVES := $(foreach platform,$(DIST_PLATFORMS),nectere-$(platform).tar.gz codex-nectere-$(platform).tar.gz cursor-nectere-$(platform).tar.gz claude-nectere-$(platform).tar.gz claude-nectere-$(platform).mcpb opencode-nectere-$(platform).tar.gz)

.PHONY: all build build-tui build-relay test test-race itest-offline itest-live tidy install dist dist-all dist-relay dist-checksums verify-dist-platform dist-darwin-arm64 dist-darwin clean

all: build

tidy:
	GOCACHE=$(GOCACHE) go mod tidy

build:
	mkdir -p sidecars/dag_runner bin
	GOCACHE=$(GOCACHE) go build -o sidecars/dag_runner/dag-runner ./cmd/dag-runner
	GOCACHE=$(GOCACHE) go build -o bin/dag-ctl ./cmd/dag-ctl
	GOCACHE=$(GOCACHE) go build -o bin/fides ./cmd/fides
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
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-compute ./cmd/nectere-compute
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-exec ./cmd/nectere-exec

build-tui:
	mkdir -p bin
	cd claude/tui && CGO_ENABLED=0 GOCACHE=$(abspath $(GOCACHE)) go build -trimpath -ldflags="-s -w -X main.Version=$$(tr -d '[:space:]' < ../../.runtime_version)" -o ../../bin/nectere-tui ./cmd/nectere-tui
	chmod +x bin/nectere-tui

build-relay:
	mkdir -p bin
	CGO_ENABLED=0 GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o bin/nectere-relay ./cmd/nectere-relay
	chmod +x bin/nectere-relay

test:
	GOCACHE=$(GOCACHE) go test -v ./...

test-race:
	GOCACHE=$(GOCACHE) go test -race -v ./...

NECTERE_VERTEX_MAAS_LIVE_ITEST ?= 1

itest-offline:
	GOCACHE=$(GOCACHE) go test -race -count=1 -v ./internal/harness/... ./internal/swarm -run 'Test(AutoEnroll|InferCodex|CrossFamily|ZDR|ITest_|Host|BuildSubprocessConfig|Open_APIMode)'

itest-live:
	GOCACHE=$(GOCACHE) NECTERE_VERTEX_MAAS_LIVE_ITEST=$(NECTERE_VERTEX_MAAS_LIVE_ITEST) go test -tags=itest -race -count=1 -v ./internal/harness/vertexmaas -run '^TestLiveITest_'

install: build
	mkdir -p $(dir $(PLUGIN_LINK))
	ln -sfn $(CURDIR) $(PLUGIN_LINK)
	@echo "Installed symlink: $(PLUGIN_LINK) -> $(CURDIR)"

dist-darwin-arm64:
	$(MAKE) dist TARGET_OS=darwin TARGET_ARCH=arm64

dist-darwin:
	$(MAKE) dist TARGET_OS=darwin TARGET_ARCH=$(DARWIN_ARCH)

# Each invocation shares staging, so keep these builds sequential even with -j.
dist-all:
	rm -f "$(DIST_DIR)/SHA256SUMS"
	set -e; for platform in $(DIST_PLATFORMS); do \
		$(MAKE) dist dist-codex dist-cursor dist-claude dist-claude-mcpb dist-opencode TARGET_OS=$${platform%-*} TARGET_ARCH=$${platform#*-}; \
		$(MAKE) verify-dist-platform TARGET_OS=$${platform%-*} TARGET_ARCH=$${platform#*-}; \
	done
	$(MAKE) dist-checksums

# Keep archive names relative so downloads can be verified from any directory.
dist-checksums:
	cd "$(DIST_DIR)" && \
		if command -v sha256sum >/dev/null 2>&1; then \
			sha256sum $(DIST_ARCHIVES); \
		else \
			shasum -a 256 $(DIST_ARCHIVES); \
		fi > SHA256SUMS.tmp && mv SHA256SUMS.tmp SHA256SUMS

verify-dist-platform:
	python3 .github/scripts/verify-bundles.py "$(DIST_DIR)" "$(TARGET_OS)" "$(TARGET_ARCH)"

dist:
	rm -rf $(DIST_STAGE) $(DIST_TARBALL)
	mkdir -p $(DIST_STAGE)/sidecars/dag_runner $(DIST_STAGE)/bin $(DIST_STAGE)/agents
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -o $(DIST_STAGE)/sidecars/dag_runner/dag-runner ./cmd/dag-runner
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -o $(DIST_STAGE)/bin/dag-ctl ./cmd/dag-ctl
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -o $(DIST_STAGE)/bin/fides ./cmd/fides
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -o $(DIST_STAGE)/bin/nectere-mcp ./cmd/nectere-mcp
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DIST_STAGE)/bin/nectere-hook ./cmd/nectere-hook
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DIST_STAGE)/bin/nectere-gate-witness ./cmd/nectere-gate-witness
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DIST_STAGE)/bin/nectere-proof-verifier ./cmd/nectere-proof-verifier
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DIST_STAGE)/bin/nectere-pacer ./cmd/nectere-pacer
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DIST_STAGE)/bin/nectere-budget-treasurer ./cmd/nectere-budget-treasurer
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DIST_STAGE)/bin/nectere-liveness-detector ./cmd/nectere-liveness-detector
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DIST_STAGE)/bin/nectere-actuator ./cmd/nectere-actuator
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DIST_STAGE)/bin/nectere-mesh-broker ./cmd/nectere-mesh-broker
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DIST_STAGE)/bin/nectere-event-sentinel ./cmd/nectere-event-sentinel
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DIST_STAGE)/bin/nectere-compute ./cmd/nectere-compute
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DIST_STAGE)/bin/nectere-exec ./cmd/nectere-exec
	chmod +x $(DIST_STAGE)/sidecars/dag_runner/dag-runner $(DIST_STAGE)/bin/dag-ctl $(DIST_STAGE)/bin/fides $(DIST_STAGE)/bin/nectere-mcp $(DIST_STAGE)/bin/nectere-hook $(DIST_STAGE)/bin/nectere-gate-witness $(DIST_STAGE)/bin/nectere-proof-verifier $(DIST_STAGE)/bin/nectere-pacer $(DIST_STAGE)/bin/nectere-budget-treasurer $(DIST_STAGE)/bin/nectere-liveness-detector $(DIST_STAGE)/bin/nectere-actuator $(DIST_STAGE)/bin/nectere-mesh-broker $(DIST_STAGE)/bin/nectere-event-sentinel $(DIST_STAGE)/bin/nectere-exec $(DIST_STAGE)/bin/nectere-compute
	cp plugin.json README.md mcp_config.json hooks.json .runtime_version $(DIST_STAGE)/
	printf '%s\n' \
		'import json, sys' \
		'with open(sys.argv[1], "r", encoding="utf-8") as f:' \
		'    data = json.load(f)' \
		'data.pop("sandbox", None)' \
		'ui_cfg = data.get("ui_config")' \
		'views = ui_cfg.get("views") if isinstance(ui_cfg, dict) else None' \
		'if isinstance(views, list):' \
		'    for v in views:' \
		'        if isinstance(v, dict):' \
		'            v.pop("show_in_toolbar", None)' \
		'            v.pop("hide_floating_composer", None)' \
		'with open(sys.argv[2], "w", encoding="utf-8") as f:' \
		'    json.dump(data, f, indent=2, ensure_ascii=False)' \
		'    f.write("\n")' \
		| python3 - sidecars/dag_runner/sidecar.json $(DIST_STAGE)/sidecars/dag_runner/sidecar.json
	mkdir -p $(DIST_STAGE)/docs
	cp -R $(BUNDLE_DOCS) $(DIST_STAGE)/docs/
	mkdir -p $(DIST_STAGE)/fides && cp -R fides/testdata $(DIST_STAGE)/fides/
	cp -R assets rules skills pipelines $(DIST_STAGE)/
	set -e; for d in agents/*/; do \
		[ -d "$$d" ] || continue; \
		name=$$(basename "$$d"); \
		if [ -f "$$d/agent.json" ]; then \
			mkdir -p "$(DIST_STAGE)/sidecars/dag_runner/executable-agents/$$name"; \
			cp "$$d/agent.json" "$(DIST_STAGE)/sidecars/dag_runner/executable-agents/$$name/agent.json"; \
		fi; \
		if [ -f "$$d/config.yaml" ]; then \
			mkdir -p "$(DIST_STAGE)/agents/$$name"; \
			cp "$$d/config.yaml" "$(DIST_STAGE)/agents/$$name/config.yaml"; \
		fi; \
		if [ -f "agents_portable/$$name/agent.md" ]; then \
			mkdir -p "$(DIST_STAGE)/agents/$$name"; \
			cp "agents_portable/$$name/agent.md" "$(DIST_STAGE)/agents/$$name/agent.md"; \
		elif [ -f "$$d/agent.md" ]; then \
			mkdir -p "$(DIST_STAGE)/agents/$$name"; \
			cp "$$d/agent.md" "$(DIST_STAGE)/agents/$$name/agent.md"; \
		fi; \
	done
	COPYFILE_DISABLE=1 tar -czf $(DIST_TARBALL) -C $(DIST_DIR)/staging nectere
	@echo "Packaged $(TARGET_OS)/$(TARGET_ARCH) Antigravity plugin bundle: $(DIST_TARBALL)"

clean:
	rm -f bin/fides
	rm -rf sidecars/dag_runner/dag-runner bin/dag-ctl bin/nectere-mcp bin/nectere-hook bin/nectere-gate-witness bin/nectere-proof-verifier bin/nectere-pacer bin/nectere-budget-treasurer bin/nectere-liveness-detector bin/nectere-actuator bin/nectere-mesh-broker bin/nectere-event-sentinel bin/nectere-exec bin/nectere-compute bin/nectere-relay bin/nectere-tui $(DIST_DIR)

CODEX_PLUGIN_LINK ?= $(if $(CODEX_HOME),$(CODEX_HOME)/plugins/codex-nectere,$(HOME)/.codex/plugins/codex-nectere)
CODEX_DIST_STAGE := $(DIST_DIR)/staging/codex-nectere
CODEX_DIST_TARBALL := $(DIST_DIR)/codex-nectere-$(TARGET_OS)-$(TARGET_ARCH).tar.gz

.PHONY: codex-agents dist-codex install-codex

codex-agents:
	GOCACHE=$(GOCACHE) go run ./cmd/codex-gen

dist-codex: codex-agents
	rm -rf $(CODEX_DIST_STAGE) $(CODEX_DIST_TARBALL)
	mkdir -p $(CODEX_DIST_STAGE)/bin
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/dag-runner ./cmd/dag-runner
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/dag-ctl ./cmd/dag-ctl
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/fides ./cmd/fides
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/nectere-mcp ./cmd/nectere-mcp
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/nectere-hook ./cmd/nectere-hook
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/nectere-gate-witness ./cmd/nectere-gate-witness
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/nectere-proof-verifier ./cmd/nectere-proof-verifier
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/nectere-pacer ./cmd/nectere-pacer
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/nectere-budget-treasurer ./cmd/nectere-budget-treasurer
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/nectere-liveness-detector ./cmd/nectere-liveness-detector
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/nectere-actuator ./cmd/nectere-actuator
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/nectere-mesh-broker ./cmd/nectere-mesh-broker
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/nectere-event-sentinel ./cmd/nectere-event-sentinel
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/nectere-compute ./cmd/nectere-compute
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CODEX_DIST_STAGE)/bin/nectere-exec ./cmd/nectere-exec
	chmod +x $(CODEX_DIST_STAGE)/bin/*
	cp codex/plugin.json codex/.mcp.json codex/hooks.json codex/AGENTS.md .runtime_version README.md $(CODEX_DIST_STAGE)/
	cp -R codex/skills codex/agents $(CODEX_DIST_STAGE)/
	mkdir -p $(CODEX_DIST_STAGE)/docs
	cp -R $(BUNDLE_DOCS) docs/CODEX_DRIVER.md $(CODEX_DIST_STAGE)/docs/
	mkdir -p $(CODEX_DIST_STAGE)/fides && cp -R fides/testdata $(CODEX_DIST_STAGE)/fides/
	COPYFILE_DISABLE=1 tar -czf $(CODEX_DIST_TARBALL) -C $(DIST_DIR)/staging codex-nectere
	@echo "Packaged $(TARGET_OS)/$(TARGET_ARCH) Codex plugin bundle: $(CODEX_DIST_TARBALL)"

install-codex:
	$(MAKE) dist-codex TARGET_OS=$$(go env GOOS) TARGET_ARCH=$$(go env GOARCH)
	mkdir -p $(dir $(CODEX_PLUGIN_LINK))
	rm -rf $(CODEX_PLUGIN_LINK)
	cp -RP $(CODEX_DIST_STAGE) $(CODEX_PLUGIN_LINK)
	@echo "Installed Codex plugin bundle: $(CODEX_PLUGIN_LINK)"

CURSOR_PLUGIN_LINK ?= $(if $(CURSOR_CONFIG_DIR),$(CURSOR_CONFIG_DIR)/plugins/local/cursor-nectere,$(HOME)/.cursor/plugins/local/cursor-nectere)
CURSOR_DIST_STAGE := $(DIST_DIR)/staging/cursor-nectere
CURSOR_DIST_TARBALL := $(DIST_DIR)/cursor-nectere-$(TARGET_OS)-$(TARGET_ARCH).tar.gz

.PHONY: cursor-agents cursor-check dist-cursor install-cursor

cursor-agents:
	GOCACHE=$(GOCACHE) go run ./cmd/cursor-gen

cursor-check:
	GOCACHE=$(GOCACHE) go run ./cmd/cursor-gen -check

dist-cursor: cursor-agents
	rm -rf $(CURSOR_DIST_STAGE) $(CURSOR_DIST_TARBALL)
	mkdir -p $(CURSOR_DIST_STAGE)/bin
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/dag-runner ./cmd/dag-runner
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/dag-ctl ./cmd/dag-ctl
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/fides ./cmd/fides
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/nectere-mcp ./cmd/nectere-mcp
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/nectere-hook ./cmd/nectere-hook
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/nectere-gate-witness ./cmd/nectere-gate-witness
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/nectere-proof-verifier ./cmd/nectere-proof-verifier
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/nectere-pacer ./cmd/nectere-pacer
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/nectere-budget-treasurer ./cmd/nectere-budget-treasurer
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/nectere-liveness-detector ./cmd/nectere-liveness-detector
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/nectere-actuator ./cmd/nectere-actuator
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/nectere-mesh-broker ./cmd/nectere-mesh-broker
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/nectere-event-sentinel ./cmd/nectere-event-sentinel
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/nectere-compute ./cmd/nectere-compute
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CURSOR_DIST_STAGE)/bin/nectere-exec ./cmd/nectere-exec
	chmod +x $(CURSOR_DIST_STAGE)/bin/*
	cp cursor/.mcp.json .runtime_version README.md $(CURSOR_DIST_STAGE)/
	cp -R cursor/.cursor-plugin cursor/hooks cursor/rules cursor/skills cursor/agents cursor/assets $(CURSOR_DIST_STAGE)/
	mkdir -p $(CURSOR_DIST_STAGE)/docs
	cp -R $(BUNDLE_DOCS) docs/CURSOR_DRIVER.md $(CURSOR_DIST_STAGE)/docs/
	mkdir -p $(CURSOR_DIST_STAGE)/fides && cp -R fides/testdata $(CURSOR_DIST_STAGE)/fides/
	COPYFILE_DISABLE=1 tar -czf $(CURSOR_DIST_TARBALL) -C $(DIST_DIR)/staging cursor-nectere
	@echo "Packaged $(TARGET_OS)/$(TARGET_ARCH) Cursor plugin bundle: $(CURSOR_DIST_TARBALL)"

install-cursor:
	$(MAKE) dist-cursor TARGET_OS=$$(go env GOOS) TARGET_ARCH=$$(go env GOARCH)
	mkdir -p $(dir $(CURSOR_PLUGIN_LINK))
	rm -rf $(CURSOR_PLUGIN_LINK)
	cp -RP $(CURSOR_DIST_STAGE) $(CURSOR_PLUGIN_LINK)
	@echo "Installed Cursor plugin bundle: $(CURSOR_PLUGIN_LINK)"

CLAUDE_PLUGIN_LINK ?= $(if $(CLAUDE_CONFIG_DIR),$(CLAUDE_CONFIG_DIR)/plugins/local/claude-nectere,$(HOME)/.claude/plugins/local/claude-nectere)
CLAUDE_DIST_STAGE := $(DIST_DIR)/staging/claude-nectere
CLAUDE_DIST_TARBALL := $(DIST_DIR)/claude-nectere-$(TARGET_OS)-$(TARGET_ARCH).tar.gz
CLAUDE_MCPB_STAGE := $(DIST_DIR)/staging/claude-nectere-mcpb
CLAUDE_MCPB_FILE := $(DIST_DIR)/claude-nectere-$(TARGET_OS)-$(TARGET_ARCH).mcpb

.PHONY: claude-agents claude-check dist-claude dist-claude-mcpb install-claude

claude-agents:
	GOCACHE=$(GOCACHE) go run ./cmd/claude-gen

claude-check:
	GOCACHE=$(GOCACHE) go run ./cmd/claude-gen -check

dist-claude: claude-agents
	rm -rf $(CLAUDE_DIST_STAGE) $(CLAUDE_DIST_TARBALL)
	mkdir -p $(CLAUDE_DIST_STAGE)/bin
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/dag-runner ./cmd/dag-runner
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/dag-ctl ./cmd/dag-ctl
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/fides ./cmd/fides
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/nectere-mcp ./cmd/nectere-mcp
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/nectere-hook ./cmd/nectere-hook
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/nectere-gate-witness ./cmd/nectere-gate-witness
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/nectere-proof-verifier ./cmd/nectere-proof-verifier
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/nectere-pacer ./cmd/nectere-pacer
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/nectere-budget-treasurer ./cmd/nectere-budget-treasurer
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/nectere-liveness-detector ./cmd/nectere-liveness-detector
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/nectere-actuator ./cmd/nectere-actuator
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/nectere-mesh-broker ./cmd/nectere-mesh-broker
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/nectere-event-sentinel ./cmd/nectere-event-sentinel
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/nectere-compute ./cmd/nectere-compute
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_DIST_STAGE)/bin/nectere-exec ./cmd/nectere-exec
	cd claude/tui && CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(abspath $(GOCACHE)) go build -trimpath -ldflags="-s -w -X main.Version=$$(tr -d '[:space:]' < ../../.runtime_version)" -o $(abspath $(CLAUDE_DIST_STAGE))/bin/nectere-tui ./cmd/nectere-tui
	chmod +x $(CLAUDE_DIST_STAGE)/bin/*
	cp claude/.mcp.json claude/claude_desktop_config.example.json .runtime_version README.md $(CLAUDE_DIST_STAGE)/
	cp -R claude/.claude-plugin claude/hooks claude/skills claude/agents claude/assets $(CLAUDE_DIST_STAGE)/
	mkdir -p $(CLAUDE_DIST_STAGE)/docs
	cp -R $(BUNDLE_DOCS) docs/CLAUDE_DRIVER.md $(CLAUDE_DIST_STAGE)/docs/
	mkdir -p $(CLAUDE_DIST_STAGE)/fides && cp -R fides/testdata $(CLAUDE_DIST_STAGE)/fides/
	COPYFILE_DISABLE=1 tar -czf $(CLAUDE_DIST_TARBALL) -C $(DIST_DIR)/staging claude-nectere
	@echo "Packaged $(TARGET_OS)/$(TARGET_ARCH) Claude plugin bundle: $(CLAUDE_DIST_TARBALL)"

dist-claude-mcpb: claude-agents
	rm -rf $(CLAUDE_MCPB_STAGE) $(CLAUDE_MCPB_FILE)
	mkdir -p $(CLAUDE_MCPB_STAGE)/bin
	ext=""; [ "$(TARGET_OS)" = "windows" ] && ext=".exe"; \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/dag-runner$$ext ./cmd/dag-runner && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/dag-ctl$$ext ./cmd/dag-ctl && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/fides$$ext ./cmd/fides && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/nectere-mcp$$ext ./cmd/nectere-mcp && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/nectere-hook$$ext ./cmd/nectere-hook && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/nectere-gate-witness$$ext ./cmd/nectere-gate-witness && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/nectere-proof-verifier$$ext ./cmd/nectere-proof-verifier && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/nectere-pacer$$ext ./cmd/nectere-pacer && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/nectere-budget-treasurer$$ext ./cmd/nectere-budget-treasurer && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/nectere-liveness-detector$$ext ./cmd/nectere-liveness-detector && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/nectere-actuator$$ext ./cmd/nectere-actuator && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/nectere-mesh-broker$$ext ./cmd/nectere-mesh-broker && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/nectere-event-sentinel$$ext ./cmd/nectere-event-sentinel && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/nectere-compute$$ext ./cmd/nectere-compute && \
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(CLAUDE_MCPB_STAGE)/bin/nectere-exec$$ext ./cmd/nectere-exec && \
	chmod +x $(CLAUDE_MCPB_STAGE)/bin/*
	cp claude/mcpb/manifest.json $(CLAUDE_MCPB_STAGE)/manifest.json
	cp .runtime_version README.md $(CLAUDE_MCPB_STAGE)/
	cp -R claude/assets claude/skills claude/agents $(CLAUDE_MCPB_STAGE)/
	mkdir -p $(CLAUDE_MCPB_STAGE)/docs
	cp -R $(BUNDLE_DOCS) $(CLAUDE_MCPB_STAGE)/docs/
	mkdir -p $(CLAUDE_MCPB_STAGE)/fides && cp -R fides/testdata $(CLAUDE_MCPB_STAGE)/fides/
	printf '%s\n' \
		'import json, os, sys, zipfile' \
		'stage, out_zip, target_os = sys.argv[1], sys.argv[2], sys.argv[3]' \
		'with open(os.path.join(stage, "manifest.json"), "r", encoding="utf-8") as f:' \
		'    manifest = json.load(f)' \
		'srv = manifest.get("server") or {}' \
		'entry = srv.get("entry_point", "")' \
		'if not entry:' \
		'    raise SystemExit("manifest.json missing server.entry_point")' \
		'mcp_cmd = (srv.get("mcp_config") or {}).get("command", "")' \
		'if mcp_cmd and not mcp_cmd.endswith("/" + entry):' \
		'    raise SystemExit(f"mcp_config.command {mcp_cmd!r} does not match {entry!r}")' \
		'if target_os == "windows":' \
		'    win_cmd = (srv.get("mcp_config") or {}).get("platform_overrides", {}).get("win32", {}).get("command", "")' \
		'    expected = entry + ".exe"' \
		'    if not win_cmd.endswith("/" + expected):' \
		'        raise SystemExit(f"win32 command {win_cmd!r} does not match {expected!r}")' \
		'else:' \
		'    expected = entry' \
		'if not os.path.isfile(os.path.join(stage, expected)):' \
		'    raise SystemExit(f"missing staged entry_point {expected!r}")' \
		'entries = []' \
		'for root, dirs, files in os.walk(stage, followlinks=False):' \
		'    dirs.sort()' \
		'    for name in sorted(dirs):' \
		'        full = os.path.join(root, name)' \
		'        if os.path.islink(full):' \
		'            entries.append((os.path.relpath(full, stage).replace(os.sep, "/"), full))' \
		'    for name in sorted(files):' \
		'        full = os.path.join(root, name)' \
		'        entries.append((os.path.relpath(full, stage).replace(os.sep, "/"), full))' \
		'entries.sort(key=lambda item: item[0])' \
		'os.makedirs(os.path.dirname(os.path.abspath(out_zip)), exist_ok=True)' \
		'with zipfile.ZipFile(out_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:' \
		'    for rel, full in entries:' \
		'        zi = zipfile.ZipInfo(rel, date_time=(2026, 1, 1, 0, 0, 0))' \
		'        zi.create_system = 3' \
		'        zi.compress_type = zipfile.ZIP_DEFLATED' \
		'        if os.path.islink(full):' \
		'            zi.external_attr = 0o120777 << 16' \
		'            zf.writestr(zi, os.readlink(full).encode("utf-8"), compress_type=zipfile.ZIP_DEFLATED)' \
		'        elif rel.startswith("bin/"):' \
		'            zi.external_attr = 0o100755 << 16' \
		'            with open(full, "rb") as rf:' \
		'                zf.writestr(zi, rf.read(), compress_type=zipfile.ZIP_DEFLATED)' \
		'        else:' \
		'            zi.external_attr = 0o100644 << 16' \
		'            with open(full, "rb") as rf:' \
		'                zf.writestr(zi, rf.read(), compress_type=zipfile.ZIP_DEFLATED)' \
		| python3 - $(CLAUDE_MCPB_STAGE) $(CLAUDE_MCPB_FILE) $(TARGET_OS)
	@echo "Packaged $(TARGET_OS)/$(TARGET_ARCH) Claude Desktop MCPB bundle: $(CLAUDE_MCPB_FILE)"

RELAY_DIST_STAGE := $(DIST_DIR)/staging/nectere-relay
RELAY_DIST_TARBALL := $(DIST_DIR)/nectere-relay-$(TARGET_OS)-$(TARGET_ARCH).tar.gz

dist-relay:
	rm -rf $(RELAY_DIST_STAGE) $(RELAY_DIST_TARBALL)
	mkdir -p $(RELAY_DIST_STAGE)/bin $(RELAY_DIST_STAGE)/deploy/relay $(RELAY_DIST_STAGE)/docs
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(RELAY_DIST_STAGE)/bin/nectere-relay ./cmd/nectere-relay
	chmod +x $(RELAY_DIST_STAGE)/bin/nectere-relay
	cp -R deploy/relay/. $(RELAY_DIST_STAGE)/deploy/relay/
	cp docs/RELAY.md $(RELAY_DIST_STAGE)/docs/
	cp .runtime_version $(RELAY_DIST_STAGE)/
	COPYFILE_DISABLE=1 tar -czf $(RELAY_DIST_TARBALL) -C $(DIST_DIR)/staging nectere-relay
	@echo "Packaged $(TARGET_OS)/$(TARGET_ARCH) Nectere Relay bundle: $(RELAY_DIST_TARBALL)"

install-claude:
	$(MAKE) dist-claude TARGET_OS=$$(go env GOOS) TARGET_ARCH=$$(go env GOARCH)
	mkdir -p $(dir $(CLAUDE_PLUGIN_LINK))
	rm -rf $(CLAUDE_PLUGIN_LINK)
	cp -RP $(CLAUDE_DIST_STAGE) $(CLAUDE_PLUGIN_LINK)
	@echo "Installed Claude plugin bundle: $(CLAUDE_PLUGIN_LINK)"

OPENCODE_CONFIG_BASE := $(if $(OPENCODE_CONFIG_DIR),$(OPENCODE_CONFIG_DIR),$(HOME)/.config/opencode)
OPENCODE_PLUGIN_LINK ?= $(OPENCODE_CONFIG_BASE)/plugins/opencode-nectere
OPENCODE_DIST_STAGE := $(DIST_DIR)/staging/opencode-nectere
OPENCODE_DIST_TARBALL := $(DIST_DIR)/opencode-nectere-$(TARGET_OS)-$(TARGET_ARCH).tar.gz

.PHONY: opencode-agents opencode-check dist-opencode install-opencode

opencode-agents:
	GOCACHE=$(GOCACHE) go run ./cmd/opencode-gen

opencode-check:
	GOCACHE=$(GOCACHE) go run ./cmd/opencode-gen -check

dist-opencode: opencode-agents
	rm -rf $(OPENCODE_DIST_STAGE) $(OPENCODE_DIST_TARBALL)
	mkdir -p $(OPENCODE_DIST_STAGE)/bin
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/dag-runner ./cmd/dag-runner
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/dag-ctl ./cmd/dag-ctl
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/fides ./cmd/fides
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/nectere-mcp ./cmd/nectere-mcp
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/nectere-hook ./cmd/nectere-hook
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/nectere-gate-witness ./cmd/nectere-gate-witness
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/nectere-proof-verifier ./cmd/nectere-proof-verifier
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/nectere-pacer ./cmd/nectere-pacer
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/nectere-budget-treasurer ./cmd/nectere-budget-treasurer
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/nectere-liveness-detector ./cmd/nectere-liveness-detector
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/nectere-actuator ./cmd/nectere-actuator
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/nectere-mesh-broker ./cmd/nectere-mesh-broker
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/nectere-event-sentinel ./cmd/nectere-event-sentinel
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/nectere-compute ./cmd/nectere-compute
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(OPENCODE_DIST_STAGE)/bin/nectere-exec ./cmd/nectere-exec
	chmod +x $(OPENCODE_DIST_STAGE)/bin/*
	cp opencode/opencode.json opencode/AGENTS.md .runtime_version README.md $(OPENCODE_DIST_STAGE)/
	cp -R opencode/plugins opencode/agents opencode/skills opencode/commands opencode/assets $(OPENCODE_DIST_STAGE)/
	mkdir -p $(OPENCODE_DIST_STAGE)/docs
	cp -R $(BUNDLE_DOCS) docs/OPENCODE_DRIVER.md $(OPENCODE_DIST_STAGE)/docs/
	mkdir -p $(OPENCODE_DIST_STAGE)/fides && cp -R fides/testdata $(OPENCODE_DIST_STAGE)/fides/
	COPYFILE_DISABLE=1 tar -czf $(OPENCODE_DIST_TARBALL) -C $(DIST_DIR)/staging opencode-nectere
	@echo "Packaged $(TARGET_OS)/$(TARGET_ARCH) OpenCode plugin bundle: $(OPENCODE_DIST_TARBALL)"

install-opencode:
	$(MAKE) dist-opencode TARGET_OS=$$(go env GOOS) TARGET_ARCH=$$(go env GOARCH)
	mkdir -p $(dir $(OPENCODE_PLUGIN_LINK))
	rm -rf $(OPENCODE_PLUGIN_LINK)
	cp -RP $(OPENCODE_DIST_STAGE) $(OPENCODE_PLUGIN_LINK)
	@echo "Installed OpenCode plugin bundle: $(OPENCODE_PLUGIN_LINK)"
	@rm -f "$(OPENCODE_CONFIG_BASE)/plugins/nectere.ts"
	@rm -rf "$(OPENCODE_CONFIG_BASE)/plugins/nectere"
	@mkdir -p "$(OPENCODE_CONFIG_BASE)/plugins/nectere"
	@cp "$(OPENCODE_PLUGIN_LINK)/plugins/nectere.ts" "$(OPENCODE_CONFIG_BASE)/plugins/nectere/index.ts"
	@printf '%s\n' \
		'{' \
		'  "name": "nectere",' \
		'  "private": true,' \
		'  "type": "module",' \
		'  "exports": { ".": "./index.ts" }' \
		'}' > "$(OPENCODE_CONFIG_BASE)/plugins/nectere/package.json"
	@echo "Installed OpenCode V2 plugin package: $(OPENCODE_CONFIG_BASE)/plugins/nectere"
	@mkdir -p "$(OPENCODE_CONFIG_BASE)/commands" "$(OPENCODE_CONFIG_BASE)/skills"
	@cp "$(OPENCODE_PLUGIN_LINK)/commands/nectere.md" "$(OPENCODE_CONFIG_BASE)/commands/nectere.md"
	@rm -rf "$(OPENCODE_CONFIG_BASE)/skills/nectere"
	@cp -R "$(OPENCODE_PLUGIN_LINK)/skills/nectere" "$(OPENCODE_CONFIG_BASE)/skills/nectere"
	@echo "Installed OpenCode /nectere command and nectere skill"
	@if [ ! -e "$(OPENCODE_CONFIG_BASE)/opencode.json" ] && [ ! -L "$(OPENCODE_CONFIG_BASE)/opencode.json" ]; then \
		printf '%s\n' \
			'import json, os, sys' \
			'cfg_path, plugin_root = sys.argv[1], os.path.abspath(sys.argv[2])' \
			'os.makedirs(os.path.dirname(os.path.abspath(cfg_path)), exist_ok=True)' \
			'doc = {"$$schema": "https://opencode.ai/config.json", "mcp": {"servers": {"nectere": {"type": "local", "command": [os.path.join(plugin_root, "bin", "nectere-mcp")], "environment": {"NECTERE_AUTO_DAEMON": "1", "NECTERE_HOST": "opencode", "OPENCODE_NECTERE_ROOT": plugin_root, "PLUGIN_ROOT": plugin_root}}}}}' \
			'with open(cfg_path, "w", encoding="utf-8") as f:' \
			'    json.dump(doc, f, indent=2)' \
			'    f.write("\n")' \
			| python3 - "$(OPENCODE_CONFIG_BASE)/opencode.json" "$(OPENCODE_PLUGIN_LINK)"; \
		echo "Wrote OpenCode config: $(OPENCODE_CONFIG_BASE)/opencode.json"; \
	else \
		echo "Existing $(OPENCODE_CONFIG_BASE)/opencode.json left untouched. Ensure mcp.servers.nectere includes:"; \
		printf '%s\n' \
			'import json, os, sys' \
			'plugin_root = os.path.abspath(sys.argv[1])' \
			'snippet = {"mcp": {"servers": {"nectere": {"type": "local", "command": [os.path.join(plugin_root, "bin", "nectere-mcp")], "environment": {"NECTERE_AUTO_DAEMON": "1", "NECTERE_HOST": "opencode", "OPENCODE_NECTERE_ROOT": plugin_root, "PLUGIN_ROOT": plugin_root}}}}}' \
			'print(json.dumps(snippet, indent=2))' \
			| python3 - "$(OPENCODE_PLUGIN_LINK)"; \
	fi

.PHONY: validate smoke-package overlay-dev

validate: dist
	agy plugin validate --strict $(DIST_STAGE)

smoke-package: validate
	$(DIST_STAGE)/sidecars/dag_runner/dag-runner --version
	$(DIST_STAGE)/bin/dag-ctl --version
	$(DIST_STAGE)/bin/fides --version
	NECTERE_SMOKE_PLUGIN_ROOT="$(abspath $(DIST_STAGE))" GOCACHE=$(GOCACHE) go test -count=1 ./internal/mcp -run '^TestPackagedWitness(Review|PendingReviewResumesAfterRestart)$$'

OVERLAY_BINS := dag-ctl fides nectere-mcp nectere-hook nectere-gate-witness nectere-proof-verifier nectere-pacer nectere-budget-treasurer nectere-liveness-detector nectere-actuator nectere-mesh-broker nectere-event-sentinel nectere-exec nectere-compute

overlay-dev: build
	@test -n "$(OVERLAY_DIR)" || { echo "ERROR: OVERLAY_DIR is required (e.g. make overlay-dev OVERLAY_DIR=/path/to/overlay)" >&2; exit 1; }
	@test -f "$(OVERLAY_DIR)/overlay/profile.json" || { echo "ERROR: missing profile: $(OVERLAY_DIR)/overlay/profile.json" >&2; exit 1; }
	mkdir -p "$(OVERLAY_DIR)/bin" "$(OVERLAY_DIR)/sidecars/dag_runner" "$(OVERLAY_DIR)/agents"
	GOCACHE=$(GOCACHE) go run ./cmd/plugin-gen --target=overlay --profile="$(OVERLAY_DIR)/overlay/profile.json" --out="$(OVERLAY_DIR)/agents"
	cp sidecars/dag_runner/dag-runner "$(OVERLAY_DIR)/sidecars/dag_runner/dag-runner.tmp" && chmod +x "$(OVERLAY_DIR)/sidecars/dag_runner/dag-runner.tmp" && mv -f "$(OVERLAY_DIR)/sidecars/dag_runner/dag-runner.tmp" "$(OVERLAY_DIR)/sidecars/dag_runner/dag-runner"
	set -e; for b in $(OVERLAY_BINS); do \
		cp "bin/$$b" "$(OVERLAY_DIR)/bin/$$b.tmp" && chmod +x "$(OVERLAY_DIR)/bin/$$b.tmp" && mv -f "$(OVERLAY_DIR)/bin/$$b.tmp" "$(OVERLAY_DIR)/bin/$$b"; \
	done
	cp .runtime_version "$(OVERLAY_DIR)/.runtime_version"
	rm -rf "$(OVERLAY_DIR)/assets" "$(OVERLAY_DIR)/skills" "$(OVERLAY_DIR)/rules" "$(OVERLAY_DIR)/pipelines"
	cp -R assets skills rules pipelines "$(OVERLAY_DIR)/"
	python3 -c 'import json, pathlib, sys; d = pathlib.Path(sys.argv[1]); name = json.loads((d / "plugin.json").read_text()).get("name", ""); [p.write_text(p.read_text().replace("sidecar://nectere/dag_runner/", f"sidecar://{name}/dag_runner/").replace(".gemini/config/plugins/nectere/", f".gemini/config/plugins/{name}/")) for p in (d / "skills").rglob("*.md") if name and name != "nectere"]' "$(OVERLAY_DIR)"
	@echo "Staged overlay agents, assets, and binaries into $(OVERLAY_DIR)"

.PHONY: bump-version version-check

bump-version:
	@test -n "$(VERSION)" || { echo "ERROR: VERSION is required (e.g. make bump-version VERSION=1.4.0)" >&2; exit 1; }
	python3 scripts/bump-version.py --version "$(VERSION)"$(if $(OVERLAY_DIR), --overlay-dir "$(OVERLAY_DIR)")
	$(MAKE) codex-agents cursor-agents claude-agents opencode-agents
	python3 scripts/bump-version.py --check$(if $(OVERLAY_DIR), --overlay-dir "$(OVERLAY_DIR)")

version-check:
	python3 scripts/bump-version.py --check$(if $(OVERLAY_DIR), --overlay-dir "$(OVERLAY_DIR)")
