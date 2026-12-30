GOCACHE ?= $(HOME)/.cache/go-build
export NECTERE_EXT_CACHE
PLUGIN_LINK := $(HOME)/.gemini/config/plugins/nectere
DARWIN_ARCH ?= arm64
TARGET_OS ?= darwin
TARGET_ARCH ?= $(DARWIN_ARCH)
DIST_DIR := dist
DIST_STAGE := $(DIST_DIR)/staging/nectere
BUNDLE_DOCS := docs/fari.md docs/fari-gateway.md docs/model-guides.md docs/model-tapers.md docs/first-swarm.md docs/agent-catalog.md docs/ecosystem.md docs/obligations.md docs/images docs/FIDES.md docs/EXTENSIONS.md docs/nectere-extension.schema.json docs/nectere-2.md
# Keep the editable public programs at the paths linked from the guide and taper manuals.
GUIDES_DIR := internal/modelguide/guides
TAPERS_DIR := internal/modeltaper/tapers
define bundle-guides
	mkdir -p $(1)/$(GUIDES_DIR)
	cp $(GUIDES_DIR)/catalog.json $(GUIDES_DIR)/*.fari $(1)/$(GUIDES_DIR)/
	mkdir -p $(1)/$(TAPERS_DIR)
	cp $(TAPERS_DIR)/catalog.json $(TAPERS_DIR)/*.fari $(1)/$(TAPERS_DIR)/
	mkdir -p $(1)/internal/recordpolicy
	cp internal/recordpolicy/recording.fari $(1)/internal/recordpolicy/
endef
DIST_TARBALL := $(DIST_DIR)/nectere-$(TARGET_OS)-$(TARGET_ARCH).tar.gz
DIST_PLATFORMS := darwin-arm64 darwin-amd64 linux-amd64 linux-arm64
DIST_ARCHIVES := $(foreach platform,$(DIST_PLATFORMS),nectere-$(platform).tar.gz codex-nectere-$(platform).tar.gz cursor-nectere-$(platform).tar.gz claude-nectere-$(platform).tar.gz claude-nectere-$(platform).mcpb opencode-nectere-$(platform).tar.gz agent-plugins-nectere-$(platform).tar.gz)

.PHONY: all build build-tui build-relay test test-runtime test-claude-tui vet-sdk test-sdk test-sdk-race vet-extcompat test-extcompat test-extcompat-race test-race dep-check depcheck itest-offline itest-live tidy install dist dist-all dist-hosts dist-host-agents dist-relay dist-checksums verify-dist-platform verify-dist-core verify-dist-hosts dist-darwin-arm64 dist-darwin clean

all: build

# Keep Fari's Go output in the build directory. Go sees the original package
# filename, which also keeps the package and executable build IDs stable.
# Modelpack merges models.lock.json .f32 replacements with schedgen's overlay.
MODELPACK_LOCK ?= models.lock.json
MODELPACK_CACHE ?= dist/.cache/models
MODELPACK_OVERLAY := $(MODELPACK_CACHE)/overlay.json
MODELPACK_OFFLINE ?=
FARI_OVERLAY := -overlay=$(MODELPACK_OVERLAY)
FARIC ?=
FARI_WIRE ?= ../fari/wire
# Compile or verify every checked-in CSS asset from its Fari 4 stylesheet source.
define run-faricss
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o internal/server/assets/styles.css internal/server/styles; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o internal/server/assets/plan.css internal/server/styles/plan; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o internal/server/assets/question_inbox.css internal/server/assets/question_inbox.fari; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o internal/server/assets/posta_invitations.css internal/server/assets/posta_invitations.fari; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2); \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o fariui/showcase-aurora.css fariui/themes/showcase.fari; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o fariui/archive.css fariui/styles/archive; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -minify -o internal/mcp/assets/base.css internal/mcp/styles/base.fari; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -minify -o internal/mcp/assets/list.css internal/mcp/styles/list.fari; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o internal/htmlexport/templates/dashboard.css internal/htmlexport/templates/dashboard.fari; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o site/style.css site/style.fari; \
	for sheet in tokens shell blueprint identity fides/identity; do \
		go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o "site/$$sheet.css" "site/$$sheet.fari"; \
	done; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o site/fides/style.css site/fides/style.fari; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o site/player/player.css site/player/player.fari; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o experiments/latent-coordination/cogito/live/style.css experiments/latent-coordination/cogito/live/style.fari; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o experiments/latent-coordination/cogito/preview/style.css experiments/latent-coordination/cogito/preview/style.fari; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o experiments/latent-coordination/cogito/continuum/web/style.css experiments/latent-coordination/cogito/continuum/web/style.fari; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o experiments/latent-coordination/cogito/continuum/lab/web/lab.css experiments/latent-coordination/cogito/continuum/lab/web/lab.fari; \
	go run ./internal/faribuild/cmd/faricss -faric "$(1)" $(2) -o experiments/latent-coordination/cogito/continuum/scale/web/style.css experiments/latent-coordination/cogito/continuum/scale/web/style.fari
endef

.PHONY: generate-fari-ui check-fari-ui
# Iterate on presentation code without refreshing the signed-stream snapshot
# or unrelated decision packages. Ordinary builds use the checked-in renderer.
generate-fari-ui check-fari-ui:
	@set -eu; \
	compiler="$(FARIC)"; \
	if [ -z "$$compiler" ]; then \
		compiler="$$(mktemp)"; trap 'rm "$$compiler"' EXIT; \
		go -C "$(FARI_WIRE)" build -mod=readonly -o "$$compiler" ./cmd/faric; \
	fi; \
	go run ./internal/faribuild/cmd/farigen -faric "$$compiler" $(if $(filter check-fari-ui,$@),-check) -v internal/server/surfaces fariui/surfaces; \
	go run ./internal/faribuild/cmd/farijs -faric "$$compiler" $(if $(filter check-fari-ui,$@),-check) -v; \
	$(call run-faricss,$$compiler,$(if $(filter check-fari-ui,$@),-check)); \
	go run ./internal/faribuild/cmd/farimotion -faric "$$compiler" $(if $(filter check-fari-ui,$@),-check); \
	go run ./internal/faribuild/cmd/farimanifest $(if $(filter check-fari-ui,$@),-check) -v

.PHONY: generate-fari sync-fari check-fari check-fari5 demo-fari5 qualify-fari5 build-mcp
# The two answered-call adapters run against reviewed runtime and policy pins.
check-fari: check-fari5 check-fari5-source
.PHONY: check-fari5-source
check-fari5-source:
	FARI_WIRE="$(abspath $(FARI_WIRE))" go test -mod=readonly -tags=fari5_integration -count=1 -run '^TestCheckedConversation$$' ./internal/faribuild
check-fari5:
	go test -mod=readonly -race -count=1 ./internal/conversation/... ./internal/turnwire ./voicecli ./cmd/nectere-voice ./internal/voicegraph/timingapi
	go test -mod=readonly -race -count=1 -run '^TestFari5' ./internal/server

demo-fari5:
	go run -mod=readonly ./internal/conversation/timing/cmd/demo

# Qualification checks the entire candidate, including compiler sources.
# Regular development checks still accept edited trees with matching pins.
qualify-fari5:
	@set -eu; \
	wire="$$(cd "$(FARI_WIRE)" && pwd -P)"; \
	pin="$$(cat internal/faribuild/testdata/fari5.commit)"; \
	check_candidate() { \
		test "$$(git -C "$$wire" rev-parse --show-prefix)" = wire/ && \
		test "$$(git -C "$$wire" rev-parse --verify HEAD)" = "$$pin" || \
			{ echo "FARI_WIRE must point to wire/ at Fari $$pin" >&2; exit 1; }; \
		changes="$$(git -C "$$wire/.." status --porcelain --untracked-files=all --ignored=matching)"; \
		test -z "$$changes" || { echo "Use a clean Fari checkout without extra files" >&2; exit 1; }; \
	}; \
	check_candidate; \
	export GOWORK=off GOPROXY=off GOFLAGS=-mod=readonly; \
	$(MAKE) check-fari FARI_WIRE="$$wire" FARIC=; \
	$(MAKE) demo-fari5 FARI_WIRE="$$wire"; \
	fixture="$$PWD/internal/reproduction/testdata/fari5"; \
	vector="$$(mktemp)"; trap 'rm -f "$$vector"' EXIT; \
	go -C "$$wire" run -mod=readonly "$$fixture/generate.go" > "$$vector"; \
	cmp "$$vector" "$$fixture/aggregate.json"; \
	go test -mod=readonly -count=1 -run '^TestFari5AggregateReceipt$$' ./internal/reproduction; \
	check_candidate; \
	echo "Qualified Fari $$pin"

# Explicit maintenance targets. Regular builds need no sibling checkout.
# Build from the same tree as the runtime snapshot to catch compiler drift.
sync-fari check-fari:
	@set -eu; \
	dir="$$(mktemp -d)"; trap 'rm -rf "$$dir"' EXIT; \
	wire="$$(cd "$(FARI_WIRE)" && pwd)"; export FARI_WIRE="$$wire"; \
	compiler="$(FARIC)"; \
	if [ -z "$$compiler" ]; then compiler="$$dir/faric"; go -C "$$wire" build -mod=readonly -o "$$compiler" ./cmd/faric; fi; \
	go run ./internal/faribuild/cmd/farisync -wire "$$wire" $(if $(filter check-fari,$@),-check); \
	$(call run-faricss,$$compiler,$(if $(filter check-fari,$@),-check)); \
	go run ./internal/faribuild/cmd/farimotion -faric "$$compiler" $(if $(filter check-fari,$@),-check); \
	go run ./internal/faribuild/cmd/farigen -faric "$$compiler" $(if $(filter check-fari,$@),-check) -v .; \
	go run ./internal/faribuild/cmd/farijs -faric "$$compiler" $(if $(filter check-fari,$@),-check) -v; \
	go run ./internal/faribuild/cmd/farimanifest $(if $(filter check-fari,$@),-check) -v; \
	go run ./internal/modelguide/cmd/guidegen -faric "$$compiler" $(if $(filter check-fari,$@),-check); \
	go run ./internal/modeltaper/cmd/tapergen -faric "$$compiler" $(if $(filter check-fari,$@),-check)

.PHONY: generate-model-guides check-model-guides
generate-model-guides check-model-guides:
	go run ./internal/modelguide/cmd/guidegen $(if $(FARIC),-faric "$(FARIC)") $(if $(filter check-model-guides,$@),-check)

.PHONY: generate-model-tapers check-model-tapers
generate-model-tapers check-model-tapers:
	go run ./internal/modeltaper/cmd/tapergen $(if $(FARIC),-faric "$(FARIC)") $(if $(filter check-model-tapers,$@),-check)

.PHONY: prepare-model-overlay verify-model-lock prepare-models verify-models
prepare-model-overlay:
	GOWORK=off GOCACHE=$(GOCACHE) go run ./cmd/nectere-modelpack resolve \
		-lock "$(MODELPACK_LOCK)" \
		-cache "$(MODELPACK_CACHE)" \
		-base-overlay internal/mcp/schedgen/overlay.json \
		-out "$(MODELPACK_OVERLAY)" \
		$(if $(filter 1 true,$(MODELPACK_OFFLINE)),-offline)

prepare-models: prepare-model-overlay

verify-model-lock:
	GOWORK=off GOCACHE=$(GOCACHE) go run ./cmd/nectere-modelpack verify -lock "$(MODELPACK_LOCK)"

verify-models: verify-model-lock

generate-fari:
	GOCACHE=$(GOCACHE) go run ./internal/modelguide/cmd/guidegen -auto $(if $(FARIC),-faric "$(FARIC)")
	GOCACHE=$(GOCACHE) go run ./internal/modeltaper/cmd/tapergen -auto $(if $(FARIC),-faric "$(FARIC)")
	GOCACHE=$(GOCACHE) go run ./internal/mcp/schedgen $(if $(FARIC),-faric "$(FARIC)")
	GOCACHE=$(GOCACHE) go run ./internal/faribuild/cmd/farigen -auto -v $(if $(FARIC),-faric "$(FARIC)") .
	$(MAKE) prepare-model-overlay

build-mcp: generate-fari
	mkdir -p bin
	GOCACHE=$(GOCACHE) go build $(FARI_OVERLAY) -o bin/nectere-mcp ./cmd/nectere-mcp

tidy:
	GOCACHE=$(GOCACHE) go mod tidy

build: build-mcp
	mkdir -p sidecars/dag_runner bin
	GOCACHE=$(GOCACHE) go build $(FARI_OVERLAY) -o sidecars/dag_runner/dag-runner ./cmd/dag-runner
	GOCACHE=$(GOCACHE) go build $(FARI_OVERLAY) -o bin/dag-ctl ./cmd/dag-ctl
	GOCACHE=$(GOCACHE) go build -o bin/fides ./cmd/fides
	GOCACHE=$(GOCACHE) go build -o bin/nectere-guides ./cmd/nectere-guides
	GOCACHE=$(GOCACHE) go build -o bin/nectere-tapers ./cmd/nectere-tapers
	GOCACHE=$(GOCACHE) go build $(FARI_OVERLAY) -o bin/nectere-fari-gateway ./cmd/nectere-fari-gateway
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-hook ./cmd/nectere-hook
	GOCACHE=$(GOCACHE) go build $(FARI_OVERLAY) -ldflags="-s -w" -o bin/nectere-ext ./cmd/nectere-ext
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-proof-verifier ./cmd/nectere-proof-verifier
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-budget-treasurer ./cmd/nectere-budget-treasurer
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-liveness-detector ./cmd/nectere-liveness-detector
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-actuator ./cmd/nectere-actuator
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-mesh-broker ./cmd/nectere-mesh-broker
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-event-sentinel ./cmd/nectere-event-sentinel
	GOCACHE=$(GOCACHE) go build $(FARI_OVERLAY) -ldflags="-s -w" -o bin/nectere-compute ./cmd/nectere-compute
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-voice ./cmd/nectere-voice
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-obligations ./cmd/nectere-obligations
	GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o bin/nectere-exec ./cmd/nectere-exec

	GOCACHE=$(GOCACHE) go run ./cmd/nectere-ext stage --root . --out .

build-tui:
	mkdir -p bin
	cd claude/tui && CGO_ENABLED=0 GOCACHE=$(abspath $(GOCACHE)) go build -trimpath -ldflags="-s -w -X main.Version=$$(tr -d '[:space:]' < ../../.runtime_version)" -o ../../bin/nectere-tui ./cmd/nectere-tui
	chmod +x bin/nectere-tui

build-relay: generate-fari
	mkdir -p bin
	CGO_ENABLED=0 GOCACHE=$(GOCACHE) go build $(FARI_OVERLAY) -trimpath -ldflags="-s -w" -o bin/nectere-relay ./cmd/nectere-relay
	chmod +x bin/nectere-relay

.PHONY: test-swarm-fast
test-swarm-fast:
	GOCACHE=$(GOCACHE) go test -short -count=1 ./internal/swarm/model ./internal/swarm/placement \
		./internal/swarm/reviewpolicy ./internal/swarm/lifecycle ./internal/swarm/resources \
		./internal/swarm/routing ./internal/swarm/lineage ./internal/swarm/views

# Targeted wake/wait race check for iterating on WakeRouter, schedule/pre-send
# guards, and MarkWait/liveness flows without inflating monolithic timeouts.
# Keep the full internal/swarm timeout bounded by sharding (or using CI shards).
.PHONY: test-swarm-wake
test-swarm-wake:
	GOCACHE=$(GOCACHE) GOWORK=off go test -mod=readonly -race -count=1 -timeout 5m ./internal/swarm/runtime
	GOCACHE=$(GOCACHE) GOWORK=off go test -mod=readonly -race -count=1 -timeout 5m -run 'Wake|MarkWait' ./internal/swarm

.PHONY: test-runtime
test-runtime:
	GOCACHE=$(GOCACHE) GOWORK=off go -C runtime vet -mod=readonly ./...
	GOCACHE=$(GOCACHE) GOWORK=off go -C runtime test -mod=readonly -count=1 ./...

.PHONY: test-claude-tui
test-claude-tui:
	GOCACHE=$(GOCACHE) GOWORK=off go -C claude/tui vet -mod=readonly ./...
	GOCACHE=$(GOCACHE) GOWORK=off go -C claude/tui test -mod=readonly -count=1 ./...

.PHONY: vet-sdk test-sdk test-sdk-race
vet-sdk:
	GOCACHE=$(GOCACHE) GOWORK=off GOPROXY=off go -C sdk vet -mod=readonly ./...

test-sdk: vet-sdk
	GOCACHE=$(GOCACHE) GOWORK=off GOPROXY=off go -C sdk test -mod=readonly -count=1 ./...

test-sdk-race:
	GOCACHE=$(GOCACHE) GOWORK=off GOPROXY=off go -C sdk test -race -mod=readonly -count=1 ./...

.PHONY: vet-extcompat test-extcompat test-extcompat-race
vet-extcompat:
	GOCACHE=$(GOCACHE) GOWORK=off go -C integration/extcompat vet -mod=readonly ./...

test-extcompat: vet-extcompat
	GOCACHE=$(GOCACHE) GOWORK=off go -C integration/extcompat test -mod=readonly -count=1 ./...

test-extcompat-race:
	GOCACHE=$(GOCACHE) GOWORK=off go -C integration/extcompat test -race -mod=readonly -count=1 ./...

.PHONY: dep-check depcheck
dep-check: vet-sdk vet-extcompat
	GOCACHE=$(GOCACHE) GOWORK=off go test -mod=readonly -count=1 ./internal/scripttools/depcheck/... ./cmd/depcheck/...
	GOCACHE=$(GOCACHE) GOWORK=off go run -mod=readonly ./cmd/depcheck --mode static

depcheck: dep-check

test: test-runtime test-claude-tui test-sdk test-extcompat
	GOCACHE=$(GOCACHE) go test -timeout 45m -v ./...

# Run before a demo that stops or kills the daemon.
.PHONY: restart-drill
restart-drill:
	GOCACHE=$(GOCACHE) go test -count=1 -run 'Restart|Recover|Replay' ./fari ./internal/swarm/... ./internal/comlinkbridge/...

test-race:
	GOCACHE=$(GOCACHE) GOWORK=off go -C runtime test -race -mod=readonly -count=1 ./...
	GOCACHE=$(GOCACHE) GOWORK=off go -C claude/tui test -race -mod=readonly -count=1 ./...
	GOCACHE=$(GOCACHE) GOWORK=off GOPROXY=off go -C sdk test -race -mod=readonly -count=1 ./...
	GOCACHE=$(GOCACHE) GOWORK=off go -C integration/extcompat test -race -mod=readonly -count=1 ./...
	GOCACHE=$(GOCACHE) go test -race -timeout 45m -v ./...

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

# Each platform shares staging, so keep platforms sequential even with -j
# while allowing each sub-make to parallelize Go builds and host packaging.
dist-all:
	rm -f "$(DIST_DIR)/SHA256SUMS"
	set -e; for platform in $(DIST_PLATFORMS); do \
		$(MAKE) dist TARGET_OS=$${platform%-*} TARGET_ARCH=$${platform#*-}; \
		$(MAKE) dist-hosts TARGET_OS=$${platform%-*} TARGET_ARCH=$${platform#*-}; \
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
	GOWORK=off GOCACHE=$(GOCACHE) go run ./cmd/nectere-ci verify-bundles "$(DIST_DIR)" "$(TARGET_OS)" "$(TARGET_ARCH)"

verify-dist-core:
	GOWORK=off GOCACHE=$(GOCACHE) go run ./cmd/nectere-ci verify-bundles --only core "$(DIST_DIR)" "$(TARGET_OS)" "$(TARGET_ARCH)"

verify-dist-hosts:
	GOWORK=off GOCACHE=$(GOCACHE) go run ./cmd/nectere-ci verify-bundles --only hosts "$(DIST_DIR)" "$(TARGET_OS)" "$(TARGET_ARCH)"

# Sequence requested host generators before Go compilation stages so tracked
# generated directories are never rewritten concurrently with Go VCS stamping
# (preserving vcs.modified=false under `make -j`).
DIST_HOST_AGENTS_USED := \
	$(if $(filter dist-codex dist-hosts,$(MAKECMDGOALS)),codex-agents) \
	$(if $(filter dist-cursor dist-hosts,$(MAKECMDGOALS)),cursor-agents) \
	$(if $(filter dist-claude dist-claude-mcpb dist-hosts,$(MAKECMDGOALS)),claude-agents) \
	$(if $(filter dist-opencode dist-hosts,$(MAKECMDGOALS)),opencode-agents)

dist-host-agents: codex-agents cursor-agents claude-agents opencode-agents

# Check an imported snapshot without regenerating profiles or fetching helpers.
# A stale inventory must remain visible even when a fresh render would fix it.
.PHONY: verify-v2-extensions
verify-v2-extensions: export GOWORK := off
verify-v2-extensions: export GOTOOLCHAIN := local
verify-v2-extensions: export GOPROXY := off
verify-v2-extensions: export GONOPROXY := none
verify-v2-extensions: export GOFLAGS := -mod=readonly
verify-v2-extensions:
	@test -d "$$NECTERE_EXT_CACHE" || { echo "Set NECTERE_EXT_CACHE to the reviewed v1/objects directory or a populated helper cache" >&2; exit 1; }
	$(MAKE) version-check
	GOCACHE=$(GOCACHE) go run ./cmd/depcheck --mode static
	$(MAKE) codex-check cursor-check claude-check opencode-check agent-plugins-check doc-counts-check
	GOCACHE=$(GOCACHE) go test -count=1 ./internal/swarm -run '^TestAgentInventory'
	@set -eu; \
		work=$$(mktemp -d); \
		trap 'rm -rf "$$work"' EXIT; \
		GOCACHE=$(GOCACHE) go build -o "$$work/nectere-ext" ./cmd/nectere-ext; \
		for platform in $(DIST_PLATFORMS); do \
			target="$${platform%-*}/$${platform#*-}"; \
			"$$work/nectere-ext" stage --offline --root . --out "$$work/$$platform" --target "$$target"; \
			"$$work/nectere-ext" verify --plugin "$$work/$$platform" --target "$$target"; \
		done

dist-hosts: dist-codex dist-cursor dist-claude dist-claude-mcpb dist-opencode dist-agent-plugins

# Core Antigravity bundle binaries built in parallel under `make -j` with
# per-command flags identical to the original sequential `dist` target.
DIST_CORE_BIN_STAGE := $(DIST_DIR)/staging/core-bin-$(TARGET_OS)-$(TARGET_ARCH)
DIST_CORE_CMDS := \
	dag-runner \
	dag-ctl \
	fides \
	nectere-guides \
	nectere-tapers \
	nectere-fari-gateway \
	nectere-mcp \
	nectere-hook \
	nectere-ext \
	nectere-proof-verifier \
	nectere-budget-treasurer \
	nectere-liveness-detector \
	nectere-actuator \
	nectere-mesh-broker \
	nectere-event-sentinel \
	nectere-compute \
	nectere-voice \
	nectere-obligations \
	nectere-exec
DIST_CORE_OVERLAY_CMDS := dag-runner dag-ctl nectere-mcp nectere-ext nectere-fari-gateway nectere-compute
DIST_CORE_STRIPPED_CMDS := \
	nectere-hook \
	nectere-ext \
	nectere-proof-verifier \
	nectere-budget-treasurer \
	nectere-liveness-detector \
	nectere-actuator \
	nectere-mesh-broker \
	nectere-event-sentinel \
	nectere-compute \
	nectere-voice \
	nectere-obligations \
	nectere-exec
DIST_CORE_TARGETS := $(addprefix $(DIST_CORE_BIN_STAGE)/,$(DIST_CORE_CMDS))
.PHONY: dist-core-bins dist-core-stage $(DIST_CORE_TARGETS)

dist-core-stage: generate-fari $(DIST_HOST_AGENTS_USED)
	rm -rf $(DIST_CORE_BIN_STAGE)
	mkdir -p $(DIST_CORE_BIN_STAGE)

$(DIST_CORE_TARGETS): $(DIST_CORE_BIN_STAGE)/%: dist-core-stage
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build$(if $(filter $*,$(DIST_CORE_OVERLAY_CMDS)), $(FARI_OVERLAY))$(if $(filter $*,$(DIST_CORE_STRIPPED_CMDS)), -ldflags="-s -w") -o $@ ./cmd/$*

dist-core-bins: $(DIST_CORE_TARGETS)
	chmod +x $(DIST_CORE_BIN_STAGE)/*

dist: dist-core-bins
	rm -rf $(DIST_STAGE) $(DIST_TARBALL)
	mkdir -p $(DIST_STAGE)/sidecars/dag_runner $(DIST_STAGE)/bin $(DIST_STAGE)/agents
	cp "$(DIST_CORE_BIN_STAGE)/dag-runner" "$(DIST_STAGE)/sidecars/dag_runner/dag-runner"
	set -e; for cmd in $(filter-out dag-runner,$(DIST_CORE_CMDS)); do \
		cp "$(DIST_CORE_BIN_STAGE)/$$cmd" "$(DIST_STAGE)/bin/$$cmd"; \
	done
	chmod +x $(DIST_STAGE)/sidecars/dag_runner/dag-runner $(DIST_STAGE)/bin/*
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
	$(call bundle-guides,$(DIST_STAGE))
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
	GOCACHE=$(GOCACHE) go run ./cmd/nectere-ext stage --root . --out $(DIST_STAGE) --target $(TARGET_OS)/$(TARGET_ARCH)
	COPYFILE_DISABLE=1 tar -czf $(DIST_TARBALL) -C $(DIST_DIR)/staging nectere
	@echo "Packaged $(TARGET_OS)/$(TARGET_ARCH) Antigravity plugin bundle: $(DIST_TARBALL)"

clean:
	rm -f bin/fides bin/nectere-guides bin/nectere-tapers bin/nectere-fari-gateway
	rm -rf sidecars/dag_runner/dag-runner bin/dag-ctl bin/nectere-mcp bin/nectere-hook bin/nectere-ext bin/nectere-gate-witness bin/nectere-proof-verifier bin/nectere-pacer bin/nectere-budget-treasurer bin/nectere-liveness-detector bin/nectere-actuator bin/nectere-mesh-broker bin/nectere-event-sentinel bin/nectere-exec bin/nectere-compute bin/nectere-obligations bin/nectere-voice bin/nectere-relay bin/nectere-tui $(DIST_DIR)

# Shared trimmed binaries for Codex, Cursor, Claude, Claude MCPB, and OpenCode.
# Phony so each Make invocation builds once for its current revision, platform,
# toolchain, and flags without reusing stale outputs across invocations.
DIST_COMMON_CMDS := \
	dag-runner \
	dag-ctl \
	fides \
	nectere-guides \
	nectere-tapers \
	nectere-fari-gateway \
	nectere-mcp \
	nectere-hook \
	nectere-ext \
	nectere-proof-verifier \
	nectere-budget-treasurer \
	nectere-liveness-detector \
	nectere-actuator \
	nectere-mesh-broker \
	nectere-event-sentinel \
	nectere-compute \
	nectere-voice \
	nectere-obligations \
	nectere-exec
DIST_COMMON_BIN_STAGE := $(DIST_DIR)/staging/common-bin-$(TARGET_OS)-$(TARGET_ARCH)
DIST_COMMON_GO_BUILD_FLAGS := -trimpath -ldflags="-s -w"
MCPB_BIN_EXT := $(if $(filter windows,$(TARGET_OS)),.exe,)

DIST_COMMON_TARGETS := $(addprefix $(DIST_COMMON_BIN_STAGE)/,$(DIST_COMMON_CMDS))
.PHONY: dist-common-bins dist-common-stage $(DIST_COMMON_TARGETS)

dist-common-bins: $(DIST_COMMON_TARGETS)
	chmod +x $(DIST_COMMON_BIN_STAGE)/*

dist-common-stage: generate-fari $(DIST_HOST_AGENTS_USED)
	rm -rf $(DIST_COMMON_BIN_STAGE)
	mkdir -p $(DIST_COMMON_BIN_STAGE)

$(DIST_COMMON_TARGETS): $(DIST_COMMON_BIN_STAGE)/%: dist-common-stage
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build $(FARI_OVERLAY) $(DIST_COMMON_GO_BUILD_FLAGS) -o $@ ./cmd/$*

CODEX_DIST_STAGE := $(DIST_DIR)/staging/codex-nectere
CODEX_DIST_TARBALL := $(DIST_DIR)/codex-nectere-$(TARGET_OS)-$(TARGET_ARCH).tar.gz

.PHONY: codex-agents codex-check doc-counts-check dist-codex install-codex

codex-agents:
	GOCACHE=$(GOCACHE) go run ./cmd/codex-gen

codex-check:
	GOCACHE=$(GOCACHE) go run ./cmd/codex-gen -check

doc-counts-check:
	GOCACHE=$(GOCACHE) go test -count=1 ./internal/mcp -run 'TestDocCountsMatchRegistry'

dist-codex: codex-agents dist-common-bins
	rm -rf $(CODEX_DIST_STAGE) $(CODEX_DIST_TARBALL)
	mkdir -p $(CODEX_DIST_STAGE)/bin
	set -e; for cmd in $(DIST_COMMON_CMDS); do \
		cp "$(DIST_COMMON_BIN_STAGE)/$$cmd" "$(CODEX_DIST_STAGE)/bin/$$cmd"; \
	done
	chmod +x $(CODEX_DIST_STAGE)/bin/*
	cp codex/plugin.json codex/.mcp.json codex/hooks.json codex/AGENTS.md .runtime_version README.md $(CODEX_DIST_STAGE)/
	cp -R codex/.codex-plugin codex/skills codex/agents $(CODEX_DIST_STAGE)/
	mkdir -p $(CODEX_DIST_STAGE)/docs
	cp -R $(BUNDLE_DOCS) docs/CODEX_DRIVER.md $(CODEX_DIST_STAGE)/docs/
	$(call bundle-guides,$(CODEX_DIST_STAGE))
	mkdir -p $(CODEX_DIST_STAGE)/fides && cp -R fides/testdata $(CODEX_DIST_STAGE)/fides/
	GOCACHE=$(GOCACHE) go run ./cmd/nectere-ext stage --root . --out $(CODEX_DIST_STAGE) --target $(TARGET_OS)/$(TARGET_ARCH)
	COPYFILE_DISABLE=1 tar -czf $(CODEX_DIST_TARBALL) -C $(DIST_DIR)/staging codex-nectere
	@echo "Packaged $(TARGET_OS)/$(TARGET_ARCH) Codex plugin bundle: $(CODEX_DIST_TARBALL)"

install-codex:
	$(MAKE) dist-codex TARGET_OS=$$(go env GOOS) TARGET_ARCH=$$(go env GOARCH)
	GOWORK=off GOCACHE=$(GOCACHE) go run ./cmd/nectere-ci install-codex "$(CODEX_DIST_STAGE)" "$(CODEX_PLUGIN_LINK)"

CURSOR_PLUGIN_LINK ?= $(if $(CURSOR_CONFIG_DIR),$(CURSOR_CONFIG_DIR)/plugins/local/cursor-nectere,$(HOME)/.cursor/plugins/local/cursor-nectere)
CURSOR_DIST_STAGE := $(DIST_DIR)/staging/cursor-nectere
CURSOR_DIST_TARBALL := $(DIST_DIR)/cursor-nectere-$(TARGET_OS)-$(TARGET_ARCH).tar.gz

.PHONY: cursor-agents cursor-check dist-cursor install-cursor

cursor-agents:
	GOCACHE=$(GOCACHE) go run ./cmd/cursor-gen

cursor-check:
	GOCACHE=$(GOCACHE) go run ./cmd/cursor-gen -check

dist-cursor: cursor-agents dist-common-bins
	rm -rf $(CURSOR_DIST_STAGE) $(CURSOR_DIST_TARBALL)
	mkdir -p $(CURSOR_DIST_STAGE)/bin
	set -e; for cmd in $(DIST_COMMON_CMDS); do \
		cp "$(DIST_COMMON_BIN_STAGE)/$$cmd" "$(CURSOR_DIST_STAGE)/bin/$$cmd"; \
	done
	chmod +x $(CURSOR_DIST_STAGE)/bin/*
	cp cursor/.mcp.json .runtime_version README.md $(CURSOR_DIST_STAGE)/
	cp -R cursor/.cursor-plugin cursor/hooks cursor/rules cursor/skills cursor/agents cursor/assets $(CURSOR_DIST_STAGE)/
	mkdir -p $(CURSOR_DIST_STAGE)/docs
	cp -R $(BUNDLE_DOCS) docs/CURSOR_DRIVER.md $(CURSOR_DIST_STAGE)/docs/
	$(call bundle-guides,$(CURSOR_DIST_STAGE))
	mkdir -p $(CURSOR_DIST_STAGE)/fides && cp -R fides/testdata $(CURSOR_DIST_STAGE)/fides/
	GOCACHE=$(GOCACHE) go run ./cmd/nectere-ext stage --root . --out $(CURSOR_DIST_STAGE) --target $(TARGET_OS)/$(TARGET_ARCH)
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

dist-claude: claude-agents dist-common-bins
	rm -rf $(CLAUDE_DIST_STAGE) $(CLAUDE_DIST_TARBALL)
	mkdir -p $(CLAUDE_DIST_STAGE)/bin
	set -e; for cmd in $(DIST_COMMON_CMDS); do \
		cp "$(DIST_COMMON_BIN_STAGE)/$$cmd" "$(CLAUDE_DIST_STAGE)/bin/$$cmd$(MCPB_BIN_EXT)"; \
	done
	cd claude/tui && CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(abspath $(GOCACHE)) go build -trimpath -ldflags="-s -w -X main.Version=$$(tr -d '[:space:]' < ../../.runtime_version)" -o $(abspath $(CLAUDE_DIST_STAGE))/bin/nectere-tui$(MCPB_BIN_EXT) ./cmd/nectere-tui
	chmod +x $(CLAUDE_DIST_STAGE)/bin/*
	cp claude/.mcp.json claude/claude_desktop_config.example.json .runtime_version README.md $(CLAUDE_DIST_STAGE)/
	cp -R claude/.claude-plugin claude/hooks claude/skills claude/agents claude/assets $(CLAUDE_DIST_STAGE)/
	mkdir -p $(CLAUDE_DIST_STAGE)/docs
	cp -R $(BUNDLE_DOCS) docs/CLAUDE_DRIVER.md $(CLAUDE_DIST_STAGE)/docs/
	$(call bundle-guides,$(CLAUDE_DIST_STAGE))
	mkdir -p $(CLAUDE_DIST_STAGE)/fides && cp -R fides/testdata $(CLAUDE_DIST_STAGE)/fides/
	GOCACHE=$(GOCACHE) go run ./cmd/nectere-ext stage --root . --out $(CLAUDE_DIST_STAGE) --target $(TARGET_OS)/$(TARGET_ARCH)
	COPYFILE_DISABLE=1 tar -czf $(CLAUDE_DIST_TARBALL) -C $(DIST_DIR)/staging claude-nectere
	@echo "Packaged $(TARGET_OS)/$(TARGET_ARCH) Claude plugin bundle: $(CLAUDE_DIST_TARBALL)"

dist-claude-mcpb: claude-agents dist-common-bins
	rm -rf $(CLAUDE_MCPB_STAGE) $(CLAUDE_MCPB_FILE)
	mkdir -p $(CLAUDE_MCPB_STAGE)/bin
	set -e; for cmd in $(DIST_COMMON_CMDS); do \
		cp "$(DIST_COMMON_BIN_STAGE)/$$cmd" "$(CLAUDE_MCPB_STAGE)/bin/$$cmd$(MCPB_BIN_EXT)"; \
	done
	chmod +x $(CLAUDE_MCPB_STAGE)/bin/*
	cp claude/mcpb/manifest.json $(CLAUDE_MCPB_STAGE)/manifest.json
	cp .runtime_version README.md $(CLAUDE_MCPB_STAGE)/
	cp -R claude/assets claude/skills claude/agents $(CLAUDE_MCPB_STAGE)/
	mkdir -p $(CLAUDE_MCPB_STAGE)/docs
	cp -R $(BUNDLE_DOCS) $(CLAUDE_MCPB_STAGE)/docs/
	$(call bundle-guides,$(CLAUDE_MCPB_STAGE))
	mkdir -p $(CLAUDE_MCPB_STAGE)/fides && cp -R fides/testdata $(CLAUDE_MCPB_STAGE)/fides/
	GOCACHE=$(GOCACHE) go run ./cmd/nectere-ext stage --root . --out $(CLAUDE_MCPB_STAGE) --target $(TARGET_OS)/$(TARGET_ARCH)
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

dist-relay: generate-fari
	rm -rf $(RELAY_DIST_STAGE) $(RELAY_DIST_TARBALL)
	mkdir -p $(RELAY_DIST_STAGE)/bin $(RELAY_DIST_STAGE)/deploy/relay $(RELAY_DIST_STAGE)/docs
	CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) go build $(FARI_OVERLAY) -trimpath -ldflags="-s -w" -o $(RELAY_DIST_STAGE)/bin/nectere-relay ./cmd/nectere-relay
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

AGENT_PLUGINS_STAGE := $(DIST_DIR)/staging/agent-plugins-nectere
AGENT_PLUGINS_TARBALL := $(DIST_DIR)/agent-plugins-nectere-$(TARGET_OS)-$(TARGET_ARCH).tar.gz

.PHONY: agent-plugins agent-plugins-check dist-agent-plugins
agent-plugins:
	GOCACHE=$(GOCACHE) go run ./cmd/plugin-gen --target=agent-plugins --out=agent-plugins

agent-plugins-check:
	GOCACHE=$(GOCACHE) go run ./cmd/plugin-gen --target=agent-plugins --out=agent-plugins --check

dist-agent-plugins: dist-common-bins
	rm -rf $(AGENT_PLUGINS_STAGE) $(AGENT_PLUGINS_TARBALL)
	mkdir -p $(AGENT_PLUGINS_STAGE)/bin
	GOCACHE=$(GOCACHE) go run ./cmd/plugin-gen --target=agent-plugins --out=$(AGENT_PLUGINS_STAGE)
	set -e; for cmd in $(DIST_COMMON_CMDS); do \
		cp "$(DIST_COMMON_BIN_STAGE)/$$cmd" "$(AGENT_PLUGINS_STAGE)/bin/$$cmd"; \
	done
	chmod +x $(AGENT_PLUGINS_STAGE)/bin/*
	cp .runtime_version README.md $(AGENT_PLUGINS_STAGE)/
	mkdir -p $(AGENT_PLUGINS_STAGE)/docs
	cp -R $(BUNDLE_DOCS) docs/AGENT_PLUGINS.md $(AGENT_PLUGINS_STAGE)/docs/
	$(call bundle-guides,$(AGENT_PLUGINS_STAGE))
	mkdir -p $(AGENT_PLUGINS_STAGE)/fides && cp -R fides/testdata $(AGENT_PLUGINS_STAGE)/fides/
	GOCACHE=$(GOCACHE) go run ./cmd/nectere-ext stage --root . --out $(AGENT_PLUGINS_STAGE) --target $(TARGET_OS)/$(TARGET_ARCH)
	COPYFILE_DISABLE=1 tar -czf $(AGENT_PLUGINS_TARBALL) -C $(DIST_DIR)/staging agent-plugins-nectere
	@echo "Packaged $(TARGET_OS)/$(TARGET_ARCH) Agent Plugins bundle: $(AGENT_PLUGINS_TARBALL)"

OPENCODE_CONFIG_BASE := $(if $(OPENCODE_CONFIG_DIR),$(OPENCODE_CONFIG_DIR),$(HOME)/.config/opencode)
OPENCODE_PLUGIN_LINK ?= $(OPENCODE_CONFIG_BASE)/plugins/opencode-nectere
OPENCODE_DIST_STAGE := $(DIST_DIR)/staging/opencode-nectere
OPENCODE_DIST_TARBALL := $(DIST_DIR)/opencode-nectere-$(TARGET_OS)-$(TARGET_ARCH).tar.gz

.PHONY: opencode-agents opencode-check dist-opencode install-opencode

opencode-agents:
	GOCACHE=$(GOCACHE) go run ./cmd/opencode-gen

opencode-check:
	GOCACHE=$(GOCACHE) go run ./cmd/opencode-gen -check

dist-opencode: opencode-agents dist-common-bins
	rm -rf $(OPENCODE_DIST_STAGE) $(OPENCODE_DIST_TARBALL)
	mkdir -p $(OPENCODE_DIST_STAGE)/bin
	set -e; for cmd in $(DIST_COMMON_CMDS); do \
		cp "$(DIST_COMMON_BIN_STAGE)/$$cmd" "$(OPENCODE_DIST_STAGE)/bin/$$cmd"; \
	done
	chmod +x $(OPENCODE_DIST_STAGE)/bin/*
	cp opencode/opencode.json opencode/AGENTS.md .runtime_version README.md $(OPENCODE_DIST_STAGE)/
	cp -R opencode/plugins opencode/agents opencode/skills opencode/commands opencode/assets $(OPENCODE_DIST_STAGE)/
	mkdir -p $(OPENCODE_DIST_STAGE)/docs
	cp -R $(BUNDLE_DOCS) docs/OPENCODE_DRIVER.md $(OPENCODE_DIST_STAGE)/docs/
	$(call bundle-guides,$(OPENCODE_DIST_STAGE))
	mkdir -p $(OPENCODE_DIST_STAGE)/fides && cp -R fides/testdata $(OPENCODE_DIST_STAGE)/fides/
	GOCACHE=$(GOCACHE) go run ./cmd/nectere-ext stage --root . --out $(OPENCODE_DIST_STAGE) --target $(TARGET_OS)/$(TARGET_ARCH)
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
			'doc = {"$$schema": "https://opencode.ai/config.json", "mcp": {"servers": {"nectere": {"type": "local", "command": [os.path.join(plugin_root, "bin", "nectere-mcp")], "disabled": False, "environment": {"NECTERE_AUTO_DAEMON": "1", "NECTERE_HOST": "opencode", "OPENCODE_NECTERE_ROOT": plugin_root, "PLUGIN_ROOT": plugin_root}}}}}' \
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
			'snippet = {"mcp": {"servers": {"nectere": {"type": "local", "command": [os.path.join(plugin_root, "bin", "nectere-mcp")], "disabled": False, "environment": {"NECTERE_AUTO_DAEMON": "1", "NECTERE_HOST": "opencode", "OPENCODE_NECTERE_ROOT": plugin_root, "PLUGIN_ROOT": plugin_root}}}}}' \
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
	NECTERE_SMOKE_PLUGIN_ROOT="$(abspath $(DIST_STAGE))" GOCACHE=$(GOCACHE) go test -count=1 ./internal/mcp -run '^TestPackaged(Fari5Conversation|Witness(Review|PendingReviewResumesAfterRestart)|BrokeredVerifyWorkerLaunchAndRestart)$$'

OVERLAY_BINS := dag-ctl fides nectere-guides nectere-tapers nectere-fari-gateway nectere-ext nectere-mcp nectere-hook nectere-gate-witness nectere-proof-verifier nectere-pacer nectere-budget-treasurer nectere-liveness-detector nectere-actuator nectere-mesh-broker nectere-event-sentinel nectere-exec nectere-compute nectere-obligations nectere-voice

overlay-dev: build
	@test -n "$(OVERLAY_DIR)" || { echo "ERROR: OVERLAY_DIR is required (e.g. make overlay-dev OVERLAY_DIR=/path/to/overlay)" >&2; exit 1; }
	@test -f "$(OVERLAY_DIR)/overlay/profile.json" || { echo "ERROR: missing profile: $(OVERLAY_DIR)/overlay/profile.json" >&2; exit 1; }
	mkdir -p "$(OVERLAY_DIR)/bin" "$(OVERLAY_DIR)/sidecars/dag_runner" "$(OVERLAY_DIR)/agents"
	GOCACHE=$(GOCACHE) go run ./cmd/plugin-gen --target=overlay --profile="$(OVERLAY_DIR)/overlay/profile.json" --out="$(OVERLAY_DIR)/agents"
	cp sidecars/dag_runner/dag-runner "$(OVERLAY_DIR)/sidecars/dag_runner/dag-runner.tmp" && chmod +x "$(OVERLAY_DIR)/sidecars/dag_runner/dag-runner.tmp" && mv -f "$(OVERLAY_DIR)/sidecars/dag_runner/dag-runner.tmp" "$(OVERLAY_DIR)/sidecars/dag_runner/dag-runner"
	set -e; for b in $(OVERLAY_BINS); do \
		cp "bin/$$b" "$(OVERLAY_DIR)/bin/$$b.tmp" && chmod +x "$(OVERLAY_DIR)/bin/$$b.tmp" && mv -f "$(OVERLAY_DIR)/bin/$$b.tmp" "$(OVERLAY_DIR)/bin/$$b"; \
	done
	cp .runtime_version extensions.lock.json "$(OVERLAY_DIR)/"
	cp -R extensions "$(OVERLAY_DIR)/"
	rm -rf "$(OVERLAY_DIR)/assets" "$(OVERLAY_DIR)/skills" "$(OVERLAY_DIR)/rules" "$(OVERLAY_DIR)/pipelines"
	cp -R assets skills rules pipelines "$(OVERLAY_DIR)/"
	python3 -c 'import json, pathlib, sys; d = pathlib.Path(sys.argv[1]); name = json.loads((d / "plugin.json").read_text()).get("name", ""); [p.write_text(p.read_text().replace("sidecar://nectere/dag_runner/", f"sidecar://{name}/dag_runner/").replace(".gemini/config/plugins/nectere/", f".gemini/config/plugins/{name}/")) for p in (d / "skills").rglob("*.md") if name and name != "nectere"]' "$(OVERLAY_DIR)"
	@echo "Staged overlay agents, assets, and binaries into $(OVERLAY_DIR)"

# Separate stock and enhanced voice distributions (zero core build dependency on voice/).
VOICE_STOCK_DIR ?= $(DIST_DIR)/voice/stock/$(TARGET_OS)-$(TARGET_ARCH)
VOICE_ENHANCED_DIR ?= $(DIST_DIR)/voice/enhanced/$(TARGET_OS)-$(TARGET_ARCH)
ENHANCED_DIST_DIR ?= $(DIST_DIR)/enhanced
VOICE_GOWORK ?= off
VOICE_GOWORK_EFFECTIVE = $(if $(filter off auto,$(VOICE_GOWORK)),$(VOICE_GOWORK),$(abspath $(VOICE_GOWORK)))
VOICE_RESOLUTION_MODE ?= $(if $(filter off,$(VOICE_GOWORK)),standalone,staging-workspace)
BUNDLE_HOST ?= nectere
STOCK_ARCHIVE ?= $(DIST_DIR)/$(BUNDLE_HOST)-$(TARGET_OS)-$(TARGET_ARCH).tar.gz
VOICE_BIN ?= $(VOICE_ENHANCED_DIR)/nectere-voice
VOICE_MANIFEST ?= $(VOICE_ENHANCED_DIR)/manifest.json

.PHONY: build-voice-stock build-voice-enhanced verify-voice-manifest assemble-dist-enhanced verify-dist-enhanced smoke-voice-bundle

build-voice-stock:
	mkdir -p "$(VOICE_STOCK_DIR)"
	GOWORK=off CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) \
		go build -mod=readonly -trimpath -ldflags="-s -w" -o "$(VOICE_STOCK_DIR)/nectere-voice" ./cmd/nectere-voice
	chmod +x "$(VOICE_STOCK_DIR)/nectere-voice"
	GOWORK=off GOCACHE=$(GOCACHE) go run -mod=readonly ./cmd/nectere-ci voice-manifest \
		--bin "$(VOICE_STOCK_DIR)/nectere-voice" \
		--out "$(VOICE_STOCK_DIR)/manifest.json" \
		--flavor stock \
		--os "$(TARGET_OS)" \
		--arch "$(TARGET_ARCH)" \
		--resolution-mode standalone

build-voice-enhanced:
	mkdir -p "$(VOICE_ENHANCED_DIR)"
	GOWORK="$(VOICE_GOWORK_EFFECTIVE)" CGO_ENABLED=0 GOOS=$(TARGET_OS) GOARCH=$(TARGET_ARCH) GOCACHE=$(GOCACHE) \
		go -C voice build -mod=readonly -trimpath -ldflags="-s -w" -o "$(abspath $(VOICE_ENHANCED_DIR))/nectere-voice" ./cmd/nectere-voice
	chmod +x "$(VOICE_ENHANCED_DIR)/nectere-voice"
	GOWORK=off GOCACHE=$(GOCACHE) go run -mod=readonly ./cmd/nectere-ci voice-manifest \
		--bin "$(VOICE_ENHANCED_DIR)/nectere-voice" \
		--out "$(VOICE_ENHANCED_DIR)/manifest.json" \
		--flavor enhanced \
		--os "$(TARGET_OS)" \
		--arch "$(TARGET_ARCH)" \
		--resolution-mode "$(VOICE_RESOLUTION_MODE)"

verify-voice-manifest:
	GOWORK=off GOCACHE=$(GOCACHE) go run -mod=readonly ./cmd/nectere-ci voice-manifest \
		--bin "$(VOICE_BIN)" \
		--verify "$(VOICE_MANIFEST)"

# Consumes an already-built stock tarball plus a separately verified optional
# nectere-voice binary and versioned manifest; never compiles voice/ or core.
assemble-dist-enhanced:
	@test -f "$(STOCK_ARCHIVE)" || { echo "ERROR: missing STOCK_ARCHIVE=$(STOCK_ARCHIVE)" >&2; exit 1; }
	@test -f "$(VOICE_BIN)" || { echo "ERROR: missing VOICE_BIN=$(VOICE_BIN)" >&2; exit 1; }
	@test -f "$(VOICE_MANIFEST)" || { echo "ERROR: missing VOICE_MANIFEST=$(VOICE_MANIFEST)" >&2; exit 1; }
	mkdir -p "$(ENHANCED_DIST_DIR)"
	GOWORK=off GOCACHE=$(GOCACHE) go run -mod=readonly ./cmd/nectere-ci assemble-enhanced \
		--stock-archive "$(STOCK_ARCHIVE)" \
		--host "$(BUNDLE_HOST)" \
		--voice-bin "$(VOICE_BIN)" \
		--voice-manifest "$(VOICE_MANIFEST)" \
		--out "$(ENHANCED_DIST_DIR)/$(BUNDLE_HOST)-$(TARGET_OS)-$(TARGET_ARCH).tar.gz"
	cp "$(VOICE_MANIFEST)" "$(ENHANCED_DIST_DIR)/nectere-voice-$(TARGET_OS)-$(TARGET_ARCH).manifest.json"
	(cd "$(ENHANCED_DIST_DIR)" && \
		if command -v sha256sum >/dev/null 2>&1; then \
			LC_ALL=C sha256sum *.tar.gz *.manifest.json; \
		else \
			LC_ALL=C shasum -a 256 *.tar.gz *.manifest.json; \
		fi) > "$(ENHANCED_DIST_DIR)/SHA256SUMS.tmp" && mv "$(ENHANCED_DIST_DIR)/SHA256SUMS.tmp" "$(ENHANCED_DIST_DIR)/SHA256SUMS"

verify-dist-enhanced:
	GOWORK=off GOCACHE=$(GOCACHE) go run -mod=readonly ./cmd/nectere-ci verify-bundles \
		--host "$(BUNDLE_HOST)" \
		--voice-flavor enhanced \
		--voice-manifest "$(VOICE_MANIFEST)" \
		"$(ENHANCED_DIST_DIR)" "$(TARGET_OS)" "$(TARGET_ARCH)"

smoke-voice-bundle:
	@test -n "$(NECTERE_SMOKE_PLUGIN_ROOT)" || { echo "ERROR: NECTERE_SMOKE_PLUGIN_ROOT is required" >&2; exit 1; }
	NECTERE_SMOKE_PLUGIN_ROOT="$(NECTERE_SMOKE_PLUGIN_ROOT)" \
		NECTERE_SMOKE_VOICE_FLAVOR="$(or $(NECTERE_SMOKE_VOICE_FLAVOR),stock)" \
		GOWORK=off GOCACHE=$(GOCACHE) go test -mod=readonly -v -count=1 ./internal/mcp \
		-run '^TestPackaged(Fari5Conversation|VoiceFlavorAndMissingCapability)$$'

.PHONY: bump-version version-check

bump-version:
	@test -n "$(VERSION)" || { echo "ERROR: VERSION is required (e.g. make bump-version VERSION=1.4.0)" >&2; exit 1; }
	GOWORK=off GOCACHE=$(GOCACHE) go run ./cmd/nectere-ci bump-version --version "$(VERSION)"$(if $(OVERLAY_DIR), --overlay-dir "$(OVERLAY_DIR)")
	$(MAKE) codex-agents cursor-agents claude-agents opencode-agents agent-plugins
	GOWORK=off GOCACHE=$(GOCACHE) go run ./cmd/nectere-ci bump-version --check$(if $(OVERLAY_DIR), --overlay-dir "$(OVERLAY_DIR)")

version-check:
	GOWORK=off GOCACHE=$(GOCACHE) go run ./cmd/nectere-ci bump-version --check$(if $(OVERLAY_DIR), --overlay-dir "$(OVERLAY_DIR)")
