GOCACHE ?= $(HOME)/.cache/go-build
PLUGIN_LINK := $(HOME)/.gemini/config/plugins/nectere
DARWIN_ARCH ?= arm64
DIST_DIR := dist
DARWIN_STAGE := $(DIST_DIR)/staging/nectere
DARWIN_TARBALL := $(DIST_DIR)/nectere-darwin-$(DARWIN_ARCH).tar.gz

.PHONY: all build test test-race tidy install dist-darwin-arm64 dist-darwin clean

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

dist-darwin-arm64:
	$(MAKE) dist-darwin DARWIN_ARCH=arm64

dist-darwin:
	rm -rf $(DARWIN_STAGE) $(DARWIN_TARBALL)
	mkdir -p $(DARWIN_STAGE)/sidecars/dag_runner $(DARWIN_STAGE)/bin $(DARWIN_STAGE)/agents
	CGO_ENABLED=0 GOOS=darwin GOARCH=$(DARWIN_ARCH) GOCACHE=$(GOCACHE) go build -o $(DARWIN_STAGE)/sidecars/dag_runner/dag-runner ./cmd/dag-runner
	CGO_ENABLED=0 GOOS=darwin GOARCH=$(DARWIN_ARCH) GOCACHE=$(GOCACHE) go build -o $(DARWIN_STAGE)/bin/dag-ctl ./cmd/dag-ctl
	CGO_ENABLED=0 GOOS=darwin GOARCH=$(DARWIN_ARCH) GOCACHE=$(GOCACHE) go build -o $(DARWIN_STAGE)/bin/nectere-mcp ./cmd/nectere-mcp
	CGO_ENABLED=0 GOOS=darwin GOARCH=$(DARWIN_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DARWIN_STAGE)/bin/nectere-hook ./cmd/nectere-hook
	CGO_ENABLED=0 GOOS=darwin GOARCH=$(DARWIN_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DARWIN_STAGE)/bin/nectere-gate-witness ./cmd/nectere-gate-witness
	CGO_ENABLED=0 GOOS=darwin GOARCH=$(DARWIN_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DARWIN_STAGE)/bin/nectere-proof-verifier ./cmd/nectere-proof-verifier
	CGO_ENABLED=0 GOOS=darwin GOARCH=$(DARWIN_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DARWIN_STAGE)/bin/nectere-pacer ./cmd/nectere-pacer
	CGO_ENABLED=0 GOOS=darwin GOARCH=$(DARWIN_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DARWIN_STAGE)/bin/nectere-budget-treasurer ./cmd/nectere-budget-treasurer
	CGO_ENABLED=0 GOOS=darwin GOARCH=$(DARWIN_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DARWIN_STAGE)/bin/nectere-liveness-detector ./cmd/nectere-liveness-detector
	CGO_ENABLED=0 GOOS=darwin GOARCH=$(DARWIN_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DARWIN_STAGE)/bin/nectere-actuator ./cmd/nectere-actuator
	CGO_ENABLED=0 GOOS=darwin GOARCH=$(DARWIN_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DARWIN_STAGE)/bin/nectere-mesh-broker ./cmd/nectere-mesh-broker
	CGO_ENABLED=0 GOOS=darwin GOARCH=$(DARWIN_ARCH) GOCACHE=$(GOCACHE) go build -ldflags="-s -w" -o $(DARWIN_STAGE)/bin/nectere-event-sentinel ./cmd/nectere-event-sentinel
	chmod +x $(DARWIN_STAGE)/sidecars/dag_runner/dag-runner $(DARWIN_STAGE)/bin/dag-ctl $(DARWIN_STAGE)/bin/nectere-mcp $(DARWIN_STAGE)/bin/nectere-hook $(DARWIN_STAGE)/bin/nectere-gate-witness $(DARWIN_STAGE)/bin/nectere-proof-verifier $(DARWIN_STAGE)/bin/nectere-pacer $(DARWIN_STAGE)/bin/nectere-budget-treasurer $(DARWIN_STAGE)/bin/nectere-liveness-detector $(DARWIN_STAGE)/bin/nectere-actuator $(DARWIN_STAGE)/bin/nectere-mesh-broker $(DARWIN_STAGE)/bin/nectere-event-sentinel
	cp plugin.json README.md mcp_config.json hooks.json .runtime_version $(DARWIN_STAGE)/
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
		| python3 - sidecars/dag_runner/sidecar.json $(DARWIN_STAGE)/sidecars/dag_runner/sidecar.json
	cp -R assets rules skills pipelines $(DARWIN_STAGE)/
	for d in agents/*/; do \
		[ -d "$$d" ] || continue; \
		name=$$(basename "$$d"); \
		for f in agent.json config.yaml; do \
			if [ -f "$$d/$$f" ]; then \
				mkdir -p "$(DARWIN_STAGE)/agents/$$name"; \
				cp "$$d/$$f" "$(DARWIN_STAGE)/agents/$$name/$$f"; \
			fi; \
		done; \
		if [ -f "agents_portable/$$name/agent.md" ]; then \
			mkdir -p "$(DARWIN_STAGE)/agents/$$name"; \
			cp "agents_portable/$$name/agent.md" "$(DARWIN_STAGE)/agents/$$name/agent.md"; \
		elif [ -f "$$d/agent.md" ]; then \
			mkdir -p "$(DARWIN_STAGE)/agents/$$name"; \
			cp "$$d/agent.md" "$(DARWIN_STAGE)/agents/$$name/agent.md"; \
		fi; \
	done
	tar -czf $(DARWIN_TARBALL) -C $(DIST_DIR)/staging nectere
	@echo "Packaged macOS ($(DARWIN_ARCH)) Antigravity plugin bundle: $(DARWIN_TARBALL)"

clean:
	rm -rf sidecars/dag_runner/dag-runner bin/dag-ctl bin/nectere-mcp bin/nectere-hook bin/nectere-gate-witness bin/nectere-proof-verifier bin/nectere-pacer bin/nectere-budget-treasurer bin/nectere-liveness-detector bin/nectere-actuator bin/nectere-mesh-broker bin/nectere-event-sentinel $(DIST_DIR)
