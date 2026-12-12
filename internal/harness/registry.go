package harness

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
)

// Factory constructs a host Driver from Config.
type Factory func(ctx context.Context, cfg Config) (Driver, error)

var (
	registryMu sync.RWMutex
	factories  = make(map[string]Factory)
)

// NormalizeHost canonicalizes a host name or known alias ("antigravity" -> "jetski",
// "openai-codex" -> "codex", "default" -> "auto").
func NormalizeHost(raw string) string {
	switch s := strings.ToLower(strings.TrimSpace(raw)); s {
	case "", HostAuto, "default":
		return HostAuto
	case HostJetski, "antigravity", "agy":
		return HostJetski
	case HostCodex, "openai-codex":
		return HostCodex
	default:
		return s
	}
}

// Register registers a host Driver Factory under name (case-insensitive).
// Registering an empty host, "auto", or nil factory panics.
func Register(name string, f Factory) {
	canonical := NormalizeHost(name)
	if strings.TrimSpace(name) == "" || canonical == HostAuto {
		panic("harness: Register host must not be empty or \"auto\"")
	}
	if f == nil {
		panic(fmt.Sprintf("harness: Register factory for host %q is nil", canonical))
	}
	registryMu.Lock()
	factories[canonical] = f
	registryMu.Unlock()
}

// Registered returns the sorted list of currently registered host driver names.
func Registered() []string {
	registryMu.RLock()
	out := make([]string, 0, len(factories))
	for name := range factories {
		out = append(out, name)
	}
	registryMu.RUnlock()
	slices.Sort(out)
	return out
}

// ResolveHost resolves explicit ("", "auto", "jetski", "codex", or custom host)
// against NECTERE_HOST and runtime environment indicators, defaulting to HostJetski.
func ResolveHost(explicit string) string {
	return resolveHostWithLookup(explicit, os.LookupEnv)
}

func resolveHostWithLookup(explicit string, lookup func(string) (string, bool)) string {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	if req := NormalizeHost(explicit); req != HostAuto {
		return req
	}
	if envRaw, ok := lookup(EnvHost); ok {
		if envHost := NormalizeHost(envRaw); envHost != HostAuto {
			return envHost
		}
	}
	if hasAnyEnv(lookup,
		"ANTIGRAVITY_LS_ADDRESS",
		"ANTIGRAVITY_CSRF_TOKEN",
		"ANTIGRAVITY_SIDECAR_UI_TOKEN",
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR",
		"NECTERE_RUNTIME_FILE",
		"ANTIGRAVITY_DAG_RUNTIME_FILE",
	) {
		return HostJetski
	}
	if hasAnyEnv(lookup,
		"CODEX_THREAD_ID",
		"CODEX_SANDBOX",
		"CODEX_APP_SERVER_URL",
		"CODEX_CI",
		"CODEX_MANAGED_BY_NPM",
		"CODEX_HOME",
	) {
		return HostCodex
	}
	return HostJetski
}

func hasAnyEnv(lookup func(string) (string, bool), keys ...string) bool {
	for _, k := range keys {
		if v, ok := lookup(k); ok && strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

// Open resolves the target host for cfg and constructs a Driver using the
// registered Factory.
func Open(ctx context.Context, cfg Config) (Driver, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	host := resolveHostWithLookup(cfg.Host, cfg.LookupEnv)
	if NormalizeHost(cfg.Host) == HostAuto && cfg.LSClient != nil {
		if envRaw, ok := cfg.LookupEnv(EnvHost); !ok || NormalizeHost(envRaw) == HostAuto {
			host = HostJetski
		}
	}

	registryMu.RLock()
	factory := factories[host]
	available := make([]string, 0, len(factories))
	for name := range factories {
		available = append(available, name)
	}
	registryMu.RUnlock()

	if factory == nil {
		slices.Sort(available)
		return nil, fmt.Errorf("%w: %q (registered: %s)", ErrNotRegistered, host, strings.Join(available, ", "))
	}
	drv, err := factory(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if drv == nil {
		return nil, fmt.Errorf("harness: factory for host %q returned nil driver", host)
	}
	return drv, nil
}
