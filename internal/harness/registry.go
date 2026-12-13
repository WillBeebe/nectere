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
	aliases    = make(map[string]string)
)

// HostVertexMaaS identifies the Google Cloud Vertex AI Model-as-a-Service
// OpenAI-compatible host driver.
const HostVertexMaaS = "vertex-maas"

func normalizeBuiltinHost(s string) (string, bool) {
	switch s {
	case "", HostAuto, "default":
		return HostAuto, true
	case HostAntigravity, "antigravity", "agy":
		return HostAntigravity, true
	case HostCodex, "openai-codex":
		return HostCodex, true
	case HostCursor, "cursor-cli", "cursor-agent":
		return HostCursor, true
	case HostVertexMaaS, "vertexmaas", "vertex_maas", "vertex-ai-maas":
		return HostVertexMaaS, true
	case HostClaude, "claude-code", "claude-cli":
		return HostClaude, true
	case HostOpenCode, "opencode-cli":
		return HostOpenCode, true
	default:
		return s, false
	}
}

func normalizeHostLocked(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if canonical, ok := normalizeBuiltinHost(s); ok {
		return canonical
	}
	cur := s
	for i := 0; i < len(aliases); i++ {
		next, ok := aliases[cur]
		if !ok || next == "" || next == cur {
			break
		}
		if canonical, ok := normalizeBuiltinHost(next); ok {
			return canonical
		}
		cur = next
	}
	return cur
}

// NormalizeHost canonicalizes a host name or known alias ("agy" -> "antigravity",
// "openai-codex" -> "codex", "cursor-cli"/"cursor-agent" -> "cursor",
// "vertexmaas"/"vertex_maas"/"vertex-ai-maas" -> "vertex-maas",
// "claude-code"/"claude-cli" -> "claude", "opencode-cli" -> "opencode",
// "default" -> "auto", plus any alias registered via RegisterAlias).
func NormalizeHost(raw string) string {
	registryMu.RLock()
	canonical := normalizeHostLocked(raw)
	registryMu.RUnlock()
	return canonical
}

// RegisterAlias registers a case-insensitive host alias mapping to canonical
// (for example, registering a private host brand alias to HostAntigravity).
// Registering an empty/"auto"/"default" alias or canonical host, rebinding a
// built-in canonical host to a different target, or creating a cycle panics.
func RegisterAlias(alias, canonical string) {
	key := strings.ToLower(strings.TrimSpace(alias))
	if key == "" || key == HostAuto || key == "default" {
		panic("harness: RegisterAlias alias must not be empty or \"auto\"")
	}
	rawCanonical := strings.ToLower(strings.TrimSpace(canonical))
	if rawCanonical == "" {
		panic("harness: RegisterAlias canonical host must not be empty")
	}

	registryMu.Lock()
	defer registryMu.Unlock()

	target := normalizeHostLocked(rawCanonical)
	if target == HostAuto {
		panic("harness: RegisterAlias canonical host must not be \"auto\"")
	}
	if builtin, ok := normalizeBuiltinHost(key); ok {
		if builtin == target {
			return
		}
		panic(fmt.Sprintf("harness: RegisterAlias cannot rebind built-in host %q to %q", alias, canonical))
	}
	if rawCanonical == key {
		delete(aliases, key)
		return
	}
	if target == key {
		panic(fmt.Sprintf("harness: RegisterAlias(%q, %q) would create an alias cycle", alias, canonical))
	}
	aliases[key] = target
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

// ResolveHost resolves explicit ("", "auto", "antigravity", "codex", "cursor", "claude", "opencode", "vertex-maas", or custom host)
// against NECTERE_HOST and runtime environment indicators, defaulting to HostAntigravity.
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
		return HostAntigravity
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
	if hasAnyEnv(lookup,
		"CURSOR_AGENT",
		"CURSOR_CLI",
		"CURSOR_TRACE_ID",
		"CURSOR_CONFIG_DIR",
		"CURSOR_INVOKED_AS",
		"CURSOR_API_KEY",
	) {
		return HostCursor
	}
	if tp, ok := lookup("TERM_PROGRAM"); ok && strings.EqualFold(strings.TrimSpace(tp), "cursor") {
		return HostCursor
	}
	if hasAnyEnv(lookup,
		"CLAUDECODE",
		"CLAUDE_CODE_ENTRYPOINT",
		"CLAUDE_CONFIG_DIR",
		"CLAUDE_PLUGIN_ROOT",
		"CLAUDE_PLUGIN_DATA",
		"CLAUDE_CODE_SESSION_ID",
	) {
		return HostClaude
	}
	if hasAnyEnv(lookup,
		"OPENCODE",
		"OPENCODE_CONFIG",
		"OPENCODE_CONFIG_DIR",
		"OPENCODE_CONFIG_CONTENT",
		"OPENCODE_CLIENT",
		"OPENCODE_SERVER_URL",
		"OPENCODE_BIN_PATH",
	) {
		return HostOpenCode
	}
	if hasAnyEnv(lookup,
		"NECTERE_VERTEX_MAAS_ENDPOINT",
		"VERTEX_MAAS_ENDPOINT",
	) {
		return HostVertexMaaS
	}
	return HostAntigravity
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
			host = HostAntigravity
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
