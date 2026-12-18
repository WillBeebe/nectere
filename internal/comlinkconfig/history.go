package comlinkconfig

import (
	"fmt"
	"maps"
	"os"
	"strings"
)

const (
	// EnvHistoryEnabled enables or disables shared run history sync over Comlink.
	// Defaults to enabled whenever Comlink is configured with a registry or history/workspace peers.
	EnvHistoryEnabled = "NECTERE_COMLINK_HISTORY_ENABLED"
	// EnvHistoryRole selects "leaf" (default) or "registry" (durable central store).
	EnvHistoryRole = "NECTERE_COMLINK_HISTORY_ROLE"
	// EnvHistoryRegistry optionally pins a central registry peer ("<peer128>[=<pubhex>]").
	EnvHistoryRegistry = "NECTERE_COMLINK_HISTORY_REGISTRY"
	// EnvHistoryPeers optionally overrides the allowed peer list for run history sync
	// (defaults to historyRegistry ∪ workspacePeers ∪ allowedOperators).
	EnvHistoryPeers = "NECTERE_COMLINK_HISTORY_PEERS"

	EnvHistoryDetailPeers = "NECTERE_COMLINK_HISTORY_DETAIL_PEERS"
	EnvHistoryRelayPeers  = "NECTERE_COMLINK_HISTORY_RELAY_PEERS"
	HistoryRoleLeaf       = "leaf"
	HistoryRoleRegistry   = "registry"
)

// RunHistoryConfig captures parsed shared run history settings.
type RunHistoryConfig struct {
	Export            HistoryExportPolicy
	Enabled           bool
	Role              string
	RegistryPeer      string
	RegistryPin       string
	ExplicitPeers     map[string]string
	HasExplicitPeers  bool
	HasExplicitConfig bool
}

func isEnvExplicitlyFalse(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "0", "false", "no", "off":
		return true
	default:
		return false
	}
}

// RunHistoryConfigFromEnv reads optional NECTERE_COMLINK_HISTORY_* settings.
func RunHistoryConfigFromEnv() (RunHistoryConfig, error) {
	cfg := RunHistoryConfig{
		Enabled:       true,
		Role:          HistoryRoleLeaf,
		ExplicitPeers: make(map[string]string),
	}
	if raw := strings.TrimSpace(os.Getenv(EnvHistoryEnabled)); raw != "" {
		cfg.Enabled = !isEnvExplicitlyFalse(raw)
	}
	if raw := strings.ToLower(strings.TrimSpace(os.Getenv(EnvHistoryRole))); raw != "" {
		switch raw {
		case HistoryRoleLeaf, HistoryRoleRegistry:
			cfg.Role = raw
			if raw == HistoryRoleRegistry {
				cfg.HasExplicitConfig = true
			}
		default:
			return cfg, fmt.Errorf("invalid %s %q (want %q or %q)", EnvHistoryRole, raw, HistoryRoleLeaf, HistoryRoleRegistry)
		}
	}
	if raw := strings.TrimSpace(os.Getenv(EnvHistoryRegistry)); raw != "" {
		parsed, err := ParsePeerAllowlist(raw, EnvHistoryRegistry)
		if err != nil {
			return cfg, err
		}
		if len(parsed) > 1 {
			return cfg, fmt.Errorf("invalid %s: expected at most one peer", EnvHistoryRegistry)
		}
		for peerNum, pin := range parsed {
			cfg.RegistryPeer = peerNum
			cfg.RegistryPin = pin
			cfg.HasExplicitConfig = true
		}
	}
	if raw := strings.TrimSpace(os.Getenv(EnvHistoryPeers)); raw != "" {
		parsed, err := ParsePeerAllowlist(raw, EnvHistoryPeers)
		if err != nil {
			return cfg, err
		}
		cfg.ExplicitPeers = parsed
		cfg.HasExplicitPeers = true
		cfg.HasExplicitConfig = true
	}
	policy, err := historyExportPolicyFromEnv()
	cfg.Export = policy
	return cfg, err
}

// HistoryExportPolicy only narrows the authenticated history peer set. Nil
// keeps the original v1 behavior. An explicit empty set grants nobody access.
type HistoryExportPolicy struct {
	DetailPeers map[string]bool
	RelayPeers  map[string]bool
}

func (p HistoryExportPolicy) Clone() HistoryExportPolicy {
	return HistoryExportPolicy{DetailPeers: maps.Clone(p.DetailPeers), RelayPeers: maps.Clone(p.RelayPeers)}
}

func historyExportPolicyFromEnv() (HistoryExportPolicy, error) {
	parse := func(key string) (map[string]bool, error) {
		raw, set := os.LookupEnv(key)
		if !set {
			return nil, nil
		}
		permitted := make(map[string]bool)
		if strings.TrimSpace(raw) == "" {
			return permitted, nil
		}
		for _, field := range strings.Split(raw, ",") {
			peer := strings.TrimSpace(field)
			if !numberBase36Regex.MatchString(peer) {
				return nil, fmt.Errorf("%s requires comma-separated Comlink peer numbers", key)
			}
			permitted[peer] = true
		}
		return permitted, nil
	}
	detail, err := parse(EnvHistoryDetailPeers)
	if err != nil {
		return HistoryExportPolicy{}, err
	}
	relay, err := parse(EnvHistoryRelayPeers)
	return HistoryExportPolicy{DetailPeers: detail, RelayPeers: relay}, err
}

func (p HistoryExportPolicy) Detail(peer string) bool {
	return p.DetailPeers == nil || p.DetailPeers[peer]
}

func (p HistoryExportPolicy) Relay(peer string) bool {
	return p.RelayPeers == nil || p.RelayPeers[peer]
}

// Once the recipient passes the relay gate, check the origin of the
// particular run. A registry never sends a peer its own cached history.
func (p HistoryExportPolicy) RelayOrigin(recipient, origin string) bool {
	return origin != "" && origin != recipient && p.Relay(origin)
}

// HasMeshPeers matches the runner's activation rule. Export filters alone
// never turn on history or enroll new peers.
func (cfg RunHistoryConfig) HasMeshPeers(workspacePeers string) bool {
	return cfg.HasExplicitConfig || strings.TrimSpace(workspacePeers) != "" ||
		strings.TrimSpace(os.Getenv(EnvWorkspacePeers)) != "" ||
		strings.TrimSpace(os.Getenv(EnvAllowedOperators)) != ""
}

// PeerRule returns the selected pin and its source. An empty source denies
// access. Operator lookup is lazy because it may acquire session locks.
func (cfg RunHistoryConfig) PeerRule(peer, workspacePin string, workspace bool, operator func(string) (string, bool)) (pin, source string) {
	if !cfg.Enabled || !numberBase36Regex.MatchString(peer) {
		return "", ""
	}
	if cfg.RegistryPeer == peer {
		return cfg.RegistryPin, "registry"
	}
	if cfg.HasExplicitPeers {
		if pin, ok := cfg.ExplicitPeers[peer]; ok {
			return pin, "history"
		}
		return "", ""
	}
	if workspace {
		return workspacePin, "workspace"
	}
	if pin, ok := operator(peer); ok {
		return pin, "operator"
	}
	return "", ""
}
