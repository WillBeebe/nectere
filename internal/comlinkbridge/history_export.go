package comlinkbridge

import (
	"fmt"
	"maps"
	"os"
	"strings"
)

const (
	EnvHistoryDetailPeers = "NECTERE_COMLINK_HISTORY_DETAIL_PEERS"
	EnvHistoryRelayPeers  = "NECTERE_COMLINK_HISTORY_RELAY_PEERS"
)

// HistoryExportPolicy only narrows the authenticated history peer set. Nil
// keeps the original v1 behavior. An explicit empty set grants nobody access.
type HistoryExportPolicy struct {
	DetailPeers map[string]bool
	RelayPeers  map[string]bool
}

func (p HistoryExportPolicy) clone() HistoryExportPolicy {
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

func (s *RunHistoryService) mayShareHistorySnapshots(peer string) bool {
	return s.cfg.Export.detail(peer)
}

func (p HistoryExportPolicy) detail(peer string) bool {
	return p.DetailPeers == nil || p.DetailPeers[peer]
}

// Registries apply the same restriction to both participants of a relay.
// The empty peer is reserved for internal index reads, never a wire sender.
func (s *RunHistoryService) mayRelayHistory(peer string) bool {
	return peer == "" || s.cfg.Export.relay(peer)
}

func (p HistoryExportPolicy) relay(peer string) bool {
	return p.RelayPeers == nil || p.RelayPeers[peer]
}

// Once the recipient passes the relay gate, check the origin of the
// particular run. A registry never sends a peer its own cached history.
func (p HistoryExportPolicy) relayOrigin(recipient, origin string) bool {
	return origin != "" && origin != recipient && p.relay(origin)
}

// HasMeshPeers matches the runner's activation rule. Export filters alone
// never turn on history or enroll new peers.
func (cfg RunHistoryConfig) HasMeshPeers(bridge Config) bool {
	return cfg.HasExplicitConfig || strings.TrimSpace(bridge.WorkspacePeers) != "" ||
		strings.TrimSpace(os.Getenv(EnvWorkspacePeers)) != "" ||
		strings.TrimSpace(os.Getenv(EnvAllowedOperators)) != ""
}

// peerRule returns the selected pin and its source. An empty source denies
// access. Operator lookup is lazy because it may acquire session locks.
func (cfg RunHistoryConfig) peerRule(peer, workspacePin string, workspace bool, operator func(string) (string, bool)) (pin, source string) {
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
