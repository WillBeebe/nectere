package comlinkbridge

import (
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
)

// HistoryAccessPreview describes this process's environment. It makes no
// assertion about live circuits, previously cached data or a remote host.
type HistoryAccessPreview struct {
	Role              string              `json:"role"`
	ComlinkConfigured bool                `json:"comlink_configured"`
	HistoryEnabled    bool                `json:"history_enabled"`
	MeshConfigured    bool                `json:"mesh_configured"`
	DetailPolicy      string              `json:"detail_policy"`
	RelayPolicy       string              `json:"relay_policy"`
	Origin            string              `json:"origin,omitempty"`
	Peers             []HistoryPeerAccess `json:"peers"`
}

// RelaySummary and RelayDetail are recipient permissions. If Origin was
// supplied they also include the registry's check on that particular origin.
type HistoryPeerAccess struct {
	Peer         string `json:"peer"`
	Source       string `json:"source"`
	Pinned       bool   `json:"pinned"`
	Summary      bool   `json:"summary"`
	Detail       bool   `json:"detail"`
	RelaySummary bool   `json:"relay_summary"`
	RelayDetail  bool   `json:"relay_detail"`
}

func historyPolicyMode(peers map[string]bool) string {
	if peers == nil {
		return "all"
	}
	if len(peers) == 0 {
		return "none"
	}
	return "allowlist"
}

func maskedHistoryPeer(peer string) string {
	if !numberBase36Regex.MatchString(peer) {
		return ""
	}
	return peer[:12] + "…" + peer[len(peer)-6:]
}

// PreviewHistoryAccess reads only local settings. Report the setting name on
// parse errors because the underlying allowlist errors can include raw pins.
func PreviewHistoryAccess(peer, origin string) (HistoryAccessPreview, error) {
	var result HistoryAccessPreview
	if peer != "" && !numberBase36Regex.MatchString(peer) {
		return result, fmt.Errorf("--peer requires a 128-character Comlink peer number")
	}
	if origin != "" && !numberBase36Regex.MatchString(origin) {
		return result, fmt.Errorf("--origin requires a 128-character Comlink peer number")
	}
	cfg, err := RunHistoryConfigFromEnv()
	if err != nil {
		for _, key := range []string{EnvHistoryRole, EnvHistoryRegistry, EnvHistoryPeers, EnvHistoryDetailPeers, EnvHistoryRelayPeers} {
			if strings.Contains(err.Error(), key) {
				return result, fmt.Errorf("invalid %s", key)
			}
		}
		return result, fmt.Errorf("invalid shared history configuration")
	}
	// A pin conflict changes federation membership at startup. Refuse to
	// predict grants for an inconsistent configuration.
	lists := make(map[string]map[string]string)
	pins := make(map[string]string)
	for _, key := range []string{EnvWorkspacePeers, EnvAllowedParents, EnvAllowedWorkers} {
		list, err := parsePeerAllowlist(os.Getenv(key), key)
		if err != nil {
			return result, fmt.Errorf("invalid %s", key)
		}
		for id, pin := range list {
			if pin == "" {
				continue
			}
			if pins[id] != "" && pins[id] != pin {
				return result, fmt.Errorf("conflicting federation pins for %s", maskedHistoryPeer(id))
			}
			pins[id] = pin
		}
		lists[key] = list
	}
	workspace := lists[EnvWorkspacePeers]
	operators, inherit, err := ParseAllowedOperatorsFromEnv()
	if err != nil {
		return result, fmt.Errorf("invalid %s", EnvAllowedOperators)
	}
	operators, err = MergeOperatorAllowlists(operators, lists[EnvAllowedParents], inherit)
	if err != nil {
		return result, fmt.Errorf("conflicting pins in %s and %s", EnvAllowedOperators, EnvAllowedParents)
	}
	operator := func(id string) (string, bool) {
		pin, ok := operators[id]
		return pin, ok
	}
	bridge, configured := ConfigFromEnv()
	result = HistoryAccessPreview{
		Role: cfg.Role, ComlinkConfigured: configured, HistoryEnabled: cfg.Enabled,
		MeshConfigured: cfg.HasMeshPeers(bridge), Origin: maskedHistoryPeer(origin),
		DetailPolicy: historyPolicyMode(cfg.Export.DetailPeers),
		RelayPolicy:  historyPolicyMode(cfg.Export.RelayPeers),
		Peers:        []HistoryPeerAccess{},
	}
	candidates := map[string]bool{peer: true}
	if peer == "" {
		candidates[cfg.RegistryPeer] = true
		for _, list := range []map[string]string{workspace, operators, cfg.ExplicitPeers} {
			for id := range list {
				candidates[id] = true
			}
		}
		maps.Copy(candidates, cfg.Export.DetailPeers)
		maps.Copy(candidates, cfg.Export.RelayPeers)
		delete(candidates, "")
	}
	for _, id := range slices.Sorted(maps.Keys(candidates)) {
		wsPin, hasWS := workspace[id]
		pin, source := cfg.peerRule(id, wsPin, hasWS, operator)
		summary := configured && result.MeshConfigured && source != ""
		detail := summary && cfg.Export.detail(id)
		relay := summary && cfg.Role == HistoryRoleRegistry && cfg.Export.relay(id) &&
			(origin == "" || cfg.Export.relayOrigin(id, origin))
		if source == "" {
			source = "none"
		}
		result.Peers = append(result.Peers, HistoryPeerAccess{
			Peer: maskedHistoryPeer(id), Source: source, Pinned: pin != "",
			Summary: summary, Detail: detail, RelaySummary: relay, RelayDetail: relay && detail,
		})
	}
	return result, nil
}
