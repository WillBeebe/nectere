package comlinkbridge

import "github.com/WillBeebe/nectere/v2/internal/comlinkconfig"

const (
	// EnvHistoryEnabled enables or disables shared run history sync over Comlink.
	// Defaults to enabled whenever Comlink is configured with a registry or history/workspace peers.
	EnvHistoryEnabled = comlinkconfig.EnvHistoryEnabled
	// EnvHistoryRole selects "leaf" (default) or "registry" (durable central store).
	EnvHistoryRole = comlinkconfig.EnvHistoryRole
	// EnvHistoryRegistry optionally pins a central registry peer ("<peer128>[=<pubhex>]").
	EnvHistoryRegistry = comlinkconfig.EnvHistoryRegistry
	// EnvHistoryPeers optionally overrides the allowed peer list for run history sync
	// (defaults to historyRegistry ∪ workspacePeers ∪ allowedOperators).
	EnvHistoryPeers = comlinkconfig.EnvHistoryPeers

	EnvHistoryDetailPeers = comlinkconfig.EnvHistoryDetailPeers
	EnvHistoryRelayPeers  = comlinkconfig.EnvHistoryRelayPeers
	HistoryRoleLeaf       = comlinkconfig.HistoryRoleLeaf
	HistoryRoleRegistry   = comlinkconfig.HistoryRoleRegistry
)

type RunHistoryConfig = comlinkconfig.RunHistoryConfig
type HistoryExportPolicy = comlinkconfig.HistoryExportPolicy

// RunHistoryConfigFromEnv uses the same policy as the offline history preview.
func RunHistoryConfigFromEnv() (RunHistoryConfig, error) {
	return comlinkconfig.RunHistoryConfigFromEnv()
}

func (s *RunHistoryService) mayShareHistorySnapshots(peer string) bool {
	return s.cfg.Export.Detail(peer)
}

// Registries apply the same restriction to both participants of a relay.
// The empty peer is reserved for internal index reads, never a wire sender.
func (s *RunHistoryService) mayRelayHistory(peer string) bool {
	return peer == "" || s.cfg.Export.Relay(peer)
}
