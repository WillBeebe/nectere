// Package creditview holds ledger snapshots shared with read-only consumers.
package creditview

// ReciprocityBalance reports the current zero-sum credit state for one peer.
type ReciprocityBalance struct {
	PeerParty         string `json:"peer_party"`
	Resource          string `json:"resource"`
	LocalAvailable    uint64 `json:"local_available"`
	PeerAvailable     uint64 `json:"peer_available"`
	Reserved          uint64 `json:"reserved"`
	InitialLocalLimit uint64 `json:"initial_local_limit"`
	InitialPeerLimit  uint64 `json:"initial_peer_limit"`
	NetBalance        int64  `json:"net_balance"`
	Seq               uint64 `json:"seq"`
	ReceiptHead       string `json:"receipt_head"`
	StateRoot         string `json:"state_root"`
}
