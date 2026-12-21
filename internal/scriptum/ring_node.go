package scriptum

import (
	"maps"
	"slices"

	"github.com/WillBeebe/nectere/v2/codex"
	"github.com/WillBeebe/nexum/v3/nex"
)

// NewRingNode binds the Codex storage engine to Scriptum's enrolled writers
// and signed edit verifier. Codex handles placement, replication and reads.
func NewRingNode(d *RingDraft, key nex.Identity) (*codex.Node, error) {
	if d == nil {
		return nil, ErrMismatch
	}
	return codex.NewNode(d.placement, key, d.session, slices.Sorted(maps.Keys(d.pins)), d.Verify)
}
