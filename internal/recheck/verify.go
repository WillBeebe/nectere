package recheck

import (
	"errors"

	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Verify the signed handoff and its exact output against the selected run
// node. Neither a completed run nor a self-reported digest is sufficient.
func verifyNode(id string, n *engine.NodeRunState) error {
	if n == nil || n.ID != id || n.Status != engine.NodeStatusCompleted || n.Outcome != string(nex.TaskAccepted) || n.Finalized == nil {
		return errors.New("evidence node has no accepted handoff")
	}
	f := n.Finalized
	if f.NodeID != id || f.Slot != "output" || f.Outcome != nex.TaskAccepted || f.Result.Outcome != nex.TaskAccepted ||
		f.Digest != n.HandoffDigest || f.TaskID != n.NexumTaskID || f.ProtocolID != n.NexumProtocolID ||
		f.Result.Lease.TaskID != f.TaskID || f.Result.Lease.ProtocolID != f.ProtocolID || f.Head != n.NexumHead || f.Head != f.Result.Head {
		return errors.New("handoff does not match evidence node")
	}
	if _, err := nexumledger.VerifyUpstreamInput(*f, id, n.Output); err != nil {
		return errors.New("handoff or output verification failed")
	}
	return nil
}
