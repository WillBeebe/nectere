package swarm

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// RemoteCompletionReceipt is a read-only authority query for federation recovery.
// It returns an existing signed protocol prefix only after checking task identity,
// generation, actor and the already-installed report/review projection. It never
// signs, dispatches, replays a command, or infers completion from status alone.
func (m *Manager) RemoteCompletionReceipt(swarmID, memberName, taskName string, generation uint64, kind, expectedTaskID string) ([]byte, error) {
	memberName = strings.TrimSpace(strings.TrimPrefix(memberName, "@"))
	snap, ok := m.GetSwarm(swarmID)
	if !ok || snap == nil {
		return nil, fmt.Errorf("remote completion swarm unavailable")
	}
	task := snap.Tasks[taskName]
	member := snap.Members[memberName]
	if task == nil || member == nil || generation == 0 || task.Generation != generation || expectedTaskID == "" || task.TaskID != expectedTaskID || task.ProtocolID == "" {
		return nil, fmt.Errorf("remote completion identity or generation mismatch")
	}
	action, requestID, projectedHash := "", "", ""
	switch kind {
	case "task_dispatch":
		if task.Assignee != memberName || task.ReportHash == "" || task.ReportedAt == nil {
			return nil, fmt.Errorf("remote report not projected")
		}
		action = "report"
		requestID = model.SanitizeName(fmt.Sprintf("report-%s-g%d", taskName, generation))
		projectedHash = task.ReportHash
	case "review_request":
		action = "review"
		requestID = model.SanitizeName(fmt.Sprintf("review-%s-%s-g%d", taskName, memberName, generation))
		for _, review := range task.Reviews {
			if review.Witness == memberName && review.WitnessID == member.PublicID {
				projectedHash = review.ReceiptHash
				break
			}
		}
		if projectedHash == "" {
			return nil, fmt.Errorf("remote review not projected")
		}
	default:
		return nil, fmt.Errorf("unsupported remote completion kind %q", kind)
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	stores, _, release, err := m.acquireSwarmStores(ls)
	if err != nil {
		return nil, err
	}
	defer release()
	bundle, err := stores.Protocols.Export(task.ProtocolID)
	if err != nil {
		return nil, err
	}
	if bundle.Spec.Generation != generation || bundle.Spec.TaskID != expectedTaskID {
		return nil, fmt.Errorf("remote completion signed task binding mismatch")
	}
	for i, event := range bundle.Events {
		cmd := event.Command
		if cmd.Action != action || cmd.RequestID != requestID || cmd.Actor != member.PublicID || cmd.ProtocolID != task.ProtocolID {
			continue
		}
		if action == "report" && (cmd.Report == nil || nex.Hash(*cmd.Report) != projectedHash) {
			continue
		}
		if action == "review" && (cmd.Review == nil || cmd.Review.ReportHash != task.ReportHash || event.ReceiptHash != projectedHash) {
			continue
		}
		prefix := nex.ProtocolBundle{Spec: bundle.Spec, Events: bundle.Events[:i+1]}
		if _, err := nex.VerifyProtocolBundle(prefix, task.ProtocolID, event.ReceiptHash); err != nil {
			return nil, err
		}
		// Recheck the observation after store I/O; a later generation or enrollment
		// cannot adopt an older command's valid historical receipt.
		current, ok := m.GetSwarm(swarmID)
		if !ok || current == nil {
			return nil, fmt.Errorf("remote completion swarm changed")
		}
		liveTask, liveMember := current.Tasks[taskName], current.Members[memberName]
		if liveTask == nil || liveMember == nil || liveTask.Generation != generation || liveTask.TaskID != expectedTaskID || liveTask.ProtocolID != task.ProtocolID || liveTask.ReportHash != task.ReportHash || liveMember.PublicID != member.PublicID || liveMember.ConversationID != member.ConversationID {
			return nil, fmt.Errorf("remote completion observation changed")
		}
		return json.Marshal(struct {
			SwarmID, MemberName, TaskName, Kind string
			Generation                          uint64
			Proof                               nex.ProtocolBundle
		}{swarmID, memberName, taskName, kind, generation, prefix})
	}
	return nil, fmt.Errorf("no verified matching remote completion event")
}
