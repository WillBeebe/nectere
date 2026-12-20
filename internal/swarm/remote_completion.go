package swarm

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/WillBeebe/nexum/v3/nex"
)

// RemoteCompletionProof wraps a verified native V3 protocol transcript prefix
// paired with its signed V3 spec, task claim, and canonical transcript digest.
type RemoteCompletionProof struct {
	Spec       nex.ProtocolSpecV3       `json:"spec"`
	Transcript nex.ProtocolV3Transcript `json:"transcript"`
	Claim      nex.TaskClaimV3          `json:"claim"`
	Head       string                   `json:"head"`
}

// RemoteCompletionReceipt is a read-only authority query for federation recovery.
// It returns an existing signed V3 protocol prefix only after checking task identity,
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
	if task == nil || member == nil || member.PublicID == "" || generation == 0 || task.Generation != generation || expectedTaskID == "" || task.TaskID != expectedTaskID || task.ProtocolID == "" {
		return nil, fmt.Errorf("remote completion identity or generation mismatch")
	}
	action, projectedHash := "", ""
	switch kind {
	case "task_dispatch":
		if task.Assignee != memberName || task.ReportHash == "" || task.ReportedAt == nil {
			return nil, fmt.Errorf("remote report not projected")
		}
		action = "report"
		projectedHash = task.ReportHash
	case "review_request":
		action = "review"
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
	stores, _, release, err := ls.residency.Acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	claim, ok := ls.vault.ClaimV3(task.ProtocolID)
	if !ok || claim.Generation != generation || claim.TaskID != expectedTaskID || claim.ProtocolID != task.ProtocolID {
		return nil, fmt.Errorf("remote completion signed task binding mismatch")
	}
	rawSpec, rawTranscript, _, _, err := stores.Protocols.ExportSignedBytes(task.ProtocolID)
	if err != nil {
		return nil, err
	}
	if len(rawTranscript) == 0 {
		return nil, fmt.Errorf("no verified matching remote completion event")
	}
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	if err != nil {
		return nil, err
	}
	specDigest, err := spec.Digest()
	if err != nil || specDigest != claim.SpecDigest {
		return nil, fmt.Errorf("remote completion signed task binding mismatch")
	}
	exec, err := nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
	if err != nil {
		return nil, err
	}
	if err := nex.VerifyProtocolV3Transcript(spec, exec); err != nil {
		return nil, err
	}
	for _, se := range exec.Stages {
		var prefix nex.ProtocolV3Transcript
		var matched bool
		if action == "report" && se.Report != nil && se.Report.ProtocolID == task.ProtocolID && se.Report.SpecDigest == specDigest && se.Report.WorkerID == member.PublicID && nex.Hash(*se.Report) == projectedHash {
			prefix = reconstructStageReportPrefix(task.ProtocolID, se)
			matched = true
		}
		reportMatches := (task.ReportHash != "" && se.Report != nil && nex.Hash(*se.Report) == task.ReportHash) ||
			(task.ReportHash == "" && se.Report == nil)
		if action == "review" && reportMatches {
			for i, rev := range se.Reviews {
				candidate, head, hErr := reconstructStageReviewPrefix(spec, task.ProtocolID, se, i+1)
				if hErr == nil && rev.ProtocolID == task.ProtocolID && rev.ReviewerID == member.PublicID && head == projectedHash {
					prefix = candidate
					matched = true
					break
				}
			}
		}
		if !matched {
			continue
		}
		if err := nex.VerifyProtocolV3Transcript(spec, prefix); err != nil {
			return nil, err
		}
		head, err := nex.ComputeProtocolV3TranscriptDigest(spec, prefix)
		if err != nil {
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
			Proof                               RemoteCompletionProof
		}{
			SwarmID:    swarmID,
			MemberName: memberName,
			TaskName:   taskName,
			Kind:       kind,
			Generation: generation,
			Proof: RemoteCompletionProof{
				Spec:       spec,
				Transcript: prefix,
				Claim:      claim,
				Head:       head,
			},
		})
	}
	return nil, fmt.Errorf("no verified matching remote completion event")
}
