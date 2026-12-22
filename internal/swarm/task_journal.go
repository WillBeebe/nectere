package swarm

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

// taskJournal owns only the durable attempt checkpoint. Domain-specific recovery
// must authenticate the signed receipt and validate its immutable inputs before
// installing any task state.
type taskJournal struct {
	journal *statebackend.OperationJournal
	record  state.OperationRecord
}

func (m *Manager) beginTaskJournalLocked(ls *liveSwarm, kind, actor, task string, expected lifecycle.TaskVersion, payload any) (*taskJournal, error) {
	if m.operationJournal == nil {
		return nil, nil
	}
	if err := ls.persistDurableProjectionLocked(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	hash, err := m.operationJournal.PutPayload(ls.swarmID, raw)
	if err != nil {
		return nil, err
	}
	id := kind + ":" + state.OperationDigest([]byte(ls.swarmID+":"+task+":"+actor+":"+hash))
	now, root := time.Now().UTC(), ls.swarmID
	if ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().RootSwarmID != "" {
		root = ls.aggregate.Lineage().RootSwarmID
	}
	op := &taskJournal{journal: m.operationJournal, record: state.OperationRecord{
		FormatVersion: state.OperationFormatVersion, OperationID: id, Revision: 1, Kind: kind, Phase: state.OperationIntended,
		Actor: actor, FenceOwner: id, RootSwarmID: root, SwarmID: ls.swarmID, TaskName: task,
		ExpectedGeneration: expected.Generation, ExpectedProtocolHead: expected.ProtocolHead, ExpectedStatus: expected.Status,
		PayloadHash: hash, StagingRefs: []string{hash}, CreatedAt: now, UpdatedAt: now,
	}}
	if existing, err := op.journal.Get(ls.swarmID, id); err == nil {
		if existing.PayloadHash != hash || existing.Kind != kind || existing.Phase != state.OperationIntended {
			return op, fmt.Errorf("task operation already exists in phase %s", existing.Phase)
		}
		op.record = existing
	} else if !errors.Is(err, os.ErrNotExist) {
		return op, err
	} else {
		stored, err := op.journal.Begin(op.record)
		if err != nil {
			return op, err
		}
		op.record = stored
	}
	return op, op.advance(state.OperationDispatching, "", "")
}

func (op *taskJournal) advance(phase, stage, reason string) error {
	next := state.CloneOperationRecord(op.record)
	next.Revision++
	next.Phase = phase
	next.Reason = reason
	next.UpdatedAt = time.Now().UTC()
	if stage != "" && !slices.Contains(next.CompletedStages, stage) {
		next.CompletedStages = append(next.CompletedStages, stage)
	}
	stored, err := op.journal.Advance(next, op.record.Revision)
	if err == nil {
		op.record = stored
	}
	return err
}
func (op *taskJournal) receipt(receipt any) error {
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	op.record.LastVerifiedReceipt = raw
	op.record.ReceiptHash = state.OperationDigest(raw)
	return op.advance(op.record.Phase, "commitment", op.record.Reason)
}
func (ls *liveSwarm) retainTaskJournalLocked(op *taskJournal, token uint64, sentinel, cause error) error {
	holdErr := ls.aggregate.HoldTaskOperation(op.record.TaskName, token, op.record.OperationID)
	var checkpointErr error
	if op.record.Phase != state.OperationIntended {
		phase := state.OperationUnknown
		if op.record.Phase == state.OperationQuarantined {
			phase = state.OperationQuarantined
		}
		checkpointErr = op.advance(phase, "", cause.Error())
	}
	return fmt.Errorf("%w (%s): %w", sentinel, op.record.OperationID, errors.Join(cause, holdErr, checkpointErr))
}
func (ls *liveSwarm) finishTaskJournalLocked(op *taskJournal, boardErr error) error {
	if op == nil {
		return nil
	}
	if boardErr != nil {
		return boardErr
	}
	if err := ls.persistDurableProjectionLocked(); err != nil {
		return err
	}
	return op.advance(state.OperationConfirmed, "projection", "")
}

// ensureTaskJournalBoardLocked repairs the primary audit projection exactly once.
// It does not repeat external notifications or execute follow-on task commands.
func (m *Manager) ensureTaskJournalBoardLocked(ls *liveSwarm, op *taskJournal, entry BoardEntry) error {
	entries, err := ls.ensureStateStoreLocked().QueryBoard(BoardPageQuery{TaskName: op.record.TaskName, Action: entry.Action})
	if err != nil {
		return err
	}
	for _, existing := range entries {
		if existing.Meta["operation_id"] == op.record.OperationID {
			ls.aggregate.ObserveBoardSequence(existing.Seq)
			ls.advanceRelevantBoardSeqLocked(existing)
			return nil
		}
	}
	if entry.Meta == nil {
		entry.Meta = map[string]string{}
	}
	entry.Meta["operation_id"] = op.record.OperationID
	_, err = m.appendBoardLocked(ls, entry)
	return err
}
