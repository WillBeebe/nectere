package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/lineage"
	"github.com/WillBeebe/nectere/internal/swarm/state"
	statebackend "github.com/WillBeebe/nectere/internal/swarm/state/backend"
)

const childCreateKind = "local_child_create_v1"

type childCreation struct {
	store     *statebackend.OperationJournal
	rec       state.OperationRecord
	payload   []byte
	attempted bool
	token     uint64
}

func (c *childCreation) advance(phase, stage string) error {
	rec := state.CloneOperationRecord(c.rec)
	rec.Phase = phase
	rec.UpdatedAt = time.Now().UTC()
	if stage != "" {
		rec.CompletedStages = append(rec.CompletedStages, stage)
	}
	rec.Revision++
	next, err := c.store.Advance(rec, c.rec.Revision)
	if err == nil {
		c.rec = next
	}
	return err
}

func (c *childCreation) begin() error {
	if _, err := c.store.PutPayload(c.rec.SwarmID, c.payload); err != nil {
		return err
	}
	rec, err := c.store.Begin(c.rec)
	if err != nil {
		return err
	}
	c.rec = rec
	if rec.Phase != state.OperationIntended {
		return fmt.Errorf("child operation %q already %s", rec.OperationID, rec.Phase)
	}
	if err = c.advance(state.OperationDispatching, ""); err != nil {
		return err
	}
	c.attempted = true
	return nil
}

func (c *childCreation) granted(grant DelegationGrant) error {
	raw, err := json.Marshal(grant)
	if err != nil {
		return err
	}
	hash, err := c.store.PutPayload(c.rec.SwarmID, raw)
	if err != nil {
		return err
	}
	c.rec.StagingRefs = append(c.rec.StagingRefs, hash)
	return c.advance(state.OperationDispatching, "grant_signed")
}

func (c *childCreation) verifyStagedGrant(child *SwarmSnapshot) error {
	if child.Lineage == nil || child.Lineage.DelegationGrant == nil || len(c.rec.StagingRefs) != 1 {
		return errors.New("missing child grant checkpoint")
	}
	grant, err := json.Marshal(child.Lineage.DelegationGrant)
	if err != nil || state.OperationDigest(grant) != c.rec.StagingRefs[0] {
		return errors.New("child grant differs from its checkpoint")
	}
	return nil
}

func (c *childCreation) confirm(child *SwarmSnapshot) error {
	if err := c.verifyStagedGrant(child); err != nil {
		return err
	}
	receipt, err := json.Marshal(struct{ Child, Goal, Grant string }{child.SwarmID, child.NexumGoalID, child.Lineage.DelegationGrantHash})
	if err != nil {
		return err
	}
	c.rec.LastVerifiedReceipt, c.rec.ReceiptHash = receipt, state.OperationDigest(receipt)
	c.rec.Reason = ""
	return c.advance(state.OperationConfirmed, "parent_and_child_persisted")
}

func (m *Manager) initNestedChildSwarm(ctx context.Context, req InitSwarmRequest, parentID, pathMode, policy string) (*SwarmSnapshot, error) {
	if m.operationJournal == nil {
		if req.ChildRequestID != "" {
			return nil, errors.New("child_request_id requires the operation journal")
		}
		return m.createNestedChild(ctx, req, parentID, pathMode, policy, newSwarmID(), nil)
	}
	parent, err := m.getLive(parentID)
	if err != nil {
		return nil, err
	}
	parent.mu.Lock()
	p, err := lineage.PrepareParent(parent.snapshotLocked(), parentID, lineage.ChildParentRequest{CoordinatorConvID: req.CoordinatorConvID, ParentTaskName: req.ParentTaskName})
	if err != nil {
		parent.mu.Unlock()
		return nil, err
	}
	token, owned, err := parent.aggregate.AcquireTaskOperation(p.Task.Name, 0)
	parent.mu.Unlock()
	if err != nil {
		return nil, err
	}
	defer func() {
		parent.mu.Lock()
		parent.aggregate.ReleaseTaskOperation(p.Task.Name, token, owned)
		parent.mu.Unlock()
	}()
	payload, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	hash := state.OperationDigest(payload)
	key := req.ChildRequestID
	if key == "" {
		key = hash
	}
	identity, err := json.Marshal([]any{parentID, p.Task.TaskID, p.Task.Generation, p.Worker.PublicID, key})
	if err != nil {
		return nil, err
	}
	digest := state.OperationDigest(identity)
	id := childCreateKind + "/" + digest
	childID := "swm-" + digest[:32]
	root := p.Lineage.RootSwarmID
	if root == "" {
		root = parentID
	}
	now := time.Now().UTC()
	c := childCreation{store: m.operationJournal, token: token, payload: payload, rec: state.OperationRecord{
		FormatVersion: state.OperationFormatVersion, Revision: 1, Kind: childCreateKind, OperationID: id,
		Phase: state.OperationIntended, RootSwarmID: root, SwarmID: parentID, ChildSwarmID: childID, TaskName: p.Task.Name,
		Actor: p.Worker.Name, FenceOwner: p.Worker.PublicID, ExpectedGeneration: p.Task.Generation, ExpectedProtocolHead: p.Task.ProtocolHead, ExpectedStatus: p.Task.Status,
		PayloadHash: hash, CreatedAt: now, UpdatedAt: now,
	}}
	previous, err := c.store.Get(parentID, id)
	if err == nil {
		if previous.PayloadHash != hash || previous.FenceOwner != p.Worker.PublicID {
			return nil, state.ErrOperationConflict
		}
		if previous.Phase == state.OperationConfirmed {
			snap, ok := m.GetSwarm(previous.ChildSwarmID)
			if !ok {
				return nil, errors.New("confirmed child missing")
			}
			return snap, nil
		}
		if previous.Phase != state.OperationIntended {
			return nil, fmt.Errorf("child operation %q is %s", id, previous.Phase)
		}
		c.rec = previous
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	snap, err := m.createNestedChild(ctx, req, parentID, pathMode, policy, childID, &c)
	if err == nil {
		err = c.confirm(snap)
	}
	if err != nil && c.attempted {
		c.rec.Reason = err.Error()
		journalErr := c.advance(state.OperationUnknown, "")
		parent.mu.Lock()
		holdErr := parent.aggregate.HoldTaskOperation(p.Task.Name, token, id)
		parent.mu.Unlock()
		return nil, fmt.Errorf("child operation %s outcome unknown: %w", id, errors.Join(err, journalErr, holdErr))
	}
	return snap, err
}

func childSproutedEntry(childID string, depth int, task, author, goalID, grantHash string) BoardEntry {
	return BoardEntry{Kind: BoardKindCommitment, Action: "child_swarm_sprouted", Author: author, TaskName: task,
		Text: fmt.Sprintf("Sprouted nested child swarm %s (depth=%d) for task %q", childID, depth, task), Head: goalID,
		Meta: map[string]string{"child_swarm_id": childID, "depth": strconv.Itoa(depth), "delegation_grant_hash": shortStr(grantHash, 16)},
	}
}

// A verified child can repair an interrupted parent attachment. If the signed
// child cannot be located, keep the original identity and budget reservation.
func (m *Manager) reconcileChildrenOnStartup() error {
	if m.operationJournal == nil {
		return nil
	}
	records, err := m.operationJournal.ListAll()
	if err != nil {
		return err
	}
	for _, rec := range records {
		if rec.Kind != childCreateKind || rec.Phase == state.OperationConfirmed || rec.Phase == state.OperationIntended {
			continue
		}
		parent, err := m.getLive(rec.SwarmID)
		if err != nil {
			return err
		}
		child, exists := m.GetSwarm(rec.ChildSwarmID)
		parent.mu.Lock()
		task := parent.aggregate.Task(rec.TaskName)
		attached := task != nil && slices.Contains(task.ChildSwarmIDs, rec.ChildSwarmID)
		version := lifecycle.TaskVersion{Generation: rec.ExpectedGeneration, ProtocolHead: rec.ExpectedProtocolHead, Status: rec.ExpectedStatus}
		c := childCreation{store: m.operationJournal, rec: rec}
		if exists && task != nil && rec.Phase != state.OperationQuarantined && c.verifyStagedGrant(child) == nil {
			grant := child.Lineage.DelegationGrant
			pub, ok, err := parent.vault.PublicKey(RoleCoordinator)
			if err == nil && ok && grant.RootSwarmID == rec.RootSwarmID && grant.ParentGoalID == parent.aggregate.NexumGoalID() && grant.ParentSwarmID == rec.SwarmID && grant.ChildSwarmID == rec.ChildSwarmID &&
				grant.ParentTaskID == task.TaskID && grant.ParentGeneration == rec.ExpectedGeneration && grant.DelegatePubID == rec.FenceOwner &&
				child.NexumGoalID != "" && child.Lineage.DelegationGrantHash == DelegationGrantHash(*grant) &&
				VerifyDelegationGrant(grant, &pub, rec.CreatedAt) == nil {
				if !attached {
					res, err := lineage.AttachChild(parent.snapshotLocked(), lineage.ChildAttachment{ParentTaskName: rec.TaskName,
						ParentTaskID: grant.ParentTaskID, ParentWorker: rec.Actor, RootSwarmID: rec.RootSwarmID,
						ChildSwarmID: rec.ChildSwarmID, Version: version, Grant: *grant, Now: rec.CreatedAt})
					if err != nil {
						parent.mu.Unlock()
						return fmt.Errorf("recover child %s parent attachment: %w", rec.OperationID, err)
					}
					_, err = parent.aggregate.AttachChildTask(rec.TaskName, 0, lifecycle.ChildTaskAttachment{Expected: version,
						TaskID: grant.ParentTaskID, Worker: rec.Actor, ChildSwarmID: rec.ChildSwarmID, Grant: *grant, Now: rec.CreatedAt})
					if err != nil {
						parent.mu.Unlock()
						return err
					}
					parent.aggregate.InstallChildLineage(res.Lineage)
				}
				entry := childSproutedEntry(child.SwarmID, child.Lineage.Depth, rec.TaskName, rec.Actor, child.NexumGoalID, child.Lineage.DelegationGrantHash)
				op := &taskJournal{journal: m.operationJournal, record: rec}
				err = m.ensureTaskJournalBoardLocked(parent, op, entry)
				if err == nil {
					err = parent.persistDurableProjectionLocked()
				}
				parent.mu.Unlock()
				if err != nil {
					return err
				}
				if err := c.confirm(child); err != nil {
					return err
				}
				continue
			}
		}
		if !version.Matches(task) {
			parent.mu.Unlock()
			return fmt.Errorf("unresolved child %q requires reconciliation with its parent generation", rec.OperationID)
		}
		tok, _, err := parent.aggregate.AcquireTaskOperation(rec.TaskName, 0)
		if err == nil {
			err = parent.aggregate.HoldTaskOperation(rec.TaskName, tok, rec.OperationID)
		}
		if err == nil && parent.treeTracker != nil {
			err = parent.treeTracker.ReserveActiveSwarm(rec.ChildSwarmID)
		}
		parent.mu.Unlock()
		if err != nil {
			return err
		}
		if rec.Phase != state.OperationQuarantined {
			c.rec.Reason = "child creation interrupted before both projections were verified"
			if err := c.advance(state.OperationQuarantined, ""); err != nil {
				return err
			}
		}
	}
	return nil
}
