package swarm

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/provenance"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// ProvenanceDriftAttentionKind is the dedicated swarm AttentionEvent.Kind
	// used for Eventum/Vestigium provenance drift, revocation, quarantine, and
	// selective recheck alerts (distinct from SurfaceEventumAttention, which
	// filters out terminal tasks).
	ProvenanceDriftAttentionKind = "eventum_provenance_drift"
)

// ProvenanceAttentionItem carries one unresolved Vestigium/Eventum selective
// recheck drift, revocation, or quarantine signal into Nectere's attention log
// and coordinator wake path. Unlike EventumAttentionItem, terminal
// TaskStatusAccepted tasks are explicitly eligible because post-settlement
// provenance drift happens on already-accepted tasks.
type ProvenanceAttentionItem struct {
	TaskName      string
	ClaimID       string
	RepairKey     string
	Reason        string
	Severity      string // "drift" | "quarantined" | "incident"
	Summary       string
	NextAction    string
	TargetClaimID string
}

// ProvenanceTaskRef maps a recorded Vestigium claim ID ("task-<TaskID>") back
// to its Nectere TaskRecord metadata for automated verification or attention.
type ProvenanceTaskRef struct {
	TaskName       string
	TaskID         string
	ClaimID        string
	Status         string
	ResultHash     string
	Generation     uint64
	WorkspaceRoot  string
	OwnedPaths     []string
	VerifyPackages []string
	ReadOnly       bool
}

// ProvenanceRecheckCandidate describes a settled TaskStatusAccepted rework task
// carrying RecheckTargetClaimID and RecheckRepairKey whose verified Nexum
// result can CAS-revise the original Vestigium claim in place without creating
// an orphan task-<recheckID> claim node.
type ProvenanceRecheckCandidate struct {
	TaskName             string
	TaskID               string
	RecheckTargetClaimID string
	RecheckRepairKey     string
	ResultHash           string
	ProtocolID           string
	Head                 string
	Generation           uint64
	CompletedAt          time.Time
	Artifacts            []nex.TaskArtifact
	CapsuleSHA256        string
	VerificationMethod   string
}

// SwarmProvenanceTarget is a read-only projection of a swarm's Vestigium graph
// location, accepted task claim mappings, and settled recheck candidates.
type SwarmProvenanceTarget struct {
	SwarmID                string
	Dir                    string
	GraphPath              string
	ArtifactsDir           string
	WorkspaceRoot          string
	AcceptedTasksByClaimID map[string]ProvenanceTaskRef
	RecheckCandidates      []ProvenanceRecheckCandidate
}

// SetOnProvenanceEvent registers a lightweight non-blocking callback triggered
// whenever a swarm projects a verified task handoff (normal or recheck).
// Mirrors SetOnReviewPortEvent so eventumProvenanceReconciler wakes promptly.
func (m *Manager) SetOnProvenanceEvent(fn func(swarmID string)) {
	if m == nil {
		return
	}
	if fn == nil {
		m.onProvenanceEvent.Store(nil)
		return
	}
	m.onProvenanceEvent.Store(&fn)
}

// NotifyProvenanceEvent triggers the registered provenance event hook for
// swarmID without blocking or acquiring swarm locks.
func (m *Manager) NotifyProvenanceEvent(swarmID string) {
	if m == nil {
		return
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return
	}
	if fn := m.onProvenanceEvent.Load(); fn != nil && *fn != nil {
		(*fn)(sid)
	}
}

// IsProvenanceRecheckTask reports whether rec is an LLM rework task targeting
// an existing Vestigium claim for in-place CAS revision.
func IsProvenanceRecheckTask(rec *TaskRecord) bool {
	return rec != nil && strings.TrimSpace(rec.RecheckTargetClaimID) != ""
}

// BindTaskRecheckTarget attaches an in-place Vestigium target claim ID and
// Eventum RepairKey onto an existing task record so settlement defers graph
// writing to Eventum's Applier.VerifyAndApply under <graph>.recheck.lock.
func (m *Manager) BindTaskRecheckTarget(swarmID, taskName, targetClaimID, repairKey string) (*TaskRecord, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	target := strings.TrimSpace(targetClaimID)
	rkey := strings.TrimSpace(repairKey)
	if err := validateProvenanceIdentifier("recheck_target_claim_id", target); err != nil {
		return nil, err
	}
	if err := validateProvenanceIdentifier("recheck_repair_key", rkey); err != nil {
		return nil, err
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, err
	}
	tn := sanitizeName(taskName)
	now := m.nowForLineage().UTC()
	updated, ok := ls.aggregate.SetTaskRecheckTarget(tn, target, rkey, now)
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q not found in swarm %q", taskName, swarmID)
	}
	m.markDirtyLocked(ls)
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	return updated, nil
}

// ProjectTaskProvenanceHandoff projects a verified Nexum TaskHandoffV3 for
// (swarmID, taskName) while preserving in-place claim identity for recheck
// rework tasks and waking Manager.onProvenanceEvent.
func (m *Manager) ProjectTaskProvenanceHandoff(swarmID, taskName string, h nex.TaskHandoffV3, taskID, resultHash string) bool {
	if m == nil {
		return false
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return false
	}
	var rec *TaskRecord
	if err := m.rlockHydrated(ls); err == nil {
		if tn := sanitizeName(taskName); tn != "" {
			rec = ls.aggregate.Task(tn)
		}
		if rec == nil && taskID != "" {
			for _, candidate := range ls.aggregate.Tasks() {
				if candidate != nil && candidate.TaskID == taskID {
					rec = candidate
					break
				}
			}
		}
		ls.mu.RUnlock()
	}
	return ls.projectHandoffWithProvenance(m, h, taskID, resultHash, rec)
}

// projectHandoffWithProvenance projects a finalized handoff into local reports
// and Vestigium (preserving native Claim.{CapsuleSHA256,VerificationMethod} and
// skipping orphan task-<recheckID> graph nodes for recheck tasks), then wakes
// Manager.onProvenanceEvent so eventumProvenanceReconciler can run promptly.
func (ls *liveSwarm) projectHandoffWithProvenance(mgr *Manager, h nex.TaskHandoffV3, taskID, resultHash string, rec *TaskRecord) bool {
	if ls == nil {
		return false
	}
	meta := provenance.RecordMeta{
		SkipGraphRecord: IsProvenanceRecheckTask(rec),
	}
	if rec != nil {
		meta.TaskName = rec.Name
	}
	if ls.artifacts != nil && len(h.Result.Artifacts) > 0 {
		extracted := provenance.ExtractArtifactMeta(h.Result.Artifacts, ls.artifacts.GetByDigest)
		meta.CapsuleSHA256 = extracted.CapsuleSHA256
		meta.VerificationMethod = extracted.VerificationMethod
	}
	now := time.Now().UTC()
	if mgr != nil {
		now = mgr.nowForLineage().UTC()
	}
	ok := provenance.ProjectWithMeta(ls.dir, h, taskID, resultHash, now, meta)
	if ok {
		indexOutcomeHandoff(ls.swarmID, h, resultHash, false)
		if mgr != nil {
			mgr.NotifyProvenanceEvent(ls.swarmID)
		}
	}
	return ok
}

// ProvenanceGraphTarget returns a read-only view of swarmID's Vestigium graph
// location, accepted task claim mappings, and accepted recheck rework tasks
// ready for in-place CAS revision via Eventum's Applier.
func (m *Manager) ProvenanceGraphTarget(swarmID string) (SwarmProvenanceTarget, bool) {
	if m == nil {
		return SwarmProvenanceTarget{}, false
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return SwarmProvenanceTarget{}, false
	}
	if err := m.rlockHydrated(ls); err != nil {
		return SwarmProvenanceTarget{}, false
	}
	defer ls.mu.RUnlock()

	wsRoot := ""
	if uris := ls.aggregate.WorkspaceURIs(); len(uris) > 0 {
		wsRoot = resolveWorkspaceRootURI(uris[0])
	}
	target := SwarmProvenanceTarget{
		SwarmID:                ls.swarmID,
		Dir:                    ls.dir,
		GraphPath:              filepath.Join(ls.dir, "vestigium.json"),
		ArtifactsDir:           filepath.Join(ls.dir, "artifacts"),
		WorkspaceRoot:          wsRoot,
		AcceptedTasksByClaimID: make(map[string]ProvenanceTaskRef),
	}
	tasks := ls.aggregate.Tasks()
	names := make([]string, 0, len(tasks))
	for name := range tasks {
		names = append(names, name)
	}
	slices.Sort(names)

	for _, name := range names {
		rec := tasks[name]
		if rec == nil || rec.Status != TaskStatusAccepted {
			continue
		}
		if rec.TaskID != "" && !IsProvenanceRecheckTask(rec) {
			claimID := provenance.ClaimID(rec.TaskID)
			ref := ProvenanceTaskRef{
				TaskName:      rec.Name,
				TaskID:        rec.TaskID,
				ClaimID:       claimID,
				Status:        rec.Status,
				ResultHash:    rec.ResultHash,
				Generation:    rec.Generation,
				WorkspaceRoot: wsRoot,
				OwnedPaths:    slices.Clone(rec.OwnedPaths),
				ReadOnly:      rec.ReadOnly,
			}
			if ls.artifacts != nil {
				if vrRef, ok := rec.Artifacts[VerifyReceiptSlotName]; ok && isHex64(vrRef.Digest) {
					if raw, gErr := ls.artifacts.GetByDigest(vrRef.Digest); gErr == nil {
						if vr, pErr := ParseReportVerifyReceipt(raw); pErr == nil && len(vr.Packages) > 0 {
							ref.VerifyPackages = slices.Clone(vr.Packages)
						}
					}
				}
			}
			target.AcceptedTasksByClaimID[claimID] = ref
		}
		if IsProvenanceRecheckTask(rec) && rec.Result != nil && rec.Result.Outcome == nex.TaskAccepted && isHex64(rec.ResultHash) {
			if nex.Hash(*rec.Result) != rec.ResultHash {
				continue
			}
			completedAt := rec.UpdatedAt.UTC()
			if completedAt.IsZero() {
				completedAt = m.nowForLineage().UTC()
			}
			cand := ProvenanceRecheckCandidate{
				TaskName:             rec.Name,
				TaskID:               rec.TaskID,
				RecheckTargetClaimID: strings.TrimSpace(rec.RecheckTargetClaimID),
				RecheckRepairKey:     strings.TrimSpace(rec.RecheckRepairKey),
				ResultHash:           rec.ResultHash,
				ProtocolID:           nonEmpty(rec.ProtocolID, rec.Result.Lease.ProtocolID),
				Head:                 nonEmpty(rec.ProtocolHead, rec.Result.Head),
				Generation:           max(rec.Generation, rec.Result.Lease.Generation),
				CompletedAt:          completedAt,
				Artifacts:            slices.Clone(rec.Result.Artifacts),
			}
			if ls.artifacts != nil && len(rec.Result.Artifacts) > 0 {
				meta := provenance.ExtractArtifactMeta(rec.Result.Artifacts, ls.artifacts.GetByDigest)
				cand.CapsuleSHA256 = meta.CapsuleSHA256
				cand.VerificationMethod = meta.VerificationMethod
			}
			target.RecheckCandidates = append(target.RecheckCandidates, cand)
		}
	}
	return target, true
}

// SurfaceProvenanceAttention records deduplicated provenance drift attention
// events (Kind = "eventum_provenance_drift") and wakes @coordinator once.
// Unlike SurfaceEventumAttention, this explicitly accepts terminal
// TaskStatusAccepted tasks whose recorded Vestigium claims have drifted,
// expired, been revoked, or quarantined during selective recheck.
func (m *Manager) SurfaceProvenanceAttention(_ context.Context, swarmID string, items []ProvenanceAttentionItem) int {
	if m == nil || len(items) == 0 {
		return 0
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return 0
	}
	if err := m.lockHydrated(ls); err != nil {
		return 0
	}
	if !ls.active.Load() || ls.aggregate.Paused() {
		ls.mu.Unlock()
		return 0
	}
	status := ls.aggregate.Status()
	if status == SwarmStatusCancelled || status == SwarmStatusPruned || ls.aggregate.Archived() {
		ls.mu.Unlock()
		return 0
	}

	now := m.nowForLineage().UTC()
	tasks := ls.aggregate.Tasks()
	claimToTask := make(map[string]*TaskRecord, len(tasks))
	for _, rec := range tasks {
		if rec == nil {
			continue
		}
		if rec.TaskID != "" && !IsProvenanceRecheckTask(rec) {
			claimToTask[provenance.ClaimID(rec.TaskID)] = rec
		}
	}

	var (
		surfaced    int
		surfacedIDs []string
		coordLines  []string
		boardSeq    = ls.aggregate.BoardSeq()
		coordMem    = ls.aggregate.Member(RoleCoordinator)
		coordConv   string
		coordModel  string
	)
	if coordMem != nil && coordMem.State != MemberStateKilled && coordMem.ConversationID != "" {
		coordConv = coordMem.ConversationID
		coordModel = coordMem.ModelEnum
	}

	for _, it := range items {
		claimID := strings.TrimSpace(it.ClaimID)
		targetClaim := strings.TrimSpace(it.TargetClaimID)
		if claimID == "" {
			claimID = targetClaim
		}
		tn := sanitizeName(it.TaskName)
		var rec *TaskRecord
		if tn != "" {
			rec = tasks[tn]
		}
		if rec == nil && claimID != "" {
			if matched := claimToTask[claimID]; matched != nil {
				rec = matched
				tn = matched.Name
			}
		}
		if tn == "" && claimID == "" {
			continue
		}
		sev := strings.ToLower(strings.TrimSpace(it.Severity))
		if sev == "" {
			sev = "drift"
		}
		if rec != nil {
			// Accept terminal TaskStatusAccepted and non-terminal tasks; skip
			// surgically retired tasks unless reporting a quarantine/incident.
			switch rec.Status {
			case TaskStatusSkipped, TaskStatusCancelled, TaskStatusSuperseded, TaskStatusBypassed:
				if sev != "quarantined" && sev != "incident" {
					continue
				}
			}
		}

		reason := strings.TrimSpace(it.Reason)
		if reason == "" {
			reason = "provenance_drift"
		}
		rkey := strings.TrimSpace(it.RepairKey)
		evID := "eventum-prov-" + shortSHA256Hex(tn, claimID, rkey, reason, sev)[:24]
		if ls.aggregate.HasAttentionID(evID) {
			continue
		}

		summary := strings.TrimSpace(it.Summary)
		if summary == "" {
			summary = fmt.Sprintf("Eventum provenance %s on %s (claim=%s, reason=%s)",
				sev, nonEmpty(tn, claimID), nonEmpty(claimID, "unknown"), reason)
		}
		detail := strings.TrimSpace(it.NextAction)
		if detail == "" {
			detail = fmt.Sprintf("Inspect Vestigium claim %s and schedule a selective recheck rework task or operator resolution.", nonEmpty(claimID, tn))
		}

		ls.aggregate.AppendAttention(AttentionEvent{
			ID:        evID,
			Timestamp: now,
			TaskName:  tn,
			Kind:      ProvenanceDriftAttentionKind,
			Summary:   truncateText(summary, 240),
			Detail:    truncateText(detail, 320),
			Pending:   true,
		})
		surfaced++
		surfacedIDs = append(surfacedIDs, evID)
		coordLines = append(coordLines, fmt.Sprintf("- [EVENTUM PROVENANCE %s] Task %q (claim=%s, reason=%s): %s — %s",
			strings.ToUpper(sev), nonEmpty(tn, claimID), nonEmpty(claimID, "unknown"), reason,
			truncateText(summary, 160), truncateText(detail, 180)))
	}

	if surfaced > 0 {
		m.markDirtyLocked(ls)
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)

	if surfaced > 0 && status == SwarmStatusActive && coordConv != "" && m.waker != nil {
		m.waker.ScheduleEvent(wakeRequest{
			swarmID:      swarmID,
			memberName:   RoleCoordinator,
			convID:       coordConv,
			modelEnum:    coordModel,
			seq:          boardSeq,
			deliveryKey:  "evprov-" + shortSHA256Hex(surfacedIDs...)[:16],
			reason:       fmt.Sprintf("eventum provenance drift (%d claim(s))", surfaced),
			actionPrompt: strings.Join(coordLines, "\n"),
			urgent:       true,
			commitment:   true,
		})
	}
	return surfaced
}

func validateProvenanceIdentifier(field, val string) error {
	if val == "" {
		return fmt.Errorf("%s must not be empty", field)
	}
	if len(val) > 256 || !utf8.ValidString(val) {
		return fmt.Errorf("%s must be valid UTF-8 <= 256 bytes", field)
	}
	for _, r := range val {
		if r <= 0x20 || r == 0x7f {
			return fmt.Errorf("%s must not contain whitespace or control characters", field)
		}
	}
	return nil
}
