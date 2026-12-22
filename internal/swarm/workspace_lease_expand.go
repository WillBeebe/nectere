package swarm

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
	"github.com/WillBeebe/nexum/v3/nex"
)

const LeaseExpandedDomain = "nectere.lease_expanded.v1"

// ExpandTaskLeaseRequest asks for a self-service atomic write-lease expansion on
// an active task already leased to the calling worker.
type ExpandTaskLeaseRequest struct {
	SwarmID                 string   `json:"swarm_id"`
	CallerConvID            string   `json:"caller_conv_id"`
	TaskName                string   `json:"task_name"`
	Paths                   []string `json:"paths,omitempty"`
	IncludeMatchingPkgTests bool     `json:"include_matching_pkg_tests,omitempty"`
}

// ExpandTaskLeaseResult reports the paths granted by ExpandTaskLease along with
// the committed task OwnedPaths and board Commitment Card reference.
type ExpandTaskLeaseResult struct {
	SwarmID       string   `json:"swarm_id"`
	TaskName      string   `json:"task_name"`
	Assignee      string   `json:"assignee"`
	AddedPaths    []string `json:"added_paths"`
	OwnedPaths    []string `json:"owned_paths"`
	BoardSeq      uint64   `json:"board_seq,omitempty"`
	ReceiptDigest string   `json:"receipt_digest,omitempty"`
}

// ConflictMetadata describes a fail-closed path-lease collision during
// ExpandTaskLease along with concrete resolution alternatives.
type ConflictMetadata struct {
	ConflictingTask    string `json:"conflicting_task"`
	ConflictingSwarmID string `json:"conflicting_swarm_id,omitempty"`
	Owner              string `json:"owner"`
	OverlappingPath    string `json:"overlapping_path"`
	Mode               string `json:"mode,omitempty"`
	Pending            bool   `json:"pending,omitempty"`
	ReviewPin          bool   `json:"review_pin,omitempty"`
	Suggestion         string `json:"suggestion"`
}

// LeaseExpansionConflictError is returned when ExpandTaskLease collides with an
// active or waiting task's path ownership.
type LeaseExpansionConflictError struct {
	RequestedPath string           `json:"requested_path"`
	Conflict      ConflictMetadata `json:"conflict"`
}

func (e *LeaseExpansionConflictError) Error() string {
	if e == nil {
		return "lease expansion conflict"
	}
	c := e.Conflict
	owner := c.Owner
	if owner == "" {
		owner = "unclaimed"
	} else {
		owner = "@" + owner
	}
	return fmt.Sprintf("expand_lease conflict on %q: overlaps task %q (%s, path=%q) — %s",
		e.RequestedPath, c.ConflictingTask, owner, c.OverlappingPath, c.Suggestion)
}

// LeaseExpandedReceipt is the canonical Ed25519-signed payload emitted on the
// Two-Plane Board when a self-service lease expansion succeeds.
type LeaseExpandedReceipt struct {
	SwarmID    string   `json:"swarm_id"`
	TaskName   string   `json:"task_name"`
	Generation uint64   `json:"generation"`
	Assignee   string   `json:"assignee"`
	AddedPaths []string `json:"added_paths"`
	OwnedPaths []string `json:"owned_paths"`
	SignerPub  string   `json:"signer_pub"`
	Timestamp  string   `json:"timestamp"`
}

// VerifyLeaseExpandedEntry verifies the SHA-256 Digest and Ed25519 signature of
// a lease_expanded Commitment Card emitted by ExpandTaskLease.
func VerifyLeaseExpandedEntry(e BoardEntry, swarmID string, signerPub nex.Public) error {
	if e.Kind != BoardKindCommitment || e.Action != "lease_expanded" {
		return fmt.Errorf("board entry #%d is not a lease_expanded commitment card", e.Seq)
	}
	if e.Meta == nil || e.Meta["signature"] == "" || e.Meta["timestamp"] == "" {
		return fmt.Errorf("lease_expanded entry #%d missing signature metadata", e.Seq)
	}
	var gen uint64
	if _, err := fmt.Sscanf(e.Meta["generation"], "%d", &gen); err != nil {
		return fmt.Errorf("lease_expanded entry #%d invalid generation: %w", e.Seq, err)
	}
	splitCSV := func(s string) []string {
		if strings.TrimSpace(s) == "" {
			return nil
		}
		return strings.Split(s, ",")
	}
	receipt := LeaseExpandedReceipt{
		SwarmID:    swarmID,
		TaskName:   e.TaskName,
		Generation: gen,
		Assignee:   e.Author,
		AddedPaths: splitCSV(e.Meta["added_paths"]),
		OwnedPaths: splitCSV(e.Meta["owned_paths"]),
		SignerPub:  e.Meta["signer_pub"],
		Timestamp:  e.Meta["timestamp"],
	}
	if signerPub.ID() != "" && receipt.SignerPub != "" && signerPub.ID() != receipt.SignerPub {
		return fmt.Errorf("lease_expanded entry #%d signer mismatch: %s != %s", e.Seq, signerPub.ID(), receipt.SignerPub)
	}
	wantDigest := nex.Hash(receipt)
	if e.Digest != wantDigest {
		return fmt.Errorf("lease_expanded entry #%d digest mismatch: got %s want %s", e.Seq, e.Digest, wantDigest)
	}
	sigBytes, err := hex.DecodeString(e.Meta["signature"])
	if err != nil {
		return fmt.Errorf("lease_expanded entry #%d invalid signature hex: %w", e.Seq, err)
	}
	if err := nex.Verify(signerPub, LeaseExpandedDomain, receipt, sigBytes); err != nil {
		return fmt.Errorf("lease_expanded entry #%d invalid signature: %w", e.Seq, err)
	}
	return nil
}

// ExpandTaskLease grants self-service exclusive write leases for disjoint paths
// inside the swarm's path_envelope without waking the coordinator.
func (m *Manager) ExpandTaskLease(req ExpandTaskLeaseRequest) (*ExpandTaskLeaseResult, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	taskName := sanitizeName(req.TaskName)
	if taskName == "" {
		return nil, errors.New("task_name is required")
	}

	ls.mu.Lock()
	defer ls.mu.Unlock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return nil, fmt.Errorf("swarm %q is not active", ls.swarmID)
	}
	rec := ls.aggregate.Task(taskName)
	if rec == nil {
		return nil, fmt.Errorf("task %q not found in swarm %q", taskName, ls.aggregate.SwarmID())
	}
	if rec.Status != TaskStatusActive || rec.Lease == nil || rec.Assignee != caller {
		return nil, fmt.Errorf("caller @%s does not hold an active lease on task %q (status=%s owner=%q)", caller, taskName, rec.Status, rec.Assignee)
	}
	if rec.ReadOnly {
		return nil, fmt.Errorf("read_only task %q cannot acquire writable owned_paths", taskName)
	}
	if ls.aggregate.TaskOperationToken(taskName) != 0 {
		return nil, fmt.Errorf("task %q has another operation already in progress", taskName)
	}

	var pathEnvelope []string
	if lin := ls.aggregate.Lineage(); lin != nil {
		pathEnvelope = lin.PathEnvelope
	}
	cleanRequested, err := workspace.SanitizeExpandedPaths(req.Paths, pathEnvelope)
	if err != nil {
		return nil, err
	}
	if len(cleanRequested) == 0 && !req.IncludeMatchingPkgTests {
		return nil, errors.New("at least one path or include_matching_pkg_tests=true is required")
	}

	assigneeMem := ls.aggregate.Member(caller)
	bypassLocalPathIndex := memberBypassesLocalPathIndex(assigneeMem)
	wsURIs := ls.aggregate.WorkspaceURIs()
	leaseReq := ls.buildPathLeaseReqLocked(rec, caller)

	// Collect optional unowned *_test.go files matching owned/requested packages.
	var candidates []string
	candidates = append(candidates, cleanRequested...)
	if req.IncludeMatchingPkgTests {
		baseOwned := append(slices.Clone(rec.OwnedPaths), cleanRequested...)
		pkgTests := m.collectUnownedPkgTestsLocked(ls, taskName, baseOwned, cleanRequested, pathEnvelope, wsURIs, leaseReq, bypassLocalPathIndex)
		for _, pt := range pkgTests {
			if !slices.Contains(candidates, pt) {
				candidates = append(candidates, pt)
			}
		}
	}

	// Filter already-owned exact paths cleanly.
	var needed []string
	for _, p := range candidates {
		if !slices.Contains(rec.OwnedPaths, p) && !slices.Contains(needed, p) {
			needed = append(needed, p)
		}
	}
	if len(needed) == 0 {
		return &ExpandTaskLeaseResult{
			SwarmID:    ls.aggregate.SwarmID(),
			TaskName:   taskName,
			Assignee:   caller,
			OwnedPaths: slices.Clone(rec.OwnedPaths),
			BoardSeq:   ls.aggregate.BoardSeq(),
		}, nil
	}

	// Check non-terminal tasks inside this swarm (including non-auto_dispatch
	// waiting/unclaimed tasks that may not be registered in pathIndex yet).
	if conflict := findLocalTaskPathOverlapLocked(ls, taskName, needed); conflict != nil {
		return nil, m.formatLeaseExpansionConflictLocked(ls, conflict, conflict.Path)
	}

	// Atomically verify & acquire in leaf-locked PathIndex unless worker is isolated
	// (worktree / remote Comlink host).
	var trieAdded []string
	if !bypassLocalPathIndex && m != nil && m.pathIndex != nil {
		added, conflict, pErr := m.pathIndex.TryExpandWritePaths(wsURIs, leaseReq, needed)
		if pErr != nil {
			return nil, pErr
		}
		if conflict != nil {
			return nil, m.formatLeaseExpansionConflictLocked(ls, conflict, conflict.Path)
		}
		trieAdded = added
	}

	rollbackTrie := func() {
		if len(trieAdded) > 0 && !bypassLocalPathIndex && m != nil && m.pathIndex != nil {
			// Restore previous write/read state cleanly on error.
			m.pathIndex.RestoreTaskLease(wsURIs, leaseReq, TaskStatusActive, ls.aggregate.PathLeaseMode())
		}
	}

	_, pub, ok, idErr := ls.vault.Identity(caller)
	if idErr != nil || !ok {
		rollbackTrie()
		return nil, fmt.Errorf("missing vault identity for @%s", caller)
	}

	now := m.nowForLineage().UTC()
	app := slices.Clone(needed)
	nextOwned := append(slices.Clone(rec.OwnedPaths), app...)

	// Sign and append the board Commitment Card before mutating aggregate state so
	// signing or board-append errors leave both PathIndex and OwnedPaths untouched.
	receipt := LeaseExpandedReceipt{
		SwarmID:    ls.aggregate.SwarmID(),
		TaskName:   taskName,
		Generation: rec.Generation,
		Assignee:   caller,
		AddedPaths: app,
		OwnedPaths: nextOwned,
		SignerPub:  pub.ID(),
		Timestamp:  now.Format(time.RFC3339Nano),
	}
	sigBytes, signErr := ls.vault.SignDomain(caller, LeaseExpandedDomain, receipt)
	if signErr != nil {
		rollbackTrie()
		return nil, signErr
	}
	digest := nex.Hash(receipt)
	sigHex := hex.EncodeToString(sigBytes)

	entry, boardErr := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "lease_expanded",
		Author:   caller,
		Mentions: slices.Clone(rec.RequiredWitnesses),
		TaskName: taskName,
		Channel:  "task:" + taskName,
		Text:     fmt.Sprintf("Self-service lease expanded for %q (gen %d, @%s): added [%s]", taskName, rec.Generation, caller, strings.Join(app, ", ")),
		Digest:   digest,
		Head:     ls.aggregate.NexumPlanHead(),
		Meta: map[string]string{
			"generation":  fmt.Sprintf("%d", rec.Generation),
			"assignee":    caller,
			"added_paths": strings.Join(app, ","),
			"owned_paths": strings.Join(nextOwned, ","),
			"domain":      LeaseExpandedDomain,
			"signer_pub":  pub.ID(),
			"signature":   sigHex,
			"timestamp":   receipt.Timestamp,
		},
	})
	if boardErr != nil {
		rollbackTrie()
		return nil, boardErr
	}

	tasks := ls.aggregate.Tasks()
	if target := tasks[taskName]; target != nil {
		target.OwnedPaths = slices.Clone(nextOwned)
		target.UpdatedAt = now
		ls.aggregate.RestoreTasks(tasks, ls.aggregate.TaskOrder())
	}

	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	if fErr := ls.flushDirtyLocked(); fErr != nil {
		m.scheduleDirtyFlushLocked(ls)
	}
	if !bypassLocalPathIndex {
		m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), wsURIs)
	}
	return &ExpandTaskLeaseResult{
		SwarmID:       ls.aggregate.SwarmID(),
		TaskName:      taskName,
		Assignee:      caller,
		AddedPaths:    slices.Clone(app),
		OwnedPaths:    slices.Clone(nextOwned),
		BoardSeq:      entry.Seq,
		ReceiptDigest: digest,
	}, nil
}

func findLocalTaskPathOverlapLocked(ls *liveSwarm, selfTask string, candidates []string) *pathConflict {
	sid := ls.aggregate.SwarmID()
	for _, tn := range ls.aggregate.TaskOrder() {
		if tn == selfTask {
			continue
		}
		other := ls.aggregate.Task(tn)
		if other == nil || IsTaskTerminalStatus(other.Status) || other.ReadOnly || len(other.OwnedPaths) == 0 {
			continue
		}
		if (other.Status == TaskStatusReported || other.Status == TaskStatusReviewed) && ls.aggregate.PathLeaseMode() == PathLeaseModeReleaseOnReport {
			continue
		}
		cleanOther, err := SanitizePathList(other.OwnedPaths)
		if err != nil {
			continue
		}
		for _, cp := range candidates {
			for _, op := range cleanOther {
				if pathsOverlapCanon(cp, op) {
					return &pathConflict{
						SwarmID:   sid,
						TaskName:  other.Name,
						Assignee:  other.Assignee,
						Path:      cp,
						Mode:      leaseModeWrite,
						Pending:   other.Status != TaskStatusActive,
						ReviewPin: other.Status == TaskStatusReported || other.Status == TaskStatusReviewed,
					}
				}
			}
		}
	}
	return nil
}

func pathsOverlapCanon(a, b string) bool {
	return a == "." || b == "." || a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func (m *Manager) collectUnownedPkgTestsLocked(
	ls *liveSwarm,
	selfTask string,
	ownedPaths, alreadyAdded, envelope, wsURIs []string,
	leaseReq pathLeaseRequest,
	bypassLocalPathIndex bool,
) []string {
	wsDirs := workspaceURIsToLocalDirs(wsURIs)
	if len(wsDirs) == 0 || len(ownedPaths) == 0 {
		return nil
	}
	cleanOwned, err := SanitizePathList(ownedPaths)
	if err != nil || len(cleanOwned) == 0 {
		return nil
	}
	var pkgDirs []string
	for _, op := range cleanOwned {
		d := op
		isDir := false
		for _, wsDir := range wsDirs {
			full := filepath.Join(wsDir, filepath.FromSlash(op))
			if info, sErr := os.Stat(full); sErr == nil && info.IsDir() {
				isDir = true
				break
			}
		}
		if !isDir && op != "." {
			d = path.Dir(op)
		}
		if !slices.Contains(pkgDirs, d) {
			pkgDirs = append(pkgDirs, d)
		}
	}

	var candidates []string
	for _, d := range pkgDirs {
		for _, wsDir := range wsDirs {
			fullDir := wsDir
			if d != "." {
				fullDir = filepath.Join(wsDir, filepath.FromSlash(d))
			}
			entries, rErr := os.ReadDir(fullDir)
			if rErr != nil {
				continue
			}
			for _, ent := range entries {
				if ent.IsDir() || !strings.HasSuffix(ent.Name(), "_test.go") {
					continue
				}
				rel := ent.Name()
				if d != "." {
					rel = d + "/" + ent.Name()
				}
				if slices.Contains(ownedPaths, rel) || slices.Contains(alreadyAdded, rel) || slices.Contains(candidates, rel) {
					continue
				}
				if len(envelope) > 0 && !pathCoveredByEnvelope(rel, envelope) {
					continue
				}
				if findLocalTaskPathOverlapLocked(ls, selfTask, []string{rel}) != nil {
					continue
				}
				candidates = append(candidates, rel)
			}
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	slices.Sort(candidates)
	if !bypassLocalPathIndex && m != nil && m.pathIndex != nil {
		candidates = m.pathIndex.FilterUnownedPaths(wsURIs, leaseReq, candidates)
	}
	return candidates
}
