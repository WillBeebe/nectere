package swarm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
)

var (
	ErrMergeUnapprovedTask    = errors.New("repo merge rejected: task is not witness-accepted")
	ErrMergePathUnsafe        = errors.New("repo merge rejected: unsafe repository or path outside root")
	ErrMergePathOverlap       = errors.New("repo merge rejected: overlapping owned_paths or dirty file conflict")
	ErrMergeBlockedByQuestion = errors.New("repo merge rejected: referenced human question is unresolved")
)

// RepoMergeTarget specifies one witness-approved, path-disjoint merge or scoped commit unit.
type RepoMergeTarget struct {
	RepoRoot      string         `json:"repo_root"`
	TaskName      string         `json:"task_name"`
	OwnedPaths    []string       `json:"owned_paths"`
	ChildWorktree *worktree.Info `json:"child_worktree,omitempty"`
	SourceFiles   []string       `json:"source_files,omitempty"`
	CommitMessage string         `json:"commit_message,omitempty"`
}

// RepoMergePipelineRequest configures verified multi-repo merging across target_repos[].
type RepoMergePipelineRequest struct {
	SwarmID            string            `json:"swarm_id"`
	FollowUpID         string            `json:"follow_up_id,omitempty"`
	DependsOnQuestions []string          `json:"depends_on_questions,omitempty"`
	AllowedRepoRoots   []string          `json:"allowed_repo_roots,omitempty"`
	Targets            []RepoMergeTarget `json:"targets"`
}

// RepoMergeReceipt records the verified git result for one merged repository target.
type RepoMergeReceipt struct {
	RepoRoot         string   `json:"repo_root"`
	TaskName         string   `json:"task_name"`
	Mode             string   `json:"mode"`
	Status           string   `json:"status"`
	Branch           string   `json:"branch,omitempty"`
	HeadCommit       string   `json:"head_commit,omitempty"`
	MergedFromCommit string   `json:"merged_from_commit,omitempty"`
	TouchedFiles     []string `json:"touched_files,omitempty"`
	OwnedPaths       []string `json:"owned_paths,omitempty"`
}

// RepoMergePipelineResult summarizes a verified multi-repo merge pipeline run.
type RepoMergePipelineResult struct {
	SwarmID         string                `json:"swarm_id"`
	Receipts        []RepoMergeReceipt    `json:"receipts"`
	MemoriaReceipts []memoria.RepoReceipt `json:"memoria_receipts"`
	RecordedAt      time.Time             `json:"recorded_at"`
}

type validatedMergeTarget struct {
	target       RepoMergeTarget
	evalRepoRoot string
	ownedPaths   []string
	sourceFiles  []string
}

// RunVerifiedRepoMergePipeline validates witness approval, repo/path confinement (including
// symlink traversal rejection), and owned_paths disjointness before executing disjoint worktree
// merges or isolated-index scoped commits across target_repos[]. Unrelated open human questions
// do not block merging unless explicitly named in req.DependsOnQuestions.
func (m *Manager) RunVerifiedRepoMergePipeline(ctx context.Context, req RepoMergePipelineRequest) (*RepoMergePipelineResult, error) {
	if m == nil {
		return nil, errors.New("swarm manager not initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sid := strings.TrimSpace(req.SwarmID)
	if sid == "" {
		return nil, errors.New("repo merge pipeline requires swarm_id")
	}
	if len(req.Targets) == 0 {
		return nil, errors.New("repo merge pipeline requires at least one target")
	}

	snap, ok := m.GetSwarm(sid)
	if !ok || snap == nil {
		return nil, fmt.Errorf("repo merge pipeline: swarm %q not found", sid)
	}

	if err := m.checkBlockingQuestionsForMerge(sid, snap, req.DependsOnQuestions); err != nil {
		return nil, err
	}

	allowedRoots, err := resolveAllowedMergeContainers(req.AllowedRepoRoots, snap.WorkspaceURIs)
	if err != nil {
		return nil, err
	}

	validated, err := m.preflightMergeTargets(ctx, snap, req.Targets, allowedRoots)
	if err != nil {
		return nil, err
	}

	receipts := make([]RepoMergeReceipt, 0, len(validated))
	memReceipts := make([]memoria.RepoReceipt, 0, len(validated))
	for _, vt := range validated {
		var rec RepoMergeReceipt
		if vt.target.ChildWorktree != nil {
			rec, err = m.executeWorktreeMergeTarget(ctx, vt)
		} else {
			rec, err = executeScopedIndexCommitTarget(ctx, vt)
		}
		if err != nil {
			if snap.Status == SwarmStatusActive && len(memReceipts) > 0 {
				_ = m.RegisterSwarmRepoReceipts(sid, memReceipts)
			}
			return &RepoMergePipelineResult{
				SwarmID:         sid,
				Receipts:        receipts,
				MemoriaReceipts: memReceipts,
				RecordedAt:      m.nowForLineage().UTC(),
			}, err
		}
		receipts = append(receipts, rec)

		dirtyNow, _, dirtyErr := worktree.DirtyPaths(ctx, vt.evalRepoRoot)
		memReceipts = append(memReceipts, memoria.RepoReceipt{
			Repo:          vt.evalRepoRoot,
			Branch:        rec.Branch,
			BaseCommitSHA: rec.MergedFromCommit,
			CommitSHA:     rec.HeadCommit,
			HeadSHA:       rec.HeadCommit,
			Merged:        true,
			Dirty:         dirtyErr != nil || len(dirtyNow) > 0,
			TestStatus:    "passed",
			OwnedPaths:    slices.Clone(vt.ownedPaths),
			VerifiedAt:    m.nowForLineage().UTC(),
		})
	}

	// Best-effort registration onto active handoff staging before closeout; closed swarms keep result directly.
	if snap.Status == SwarmStatusActive {
		_ = m.RegisterSwarmRepoReceipts(sid, memReceipts)
	}

	return &RepoMergePipelineResult{
		SwarmID:         sid,
		Receipts:        receipts,
		MemoriaReceipts: memReceipts,
		RecordedAt:      m.nowForLineage().UTC(),
	}, nil
}

func (m *Manager) checkBlockingQuestionsForMerge(sid string, snap *SwarmSnapshot, dependsOn []string) error {
	if len(dependsOn) == 0 {
		return nil
	}
	var handoffRec *memoria.SwarmHandoffRecord
	if m.handoffs != nil && m.handoffs.store != nil {
		if rec, err := m.SwarmHandoff(sid); err == nil {
			handoffRec = rec
		}
	}
	for _, rawDep := range dependsOn {
		dep := strings.TrimSpace(rawDep)
		if dep == "" {
			continue
		}
		if isQuestionResolvedForMerge(snap, handoffRec, dep, m.nowForLineage().UTC()) {
			continue
		}
		return fmt.Errorf("%w: dependency %q is unresolved", ErrMergeBlockedByQuestion, dep)
	}
	return nil
}

func isQuestionResolvedForMerge(snap *SwarmSnapshot, handoffRec *memoria.SwarmHandoffRecord, key string, now time.Time) bool {
	if handoffRec != nil {
		for _, q := range handoffRec.AllQuestions() {
			if q.QuestionID == key || q.DedupKey == key {
				return q.Status == memoria.HandoffQuestionAnswered || q.Status == memoria.HandoffQuestionDismissed
			}
		}
	}
	if snap != nil && len(snap.Attention) > 0 {
		unresolved, resolved := extractHandoffQuestions(snap.SwarmID, snap.Attention, now)
		for _, q := range append(unresolved, resolved...) {
			if q.QuestionID == key || q.DedupKey == key || q.AttentionEventID == key {
				return q.Status == memoria.HandoffQuestionAnswered || q.Status == memoria.HandoffQuestionDismissed
			}
		}
	}
	return false
}

func resolveAllowedMergeContainers(explicit []string, wsURIs []string) ([]string, error) {
	var raw []string
	if len(explicit) > 0 {
		raw = explicit
	} else {
		for _, uri := range wsURIs {
			u := strings.TrimSpace(uri)
			switch {
			case u == "":
			case strings.HasPrefix(u, "file://"):
				raw = append(raw, strings.TrimPrefix(u, "file://"))
			case filepath.IsAbs(u):
				raw = append(raw, u)
			}
		}
	}
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(raw))
	for _, r := range raw {
		if hasTraversalSegment(r) {
			return nil, fmt.Errorf("%w: allowed repo root %q contains traversal segment", ErrMergePathUnsafe, r)
		}
		resolved, err := filepath.EvalSymlinks(filepath.Clean(r))
		if err != nil {
			return nil, fmt.Errorf("%w: allowed repo root %q invalid: %w", ErrMergePathUnsafe, r, err)
		}
		out = append(out, resolved)
	}
	return out, nil
}

func (m *Manager) preflightMergeTargets(ctx context.Context, snap *SwarmSnapshot, targets []RepoMergeTarget, allowedRoots []string) ([]validatedMergeTarget, error) {
	validated := make([]validatedMergeTarget, 0, len(targets))
	seenPerRepo := make(map[string][]validatedMergeTarget)

	for _, t := range targets {
		vt, err := m.validateSingleMergeTarget(ctx, snap, t, allowedRoots)
		if err != nil {
			return nil, err
		}
		for _, prev := range seenPerRepo[vt.evalRepoRoot] {
			if ownedPatternsOverlap(prev.ownedPaths, vt.ownedPaths) {
				return nil, fmt.Errorf("%w: tasks %q and %q overlap within repo %q", ErrMergePathOverlap, prev.target.TaskName, vt.target.TaskName, vt.evalRepoRoot)
			}
		}
		seenPerRepo[vt.evalRepoRoot] = append(seenPerRepo[vt.evalRepoRoot], vt)
		validated = append(validated, vt)
	}
	return validated, nil
}

var (
	repoMergeConflictHookMu sync.Mutex
	repoMergeConflictHooks  = make(map[string]func([]string, pathLeaseRequest) (*pathConflict, error))
)

func setTestRepoMergeConflictHook(swarmID string, fn func([]string, pathLeaseRequest) (*pathConflict, error)) {
	repoMergeConflictHookMu.Lock()
	defer repoMergeConflictHookMu.Unlock()
	if fn == nil {
		delete(repoMergeConflictHooks, swarmID)
	} else {
		repoMergeConflictHooks[swarmID] = fn
	}
}

func checkTargetPathLeaseConflict(m *Manager, wsURIs []string, req pathLeaseRequest) (*pathConflict, error) {
	repoMergeConflictHookMu.Lock()
	hook := repoMergeConflictHooks[req.SwarmID]
	repoMergeConflictHookMu.Unlock()
	if hook != nil {
		return hook(wsURIs, req)
	}
	return m.pathIndex.CheckConflict(wsURIs, req)
}

func (m *Manager) validateSingleMergeTarget(ctx context.Context, snap *SwarmSnapshot, t RepoMergeTarget, allowedRoots []string) (validatedMergeTarget, error) {
	taskName := sanitizeName(t.TaskName)
	if taskName == "" {
		return validatedMergeTarget{}, fmt.Errorf("%w: missing task_name", ErrMergeUnapprovedTask)
	}
	task, exists := snap.Tasks[taskName]
	if !exists || task == nil {
		return validatedMergeTarget{}, fmt.Errorf("%w: task %q not found in swarm %s", ErrMergeUnapprovedTask, taskName, snap.SwarmID)
	}
	if err := validateWitnessApprovedTask(snap, task, taskName); err != nil {
		return validatedMergeTarget{}, err
	}

	if len(task.OwnedPaths) == 0 {
		return validatedMergeTarget{}, fmt.Errorf("%w (%w): task %q has empty witness-approved owned_paths envelope", ErrMergeUnapprovedTask, ErrMergePathOverlap, taskName)
	}
	taskOwned, err := SanitizePathList(task.OwnedPaths)
	if err != nil || len(taskOwned) == 0 {
		if err != nil {
			return validatedMergeTarget{}, fmt.Errorf("%w: task %q approved owned_paths invalid: %w", ErrMergePathUnsafe, taskName, err)
		}
		return validatedMergeTarget{}, fmt.Errorf("%w (%w): task %q has empty witness-approved owned_paths envelope", ErrMergeUnapprovedTask, ErrMergePathOverlap, taskName)
	}

	rawOwned := t.OwnedPaths
	if len(rawOwned) == 0 {
		rawOwned = taskOwned
	}
	cleanOwned, err := SanitizePathList(rawOwned)
	if err != nil || len(cleanOwned) == 0 {
		if err != nil {
			return validatedMergeTarget{}, fmt.Errorf("%w: task %q owned_paths invalid: %w", ErrMergePathUnsafe, taskName, err)
		}
		return validatedMergeTarget{}, fmt.Errorf("%w: task %q has empty owned_paths", ErrMergePathUnsafe, taskName)
	}
	for _, p := range cleanOwned {
		if !PathCoveredByEnvelope(p, taskOwned) {
			return validatedMergeTarget{}, fmt.Errorf("%w: target path %q exceeds witness-approved owned_paths of task %q", ErrMergePathOverlap, p, taskName)
		}
	}

	// Reject overlapping active writer tasks inside the same swarm.
	for otherName, other := range snap.Tasks {
		if otherName == taskName || other == nil || other.ReadOnly || len(other.OwnedPaths) == 0 {
			continue
		}
		if other.Status == TaskStatusActive || other.Status == TaskStatusReported || other.Status == TaskStatusReviewed {
			if ownedPatternsOverlap(cleanOwned, other.OwnedPaths) {
				return validatedMergeTarget{}, fmt.Errorf("%w: task %q overlaps active task %q (status=%s)", ErrMergePathOverlap, taskName, otherName, other.Status)
			}
		}
	}

	evalRepoRoot, err := validateMergeRepoRoot(t.RepoRoot, allowedRoots)
	if err != nil {
		return validatedMergeTarget{}, err
	}

	// Reject cross-swarm active write leases overlapping this target's owned_paths.
	if m.pathIndex != nil {
		wsURIs := mergeWorkspaceCheckURIs(snap.WorkspaceURIs, evalRepoRoot)
		c, cErr := checkTargetPathLeaseConflict(m, wsURIs, pathLeaseRequest{
			RootSwarmID: snap.SwarmID,
			SwarmID:     snap.SwarmID,
			TaskName:    taskName,
			OwnedPaths:  cleanOwned,
		})
		if cErr != nil {
			return validatedMergeTarget{}, fmt.Errorf("%w: path lease check failed: %w", ErrMergePathOverlap, cErr)
		}
		if c != nil && c.Mode == leaseModeWrite && c.SwarmID != "" && c.SwarmID != snap.SwarmID {
			return validatedMergeTarget{}, fmt.Errorf("%w: active lease held by swarm %s task %s on %q", ErrMergePathOverlap, c.SwarmID, c.TaskName, c.Path)
		}
	}

	if t.ChildWorktree != nil {
		if m.wt == nil {
			return validatedMergeTarget{}, errors.New("repo merge pipeline: worktree manager unavailable")
		}
		if err := validateChildWorktreeBeforeMerge(ctx, evalRepoRoot, t.ChildWorktree, cleanOwned); err != nil {
			return validatedMergeTarget{}, err
		}
		return validatedMergeTarget{
			target:       t,
			evalRepoRoot: evalRepoRoot,
			ownedPaths:   cleanOwned,
		}, nil
	}

	if len(t.SourceFiles) == 0 {
		return validatedMergeTarget{}, fmt.Errorf("%w: repo target %q requires child_worktree or source_files", ErrMergePathUnsafe, evalRepoRoot)
	}
	cleanFiles := make([]string, 0, len(t.SourceFiles))
	seenFile := make(map[string]bool, len(t.SourceFiles))
	for _, rawFile := range t.SourceFiles {
		rel, err := validateScopedRepoFile(evalRepoRoot, rawFile, cleanOwned)
		if err != nil {
			return validatedMergeTarget{}, err
		}
		if !seenFile[rel] {
			seenFile[rel] = true
			cleanFiles = append(cleanFiles, rel)
		}
	}
	slices.Sort(cleanFiles)

	return validatedMergeTarget{
		target:       t,
		evalRepoRoot: evalRepoRoot,
		ownedPaths:   cleanOwned,
		sourceFiles:  cleanFiles,
	}, nil
}

func validateMergeRepoRoot(rawRoot string, allowedRoots []string) (string, error) {
	trimmed := strings.TrimSpace(rawRoot)
	if trimmed == "" {
		return "", fmt.Errorf("%w: empty repo_root", ErrMergePathUnsafe)
	}
	if hasTraversalSegment(trimmed) {
		return "", fmt.Errorf("%w: repo_root %q contains traversal segment", ErrMergePathUnsafe, rawRoot)
	}
	if !filepath.IsAbs(trimmed) {
		return "", fmt.Errorf("%w: repo_root %q must be an absolute path", ErrMergePathUnsafe, rawRoot)
	}
	cleaned := filepath.Clean(trimmed)
	evalRoot, err := filepath.EvalSymlinks(cleaned)
	if err != nil {
		return "", fmt.Errorf("%w: repo_root %q resolve failed: %w", ErrMergePathUnsafe, rawRoot, err)
	}
	info, err := os.Stat(evalRoot)
	if err != nil || !info.IsDir() {
		return "", fmt.Errorf("%w: repo_root %q is not a directory", ErrMergePathUnsafe, rawRoot)
	}
	if !worktree.IsGitRepoDir(evalRoot) {
		return "", fmt.Errorf("%w: repo_root %q is not a git repository", ErrMergePathUnsafe, rawRoot)
	}
	if len(allowedRoots) > 0 {
		contained := false
		for _, base := range allowedRoots {
			if isPathEqualOrUnder(base, evalRoot) {
				contained = true
				break
			}
		}
		if !contained {
			return "", fmt.Errorf("%w: repo_root %q resolves to %q outside allowed container roots", ErrMergePathUnsafe, rawRoot, evalRoot)
		}
	} else {
		// Reject a terminal symlinked repo directory when no explicit container allowlist is set.
		if linfo, lerr := os.Lstat(cleaned); lerr == nil && linfo.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("%w: repo_root %q cannot be a symlink", ErrMergePathUnsafe, rawRoot)
		}
	}
	return evalRoot, nil
}

func validateChildWorktreeBeforeMerge(ctx context.Context, evalRepoRoot string, child *worktree.Info, ownedPaths []string) error {
	childTip, err := resolveChildMergeTip(ctx, evalRepoRoot, child)
	if err != nil {
		return err
	}
	headSHA, err := runGitOut(ctx, evalRepoRoot, "rev-parse", "--verify", "HEAD")
	if err != nil {
		return fmt.Errorf("repo merge: resolve HEAD in %q: %w", evalRepoRoot, err)
	}
	diffBase, mbErr := runGitOut(ctx, evalRepoRoot, "merge-base", headSHA, childTip)
	if mbErr != nil || strings.TrimSpace(diffBase) == "" {
		return fmt.Errorf("%w: resolve merge-base between HEAD (%s) and child tip (%s): %v", ErrMergePathUnsafe, headSHA, childTip, mbErr)
	}
	rawDiff, err := runGitBytes(ctx, evalRepoRoot, nil, nil, "diff", "--name-only", "-z", diffBase, childTip)
	if err != nil {
		return fmt.Errorf("repo merge: inspect child diff %s..%s: %w", diffBase, childTip, err)
	}
	for _, rel := range splitNulStrings(rawDiff) {
		if _, err := validateScopedRepoFile(evalRepoRoot, rel, ownedPaths); err != nil {
			return err
		}
		if err := validateGitTreeEntrySymlink(ctx, evalRepoRoot, childTip, rel); err != nil {
			return err
		}
	}
	return nil
}

func resolveChildMergeTip(ctx context.Context, evalRepoRoot string, child *worktree.Info) (string, error) {
	if child == nil {
		return "", errors.New("child worktree missing")
	}
	branch := strings.TrimSpace(child.Branch)
	if branch != "" {
		if tip, err := runGitOut(ctx, evalRepoRoot, "rev-parse", "--verify", "refs/heads/"+branch); err == nil && tip != "" {
			return tip, nil
		}
	}
	if p := strings.TrimSpace(child.Path); p != "" {
		if tip, err := runGitOut(ctx, p, "rev-parse", "--verify", "HEAD"); err == nil && tip != "" {
			return tip, nil
		}
	}
	return "", fmt.Errorf("%w: unable to resolve child worktree tip commit", ErrMergePathUnsafe)
}

func validateGitTreeEntrySymlink(ctx context.Context, repoRoot, treeish, relPath string) error {
	raw, err := runGitBytes(ctx, repoRoot, nil, nil, "--literal-pathspecs", "ls-tree", "-z", treeish, "--", relPath)
	if err != nil {
		return fmt.Errorf("%w: inspect tree entry %q at %s: %w", ErrMergePathUnsafe, relPath, treeish, err)
	}
	if len(raw) == 0 {
		return nil
	}
	trimmed := strings.TrimSuffix(string(raw), "\x00")
	// Format: "<mode> <type> <sha>\t<path>"
	if !strings.HasPrefix(trimmed, "120000 ") {
		return nil
	}
	blob, bErr := runGitBytes(ctx, repoRoot, nil, nil, "cat-file", "blob", treeish+":"+relPath)
	if bErr != nil {
		return fmt.Errorf("%w: failed reading symlink target for %q", ErrMergePathUnsafe, relPath)
	}
	target := strings.TrimRight(string(blob), "\r\n")
	if hasTraversalSegment(target) || filepath.IsAbs(target) {
		return fmt.Errorf("%w: committed symlink %q targets %q outside repo root", ErrMergePathUnsafe, relPath, target)
	}
	joined := filepath.Clean(filepath.Join(repoRoot, filepath.Dir(filepath.FromSlash(relPath)), filepath.FromSlash(target)))
	if !isPathEqualOrUnder(repoRoot, joined) {
		return fmt.Errorf("%w: committed symlink %q escapes repo root (%q)", ErrMergePathUnsafe, relPath, target)
	}
	return nil
}

func validateScopedRepoFile(evalRepoRoot, rawRel string, ownedPaths []string) (string, error) {
	if hasTraversalSegment(rawRel) {
		return "", fmt.Errorf("%w: file path %q contains traversal segment", ErrMergePathUnsafe, rawRel)
	}
	cleanPat, _, err := SanitizePathPattern(rawRel)
	if err != nil {
		return "", fmt.Errorf("%w: file path %q invalid: %w", ErrMergePathUnsafe, rawRel, err)
	}
	if err := checkNoSymlinkEscape(evalRepoRoot, cleanPat); err != nil {
		return "", err
	}
	if !PathCoveredByEnvelope(cleanPat, ownedPaths) {
		return "", fmt.Errorf("%w: file %q outside task owned_paths %v", ErrMergePathOverlap, cleanPat, ownedPaths)
	}
	return cleanPat, nil
}

func checkNoSymlinkEscape(evalRepoRoot, slashRel string) error {
	parts := strings.Split(filepath.ToSlash(slashRel), "/")
	cur := evalRepoRoot
	for _, seg := range parts {
		if seg == "" || seg == "." {
			continue
		}
		cur = filepath.Join(cur, seg)
		linfo, err := os.Lstat(cur)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return fmt.Errorf("%w: inspect %q: %w", ErrMergePathUnsafe, slashRel, err)
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			resolved, evalErr := filepath.EvalSymlinks(cur)
			if evalErr == nil {
				if !isPathEqualOrUnder(evalRepoRoot, resolved) {
					return fmt.Errorf("%w: symlink %q resolves outside repo root (%q)", ErrMergePathUnsafe, slashRel, resolved)
				}
				continue
			}
			linkDest, rErr := os.Readlink(cur)
			if rErr != nil {
				return fmt.Errorf("%w: unreadable symlink %q", ErrMergePathUnsafe, slashRel)
			}
			if filepath.IsAbs(linkDest) || hasTraversalSegment(linkDest) {
				return fmt.Errorf("%w: symlink %q points outside repo root (%q)", ErrMergePathUnsafe, slashRel, linkDest)
			}
			candidate := filepath.Clean(filepath.Join(filepath.Dir(cur), linkDest))
			if !isPathEqualOrUnder(evalRepoRoot, candidate) {
				return fmt.Errorf("%w: dangling symlink %q escapes repo root (%q)", ErrMergePathUnsafe, slashRel, linkDest)
			}
		}
	}
	return nil
}

func (m *Manager) executeWorktreeMergeTarget(ctx context.Context, vt validatedMergeTarget) (RepoMergeReceipt, error) {
	child := *vt.target.ChildWorktree
	headBefore, _ := runGitOut(ctx, vt.evalRepoRoot, "rev-parse", "--verify", "HEAD")
	branchBefore, _ := runGitOut(ctx, vt.evalRepoRoot, "symbolic-ref", "--short", "-q", "HEAD")

	info, err := m.wt.MergeChildWithOptions(ctx, vt.evalRepoRoot, &child, worktree.MergeOptions{
		AllowDisjointDirty: true,
	})
	if err != nil {
		return RepoMergeReceipt{}, fmt.Errorf("repo merge %q (%s): %w", vt.evalRepoRoot, vt.target.TaskName, err)
	}
	headAfter, _ := runGitOut(ctx, vt.evalRepoRoot, "rev-parse", "--verify", "HEAD")
	branchAfter, _ := runGitOut(ctx, vt.evalRepoRoot, "symbolic-ref", "--short", "-q", "HEAD")
	if branchAfter == "" {
		branchAfter = branchBefore
	}
	mergedCommit := ""
	if info != nil {
		mergedCommit = info.MergedCommit
	}
	status := "merged"
	if headBefore != "" && headAfter == headBefore {
		status = "noop"
	}
	return RepoMergeReceipt{
		RepoRoot:         vt.evalRepoRoot,
		TaskName:         vt.target.TaskName,
		Mode:             "worktree_merge",
		Status:           status,
		Branch:           branchAfter,
		HeadCommit:       headAfter,
		MergedFromCommit: mergedCommit,
		OwnedPaths:       slices.Clone(vt.ownedPaths),
	}, nil
}

// executeScopedIndexCommitTarget commits ONLY vt.sourceFiles via an isolated temporary
// GIT_INDEX_FILE without running git add -A and without disturbing unrelated dirty or staged peer files.
func executeScopedIndexCommitTarget(ctx context.Context, vt validatedMergeTarget) (RepoMergeReceipt, error) {
	_, hasUnmerged, err := worktree.DirtyPaths(ctx, vt.evalRepoRoot)
	if err != nil {
		return RepoMergeReceipt{}, fmt.Errorf("repo merge %q: check working tree: %w", vt.evalRepoRoot, err)
	}
	if hasUnmerged {
		return RepoMergeReceipt{}, fmt.Errorf("%w: repo %q has unmerged entries or in-progress git operation", ErrMergePathOverlap, vt.evalRepoRoot)
	}

	headSHA, err := runGitOut(ctx, vt.evalRepoRoot, "rev-parse", "--verify", "HEAD")
	if err != nil || headSHA == "" {
		return RepoMergeReceipt{}, fmt.Errorf("repo merge %q: resolve HEAD: %w", vt.evalRepoRoot, err)
	}
	headTree, err := runGitOut(ctx, vt.evalRepoRoot, "rev-parse", "--verify", "HEAD^{tree}")
	if err != nil || headTree == "" {
		return RepoMergeReceipt{}, fmt.Errorf("repo merge %q: resolve HEAD tree: %w", vt.evalRepoRoot, err)
	}
	headSymRef, _ := runGitOut(ctx, vt.evalRepoRoot, "symbolic-ref", "-q", "HEAD")
	targetRef := headSymRef
	if targetRef == "" {
		targetRef = "HEAD"
	}
	branch := strings.TrimPrefix(headSymRef, "refs/heads/")

	tmpFile, err := os.CreateTemp("", "nectere-merge-idx-*")
	if err != nil {
		return RepoMergeReceipt{}, fmt.Errorf("repo merge %q: create temp index: %w", vt.evalRepoRoot, err)
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	_ = os.Remove(tmpPath)
	defer func() { _ = os.Remove(tmpPath) }()

	idxEnv := []string{"GIT_INDEX_FILE=" + tmpPath}
	if _, err := runGitBytes(ctx, vt.evalRepoRoot, idxEnv, nil, "read-tree", headSHA); err != nil {
		return RepoMergeReceipt{}, fmt.Errorf("repo merge %q: seed temp index: %w", vt.evalRepoRoot, err)
	}

	updateArgs := append([]string{"--literal-pathspecs", "update-index", "--add", "--remove", "--"}, vt.sourceFiles...)
	if _, err := runGitBytes(ctx, vt.evalRepoRoot, idxEnv, nil, updateArgs...); err != nil {
		return RepoMergeReceipt{}, fmt.Errorf("repo merge %q: stage scoped files: %w", vt.evalRepoRoot, err)
	}

	newTreeRaw, err := runGitBytes(ctx, vt.evalRepoRoot, idxEnv, nil, "write-tree")
	if err != nil {
		return RepoMergeReceipt{}, fmt.Errorf("repo merge %q: write tree: %w", vt.evalRepoRoot, err)
	}
	newTree := strings.TrimSpace(string(newTreeRaw))
	if newTree == headTree {
		return RepoMergeReceipt{
			RepoRoot:         vt.evalRepoRoot,
			TaskName:         vt.target.TaskName,
			Mode:             "scoped_index_commit",
			Status:           "noop",
			Branch:           branch,
			HeadCommit:       headSHA,
			MergedFromCommit: headSHA,
			TouchedFiles:     slices.Clone(vt.sourceFiles),
			OwnedPaths:       slices.Clone(vt.ownedPaths),
		}, nil
	}

	msg := strings.TrimSpace(vt.target.CommitMessage)
	if msg == "" {
		msg = fmt.Sprintf("nectere(%s): verified scoped merge", vt.target.TaskName)
	}
	commitRaw, err := runGitBytes(ctx, vt.evalRepoRoot, commitIdentityEnv(), nil, "commit-tree", newTree, "-p", headSHA, "-m", msg)
	if err != nil {
		return RepoMergeReceipt{}, fmt.Errorf("repo merge %q: commit tree: %w", vt.evalRepoRoot, err)
	}
	newCommit := strings.TrimSpace(string(commitRaw))

	if _, err := runGitBytes(ctx, vt.evalRepoRoot, nil, nil, "update-ref", "-m", "nectere verified scoped merge", targetRef, newCommit, headSHA); err != nil {
		return RepoMergeReceipt{}, fmt.Errorf("repo merge %q: CAS update-ref failed: %w", vt.evalRepoRoot, err)
	}

	// Sync shared index strictly for vt.sourceFiles so unrelated peer staged/dirty files stay untouched.
	syncArgs := append([]string{"--literal-pathspecs", "update-index", "--add", "--remove", "--"}, vt.sourceFiles...)
	_, _ = runGitBytes(ctx, vt.evalRepoRoot, nil, nil, syncArgs...)

	return RepoMergeReceipt{
		RepoRoot:         vt.evalRepoRoot,
		TaskName:         vt.target.TaskName,
		Mode:             "scoped_index_commit",
		Status:           "committed",
		Branch:           branch,
		HeadCommit:       newCommit,
		MergedFromCommit: headSHA,
		TouchedFiles:     slices.Clone(vt.sourceFiles),
		OwnedPaths:       slices.Clone(vt.ownedPaths),
	}, nil
}

func validateWitnessApprovedTask(snap *SwarmSnapshot, task *TaskRecord, taskName string) error {
	if task.Status != TaskStatusAccepted {
		return fmt.Errorf("%w: task %q status=%s", ErrMergeUnapprovedTask, taskName, task.Status)
	}
	if task.ReadOnly {
		return fmt.Errorf("%w: read-only task %q cannot merge edits", ErrMergeUnapprovedTask, taskName)
	}
	if task.Generation < 1 || strings.TrimSpace(task.ReportHash) == "" || task.ReportedAt == nil || task.ReportedAt.IsZero() {
		return fmt.Errorf("%w: task %q lacks current-generation report evidence (gen=%d)", ErrMergeUnapprovedTask, taskName, task.Generation)
	}
	if task.ReviewSlotState != nil {
		if task.ReviewSlotState.SafetyHold {
			return fmt.Errorf("%w: task %q has active review safety hold", ErrMergeUnapprovedTask, taskName)
		}
		if subjDig := strings.TrimSpace(task.ReviewSubjectDigest); subjDig != "" && !strings.EqualFold(subjDig, strings.TrimSpace(task.ReviewSlotState.SubjectDigest)) {
			return fmt.Errorf("%w: task %q review slot subject digest %s != %s", ErrMergeUnapprovedTask, taskName, task.ReviewSlotState.SubjectDigest, subjDig)
		}
		if strings.TrimSpace(task.ReviewSlotState.SelectedReportDigest) == "" {
			return fmt.Errorf("%w: task %q review slot state missing selected report digest", ErrMergeUnapprovedTask, taskName)
		}
	}
	slotEpochs := make(map[string]uint64)
	if task.ReviewSlotState != nil {
		for _, s := range task.ReviewSlotState.Slots {
			slotEpochs[s.SlotID] = s.CurrentEpoch
		}
	}

	blockingPolicy := reviewpolicy.BlockingDissentPolicy(task.DissentPolicy)
	approvers := make(map[string]bool, len(task.Reviews))
	staleCount := 0
	for _, rv := range task.Reviews {
		wit := normalizeMemberName(rv.Witness)
		if wit == "" || strings.TrimSpace(rv.ReceiptHash) == "" || rv.Timestamp.IsZero() || rv.Timestamp.Before(*task.ReportedAt) {
			staleCount++
			continue
		}
		if wit == normalizeMemberName(task.Assignee) || strings.EqualFold(wit, RolePlanner) {
			staleCount++
			continue
		}
		if snap != nil {
			isNested := snap.Lineage != nil && snap.Lineage.ParentSwarmID != ""
			wm := snap.Members[wit]
			if wm == nil || (wm.Role != RoleVerifier && (wm.Role != RoleCoordinator || isNested)) {
				staleCount++
				continue
			}
		}
		if rv.SlotID != "" && len(slotEpochs) > 0 {
			epoch, ok := slotEpochs[rv.SlotID]
			if !ok || rv.AssignmentEpoch != epoch {
				staleCount++
				continue
			}
		}
		if rv.Dissent {
			if blockingPolicy || rv.ReviewSeverity == nex.SeverityBlocking || rv.ReviewSeverity == nex.SeverityCritical {
				return fmt.Errorf("%w: task %q has blocking witness dissent from @%s", ErrMergeUnapprovedTask, taskName, wit)
			}
			continue
		}
		approvers[wit] = true
	}

	for _, reqWit := range task.RequiredWitnesses {
		wn := normalizeMemberName(reqWit)
		if wn != "" && !approvers[wn] {
			return fmt.Errorf("%w: required witness @%s lacks current-generation approval on task %q (stale=%d)", ErrMergeUnapprovedTask, wn, taskName, staleCount)
		}
	}
	minQuorum := 1
	if snap != nil && snap.DefaultWitnessCount > minQuorum {
		minQuorum = snap.DefaultWitnessCount
	}
	if len(task.RequiredWitnesses) > minQuorum {
		minQuorum = len(task.RequiredWitnesses)
	}
	if len(approvers) < minQuorum {
		return fmt.Errorf("%w: task %q has %d current-generation witness approvals (need >=%d, total=%d, stale=%d)", ErrMergeUnapprovedTask, taskName, len(approvers), minQuorum, len(task.Reviews), staleCount)
	}
	return nil
}

func ownedPatternsOverlap(a, b []string) bool {
	for _, pa := range a {
		for _, pb := range b {
			if workspace.PathsOverlapDirPkg(pa, pb) {
				return true
			}
		}
	}
	return false
}

func mergeWorkspaceCheckURIs(wsURIs []string, repoRoot string) []string {
	out := make([]string, 0, len(wsURIs)+1)
	seen := make(map[string]bool, len(wsURIs)+1)
	for _, u := range append(slices.Clone(wsURIs), repoRoot) {
		trimmed := strings.TrimSpace(u)
		if trimmed == "" || seen[trimmed] {
			continue
		}
		seen[trimmed] = true
		out = append(out, trimmed)
	}
	return out
}

func hasTraversalSegment(raw string) bool {
	if strings.ContainsRune(raw, 0) {
		return true
	}
	norm := strings.ReplaceAll(raw, "\\", "/")
	for _, seg := range strings.Split(norm, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

func isPathEqualOrUnder(base, target string) bool {
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func splitNulStrings(raw []byte) []string {
	if len(raw) == 0 {
		return nil
	}
	var out []string
	for _, part := range bytes.Split(raw, []byte{0}) {
		s := strings.TrimSpace(string(part))
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

func commitIdentityEnv() []string {
	return []string{
		"GIT_AUTHOR_NAME=Nectere",
		"GIT_AUTHOR_EMAIL=nectere@localhost",
		"GIT_COMMITTER_NAME=Nectere",
		"GIT_COMMITTER_EMAIL=nectere@localhost",
	}
}

func runGitOut(ctx context.Context, dir string, args ...string) (string, error) {
	raw, err := runGitBytes(ctx, dir, nil, nil, args...)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

func runGitBytes(ctx context.Context, dir string, extraEnv []string, stdin []byte, args ...string) ([]byte, error) {
	fullArgs := make([]string, 0, len(worktree.LocalSafeGitFlags)+len(args))
	fullArgs = append(fullArgs, worktree.LocalSafeGitFlags...)
	fullArgs = append(fullArgs, args...)
	cmd := exec.CommandContext(ctx, "git", fullArgs...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null")
	if len(extraEnv) > 0 {
		cmd.Env = append(cmd.Env, extraEnv...)
	}
	if len(stdin) > 0 {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %s", err, msg)
	}
	return stdout.Bytes(), nil
}
