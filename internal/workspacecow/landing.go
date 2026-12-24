package workspacecow

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

// LandingMode controls how verified staged diffs land on the base repository.
type LandingMode string

const (
	// LandingModeCommit creates a commit on top of base HEAD, CAS-advances the
	// current branch (or detached HEAD), and materializes touched paths cleanly.
	LandingModeCommit LandingMode = "commit"
	// LandingModeWorkingTree applies the verified merged files directly into the
	// base repository's working tree without creating a commit or moving HEAD.
	LandingModeWorkingTree LandingMode = "working_tree"

	defaultLandingAuthorName  = "Nectere CoW Lander"
	defaultLandingAuthorEmail = "nectere-lander@local"
	maxConflictPreviewBytes   = 384
	maxVerifyOutputTailBytes  = 8192
	gitArgBatchSize           = 200
)

var (
	// ErrHunkConflict indicates a true overlapping hunk collision during 3-way merge.
	ErrHunkConflict = errors.New("workspacecow: overlapping hunk conflict")
	// ErrVerifyFailed indicates the incremental verification check failed on the staged merge.
	ErrVerifyFailed = errors.New("workspacecow: incremental verification failed")
	// ErrBaseHEADMoved indicates base HEAD changed concurrently before CAS ref advancement.
	ErrBaseHEADMoved = errors.New("workspacecow: base HEAD moved concurrently before CAS update")
)

// ConflictHunk describes one overlapping hunk range extracted from conflict markers.
type ConflictHunk struct {
	StartLine     int    `json:"start_line"`
	EndLine       int    `json:"end_line"`
	OursPreview   string `json:"ours_preview,omitempty"`
	BasePreview   string `json:"base_preview,omitempty"`
	TheirsPreview string `json:"theirs_preview,omitempty"`
}

// FileHunkConflict describes overlapping hunk collisions in one repository-relative file.
type FileHunkConflict struct {
	Path   string         `json:"path"`
	Reason string         `json:"reason,omitempty"`
	Hunks  []ConflictHunk `json:"hunks,omitempty"`
}

// HunkConflictError provides structured conflict metadata and remediation steps
// (Scriptum collaborative edit or 1-turn rebase onto BaseHEAD) on true overlapping hunks.
type HunkConflictError struct {
	SwarmID          string             `json:"swarm_id,omitempty"`
	TaskName         string             `json:"task_name,omitempty"`
	WorkerName       string             `json:"worker_name,omitempty"`
	Generation       uint64             `json:"generation,omitempty"`
	BaseHEAD         string             `json:"base_head"`
	WorkerBaseCommit string             `json:"worker_base_commit,omitempty"`
	Conflicts        []FileHunkConflict `json:"conflicts"`
	SuggestedAction  string             `json:"suggested_action"`
	RebaseHint       string             `json:"rebase_hint,omitempty"`
	RawOutput        string             `json:"raw_output,omitempty"`
}

func (e *HunkConflictError) Error() string {
	if e == nil {
		return ErrHunkConflict.Error()
	}
	paths := make([]string, 0, len(e.Conflicts))
	for _, c := range e.Conflicts {
		if len(c.Hunks) > 0 {
			paths = append(paths, fmt.Sprintf("%s (L%d-%d)", c.Path, c.Hunks[0].StartLine, c.Hunks[0].EndLine))
		} else {
			paths = append(paths, c.Path)
		}
	}
	return fmt.Sprintf("%s on task %q (base=%s): %s — %s",
		ErrHunkConflict.Error(), e.TaskName, shortSHA(e.BaseHEAD), strings.Join(paths, ", "), e.SuggestedAction)
}

func (e *HunkConflictError) Unwrap() error { return ErrHunkConflict }

// VerifyFailedError captures a failed incremental verification check prior to landing.
type VerifyFailedError struct {
	TaskName string `json:"task_name,omitempty"`
	Output   string `json:"output,omitempty"`
	Err      error  `json:"-"`
}

func (e *VerifyFailedError) Error() string {
	if e == nil {
		return ErrVerifyFailed.Error()
	}
	if strings.TrimSpace(e.Output) != "" {
		return fmt.Sprintf("%s for task %q: %v (%s)", ErrVerifyFailed.Error(), e.TaskName, e.Err, strings.TrimSpace(e.Output))
	}
	return fmt.Sprintf("%s for task %q: %v", ErrVerifyFailed.Error(), e.TaskName, e.Err)
}

func (e *VerifyFailedError) Unwrap() error { return ErrVerifyFailed }

// VerifyFunc runs a fast incremental verification check inside the isolated
// staging workspace (with shared host BuildBroker GOCACHE + -trimpath env)
// before the atomic landing advances base HEAD or modifies the base working tree.
type VerifyFunc func(ctx context.Context, stagingDir string, touchedPaths []string, buildEnv []string) error

// LandingRequest describes a single accepted worker deliverable to land atomically.
type LandingRequest struct {
	RepoDir    string
	SwarmID    string
	TaskName   string
	WorkerName string
	Generation uint64

	// Exactly one diff source should be provided:
	//  1. Workspace (live CoW overlay/worktree; minimal diff extracted via ephemeral index)
	//  2. SourceCommitSHA / SourceRef (committed branch or Comlink fetched git ref)
	//  3. Patch (+ BaseCommit + optional TouchedPaths/DeletedPaths)
	Workspace       *Workspace
	SourceCommitSHA string
	SourceRef       string
	BaseCommit      string
	Patch           []byte
	OwnedPaths      []string // optional; resolves sub-repo root when RepoDir is a multi-repo container
	TouchedPaths    []string
	DeletedPaths    []string

	Mode               LandingMode // default: LandingModeCommit
	CommitMessage      string
	AuthorName         string
	AuthorEmail        string
	Verify             VerifyFunc
	AllowDisjointDirty *bool // nil defaults to true (preserves unrelated dirty peer files)
	TeardownAfterLand  bool
}

// LandingResult records the verified outcome of an atomic landing operation.
type LandingResult struct {
	SwarmID          string      `json:"swarm_id,omitempty"`
	TaskName         string      `json:"task_name,omitempty"`
	WorkerName       string      `json:"worker_name,omitempty"`
	Generation       uint64      `json:"generation,omitempty"`
	RepoRoot         string      `json:"repo_root,omitempty"`
	SubRepoName      string      `json:"sub_repo_name,omitempty"`
	Mode             LandingMode `json:"mode"`
	PriorHEAD        string      `json:"prior_head"`
	LandedCommit     string      `json:"landed_commit,omitempty"`
	Branch           string      `json:"branch,omitempty"`
	TouchedPaths     []string    `json:"touched_paths,omitempty"`
	DeletedPaths     []string    `json:"deleted_paths,omitempty"`
	ThreeWayMerged   bool        `json:"three_way_merged,omitempty"`
	MergedFiles      []string    `json:"merged_files,omitempty"`
	EmptyDiff        bool        `json:"empty_diff,omitempty"`
	Verified         bool        `json:"verified,omitempty"`
	VerifyDurationMs int64       `json:"verify_duration_ms,omitempty"`
	StagingBackend   string      `json:"staging_backend,omitempty"`
	DurationMs       int64       `json:"duration_ms"`
}

// LandingStats summarizes Continuous Atomic Landing Queue counters.
type LandingStats struct {
	Landed         int64 `json:"landed"`
	ThreeWayMerged int64 `json:"three_way_merged"`
	EmptyDiffs     int64 `json:"empty_diffs"`
	Conflicts      int64 `json:"conflicts"`
	VerifyFailures int64 `json:"verify_failures"`
	DirtyOverlaps  int64 `json:"dirty_overlaps"`
}

// LandingQueue serializes atomic 3-way landings per canonical Git repository
// (CommonGitDir), verifying every merged tree in an ephemeral CoW staging checkout
// before CAS-advancing HEAD or writing touched files into the base repository.
type LandingQueue struct {
	cow *Manager

	mu            sync.Mutex
	repoLandLocks map[string]*sync.Mutex

	landed         atomic.Int64
	threeWayMerged atomic.Int64
	emptyDiffs     atomic.Int64
	conflicts      atomic.Int64
	verifyFailures atomic.Int64
	dirtyOverlaps  atomic.Int64
}

// NewLandingQueue creates a Continuous Atomic Landing Queue backed by cow.
func NewLandingQueue(cow *Manager) (*LandingQueue, error) {
	if cow == nil {
		return nil, fmt.Errorf("%w: CoW Manager is required", ErrInvalidRequest)
	}
	return &LandingQueue{
		cow:           cow,
		repoLandLocks: make(map[string]*sync.Mutex),
	}, nil
}

// Manager returns the underlying CoW workspace Manager.
func (q *LandingQueue) Manager() *Manager {
	if q == nil {
		return nil
	}
	return q.cow
}

// Stats returns point-in-time landing queue counters.
func (q *LandingQueue) Stats() LandingStats {
	if q == nil {
		return LandingStats{}
	}
	return LandingStats{
		Landed:         q.landed.Load(),
		ThreeWayMerged: q.threeWayMerged.Load(),
		EmptyDiffs:     q.emptyDiffs.Load(),
		Conflicts:      q.conflicts.Load(),
		VerifyFailures: q.verifyFailures.Load(),
		DirtyOverlaps:  q.dirtyOverlaps.Load(),
	}
}

func (q *LandingQueue) repoLock(commonDir string) *sync.Mutex {
	key := filepath.Clean(strings.TrimSpace(commonDir))
	q.mu.Lock()
	defer q.mu.Unlock()
	lk, ok := q.repoLandLocks[key]
	if !ok {
		lk = &sync.Mutex{}
		q.repoLandLocks[key] = lk
	}
	return lk
}

// Land extracts the minimal unified diff, applies it via `git apply --3way` inside
// an isolated ephemeral staging checkout at current base HEAD, runs optional
// incremental verification, and atomically advances base HEAD (or working tree)
// while leaving base RepoDir untouched on any conflict or verification failure.
func (q *LandingQueue) Land(ctx context.Context, req LandingRequest) (*LandingResult, error) {
	if q == nil || q.cow == nil {
		return nil, fmt.Errorf("%w: landing queue unavailable", ErrInvalidRequest)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()
	repoDir := strings.TrimSpace(req.RepoDir)
	subRepoName := ""
	if req.Workspace != nil && strings.TrimSpace(req.Workspace.SubRepoName) != "" {
		subRepoName = strings.TrimSpace(req.Workspace.SubRepoName)
	}
	if repoDir == "" && req.Workspace != nil {
		repoDir = req.Workspace.RepoRoot
	}
	if repoDir == "" {
		return nil, fmt.Errorf("%w: RepoDir or Workspace is required", ErrInvalidRequest)
	}
	if !worktree.IsGitRepoDir(repoDir) {
		if req.Workspace != nil && worktree.IsGitRepoDir(req.Workspace.RepoRoot) {
			repoDir = req.Workspace.RepoRoot
		} else {
			candidates := req.OwnedPaths
			if len(candidates) == 0 {
				candidates = req.TouchedPaths
			}
			if len(candidates) == 0 && len(req.Patch) > 0 {
				candidates = parsePatchTouchedPaths(req.Patch)
			}
			resolved, _, childName, _, isMulti, rErr := ResolveRepoDir(repoDir, candidates)
			if rErr != nil {
				return nil, rErr
			}
			if isMulti {
				repoDir = resolved
				if subRepoName == "" {
					subRepoName = childName
				}
				if childName != "" {
					req.TouchedPaths = stripSubRepoPrefixFromPaths(req.TouchedPaths, childName)
					req.DeletedPaths = stripSubRepoPrefixFromPaths(req.DeletedPaths, childName)
				}
			}
		}
	}
	mode := req.Mode
	if mode == "" {
		mode = LandingModeCommit
	}
	if mode != LandingModeCommit && mode != LandingModeWorkingTree {
		return nil, fmt.Errorf("%w: unsupported landing mode %q", ErrInvalidRequest, mode)
	}
	allowDisjointDirty := true
	if req.AllowDisjointDirty != nil {
		allowDisjointDirty = *req.AllowDisjointDirty
	}

	repoRoot, commonDir, _, _, err := q.cow.inspectRepo(ctx, repoDir)
	if err != nil {
		return nil, err
	}

	diff, err := q.extractLandingDiff(ctx, repoRoot, req)
	if err != nil {
		return nil, err
	}

	// Serialize all landings per repository common git dir so concurrent tasks
	// never race HEAD, index, or working-tree materialization.
	lk := q.repoLock(commonDir)
	lk.Lock()
	defer lk.Unlock()

	baseHEAD, err := q.cow.resolveCommit(ctx, repoRoot, "HEAD")
	if err != nil {
		return nil, fmt.Errorf("workspacecow/landing: resolve base HEAD: %w", err)
	}
	baseBranchRef := q.readCurrentBranchRef(ctx, repoRoot)

	if diff.Empty() {
		q.emptyDiffs.Add(1)
		if req.TeardownAfterLand && req.Workspace != nil {
			_ = q.cow.TeardownWorkspace(context.WithoutCancel(ctx), req.Workspace)
		}
		return &LandingResult{
			SwarmID:      req.SwarmID,
			TaskName:     req.TaskName,
			WorkerName:   req.WorkerName,
			Generation:   req.Generation,
			RepoRoot:     repoRoot,
			SubRepoName:  subRepoName,
			Mode:         mode,
			PriorHEAD:    baseHEAD,
			LandedCommit: baseHEAD,
			Branch:       strings.TrimPrefix(baseBranchRef, "refs/heads/"),
			EmptyDiff:    true,
			DurationMs:   time.Since(start).Milliseconds(),
		}, nil
	}

	dirtyPaths, hasUnmerged, err := worktree.DirtyPaths(ctx, repoRoot)
	if err != nil {
		return nil, fmt.Errorf("workspacecow/landing: inspect base repo dirty paths: %w", err)
	}
	if hasUnmerged {
		return nil, fmt.Errorf("%w: base repo %q has unmerged entries", worktree.ErrDirtyBase, repoRoot)
	}
	if len(dirtyPaths) > 0 {
		if !allowDisjointDirty {
			return nil, fmt.Errorf("%w: base repo %q has uncommitted changes (%s)", worktree.ErrDirtyBase, repoRoot, strings.Join(dirtyPaths, ", "))
		}
		if overlap := overlappingPaths(dirtyPaths, diff.TouchedPaths); len(overlap) > 0 {
			q.dirtyOverlaps.Add(1)
			return nil, &worktree.DirtyOverlapError{ParentRoot: repoRoot, Paths: overlap}
		}
	}

	staging, err := q.cow.Provision(ctx, ProvisionRequest{
		RepoDir:    repoRoot,
		SwarmID:    req.SwarmID,
		WorkerName: "landing-stage",
		TaskName:   req.TaskName,
		BaseCommit: baseHEAD,
	})
	if err != nil {
		return nil, fmt.Errorf("workspacecow/landing: provision staging workspace: %w", err)
	}
	defer func() {
		cCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		_ = q.cow.TeardownWorkspace(cCtx, staging)
	}()

	applyRes, conflictErr := q.applyThreeWayInStaging(ctx, staging.Path, req, diff, baseHEAD)
	if conflictErr != nil {
		q.conflicts.Add(1)
		return nil, conflictErr
	}

	var verifyDurMs int64
	verified := false
	if req.Verify != nil {
		vStart := time.Now()
		if vErr := req.Verify(ctx, staging.Path, applyRes.touchedPaths, staging.BuildEnv); vErr != nil {
			q.verifyFailures.Add(1)
			var vf *VerifyFailedError
			if errors.As(vErr, &vf) {
				if vf.TaskName == "" {
					vf.TaskName = req.TaskName
				}
				return nil, vf
			}
			return nil, &VerifyFailedError{TaskName: req.TaskName, Err: vErr}
		}
		verifyDurMs = time.Since(vStart).Milliseconds()
		verified = true
	}

	// Check whether staging has any net change over baseHEAD (e.g., identical edit already landed).
	_, quietErr := q.cow.runGit(ctx, staging.Path, nil, nil, "diff", "--cached", "--quiet")
	if quietErr == nil {
		q.emptyDiffs.Add(1)
		if req.TeardownAfterLand && req.Workspace != nil {
			_ = q.cow.TeardownWorkspace(context.WithoutCancel(ctx), req.Workspace)
		}
		return &LandingResult{
			SwarmID:          req.SwarmID,
			TaskName:         req.TaskName,
			WorkerName:       req.WorkerName,
			Generation:       req.Generation,
			RepoRoot:         repoRoot,
			SubRepoName:      subRepoName,
			Mode:             mode,
			PriorHEAD:        baseHEAD,
			LandedCommit:     baseHEAD,
			Branch:           strings.TrimPrefix(baseBranchRef, "refs/heads/"),
			TouchedPaths:     applyRes.touchedPaths,
			DeletedPaths:     applyRes.deletedPaths,
			ThreeWayMerged:   applyRes.threeWayMerged,
			MergedFiles:      applyRes.mergedFiles,
			EmptyDiff:        true,
			Verified:         verified,
			VerifyDurationMs: verifyDurMs,
			StagingBackend:   staging.Backend,
			DurationMs:       time.Since(start).Milliseconds(),
		}, nil
	}

	var landedCommit string
	switch mode {
	case LandingModeCommit:
		landedCommit, err = q.commitAndAdvanceBase(ctx, repoRoot, staging.Path, baseHEAD, baseBranchRef, dirtyPaths, applyRes, req)
		if err != nil {
			return nil, err
		}
	case LandingModeWorkingTree:
		if err := copyStagedFilesToBase(staging.Path, repoRoot, applyRes.touchedPaths, applyRes.deletedPaths); err != nil {
			return nil, fmt.Errorf("workspacecow/landing: materialize working tree: %w", err)
		}
		landedCommit = baseHEAD
	}

	q.landed.Add(1)
	if applyRes.threeWayMerged {
		q.threeWayMerged.Add(1)
	}
	if req.TeardownAfterLand && req.Workspace != nil {
		_ = q.cow.TeardownWorkspace(context.WithoutCancel(ctx), req.Workspace)
	}

	return &LandingResult{
		SwarmID:          req.SwarmID,
		TaskName:         req.TaskName,
		WorkerName:       req.WorkerName,
		Generation:       req.Generation,
		RepoRoot:         repoRoot,
		SubRepoName:      subRepoName,
		Mode:             mode,
		PriorHEAD:        baseHEAD,
		LandedCommit:     landedCommit,
		Branch:           strings.TrimPrefix(baseBranchRef, "refs/heads/"),
		TouchedPaths:     applyRes.touchedPaths,
		DeletedPaths:     applyRes.deletedPaths,
		ThreeWayMerged:   applyRes.threeWayMerged,
		MergedFiles:      applyRes.mergedFiles,
		Verified:         verified,
		VerifyDurationMs: verifyDurMs,
		StagingBackend:   staging.Backend,
		DurationMs:       time.Since(start).Milliseconds(),
	}, nil
}

func (q *LandingQueue) extractLandingDiff(ctx context.Context, repoRoot string, req LandingRequest) (*ExtractedDiff, error) {
	switch {
	case req.Workspace != nil:
		return q.cow.ExtractDiff(ctx, req.Workspace)
	case strings.TrimSpace(req.SourceCommitSHA) != "" || strings.TrimSpace(req.SourceRef) != "":
		tip := strings.TrimSpace(req.SourceCommitSHA)
		if tip == "" {
			tip = strings.TrimSpace(req.SourceRef)
		}
		return q.cow.ExtractCommitDiff(ctx, repoRoot, strings.TrimSpace(req.BaseCommit), tip)
	case len(req.Patch) > 0:
		touched := slices.Clone(req.TouchedPaths)
		if len(touched) == 0 {
			touched = parsePatchTouchedPaths(req.Patch)
		}
		slices.Sort(touched)
		deleted := slices.Clone(req.DeletedPaths)
		slices.Sort(deleted)
		return &ExtractedDiff{
			BaseCommit:   strings.TrimSpace(req.BaseCommit),
			Patch:        req.Patch,
			TouchedPaths: touched,
			DeletedPaths: deleted,
		}, nil
	default:
		return &ExtractedDiff{BaseCommit: strings.TrimSpace(req.BaseCommit)}, nil
	}
}

type stagingApplyOutcome struct {
	touchedPaths   []string
	deletedPaths   []string
	threeWayMerged bool
	mergedFiles    []string
}

func (q *LandingQueue) applyThreeWayInStaging(ctx context.Context, stagingDir string, req LandingRequest, diff *ExtractedDiff, baseHEAD string) (*stagingApplyOutcome, error) {
	// Ensure staging index stat cache matches working tree (critical on fuse-overlayfs read-tree mounts).
	_, _ = q.cow.runGit(ctx, stagingDir, nil, nil, "update-index", "-q", "--refresh")
	args := []string{"apply", "--3way", "--index", "--whitespace=nowarn"}
	fullArgs := make([]string, 0, len(q.cow.gitFlags)+len(args))
	fullArgs = append(fullArgs, q.cow.gitFlags...)
	fullArgs = append(fullArgs, args...)

	runCtx := ctx
	if _, hasDeadline := runCtx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		runCtx, cancel = context.WithTimeout(runCtx, defaultGitOpTimeout)
		defer cancel()
	}
	cmd := exec.CommandContext(runCtx, "git", fullArgs...)
	cmd.Dir = stagingDir
	cmd.Env = sanitizedGitEnv(os.Environ(), nil)
	cmd.Stdin = bytes.NewReader(diff.Patch)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	applyErr := cmd.Run()
	combined := strings.TrimSpace(stderr.String() + "\n" + stdout.String())

	if applyErr != nil {
		conflicts := q.collectHunkConflicts(ctx, stagingDir, combined, diff.TouchedPaths)
		// Idempotent crash-recovery guard: if baseHEAD moved past diff.BaseCommit
		// because this exact patch (including additions/deletions) was already
		// landed before a prior crash, a reverse-apply check against clean HEAD
		// succeeds and we can treat the landing as an idempotent empty-diff no-op.
		if diff.BaseCommit != "" && baseHEAD != diff.BaseCommit && len(bytes.TrimSpace(diff.Patch)) > 0 {
			if q.patchAlreadyPresentInHEAD(ctx, stagingDir, diff.Patch) {
				return &stagingApplyOutcome{
					touchedPaths: slices.Clone(diff.TouchedPaths),
					deletedPaths: slices.Clone(diff.DeletedPaths),
				}, nil
			}
		}
		conflictPaths := make([]string, 0, len(conflicts))
		for _, c := range conflicts {
			conflictPaths = append(conflictPaths, c.Path)
		}
		return nil, &HunkConflictError{
			SwarmID:          req.SwarmID,
			TaskName:         req.TaskName,
			WorkerName:       req.WorkerName,
			Generation:       req.Generation,
			BaseHEAD:         baseHEAD,
			WorkerBaseCommit: diff.BaseCommit,
			Conflicts:        conflicts,
			SuggestedAction:  fmt.Sprintf("coordinate overlapping edit via Scriptum (`nex_workspace` scriptum_propose/scriptum_resolve) or perform a 1-turn rebase onto %s for: %s", shortSHA(baseHEAD), strings.Join(conflictPaths, ", ")),
			RebaseHint:       fmt.Sprintf("base_head=%s worker_base=%s paths=%s", baseHEAD, diff.BaseCommit, strings.Join(conflictPaths, ",")),
			RawOutput:        truncateText(combined, 1024),
		}
	}

	mergedFiles := parseThreeWayMergedFiles(combined)
	threeWay := len(mergedFiles) > 0 || strings.Contains(combined, "Falling back to three-way merge")

	// Recompute exact staged touched/deleted inventory post-3-way merge.
	nsRaw, nsErr := q.cow.runGit(ctx, stagingDir, nil, nil, "diff", "--cached", "--name-status", "--no-renames", "-z", "HEAD")
	if nsErr != nil {
		return nil, fmt.Errorf("workspacecow/landing: inspect staged files: %w", nsErr)
	}
	postDiff := &ExtractedDiff{}
	parseNameStatusZ(nsRaw, postDiff)
	return &stagingApplyOutcome{
		touchedPaths:   postDiff.TouchedPaths,
		deletedPaths:   postDiff.DeletedPaths,
		threeWayMerged: threeWay,
		mergedFiles:    mergedFiles,
	}, nil
}

func (q *LandingQueue) collectHunkConflicts(ctx context.Context, stagingDir, rawOutput string, fallbackPaths []string) []FileHunkConflict {
	unmergedRaw, _ := q.cow.runGit(ctx, stagingDir, nil, nil, "diff", "--name-only", "--diff-filter=U", "-z")
	seen := make(map[string]struct{})
	var out []FileHunkConflict
	if len(unmergedRaw) > 0 {
		for _, entry := range bytes.Split(unmergedRaw, []byte{0}) {
			p := filepath.ToSlash(strings.TrimSpace(string(entry)))
			if p == "" {
				continue
			}
			if _, dup := seen[p]; dup {
				continue
			}
			seen[p] = struct{}{}
			hunks := scanConflictMarkers(filepath.Join(stagingDir, filepath.FromSlash(p)))
			out = append(out, FileHunkConflict{
				Path:   p,
				Reason: "overlapping_hunk",
				Hunks:  hunks,
			})
		}
	}
	for _, p := range parseConflictPathsFromStderr(rawOutput) {
		if _, dup := seen[p]; dup {
			continue
		}
		seen[p] = struct{}{}
		hunks := scanConflictMarkers(filepath.Join(stagingDir, filepath.FromSlash(p)))
		reason := "three_way_apply_failed"
		if len(hunks) > 0 {
			reason = "overlapping_hunk"
		}
		out = append(out, FileHunkConflict{Path: p, Reason: reason, Hunks: hunks})
	}
	if len(out) == 0 {
		for _, p := range fallbackPaths {
			out = append(out, FileHunkConflict{Path: p, Reason: "patch_apply_conflict"})
		}
	}
	slices.SortFunc(out, func(a, b FileHunkConflict) int { return strings.Compare(a.Path, b.Path) })
	return out
}

func (q *LandingQueue) commitAndAdvanceBase(
	ctx context.Context,
	repoRoot, stagingDir, baseHEAD, baseBranchRef string,
	dirtyPaths []string,
	applyRes *stagingApplyOutcome,
	req LandingRequest,
) (string, error) {
	msg := strings.TrimSpace(req.CommitMessage)
	if msg == "" {
		taskLabel := strings.TrimSpace(req.TaskName)
		if taskLabel == "" {
			taskLabel = "cow-task"
		}
		msg = fmt.Sprintf("nectere(cow): land %s", taskLabel)
		if req.WorkerName != "" {
			msg += fmt.Sprintf(" (@%s)", req.WorkerName)
		}
	}
	authorName := strings.TrimSpace(req.AuthorName)
	if authorName == "" {
		authorName = defaultLandingAuthorName
	}
	authorEmail := strings.TrimSpace(req.AuthorEmail)
	if authorEmail == "" {
		authorEmail = defaultLandingAuthorEmail
	}
	if _, err := q.cow.runGit(ctx, stagingDir, nil, nil,
		"-c", "user.name="+authorName,
		"-c", "user.email="+authorEmail,
		"commit", "--no-verify", "-m", msg,
	); err != nil {
		return "", fmt.Errorf("workspacecow/landing: commit staged merge: %w", err)
	}
	landedSHA, err := q.cow.resolveCommit(ctx, stagingDir, "HEAD")
	if err != nil {
		return "", fmt.Errorf("workspacecow/landing: resolve landed commit SHA: %w", err)
	}

	// CAS-advance base ref so concurrent external commits are never overwritten.
	if baseBranchRef != "" {
		if _, err := q.cow.runGit(ctx, repoRoot, nil, nil, "update-ref", "--", baseBranchRef, landedSHA, baseHEAD); err != nil {
			return "", fmt.Errorf("%w: update-ref %s (%s -> %s): %v", ErrBaseHEADMoved, baseBranchRef, shortSHA(baseHEAD), shortSHA(landedSHA), err)
		}
	} else {
		if _, err := q.cow.runGit(ctx, repoRoot, nil, nil, "update-ref", "--no-deref", "HEAD", landedSHA, baseHEAD); err != nil {
			return "", fmt.Errorf("%w: update-ref HEAD (%s -> %s): %v", ErrBaseHEADMoved, shortSHA(baseHEAD), shortSHA(landedSHA), err)
		}
	}

	if len(dirtyPaths) == 0 {
		if _, err := q.cow.runGit(ctx, repoRoot, nil, nil, "reset", "--hard", landedSHA); err != nil {
			return "", fmt.Errorf("workspacecow/landing: sync clean base working tree: %w", err)
		}
		return landedSHA, nil
	}

	// Partial-rollout disjoint dirty path preservation: update ONLY landed paths
	// in both base index and working tree, leaving unrelated peer dirty files untouched.
	deletedSet := make(map[string]struct{}, len(applyRes.deletedPaths))
	for _, p := range applyRes.deletedPaths {
		deletedSet[p] = struct{}{}
	}
	var addOrMod []string
	for _, p := range applyRes.touchedPaths {
		if _, isDel := deletedSet[p]; !isDel {
			addOrMod = append(addOrMod, p)
		}
	}
	for i := 0; i < len(addOrMod); i += gitArgBatchSize {
		end := min(i+gitArgBatchSize, len(addOrMod))
		args := append([]string{"checkout", landedSHA, "--"}, addOrMod[i:end]...)
		if _, err := q.cow.runGit(ctx, repoRoot, nil, nil, args...); err != nil {
			return "", fmt.Errorf("workspacecow/landing: materialize landed files: %w", err)
		}
	}
	for i := 0; i < len(applyRes.deletedPaths); i += gitArgBatchSize {
		end := min(i+gitArgBatchSize, len(applyRes.deletedPaths))
		args := append([]string{"rm", "-f", "--ignore-unmatch", "--"}, applyRes.deletedPaths[i:end]...)
		if _, err := q.cow.runGit(ctx, repoRoot, nil, nil, args...); err != nil {
			return "", fmt.Errorf("workspacecow/landing: materialize deletions: %w", err)
		}
	}
	return landedSHA, nil
}

func (q *LandingQueue) readCurrentBranchRef(ctx context.Context, repoRoot string) string {
	raw, err := q.cow.runGit(ctx, repoRoot, nil, nil, "symbolic-ref", "-q", "HEAD")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(raw))
}

// IncrementalGoTestVerifier returns a fast VerifyFunc that executes `go test`
// exclusively on Go packages containing touched `.go` files (or `./...` if
// go.mod/go.sum changed), reusing the staging workspace's shared BuildBroker
// GOCACHE and `-trimpath` GOFLAGS. Non-Go diffs skip cleanly with nil error.
func IncrementalGoTestVerifier(extraArgs ...string) VerifyFunc {
	argsCopy := slices.Clone(extraArgs)
	return func(ctx context.Context, stagingDir string, touchedPaths []string, buildEnv []string) error {
		pkgs := touchedGoPackages(stagingDir, touchedPaths)
		if len(pkgs) == 0 {
			return nil
		}
		argv := []string{"test", "-count=1"}
		argv = append(argv, argsCopy...)
		argv = append(argv, pkgs...)
		cmd := exec.CommandContext(ctx, "go", argv...)
		cmd.Dir = stagingDir
		if len(buildEnv) > 0 {
			cmd.Env = buildEnv
		}
		var out bytes.Buffer
		cmd.Stdout = &out
		cmd.Stderr = &out
		if err := cmd.Run(); err != nil {
			return &VerifyFailedError{
				Output: truncateTail(out.String(), maxVerifyOutputTailBytes),
				Err:    err,
			}
		}
		return nil
	}
}

func touchedGoPackages(stagingDir string, touchedPaths []string) []string {
	if _, err := os.Stat(filepath.Join(stagingDir, "go.mod")); err != nil {
		return nil
	}
	seen := make(map[string]struct{})
	var pkgs []string
	for _, raw := range touchedPaths {
		p := filepath.ToSlash(strings.TrimSpace(raw))
		if p == "" {
			continue
		}
		if p == "go.mod" || p == "go.sum" {
			return []string{"./..."}
		}
		if !strings.HasSuffix(p, ".go") {
			continue
		}
		dir := filepath.ToSlash(filepath.Dir(p))
		pkg := "."
		if dir != "." && dir != "" {
			pkg = "./" + dir
		}
		// Skip directories whose last .go file was deleted.
		if !dirHasGoFiles(filepath.Join(stagingDir, filepath.FromSlash(dir))) {
			continue
		}
		if _, dup := seen[pkg]; !dup {
			seen[pkg] = struct{}{}
			pkgs = append(pkgs, pkg)
		}
	}
	slices.Sort(pkgs)
	return pkgs
}

func dirHasGoFiles(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".go") {
			return true
		}
	}
	return false
}

func copyStagedFilesToBase(stagingDir, repoRoot string, touchedPaths, deletedPaths []string) error {
	deletedSet := make(map[string]struct{}, len(deletedPaths))
	for _, p := range deletedPaths {
		deletedSet[p] = struct{}{}
		dst := filepath.Join(repoRoot, filepath.FromSlash(p))
		if err := os.Remove(dst); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	for _, p := range touchedPaths {
		if _, isDel := deletedSet[p]; isDel {
			continue
		}
		src := filepath.Join(stagingDir, filepath.FromSlash(p))
		dst := filepath.Join(repoRoot, filepath.FromSlash(p))
		fi, err := os.Lstat(src)
		if err != nil {
			if os.IsNotExist(err) {
				_ = os.Remove(dst)
				continue
			}
			return err
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		if fi.Mode()&fs.ModeSymlink != 0 {
			target, lErr := os.Readlink(src)
			if lErr != nil {
				return lErr
			}
			_ = os.Remove(dst)
			if err := os.Symlink(target, dst); err != nil {
				return err
			}
			continue
		}
		data, err := os.ReadFile(src)
		if err != nil {
			return err
		}
		tmpFile, err := os.CreateTemp(filepath.Dir(dst), ".nectere-land-*")
		if err != nil {
			return err
		}
		tmpPath := tmpFile.Name()
		if _, wErr := tmpFile.Write(data); wErr != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			return wErr
		}
		if cErr := tmpFile.Chmod(fi.Mode().Perm()); cErr != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			return cErr
		}
		if cErr := tmpFile.Close(); cErr != nil {
			_ = os.Remove(tmpPath)
			return cErr
		}
		if rErr := os.Rename(tmpPath, dst); rErr != nil {
			_ = os.Remove(tmpPath)
			return rErr
		}
	}
	return nil
}

func overlappingPaths(a, b []string) []string {
	setB := make(map[string]struct{}, len(b))
	for _, p := range b {
		setB[filepath.ToSlash(strings.TrimSpace(p))] = struct{}{}
	}
	var out []string
	for _, p := range a {
		np := filepath.ToSlash(strings.TrimSpace(p))
		if _, hit := setB[np]; hit {
			out = append(out, np)
		}
	}
	slices.Sort(out)
	return out
}

func parseThreeWayMergedFiles(stderr string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, line := range strings.Split(stderr, "\n") {
		line = strings.TrimSpace(line)
		const prefix = "Applied patch to '"
		const suffix = "' cleanly."
		if strings.HasPrefix(line, prefix) && strings.HasSuffix(line, suffix) {
			p := filepath.ToSlash(strings.TrimSpace(line[len(prefix) : len(line)-len(suffix)]))
			if p != "" {
				if _, dup := seen[p]; !dup {
					seen[p] = struct{}{}
					out = append(out, p)
				}
			}
		}
	}
	slices.Sort(out)
	return out
}

func parseConflictPathsFromStderr(stderr string) []string {
	seen := make(map[string]struct{})
	add := func(raw string) {
		p := filepath.ToSlash(strings.TrimSpace(raw))
		if p == "" || strings.ContainsAny(p, " \t\r\n") {
			return
		}
		if _, dup := seen[p]; !dup {
			seen[p] = struct{}{}
		}
	}
	for _, rawLine := range strings.Split(stderr, "\n") {
		line := strings.TrimSpace(rawLine)
		switch {
		case strings.HasPrefix(line, "U "):
			add(strings.TrimPrefix(line, "U "))
		case strings.HasPrefix(line, "Applied patch to '") && strings.Contains(line, "' with conflicts."):
			rest := strings.TrimPrefix(line, "Applied patch to '")
			if idx := strings.Index(rest, "'"); idx > 0 {
				add(rest[:idx])
			}
		case strings.HasPrefix(line, "error: patch failed: "):
			rest := strings.TrimPrefix(line, "error: patch failed: ")
			if idx := strings.LastIndex(rest, ":"); idx > 0 {
				if _, err := strconv.Atoi(strings.TrimSpace(rest[idx+1:])); err == nil {
					add(rest[:idx])
				}
			}
		case strings.HasPrefix(line, "error: ") && strings.Contains(line, ": "):
			rest := strings.TrimPrefix(line, "error: ")
			if idx := strings.Index(rest, ": "); idx > 0 {
				cand := rest[:idx]
				if !strings.Contains(cand, " ") {
					add(cand)
				}
			}
		}
	}
	out := make([]string, 0, len(seen))
	for p := range seen {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

func scanConflictMarkers(filePath string) []ConflictHunk {
	raw, err := os.ReadFile(filePath)
	if err != nil {
		return nil
	}
	lines := strings.Split(string(raw), "\n")
	var hunks []ConflictHunk
	const (
		stateNone = iota
		stateOurs
		stateBase
		stateTheirs
	)
	state := stateNone
	var cur ConflictHunk
	var oursBuf, baseBuf, theirsBuf strings.Builder
	for i, line := range lines {
		lineNo := i + 1
		switch {
		case strings.HasPrefix(line, "<<<<<<<"):
			state = stateOurs
			cur = ConflictHunk{StartLine: lineNo}
			oursBuf.Reset()
			baseBuf.Reset()
			theirsBuf.Reset()
		case state == stateOurs && strings.HasPrefix(line, "|||||||"):
			state = stateBase
		case (state == stateOurs || state == stateBase) && strings.HasPrefix(line, "======="):
			state = stateTheirs
		case state == stateTheirs && strings.HasPrefix(line, ">>>>>>>"):
			cur.EndLine = lineNo
			cur.OursPreview = truncateText(strings.TrimRight(oursBuf.String(), "\n"), maxConflictPreviewBytes)
			cur.BasePreview = truncateText(strings.TrimRight(baseBuf.String(), "\n"), maxConflictPreviewBytes)
			cur.TheirsPreview = truncateText(strings.TrimRight(theirsBuf.String(), "\n"), maxConflictPreviewBytes)
			hunks = append(hunks, cur)
			state = stateNone
		case state == stateOurs:
			oursBuf.WriteString(line)
			oursBuf.WriteByte('\n')
		case state == stateBase:
			baseBuf.WriteString(line)
			baseBuf.WriteByte('\n')
		case state == stateTheirs:
			theirsBuf.WriteString(line)
			theirsBuf.WriteByte('\n')
		}
	}
	return hunks
}

func parsePatchTouchedPaths(patch []byte) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, line := range strings.Split(string(patch), "\n") {
		if !strings.HasPrefix(line, "diff --git ") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		p := strings.TrimPrefix(fields[3], "b/")
		p = filepath.ToSlash(strings.TrimSpace(p))
		if p != "" {
			if _, dup := seen[p]; !dup {
				seen[p] = struct{}{}
				out = append(out, p)
			}
		}
	}
	slices.Sort(out)
	return out
}

func (q *LandingQueue) patchAlreadyPresentInHEAD(ctx context.Context, stagingDir string, patch []byte) bool {
	if _, err := q.cow.runGit(ctx, stagingDir, nil, nil, "reset", "--hard", "-q", "HEAD"); err != nil {
		return false
	}
	_, _ = q.cow.runGit(ctx, stagingDir, nil, nil, "clean", "-fdq")
	_, err := q.cow.runGit(ctx, stagingDir, nil, patch, "apply", "--reverse", "--check", "--whitespace=nowarn")
	return err == nil
}

func stripSubRepoPrefixFromPaths(paths []string, subRepoName string) []string {
	if len(paths) == 0 || subRepoName == "" {
		return paths
	}
	prefix := subRepoName + "/"
	out := make([]string, 0, len(paths))
	for _, raw := range paths {
		p := filepath.ToSlash(strings.TrimSpace(raw))
		p = strings.TrimPrefix(p, "./")
		if p == subRepoName {
			out = append(out, ".")
			continue
		}
		out = append(out, strings.TrimPrefix(p, prefix))
	}
	return out
}

func shortSHA(sha string) string {
	sha = strings.TrimSpace(sha)
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}

func truncateText(s string, maxLen int) string {
	if len(s) <= maxLen || maxLen <= 0 {
		return s
	}
	return s[:maxLen] + "..."
}

func truncateTail(s string, maxLen int) string {
	if len(s) <= maxLen || maxLen <= 0 {
		return s
	}
	return "..." + s[len(s)-maxLen:]
}
