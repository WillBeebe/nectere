package worktree

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type mergeTestHook func(parentRoot, newHEAD string) error

var (
	testHookMu                        sync.Mutex
	testBeforeMaterializeCheckoutHook mergeTestHook
	testBeforeCASUpdateRefHook        mergeTestHook
	testBeforeMaterializeCheckoutMap  = make(map[string]mergeTestHook)
	testBeforeCASUpdateRefMap         = make(map[string]mergeTestHook)
)

func setTestHook(m map[string]mergeTestHook, repoRoot string, fn mergeTestHook) {
	key := cleanAbsPath(repoRoot)
	testHookMu.Lock()
	if fn == nil {
		delete(m, key)
	} else {
		m[key] = fn
	}
	testHookMu.Unlock()
}

func runTestHook(m map[string]mergeTestHook, fallback mergeTestHook, parentRoot, newHEAD string) error {
	testHookMu.Lock()
	fn := m[cleanAbsPath(parentRoot)]
	if fn == nil {
		fn = fallback
	}
	testHookMu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(parentRoot, newHEAD)
}

func setTestCASHookForRepo(repoRoot string, fn mergeTestHook) {
	setTestHook(testBeforeCASUpdateRefMap, repoRoot, fn)
}

func setTestCheckoutHookForRepo(repoRoot string, fn mergeTestHook) {
	setTestHook(testBeforeMaterializeCheckoutMap, repoRoot, fn)
}

// MergeChild merges commits from childInfo onto parentWT's current branch
// enforcing a strict clean-parent requirement.
func (m *Manager) MergeChild(ctx context.Context, parentWT string, childInfo *Info) (*Info, error) {
	return m.MergeChildWithOptions(ctx, parentWT, childInfo, MergeOptions{})
}

// MergeChildWithOptions merges commits from childInfo onto parentWT. When
// opts.AllowDisjointDirty is true and parentWT has uncommitted changes that do
// not overlap the child's touched paths, the merge runs in an ephemeral detached
// worktree, atomically updates the parent ref via CAS, and materializes only
// the child's touched paths into parentWT.
func (m *Manager) MergeChildWithOptions(ctx context.Context, parentWT string, childInfo *Info, opts MergeOptions) (*Info, error) {
	parentWT = cleanRepoDirInput(parentWT)
	if parentWT == "" {
		return nil, errors.New("worktree: parentWT is required")
	}
	if childInfo == nil {
		return nil, errors.New("worktree: childInfo is required")
	}
	parentRoot, commonDir, parentHEAD, err := parseRevParseInfo(ctx, parentWT)
	if err != nil {
		return nil, fmt.Errorf("worktree: invalid parent worktree %q: %w", parentWT, err)
	}

	rmu := m.repoMutex(commonDir)
	rmu.Lock()
	defer rmu.Unlock()

	m.sweepStaleMergeTmpsLocked(ctx, parentRoot, commonDir)
	if headNow, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "HEAD"); err == nil && headNow != "" {
		parentHEAD = headNow
	}

	dirtyParent, hasUnmerged, err := DirtyPaths(ctx, parentRoot)
	if err != nil {
		return nil, fmt.Errorf("worktree: check parent cleanliness: %w", err)
	}
	if hasUnmerged {
		return nil, fmt.Errorf("%w: parent worktree %q has unmerged entries or in-progress git operation", ErrDirtyBase, parentRoot)
	}
	if len(dirtyParent) > 0 && !opts.AllowDisjointDirty {
		return nil, fmt.Errorf("%w: parent worktree %q has uncommitted changes", ErrDirtyBase, parentRoot)
	}

	childPath := cleanRepoDirInput(childInfo.Path)
	if childPath != "" && pathExists(childPath) {
		dirtyChild, childUnmerged, err := DirtyPaths(ctx, childPath)
		if err != nil {
			return nil, fmt.Errorf("worktree: check child cleanliness: %w", err)
		}
		if childUnmerged || len(dirtyChild) > 0 {
			return nil, fmt.Errorf("%w: child worktree %q has uncommitted changes", ErrUnmergedChanges, childPath)
		}
	}

	branch := strings.TrimSpace(childInfo.Branch)
	if branch == "" && childPath != "" {
		branch = readWorktreeBranch(ctx, childPath)
	}
	var childTip string
	switch {
	case branch != "":
		if childTip, err = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "--verify", "refs/heads/"+branch); err != nil {
			return nil, fmt.Errorf("worktree: resolve child branch %q: %w", branch, err)
		}
	case childPath != "":
		if childTip, err = gitOutWithFlags(ctx, childPath, LocalSafeGitFlags, "rev-parse", "HEAD"); err != nil {
			return nil, fmt.Errorf("worktree: resolve child HEAD: %w", err)
		}
	default:
		return nil, errors.New("worktree: childInfo must specify Branch or Path")
	}

	parentBranch := readWorktreeBranch(ctx, parentRoot)
	parentDetached := parentBranch == ""
	displayParentBranch := cmp.Or(parentBranch, "HEAD")

	snapshotParentHint := strings.TrimSpace(childInfo.SnapshotParent)
	if snapshotParentHint == "" && childInfo.Path != "" {
		if meta, ok := m.getMeta(childInfo.Path); ok {
			snapshotParentHint = strings.TrimSpace(meta.SnapshotParent)
		}
	}

	var mergedCommit string
	if len(dirtyParent) == 0 {
		mergedCommit, err = m.mergeChildInPlaceCleanLocked(ctx, parentRoot, parentHEAD, childInfo, snapshotParentHint, childTip)
	} else {
		mergedCommit, err = m.mergeChildDisjointDirtyLocked(ctx, parentRoot, parentBranch, parentDetached, parentHEAD, dirtyParent, childInfo, snapshotParentHint, branch, childTip)
	}
	if err != nil {
		return nil, err
	}
	return m.persistMergeMeta(childInfo, commonDir, displayParentBranch, mergedCommit, childTip)
}

type childMergePlan struct {
	noop            bool
	isFF            bool
	rangeStart      string
	snapshotSHA     string
	snapshotTouched []string
}

func planChildMerge(ctx context.Context, parentRoot, parentHEAD string, childInfo *Info, snapshotParentHint, childTip string, needSnapshotTouched bool) (childMergePlan, error) {
	if childTip == parentHEAD {
		return childMergePlan{noop: true}, nil
	}
	isPrivateSnap, snapshotSHA, snapshotParentSHA := detectPrivateSnapshotBase(ctx, parentRoot, parentHEAD, childInfo.BaseCommit, snapshotParentHint, childTip)
	if (isPrivateSnap && childTip == snapshotSHA) || gitIsAncestor(ctx, parentRoot, LocalSafeGitFlags, childTip, parentHEAD) {
		return childMergePlan{noop: true}, nil
	}

	isFF := gitIsAncestor(ctx, parentRoot, LocalSafeGitFlags, parentHEAD, childTip)
	plan := childMergePlan{isFF: isFF, snapshotSHA: snapshotSHA}
	if isPrivateSnap && (needSnapshotTouched || !isFF) {
		snapDiff, err := diffTwoTrees(ctx, parentRoot, snapshotParentSHA, snapshotSHA)
		if err != nil {
			return childMergePlan{}, fmt.Errorf("worktree: diff private snapshot %s..%s: %w", snapshotParentSHA, snapshotSHA, err)
		}
		plan.snapshotTouched = snapDiff.allTouched
	}
	if isFF {
		plan.rangeStart = parentHEAD
		return plan, nil
	}

	var base string
	if isPrivateSnap {
		redundant, err := isSnapshotRedundantOnRef(ctx, parentRoot, parentHEAD, snapshotSHA, plan.snapshotTouched)
		if err != nil {
			return childMergePlan{}, fmt.Errorf("worktree: check snapshot redundancy on parentHEAD: %w", err)
		}
		base = snapshotParentSHA
		if redundant {
			base = snapshotSHA
		}
	} else {
		var err error
		if base, err = resolveCherryPickBase(ctx, parentRoot, parentHEAD, childInfo.BaseCommit, childTip); err != nil {
			return childMergePlan{}, err
		}
	}
	cntStr, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-list", "--count", base+".."+childTip, "--")
	if err != nil {
		return childMergePlan{}, fmt.Errorf("worktree: count child commits: %w", err)
	}
	if cnt, _ := strconv.Atoi(cntStr); cnt == 0 {
		return childMergePlan{noop: true}, nil
	}
	plan.rangeStart = base
	return plan, nil
}

func applyChildMergePlan(ctx context.Context, targetWT string, plan childMergePlan, childTip, ffErrPrefix string) (string, error) {
	if plan.isFF {
		if _, err := gitOutWithFlags(ctx, targetWT, LocalSafeGitFlags, "merge", "--ff-only", "--", childTip); err != nil {
			return "", fmt.Errorf("worktree: %s: %w", ffErrPrefix, err)
		}
	} else if _, err := gitOutWithFlagsAndIdentity(ctx, targetWT, LocalSafeGitFlags, "cherry-pick", "--", plan.rangeStart+".."+childTip); err != nil {
		conflicted := collectConflictedPaths(ctx, targetWT, LocalSafeGitFlags)
		_, _ = gitOutWithFlags(ctx, targetWT, LocalSafeGitFlags, "cherry-pick", "--abort")
		if len(conflicted) > 0 {
			return "", fmt.Errorf("%w (conflicted paths: %s): %v", ErrMergeConflict, strings.Join(conflicted, ", "), err)
		}
		return "", fmt.Errorf("%w: %v", ErrMergeConflict, err)
	}
	return gitOutWithFlags(ctx, targetWT, LocalSafeGitFlags, "rev-parse", "HEAD")
}

func (m *Manager) mergeChildInPlaceCleanLocked(ctx context.Context, parentRoot, parentHEAD string, childInfo *Info, snapshotParentHint, childTip string) (string, error) {
	plan, err := planChildMerge(ctx, parentRoot, parentHEAD, childInfo, snapshotParentHint, childTip, false)
	if err != nil || plan.noop {
		return parentHEAD, err
	}
	return applyChildMergePlan(ctx, parentRoot, plan, childTip, "fast-forward merge failed")
}

func (m *Manager) mergeChildDisjointDirtyLocked(
	ctx context.Context,
	parentRoot, parentBranch string,
	parentDetached bool,
	parentHEAD string,
	dirtyParent []string,
	childInfo *Info,
	snapshotParentHint, childBranch, childTip string,
) (string, error) {
	plan, err := planChildMerge(ctx, parentRoot, parentHEAD, childInfo, snapshotParentHint, childTip, true)
	if err != nil || plan.noop {
		return parentHEAD, err
	}

	// Step 2 & 3: Verify disjointness over rangeStart..childTip (exempting snapshot-identical dirty paths).
	preTouched, err := rangeTouchedPaths(ctx, parentRoot, plan.rangeStart, childTip)
	if err != nil {
		return "", fmt.Errorf("worktree: compute touched paths for %s..%s: %w", plan.rangeStart, childTip, err)
	}
	if overlap := intersectPathSets(dirtyParent, preTouched); len(overlap) > 0 {
		remaining, _, _, filtErr := filterSnapshotExemptOverlap(ctx, parentRoot, parentHEAD, plan.snapshotSHA, plan.snapshotTouched, overlap)
		if filtErr != nil {
			return "", fmt.Errorf("worktree: verify snapshot overlap exemption: %w", filtErr)
		}
		if len(remaining) > 0 {
			return "", &DirtyOverlapError{ParentRoot: parentRoot, Paths: remaining}
		}
	}

	// Step 4: Create ephemeral detached worktree at parentHEAD under <baseDir>/.merge-tmp/<randHex>.
	mergeTmpRoot := filepath.Join(os.TempDir(), "nectere-merge-tmp")
	if strings.TrimSpace(m.baseDir) != "" {
		mergeTmpRoot = filepath.Join(m.baseDir, ".merge-tmp")
	}
	if err := os.MkdirAll(mergeTmpRoot, 0o700); err != nil {
		return "", fmt.Errorf("worktree: mkdir merge-tmp %q: %w", mergeTmpRoot, err)
	}
	tmpWT := filepath.Join(mergeTmpRoot, randomHex(12))
	if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "worktree", "add", "--detach", "--", tmpWT, parentHEAD); err != nil {
		_ = os.RemoveAll(tmpWT)
		_ = os.Remove(mergeTmpRoot)
		return "", fmt.Errorf("worktree: create ephemeral merge worktree: %w", err)
	}
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, _ = gitOutWithFlags(cleanCtx, parentRoot, LocalSafeGitFlags, "worktree", "remove", "--force", "--", tmpWT)
		_ = os.RemoveAll(tmpWT)
		_, _ = gitOutWithFlags(cleanCtx, parentRoot, LocalSafeGitFlags, "worktree", "prune")
		_ = os.Remove(mergeTmpRoot)
	}()

	// Step 5: Execute fast-forward or cherry-pick inside the clean ephemeral worktree.
	newHEAD, err := applyChildMergePlan(ctx, tmpWT, plan, childTip, "ephemeral fast-forward merge failed")
	if err != nil {
		return "", err
	}
	if newHEAD == parentHEAD {
		return parentHEAD, nil
	}

	resDiff, err := diffTwoTrees(ctx, parentRoot, parentHEAD, newHEAD)
	if err != nil {
		return "", fmt.Errorf("worktree: diff merge result %s..%s: %w", parentHEAD, newHEAD, err)
	}
	allTouched := unionSortedStrings(preTouched, resDiff.allTouched)
	if err := runTestHook(testBeforeCASUpdateRefMap, testBeforeCASUpdateRefHook, parentRoot, newHEAD); err != nil {
		return "", err
	}

	// Step 6: Re-verify DirtyPaths immediately before CAS update-ref.
	dirtyNow, unmergedNow, err := DirtyPaths(ctx, parentRoot)
	if err != nil {
		return "", fmt.Errorf("worktree: re-check parent cleanliness before CAS: %w", err)
	}
	if unmergedNow {
		return "", fmt.Errorf("%w: parent worktree %q entered unmerged/in-progress state before merge commit", ErrDirtyBase, parentRoot)
	}
	var exemptedStaged, exemptedUnstaged []string
	if overlap := intersectPathSets(dirtyNow, allTouched); len(overlap) > 0 {
		remaining, exStaged, exUnstaged, filtErr := filterSnapshotExemptOverlap(ctx, parentRoot, parentHEAD, plan.snapshotSHA, plan.snapshotTouched, overlap)
		if filtErr != nil {
			return "", fmt.Errorf("worktree: re-verify snapshot overlap exemption before CAS: %w", filtErr)
		}
		if len(remaining) > 0 {
			return "", &DirtyOverlapError{ParentRoot: parentRoot, Paths: remaining}
		}
		exemptedStaged, exemptedUnstaged = exStaged, exUnstaged
	}
	exemptedPaths := unionSortedStrings(exemptedStaged, exemptedUnstaged)

	var removeUntrackedExempt []string
	if len(exemptedPaths) > 0 && plan.snapshotSHA != "" {
		if removeUntrackedExempt, err = mergeExemptSnapshotDiff(ctx, parentRoot, plan.snapshotSHA, newHEAD, exemptedPaths, &resDiff); err != nil {
			return "", err
		}
	}

	// Step 7: Compare-and-swap parent ref from parentHEAD -> newHEAD.
	branchLabel := childBranch
	if branchLabel == "" {
		branchLabel = childTip[:min(len(childTip), 12)]
	}
	if err := casUpdateParentRef(ctx, parentRoot, parentBranch, parentDetached, newHEAD, parentHEAD, "nectere: disjoint merge "+branchLabel); err != nil {
		return "", fmt.Errorf("worktree: CAS update-ref failed: %w", err)
	}

	// Step 8: Materialize ONLY resDiff paths into parentRoot in ARG_MAX-safe batches.
	if matErr := materializeDisjointMerge(ctx, parentRoot, newHEAD, resDiff, removeUntrackedExempt); matErr != nil {
		rbCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if rbErr := casUpdateParentRef(rbCtx, parentRoot, parentBranch, parentDetached, parentHEAD, newHEAD, "nectere: rollback disjoint merge "+branchLabel); rbErr != nil {
			return "", fmt.Errorf("worktree: materialize disjoint merge failed: %w (CAS rollback also failed: %v)", matErr, rbErr)
		}
		rollbackMaterializedPaths(rbCtx, parentRoot, parentHEAD, plan.snapshotSHA, resDiff, exemptedPaths, exemptedStaged, exemptedUnstaged)
		return "", fmt.Errorf("worktree: materialize disjoint merge failed (rolled back ref to %s): %w", parentHEAD, matErr)
	}
	return newHEAD, nil
}

func mergeExemptSnapshotDiff(ctx context.Context, parentRoot, snapshotSHA, newHEAD string, exemptedPaths []string, resDiff *diffPathSummary) ([]string, error) {
	snapToNew, err := diffTwoTrees(ctx, parentRoot, snapshotSHA, newHEAD)
	if err != nil {
		return nil, fmt.Errorf("worktree: diff snapshot to merge result %s..%s: %w", snapshotSHA, newHEAD, err)
	}
	exemptSet := toStringSet(exemptedPaths)
	presentSet := toStringSet(resDiff.presentInResult)
	deletedSet := toStringSet(resDiff.deletedInResult)
	var removeUntrackedExempt []string
	for _, p := range snapToNew.presentInResult {
		if _, ok := exemptSet[p]; ok {
			presentSet[p] = struct{}{}
			delete(deletedSet, p)
		}
	}
	for _, p := range snapToNew.deletedInResult {
		if _, ok := exemptSet[p]; ok {
			if _, inPresent := presentSet[p]; !inPresent {
				deletedSet[p] = struct{}{}
				removeUntrackedExempt = append(removeUntrackedExempt, p)
			}
		}
	}
	resDiff.presentInResult = slices.Sorted(maps.Keys(presentSet))
	resDiff.deletedInResult = slices.Sorted(maps.Keys(deletedSet))
	slices.Sort(removeUntrackedExempt)
	return removeUntrackedExempt, nil
}

func rollbackMaterializedPaths(ctx context.Context, parentRoot, parentHEAD, snapshotSHA string, resDiff diffPathSummary, exemptedPaths, exemptedStaged, exemptedUnstaged []string) {
	exemptSet := toStringSet(exemptedPaths)
	filterNonExempt := func(src []string) (out []string) {
		for _, p := range src {
			if _, ok := exemptSet[p]; !ok {
				out = append(out, p)
			}
		}
		return out
	}
	if rbRemove := filterNonExempt(resDiff.addedOnlyResult); len(rbRemove) > 0 {
		_ = gitBatchPaths(ctx, parentRoot, rbRemove, "--literal-pathspecs", "rm", "-f", "--quiet", "--ignore-unmatch", "--")
		pruneEmptyDirsBeneath(parentRoot, rbRemove)
	}
	if rbCheckout := filterNonExempt(resDiff.presentInParent); len(rbCheckout) > 0 {
		_ = gitBatchPaths(ctx, parentRoot, rbCheckout, "--literal-pathspecs", "checkout", parentHEAD, "--")
	}
	if len(exemptedPaths) > 0 && snapshotSHA != "" {
		restoreExemptedSnapshotPathsOnRollback(ctx, parentRoot, parentHEAD, snapshotSHA, exemptedStaged, exemptedUnstaged)
	}
}

func casUpdateParentRef(ctx context.Context, parentRoot, parentBranch string, parentDetached bool, newVal, expectedOldVal, msg string) error {
	args := []string{"update-ref", "-m", msg, "refs/heads/" + parentBranch, newVal, expectedOldVal}
	if parentDetached {
		args = []string{"update-ref", "--no-deref", "-m", msg, "HEAD", newVal, expectedOldVal}
	}
	_, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, args...)
	return err
}

func gitBatchPaths(ctx context.Context, dir string, paths []string, prefixArgs ...string) error {
	for _, chunk := range chunkPathsForArgMax(paths, argMaxBatchCount, argMaxBatchBytes) {
		args := append(slices.Clone(prefixArgs), chunk...)
		if _, err := gitOutWithFlags(ctx, dir, LocalSafeGitFlags, args...); err != nil {
			return err
		}
	}
	return nil
}

func materializeDisjointMerge(ctx context.Context, parentRoot, newHEAD string, resDiff diffPathSummary, removeUntrackedExempt []string) error {
	if len(resDiff.deletedInResult) > 0 {
		if err := gitBatchPaths(ctx, parentRoot, resDiff.deletedInResult, "--literal-pathspecs", "rm", "-f", "--quiet", "--ignore-unmatch", "--"); err != nil {
			return fmt.Errorf("git rm deleted merge paths: %w", err)
		}
		for _, rel := range removeUntrackedExempt {
			if err := os.Remove(filepath.Join(parentRoot, filepath.FromSlash(rel))); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("remove deleted exempted path %q: %w", rel, err)
			}
		}
		pruneEmptyDirsBeneath(parentRoot, resDiff.deletedInResult)
	}
	if err := runTestHook(testBeforeMaterializeCheckoutMap, testBeforeMaterializeCheckoutHook, parentRoot, newHEAD); err != nil {
		return err
	}
	if len(resDiff.presentInResult) > 0 {
		if err := gitBatchPaths(ctx, parentRoot, resDiff.presentInResult, "--literal-pathspecs", "checkout", newHEAD, "--"); err != nil {
			return fmt.Errorf("git checkout present merge paths: %w", err)
		}
	}
	return nil
}

func detectPrivateSnapshotBase(ctx context.Context, parentRoot, parentHEAD, childBase, snapshotParent, childTip string) (ok bool, snapshotSHA, snapshotParentSHA string) {
	base, wantParent := strings.TrimSpace(childBase), strings.TrimSpace(snapshotParent)
	if base == "" || wantParent == "" || base == wantParent || strings.HasPrefix(base, "-") || strings.HasPrefix(wantParent, "-") {
		return false, "", ""
	}
	if !gitIsAncestor(ctx, parentRoot, LocalSafeGitFlags, base, childTip) || gitIsAncestor(ctx, parentRoot, LocalSafeGitFlags, base, parentHEAD) {
		return false, "", ""
	}
	if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "--verify", "--quiet", base+"^2"); err == nil {
		return false, "", ""
	}
	snapParent, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "--verify", "--quiet", base+"^1")
	if err != nil || snapParent == "" || snapParent != wantParent || !gitIsAncestor(ctx, parentRoot, LocalSafeGitFlags, snapParent, parentHEAD) {
		return false, "", ""
	}
	return true, base, snapParent
}

func isSnapshotRedundantOnRef(ctx context.Context, parentRoot, targetRef, snapshotSHA string, snapshotTouched []string) (bool, error) {
	for _, chunk := range chunkPathsForArgMax(snapshotTouched, argMaxBatchCount, argMaxBatchBytes) {
		args := append([]string{"-c", "diff.relative=false", "--literal-pathspecs", "diff", "--no-renames", "--name-only", "-z", targetRef, snapshotSHA, "--"}, chunk...)
		raw, err := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, nil, nil, false, args...)
		if err != nil {
			return false, err
		}
		if len(raw) > 0 {
			return false, nil
		}
	}
	return true, nil
}

func diffCachedPathsAgainstRef(ctx context.Context, parentRoot, ref string, paths []string) (map[string]struct{}, error) {
	out := make(map[string]struct{})
	for _, chunk := range chunkPathsForArgMax(paths, argMaxBatchCount, argMaxBatchBytes) {
		args := append([]string{"-c", "diff.relative=false", "--literal-pathspecs", "diff", "--cached", "--no-renames", "--name-only", "-z", ref, "--"}, chunk...)
		raw, err := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, nil, nil, false, args...)
		if err != nil {
			return nil, err
		}
		maps.Copy(out, parseNulPathSet(raw))
	}
	return out, nil
}

func filterSnapshotExemptOverlap(
	ctx context.Context,
	parentRoot, parentHEAD, snapshotSHA string,
	snapshotTouched, overlap []string,
) (remaining, exemptedStaged, exemptedUnstaged []string, err error) {
	if snapshotSHA == "" || len(overlap) == 0 || len(snapshotTouched) == 0 {
		return overlap, nil, nil, nil
	}
	candidates := intersectPathSets(overlap, snapshotTouched)
	if len(candidates) == 0 {
		return overlap, nil, nil, nil
	}
	candSet := toStringSet(candidates)
	remSet := make(map[string]struct{})
	for _, p := range overlap {
		if _, ok := candSet[p]; !ok {
			remSet[p] = struct{}{}
		}
	}

	tmpDir, err := os.MkdirTemp("", "nectere-snap-verify-*")
	if err != nil {
		return nil, nil, nil, fmt.Errorf("create temp snapshot verify dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	idxEnv := []string{"GIT_INDEX_FILE=" + filepath.Join(tmpDir, "index")}

	if _, err := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, idxEnv, nil, false, "read-tree", snapshotSHA); err != nil {
		return nil, nil, nil, fmt.Errorf("read-tree snapshot %s: %w", snapshotSHA, err)
	}
	if err := updateTempIndexNulStdin(ctx, parentRoot, LocalSafeGitFlags, idxEnv, candidates); err != nil {
		return nil, nil, nil, fmt.Errorf("update-index snapshot verify: %w", err)
	}
	diffRaw, err := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, idxEnv, nil, false, "diff-index", "--cached", "--name-only", "-z", snapshotSHA)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("diff-index snapshot verify: %w", err)
	}
	wtDiffers := slices.Sorted(maps.Keys(parseNulPathSet(diffRaw)))

	var wtMatched []string
	for _, p := range candidates {
		if slices.ContainsFunc(wtDiffers, func(d string) bool { return pathsOverlap(p, d) }) {
			remSet[p] = struct{}{}
		} else {
			wtMatched = append(wtMatched, p)
		}
	}

	var idxDiffParent, idxDiffSnap map[string]struct{}
	if len(wtMatched) > 0 {
		if idxDiffParent, err = diffCachedPathsAgainstRef(ctx, parentRoot, parentHEAD, wtMatched); err != nil {
			return nil, nil, nil, fmt.Errorf("diff cached vs parentHEAD: %w", err)
		}
		if idxDiffSnap, err = diffCachedPathsAgainstRef(ctx, parentRoot, snapshotSHA, wtMatched); err != nil {
			return nil, nil, nil, fmt.Errorf("diff cached vs snapshot: %w", err)
		}
	}

	stagedSet, unstagedSet := make(map[string]struct{}), make(map[string]struct{})
	for _, p := range wtMatched {
		_, diffP := idxDiffParent[p]
		_, diffS := idxDiffSnap[p]
		switch {
		case diffP && diffS:
			remSet[p] = struct{}{}
		case diffP:
			stagedSet[p] = struct{}{}
		default:
			unstagedSet[p] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(remSet)), slices.Sorted(maps.Keys(stagedSet)), slices.Sorted(maps.Keys(unstagedSet)), nil
}

func restoreExemptedSnapshotPathsOnRollback(ctx context.Context, parentRoot, parentHEAD, snapshotSHA string, exemptedStaged, exemptedUnstaged []string) {
	var stagedPresent, stagedDeleted []string
	for _, p := range exemptedStaged {
		if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "cat-file", "-e", snapshotSHA+":"+p); err == nil {
			stagedPresent = append(stagedPresent, p)
		} else {
			stagedDeleted = append(stagedDeleted, p)
		}
	}
	if len(stagedDeleted) > 0 {
		_ = gitBatchPaths(ctx, parentRoot, stagedDeleted, "--literal-pathspecs", "rm", "-f", "--quiet", "--ignore-unmatch", "--")
		pruneEmptyDirsBeneath(parentRoot, stagedDeleted)
	}
	if len(stagedPresent) > 0 {
		_ = gitBatchPaths(ctx, parentRoot, stagedPresent, "--literal-pathspecs", "checkout", snapshotSHA, "--")
	}

	for _, p := range exemptedUnstaged {
		if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "cat-file", "-e", parentHEAD+":"+p); err == nil {
			_, _ = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "--literal-pathspecs", "checkout", parentHEAD, "--", p)
		} else {
			_, _ = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "--literal-pathspecs", "rm", "--cached", "-f", "--quiet", "--ignore-unmatch", "--", p)
		}
		full := filepath.Join(parentRoot, filepath.FromSlash(p))
		lsOut, lsErr := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, nil, nil, false, "--literal-pathspecs", "ls-tree", "-z", snapshotSHA, "--", p)
		if lsErr != nil || len(lsOut) == 0 {
			_ = os.Remove(full)
			continue
		}
		blob, bErr := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, nil, nil, false, "cat-file", "blob", snapshotSHA+":"+p)
		if bErr != nil {
			continue
		}
		modeStr := ""
		if sp := bytes.IndexByte(lsOut, ' '); sp > 0 {
			modeStr = string(lsOut[:sp])
		}
		_ = os.MkdirAll(filepath.Dir(full), 0o755)
		if modeStr == "120000" {
			_ = os.Remove(full)
			_ = os.Symlink(string(blob), full)
		} else {
			perm := os.FileMode(0o644)
			if modeStr == "100755" {
				perm = 0o755
			}
			_ = os.WriteFile(full, blob, perm)
		}
	}
}

func parseNulPathSet(raw []byte) map[string]struct{} {
	out := make(map[string]struct{})
	for _, tok := range bytes.Split(raw, []byte{0}) {
		if p := normalizeRelGitPath(string(tok)); p != "" {
			out[p] = struct{}{}
		}
	}
	return out
}

func toStringSet(items []string) map[string]struct{} {
	s := make(map[string]struct{}, len(items))
	for _, item := range items {
		if item != "" {
			s[item] = struct{}{}
		}
	}
	return s
}

func (m *Manager) sweepStaleMergeTmpsLocked(ctx context.Context, parentRoot, commonDir string) {
	mergeTmpRoot := m.basePath(".merge-tmp")
	entries, err := os.ReadDir(mergeTmpRoot)
	if mergeTmpRoot == "" || err != nil {
		return
	}
	wtAdminRoot := filepath.Join(cleanAbsPath(commonDir), "worktrees") + string(filepath.Separator)
	prunedAny := false
	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		cand := filepath.Join(mergeTmpRoot, ent.Name())
		if pathExists(filepath.Join(cand, ".git")) {
			if gd, isFile := readGitDirPointer(cand); isFile && strings.HasPrefix(cleanAbsPath(gd), wtAdminRoot) {
				_, _ = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "worktree", "remove", "--force", "--", cand)
				_ = os.RemoveAll(cand)
				prunedAny = true
			}
			continue
		}
		if fi, sErr := ent.Info(); sErr == nil && time.Since(fi.ModTime()) > 5*time.Minute {
			_ = os.RemoveAll(cand)
			prunedAny = true
		}
	}
	if prunedAny {
		_, _ = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "worktree", "prune")
		_ = os.Remove(mergeTmpRoot)
	}
}

func (m *Manager) persistMergeMeta(childInfo *Info, commonDir, parentBranch, mergedCommit, childTip string) (*Info, error) {
	apply := func(dst *Info) {
		dst.MergedIntoBranch, dst.MergedCommit, dst.MergedChildTip = parentBranch, mergedCommit, childTip
		dst.CommonGitDir = cmp.Or(dst.CommonGitDir, commonDir)
	}
	apply(childInfo)
	if meta, ok := m.getMeta(childInfo.Path); ok {
		apply(&meta)
		if err := m.upsertMeta(meta); err != nil {
			return nil, fmt.Errorf("worktree: persist merge metadata: %w", err)
		}
		return &meta, nil
	}
	if childInfo.Path != "" {
		_ = m.upsertMeta(*childInfo)
	}
	cp := *childInfo
	return &cp, nil
}

func resolveCherryPickBase(ctx context.Context, parentRoot, parentHEAD, childBaseCommit, childTip string) (string, error) {
	base := strings.TrimSpace(childBaseCommit)
	if strings.HasPrefix(base, "-") || (base != "" && !gitIsAncestor(ctx, parentRoot, LocalSafeGitFlags, base, childTip)) {
		base = ""
	}
	if base != "" {
		return base, nil
	}
	mb, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "merge-base", parentHEAD, childTip)
	if err != nil {
		return "", fmt.Errorf("worktree: compute merge-base: %w", err)
	}
	return mb, nil
}

type diffPathSummary struct {
	allTouched      []string
	presentInResult []string
	deletedInResult []string
	presentInParent []string
	addedOnlyResult []string
}

func parseDiffNameStatusZ(raw []byte) diffPathSummary {
	if len(raw) == 0 {
		return diffPathSummary{}
	}
	tokens := bytes.Split(raw, []byte{0})
	allSet, presentSet := make(map[string]struct{}), make(map[string]struct{})
	deletedSet, parentSet, addedSet := make(map[string]struct{}), make(map[string]struct{}), make(map[string]struct{})

	for i := 0; i < len(tokens); {
		if len(tokens[i]) == 0 {
			i++
			continue
		}
		code := tokens[i][0]
		i++
		if code == 'R' || code == 'C' {
			if i+1 >= len(tokens) {
				break
			}
			oldP, newP := normalizeRelGitPath(string(tokens[i])), normalizeRelGitPath(string(tokens[i+1]))
			i += 2
			if oldP != "" {
				allSet[oldP] = struct{}{}
				if code == 'R' {
					deletedSet[oldP], parentSet[oldP] = struct{}{}, struct{}{}
				}
			}
			if newP != "" {
				allSet[newP], presentSet[newP], addedSet[newP] = struct{}{}, struct{}{}, struct{}{}
			}
			continue
		}
		if i >= len(tokens) {
			break
		}
		p := normalizeRelGitPath(string(tokens[i]))
		i++
		if p == "" {
			continue
		}
		allSet[p] = struct{}{}
		switch code {
		case 'A':
			presentSet[p], addedSet[p] = struct{}{}, struct{}{}
		case 'D':
			deletedSet[p], parentSet[p] = struct{}{}, struct{}{}
		default:
			presentSet[p], parentSet[p] = struct{}{}, struct{}{}
		}
	}
	for p := range presentSet {
		delete(deletedSet, p)
	}
	for p := range parentSet {
		delete(addedSet, p)
	}
	return diffPathSummary{
		allTouched:      slices.Sorted(maps.Keys(allSet)),
		presentInResult: slices.Sorted(maps.Keys(presentSet)),
		deletedInResult: slices.Sorted(maps.Keys(deletedSet)),
		presentInParent: slices.Sorted(maps.Keys(parentSet)),
		addedOnlyResult: slices.Sorted(maps.Keys(addedSet)),
	}
}

func diffTwoTrees(ctx context.Context, repoRoot, fromRef, toRef string) (diffPathSummary, error) {
	raw, err := gitRawOutWithFlags(ctx, repoRoot, LocalSafeGitFlags, nil, nil, false,
		"-c", "diff.relative=false", "diff", "--name-status", "-z", "--find-renames", fromRef, toRef, "--")
	if err != nil {
		return diffPathSummary{}, err
	}
	return parseDiffNameStatusZ(raw), nil
}

func rangeTouchedPaths(ctx context.Context, repoRoot, fromRef, toRef string) ([]string, error) {
	netSummary, err := diffTwoTrees(ctx, repoRoot, fromRef, toRef)
	if err != nil {
		return nil, err
	}
	seen := toStringSet(netSummary.allTouched)
	revOut, err := gitOutWithFlags(ctx, repoRoot, LocalSafeGitFlags, "rev-list", "--reverse", fromRef+".."+toRef, "--")
	if err != nil {
		return nil, err
	}
	for _, line := range strings.Split(revOut, "\n") {
		sha := strings.TrimSpace(line)
		if sha == "" {
			continue
		}
		raw, err := gitRawOutWithFlags(ctx, repoRoot, LocalSafeGitFlags, nil, nil, false,
			"-c", "diff.relative=false", "diff-tree", "--no-commit-id", "--name-status", "-r", "-m", "--first-parent", "--root", "-z", "--find-renames", sha)
		if err != nil {
			return nil, err
		}
		for _, p := range parseDiffNameStatusZ(raw).allTouched {
			seen[p] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(seen)), nil
}

func collectConflictedPaths(ctx context.Context, dir string, flags []string) []string {
	raw, err := gitRawOutWithFlags(ctx, dir, flags, nil, nil, false, "diff", "--name-only", "--diff-filter=U", "-z")
	if err != nil || len(raw) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(parseNulPathSet(raw)))
}

func chunkPathsForArgMax(paths []string, maxCount, maxBytes int) [][]string {
	if len(paths) == 0 {
		return nil
	}
	if maxCount <= 0 {
		maxCount = argMaxBatchCount
	}
	if maxBytes <= 0 {
		maxBytes = argMaxBatchBytes
	}
	var chunks [][]string
	var cur []string
	curBytes := 0
	for _, p := range paths {
		pLen := len(p) + 1
		if len(cur) > 0 && (len(cur) >= maxCount || curBytes+pLen > maxBytes) {
			chunks = append(chunks, cur)
			cur, curBytes = nil, 0
		}
		cur = append(cur, p)
		curBytes += pLen
	}
	if len(cur) > 0 {
		chunks = append(chunks, cur)
	}
	return chunks
}

func pruneEmptyDirsBeneath(root string, relPaths []string) {
	absRoot := cleanAbsPath(root)
	if absRoot == "" || len(relPaths) == 0 {
		return
	}
	rootPrefix := absRoot + string(filepath.Separator)
	dirSet := make(map[string]struct{})
	for _, rel := range relPaths {
		norm := normalizeRelGitPath(rel)
		if norm == "" {
			continue
		}
		for dir := filepath.Dir(filepath.Join(absRoot, filepath.FromSlash(norm))); strings.HasPrefix(dir, rootPrefix) && dir != absRoot; {
			dirSet[dir] = struct{}{}
			next := filepath.Dir(dir)
			if next == dir {
				break
			}
			dir = next
		}
	}
	ordered := slices.Collect(maps.Keys(dirSet))
	slices.SortFunc(ordered, func(a, b string) int {
		if len(a) != len(b) {
			return cmp.Compare(len(b), len(a))
		}
		return cmp.Compare(b, a)
	})
	for _, d := range ordered {
		if !strings.HasPrefix(d, rootPrefix) || d == absRoot || filepath.Base(d) == ".git" {
			continue
		}
		fi, err := os.Lstat(d)
		if err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if entries, err := os.ReadDir(d); err == nil && len(entries) == 0 {
			_ = os.Remove(d)
		}
	}
}

func unionSortedStrings(a, b []string) []string {
	seen := toStringSet(a)
	for _, s := range b {
		if s != "" {
			seen[s] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

func randomHex(nBytes int) string {
	if nBytes <= 0 {
		nBytes = 12
	}
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf)
}
