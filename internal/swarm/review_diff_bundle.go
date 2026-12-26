package swarm

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

const (
	// DefaultReviewDiffBundleMaxPatchBytes bounds the unified patch attached to
	// witness review prompts when MaxPatchBytes is omitted or <= 0.
	DefaultReviewDiffBundleMaxPatchBytes = 8 * 1024

	// MaxReviewDiffBundleMaxPatchBytes is the hard ceiling for review diff bundle patches.
	MaxReviewDiffBundleMaxPatchBytes = 64 * 1024

	// DefaultReviewDiffBundleMaxStatBytes bounds the git diff --stat output.
	DefaultReviewDiffBundleMaxStatBytes = 4 * 1024

	// DefaultReviewDiffBundleMaxStatusBytes bounds the git status --short output.
	DefaultReviewDiffBundleMaxStatusBytes = 4 * 1024

	defaultReviewDiffBundleTimeout = 5 * time.Second
)

// ReviewDiffTarget describes one git checkout or worktree mount inspected by
// BuildReviewDiffBundle.
type ReviewDiffTarget struct {
	Prefix      string   `json:"prefix,omitempty"`
	RepoDir     string   `json:"repo_dir"`
	BaseRef     string   `json:"base_ref,omitempty"`
	HeadRef     string   `json:"head_ref,omitempty"`
	ScopedPaths []string `json:"scoped_paths,omitempty"`
}

// ReviewDiffBundleRequest configures BuildReviewDiffBundle.
type ReviewDiffBundleRequest struct {
	WorkspaceRoot  string             `json:"workspace_root,omitempty"`
	BaseRef        string             `json:"base_ref,omitempty"`
	HeadRef        string             `json:"head_ref,omitempty"`
	OwnedPaths     []string           `json:"owned_paths,omitempty"`
	Targets        []ReviewDiffTarget `json:"targets,omitempty"`
	MaxPatchBytes  int                `json:"max_patch_bytes,omitempty"`
	MaxStatBytes   int                `json:"max_stat_bytes,omitempty"`
	MaxStatusBytes int                `json:"max_status_bytes,omitempty"`
}

// ReviewDiffBundle contains a bounded read-only git inspection snapshot
// (git status --short, git diff --stat, bounded unified patch, and SHA-256).
type ReviewDiffBundle struct {
	WorkspaceRoot   string   `json:"workspace_root,omitempty"`
	BaseRef         string   `json:"base_ref,omitempty"`
	HeadRef         string   `json:"head_ref,omitempty"`
	ScopedPaths     []string `json:"scoped_paths,omitempty"`
	StatusShort     string   `json:"status_short,omitempty"`
	DiffStat        string   `json:"diff_stat,omitempty"`
	Patch           string   `json:"patch,omitempty"`
	TotalPatchBytes int      `json:"total_patch_bytes"`
	Truncated       bool     `json:"truncated,omitempty"`
	SHA256          string   `json:"sha256"`
	Unavailable     string   `json:"unavailable,omitempty"`
}

// SiblingTaskScope describes an active or in-flight sibling task's owned_paths
// so verifiers can distinguish concurrent sibling work from out-of-scope edits.
type SiblingTaskScope struct {
	TaskName   string   `json:"task_name"`
	Status     string   `json:"status,omitempty"`
	Assignee   string   `json:"assignee,omitempty"`
	OwnedPaths []string `json:"owned_paths"`
}

func clampReviewDiffLimit(val, def, maxCap int) int {
	if val <= 0 {
		return def
	}
	if val > maxCap {
		return maxCap
	}
	return val
}

func runHardenedReadOnlyGit(ctx context.Context, repoDir string, stdoutLimit int, args ...string) ([]byte, int, error) {
	fullArgs := make([]string, 0, len(worktree.UntrustedGitFlags)+2+len(args))
	fullArgs = append(fullArgs, worktree.UntrustedGitFlags...)
	fullArgs = append(fullArgs, "-C", repoDir)
	fullArgs = append(fullArgs, args...)
	cmd := exec.CommandContext(ctx, "git", fullArgs...)
	cmd.Env = append(cleanGitEnv(),
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_OPTIONAL_LOCKS=0",
	)
	outBuf := &boundedBuffer{limit: stdoutLimit}
	errBuf := &boundedBuffer{limit: 4096}
	cmd.Stdout = outBuf
	cmd.Stderr = errBuf
	if runErr := cmd.Run(); runErr != nil {
		msg := strings.TrimSpace(errBuf.buf.String())
		if msg != "" {
			return outBuf.buf.Bytes(), outBuf.total, fmt.Errorf("git %s: %w (%s)", args[0], runErr, msg)
		}
		return outBuf.buf.Bytes(), outBuf.total, fmt.Errorf("git %s: %w", args[0], runErr)
	}
	return outBuf.buf.Bytes(), outBuf.total, nil
}

func verifyExplicitGitCommit(ctx context.Context, repoDir, ref string) (string, error) {
	trimmed := strings.TrimSpace(ref)
	if !isSafeGitRef(trimmed) {
		return "", fmt.Errorf("invalid git ref %q", ref)
	}
	out, _, err := runHardenedReadOnlyGit(ctx, repoDir, 256, "rev-parse", "--verify", "--quiet", trimmed+"^{commit}", "--")
	if err != nil {
		return "", fmt.Errorf("commit %q not present in %s", trimmed, repoDir)
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) == 0 || strings.TrimSpace(lines[0]) == "" {
		return "", fmt.Errorf("empty commit resolution for %q", trimmed)
	}
	return strings.TrimSpace(lines[0]), nil
}

func isGitWorkTreeDir(ctx context.Context, dir string) bool {
	out, _, err := runHardenedReadOnlyGit(ctx, dir, 128, "rev-parse", "--is-inside-work-tree")
	return err == nil && strings.TrimSpace(string(out)) == "true"
}

func pathspecsOrDot(ownedPaths []string) []string {
	specs := sanitizeDiffPathspecs(ownedPaths)
	if len(specs) == 0 {
		return []string{"."}
	}
	return specs
}

func prefixGitStatusShort(raw, prefix string) string {
	trimmed := strings.TrimRight(raw, "\r\n")
	if trimmed == "" {
		return ""
	}
	if prefix == "" {
		return trimmed
	}
	lines := strings.Split(trimmed, "\n")
	for i, line := range lines {
		if len(line) > 3 && line[2] == ' ' {
			lines[i] = line[:3] + prefix + line[3:]
		} else {
			lines[i] = prefix + ": " + line
		}
	}
	return strings.Join(lines, "\n")
}

func resolveReviewBundleTargets(ctx context.Context, req ReviewDiffBundleRequest) ([]ReviewDiffTarget, []string, string) {
	if len(req.Targets) > 0 {
		targets := make([]ReviewDiffTarget, 0, len(req.Targets))
		var allSpecs []string
		seenSpecs := make(map[string]bool)
		for _, t := range req.Targets {
			dir := resolveWorkspaceRootURI(t.RepoDir)
			if dir == "" {
				continue
			}
			pfx := strings.TrimSpace(strings.ReplaceAll(t.Prefix, `\`, "/"))
			if pfx != "" && !strings.HasSuffix(pfx, "/") {
				pfx += "/"
			}
			specs := pathspecsOrDot(t.ScopedPaths)
			for _, sp := range specs {
				disp := sp
				if pfx != "" && sp != "." {
					disp = pfx + sp
				} else if pfx != "" {
					disp = strings.TrimSuffix(pfx, "/")
				}
				if !seenSpecs[disp] {
					seenSpecs[disp] = true
					allSpecs = append(allSpecs, disp)
				}
			}
			base := strings.TrimSpace(t.BaseRef)
			if base == "" {
				base = strings.TrimSpace(req.BaseRef)
			}
			head := strings.TrimSpace(t.HeadRef)
			if head == "" {
				head = strings.TrimSpace(req.HeadRef)
			}
			targets = append(targets, ReviewDiffTarget{
				Prefix:      pfx,
				RepoDir:     dir,
				BaseRef:     base,
				HeadRef:     head,
				ScopedPaths: specs,
			})
		}
		slices.Sort(allSpecs)
		if len(targets) == 0 {
			return nil, allSpecs, "no valid target repositories"
		}
		return targets, allSpecs, ""
	}

	wsRoot := resolveWorkspaceRootURI(req.WorkspaceRoot)
	if wsRoot == "" {
		return nil, sanitizeDiffPathspecs(req.OwnedPaths), "workspace root unavailable"
	}
	specs := sanitizeDiffPathspecs(req.OwnedPaths)
	if isGitWorkTreeDir(ctx, wsRoot) {
		usedSpecs := specs
		if len(usedSpecs) == 0 {
			usedSpecs = []string{"."}
		}
		return []ReviewDiffTarget{{
			RepoDir:     wsRoot,
			BaseRef:     strings.TrimSpace(req.BaseRef),
			HeadRef:     strings.TrimSpace(req.HeadRef),
			ScopedPaths: usedSpecs,
		}}, usedSpecs, ""
	}

	if len(specs) > 0 {
		scopedTargets := resolveScopedDiffTargets(ctx, wsRoot, req.BaseRef, specs)
		if len(scopedTargets) > 0 {
			out := make([]ReviewDiffTarget, 0, len(scopedTargets))
			for _, st := range scopedTargets {
				out = append(out, ReviewDiffTarget{
					Prefix:      st.prefix,
					RepoDir:     st.dir,
					BaseRef:     strings.TrimSpace(req.BaseRef),
					HeadRef:     strings.TrimSpace(req.HeadRef),
					ScopedPaths: st.pathspecs,
				})
			}
			return out, specs, ""
		}
		return nil, specs, "workspace is not a git repository or no child repository matched owned_paths"
	}

	children, err := worktree.DiscoverChildGitRepos(wsRoot)
	if err != nil || len(children) == 0 {
		return nil, nil, "workspace is not a git repository"
	}
	out := make([]ReviewDiffTarget, 0, len(children))
	var childSpecs []string
	for _, child := range children {
		childDir := filepath.Join(wsRoot, child)
		if !isGitWorkTreeDir(ctx, childDir) {
			continue
		}
		out = append(out, ReviewDiffTarget{
			Prefix:      child + "/",
			RepoDir:     childDir,
			BaseRef:     strings.TrimSpace(req.BaseRef),
			HeadRef:     strings.TrimSpace(req.HeadRef),
			ScopedPaths: []string{"."},
		})
		childSpecs = append(childSpecs, child)
	}
	if len(out) == 0 {
		return nil, nil, "workspace is not a git repository"
	}
	return out, childSpecs, ""
}

func computeReviewDiffBundleSHA256(b *ReviewDiffBundle) string {
	h := sha256.New()
	writeField := func(label, val string) {
		fmt.Fprintf(h, "%s:%d\n%s\n", label, len(val), val)
	}
	writeField("base_ref", b.BaseRef)
	writeField("head_ref", b.HeadRef)
	writeField("status_short", b.StatusShort)
	writeField("diff_stat", b.DiffStat)
	writeField("patch", b.Patch)
	writeField("unavailable", b.Unavailable)
	return hex.EncodeToString(h.Sum(nil))
}

// BuildReviewDiffBundle constructs a strictly read-only, bounded git inspection
// bundle (git status --short, git diff --stat, bounded unified patch, and
// SHA-256 digest) across one or more repositories/worktrees.
func BuildReviewDiffBundle(ctx context.Context, req ReviewDiffBundleRequest) (*ReviewDiffBundle, error) {
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), defaultReviewDiffBundleTimeout)
		defer cancel()
	}

	maxPatch := clampReviewDiffLimit(req.MaxPatchBytes, DefaultReviewDiffBundleMaxPatchBytes, MaxReviewDiffBundleMaxPatchBytes)
	maxStat := clampReviewDiffLimit(req.MaxStatBytes, DefaultReviewDiffBundleMaxStatBytes, MaxReviewDiffBundleMaxPatchBytes)
	maxStatus := clampReviewDiffLimit(req.MaxStatusBytes, DefaultReviewDiffBundleMaxStatusBytes, MaxReviewDiffBundleMaxPatchBytes)

	wsRoot := resolveWorkspaceRootURI(req.WorkspaceRoot)
	targets, scoped, unavailReason := resolveReviewBundleTargets(ctx, req)
	bundle := &ReviewDiffBundle{
		WorkspaceRoot: wsRoot,
		BaseRef:       strings.TrimSpace(req.BaseRef),
		HeadRef:       strings.TrimSpace(req.HeadRef),
		ScopedPaths:   scoped,
	}
	if unavailReason != "" || len(targets) == 0 {
		if unavailReason == "" {
			unavailReason = "workspace is not a git repository"
		}
		bundle.Unavailable = unavailReason
		bundle.SHA256 = computeReviewDiffBundleSHA256(bundle)
		return bundle, nil
	}

	statusBuf := &boundedBuffer{limit: maxStatus + 1024}
	statBuf := &boundedBuffer{limit: maxStat + 1024}
	patchBuf := &boundedBuffer{limit: maxPatch + 4096}
	readLimit := int64(min(maxPatch+4096, 256*1024))
	untrackedRemaining := maxUntrackedDiffFiles
	var unavailNotes []string
	resolvedBases := make([]string, 0, len(targets))
	resolvedHeads := make([]string, 0, len(targets))

	for _, target := range targets {
		if !isGitWorkTreeDir(ctx, target.RepoDir) {
			unavailNotes = append(unavailNotes, fmt.Sprintf("%s: not a git worktree", target.RepoDir))
			continue
		}
		statusArgs := append([]string{"status", "--short", "--untracked-files=all", "--"}, target.ScopedPaths...)
		statusRaw, extraStatusTotal, statusErr := runHardenedReadOnlyGit(ctx, target.RepoDir, max(1, (maxStatus+1024)-statusBuf.buf.Len()), statusArgs...)
		if statusErr == nil {
			formattedStatus := prefixGitStatusShort(string(statusRaw), target.Prefix)
			if formattedStatus != "" {
				if statusBuf.buf.Len() > 0 {
					_, _ = statusBuf.Write([]byte{'\n'})
				}
				_, _ = statusBuf.Write([]byte(formattedStatus))
			}
			if extra := extraStatusTotal - len(statusRaw); extra > 0 {
				statusBuf.total += extra
			}
		}

		baseCommit := ""
		if target.BaseRef != "" {
			resolved, err := verifyExplicitGitCommit(ctx, target.RepoDir, target.BaseRef)
			if err != nil {
				unavailNotes = append(unavailNotes, fmt.Sprintf("%sbase_ref %s unavailable: %v", target.Prefix, target.BaseRef, err))
				continue
			}
			baseCommit = resolved
		} else {
			if resolved, err := verifyExplicitGitCommit(ctx, target.RepoDir, "HEAD"); err == nil {
				baseCommit = resolved
			}
		}
		if baseCommit != "" {
			resolvedBases = append(resolvedBases, baseCommit)
		}

		headCommit := ""
		if target.HeadRef != "" {
			resolved, err := verifyExplicitGitCommit(ctx, target.RepoDir, target.HeadRef)
			if err != nil {
				unavailNotes = append(unavailNotes, fmt.Sprintf("%shead_ref %s unavailable: %v", target.Prefix, target.HeadRef, err))
				continue
			}
			headCommit = resolved
			resolvedHeads = append(resolvedHeads, headCommit)
		}

		if baseCommit == "" {
			continue
		}

		diffTargetArg := baseCommit
		if headCommit != "" {
			diffTargetArg = baseCommit + ".." + headCommit
		}

		statArgs := []string{"diff", "--no-ext-diff", "--no-textconv", "--no-color", "--stat", diffTargetArg, "--"}
		statArgs = append(statArgs, target.ScopedPaths...)
		statRaw, totalStatBytes, statErr := runHardenedReadOnlyGit(ctx, target.RepoDir, max(1, (maxStat+1024)-statBuf.buf.Len()), statArgs...)
		if statErr != nil {
			unavailNotes = append(unavailNotes, fmt.Sprintf("%sdiff --stat: %v", target.Prefix, statErr))
		} else {
			trimmedStat := strings.TrimRight(string(statRaw), "\r\n")
			if trimmedStat != "" {
				if statBuf.buf.Len() > 0 {
					_, _ = statBuf.Write([]byte{'\n'})
				}
				if target.Prefix != "" && len(targets) > 1 {
					_, _ = statBuf.Write([]byte("[" + strings.TrimSuffix(target.Prefix, "/") + "]\n"))
				}
				_, _ = statBuf.Write([]byte(trimmedStat))
			}
			if extra := totalStatBytes - len(statRaw); extra > 0 {
				statBuf.total += extra
			}
		}

		patchArgs := []string{"diff", "--no-ext-diff", "--no-textconv", "--no-color", "--unified=3"}
		if target.Prefix != "" {
			patchArgs = append(patchArgs, "--src-prefix=a/"+target.Prefix, "--dst-prefix=b/"+target.Prefix)
		}
		patchArgs = append(patchArgs, diffTargetArg, "--")
		patchArgs = append(patchArgs, target.ScopedPaths...)
		patchRaw, totalPatchBytes, patchErr := runHardenedReadOnlyGit(ctx, target.RepoDir, max(1, (maxPatch+4096)-patchBuf.buf.Len()), patchArgs...)
		if patchErr != nil {
			unavailNotes = append(unavailNotes, fmt.Sprintf("%sdiff: %v", target.Prefix, patchErr))
		} else {
			if len(patchRaw) > 0 {
				if patchBuf.buf.Len() > 0 && !bytes.HasSuffix(patchBuf.buf.Bytes(), []byte{'\n'}) {
					_, _ = patchBuf.Write([]byte{'\n'})
				}
				_, _ = patchBuf.Write(patchRaw)
			}
			if extra := totalPatchBytes - len(patchRaw); extra > 0 {
				patchBuf.total += extra
			}
		}

		// When diffing against the live working tree (HeadRef == ""), include untracked
		// files inside ScopedPaths so newly created uncommitted files are visible too.
		if headCommit == "" && untrackedRemaining > 0 {
			lsArgs := append([]string{"ls-files", "--others", "--exclude-standard", "-z", "--"}, target.ScopedPaths...)
			untrackedRaw, _, _ := runHardenedReadOnlyGit(ctx, target.RepoDir, 256*1024, lsArgs...)
			untrackedFiles := parseNullDelimitedPaths(untrackedRaw)
			if len(untrackedFiles) > untrackedRemaining {
				untrackedFiles = untrackedFiles[:untrackedRemaining]
			}
			untrackedRemaining -= len(untrackedFiles)
			for _, rel := range untrackedFiles {
				data, fileSize, ok := readContainedFileBounded(target.RepoDir, rel, readLimit)
				if !ok {
					continue
				}
				display := target.Prefix + rel
				chunk, _ := formatUntrackedUnifiedDiff(display, data, fileSize)
				if patchBuf.buf.Len() > 0 && !bytes.HasSuffix(patchBuf.buf.Bytes(), []byte{'\n'}) {
					_, _ = patchBuf.Write([]byte{'\n'})
				}
				_, _ = patchBuf.Write([]byte(chunk))
				if fileSize > int64(len(data)) {
					patchBuf.total += int(fileSize - int64(len(data)))
				}
			}
		}
	}

	if bundle.BaseRef == "" && len(resolvedBases) == 1 {
		bundle.BaseRef = resolvedBases[0]
	}
	if bundle.HeadRef == "" && len(resolvedHeads) == 1 {
		bundle.HeadRef = resolvedHeads[0]
	}
	if len(unavailNotes) > 0 {
		bundle.Unavailable = strings.Join(unavailNotes, "; ")
	}
	bundle.StatusShort, _ = truncateDiffUTF8(statusBuf.buf.String(), statusBuf.total, maxStatus)
	bundle.DiffStat, _ = truncateDiffUTF8(statBuf.buf.String(), statBuf.total, maxStat)
	bundle.TotalPatchBytes = patchBuf.total
	bundle.Patch, bundle.Truncated = truncateDiffUTF8(patchBuf.buf.String(), patchBuf.total, maxPatch)
	bundle.SHA256 = computeReviewDiffBundleSHA256(bundle)
	return bundle, nil
}

// FormatPromptSection renders the review diff bundle as a crisp, bounded
// markdown section suitable for remote and local verifier prompts.
func (b *ReviewDiffBundle) FormatPromptSection() string {
	if b == nil {
		return ""
	}
	var out strings.Builder
	out.WriteString("## Read-Only Diff Bundle (Bounded)\n")
	if b.BaseRef != "" {
		if b.HeadRef != "" {
			fmt.Fprintf(&out, "- Range: `%s..%s`\n", b.BaseRef, b.HeadRef)
		} else {
			fmt.Fprintf(&out, "- Base Ref: `%s` (vs working tree)\n", b.BaseRef)
		}
	}
	if len(b.ScopedPaths) > 0 {
		fmt.Fprintf(&out, "- Scoped Paths: `%s`\n", strings.Join(b.ScopedPaths, "`, `"))
	}
	fmt.Fprintf(&out, "- Bundle SHA-256: `%s`\n", b.SHA256)
	if b.Unavailable != "" {
		fmt.Fprintf(&out, "- Bundle Unavailable Note: %s\n", b.Unavailable)
	}
	out.WriteString("### git status --short\n```text\n")
	if strings.TrimSpace(b.StatusShort) != "" {
		out.WriteString(strings.TrimRight(b.StatusShort, "\n"))
		out.WriteByte('\n')
	} else {
		out.WriteString("(clean)\n")
	}
	out.WriteString("```\n")

	out.WriteString("### git diff --stat\n```text\n")
	if strings.TrimSpace(b.DiffStat) != "" {
		out.WriteString(strings.TrimRight(b.DiffStat, "\n"))
		out.WriteByte('\n')
	} else {
		out.WriteString("(no diff stat)\n")
	}
	out.WriteString("```\n")

	out.WriteString("### Bounded Patch\n```diff\n")
	if strings.TrimSpace(b.Patch) != "" {
		out.WriteString(strings.TrimRight(b.Patch, "\n"))
		out.WriteByte('\n')
	} else {
		out.WriteString("(no patch diff)\n")
	}
	out.WriteString("```\n")
	if b.Truncated {
		fmt.Fprintf(&out, "_Note: patch truncated (total=%d bytes); inspect additional lines via `read_file` or `nex_artifact_read(include_diff=true)`._\n", b.TotalPatchBytes)
	}
	return out.String()
}

// CompactWakeLine returns a concise one-line digest & stat summary suitable for
// appending to compact witness wake briefs.
func (b *ReviewDiffBundle) CompactWakeLine() string {
	if b == nil {
		return ""
	}
	shortSHA := b.SHA256
	if len(shortSHA) > 12 {
		shortSHA = shortSHA[:12]
	}
	if b.Unavailable != "" {
		return fmt.Sprintf("diff_bundle[sha256=%s unavailable=%s]", shortSHA, truncateText(b.Unavailable, 120))
	}
	statSummary := "(clean)"
	if lines := strings.Split(strings.TrimSpace(b.DiffStat), "\n"); len(lines) > 0 && lines[len(lines)-1] != "" {
		statSummary = strings.TrimSpace(lines[len(lines)-1])
	}
	statusCount := 0
	if trimmed := strings.TrimSpace(b.StatusShort); trimmed != "" {
		statusCount = len(strings.Split(trimmed, "\n"))
	}
	truncTag := ""
	if b.Truncated {
		truncTag = fmt.Sprintf(", truncated/%dB", b.TotalPatchBytes)
	}
	return fmt.Sprintf("diff_bundle[sha256=%s status=%d stat=%q%s]", shortSHA, statusCount, truncateText(statSummary, 100), truncTag)
}

// CollectSiblingTaskScopes collects active or in-flight (active, reported,
// reviewed) sibling tasks with non-empty owned_paths, deterministically sorted
// by task name.
func CollectSiblingTaskScopes(tasks []*TaskRecord, excludeTaskName string) []SiblingTaskScope {
	if len(tasks) == 0 {
		return nil
	}
	out := make([]SiblingTaskScope, 0, len(tasks))
	for _, t := range tasks {
		if t == nil || t.Name == "" || t.Name == excludeTaskName || len(t.OwnedPaths) == 0 {
			continue
		}
		switch t.Status {
		case TaskStatusActive, TaskStatusReported, TaskStatusReviewed:
		default:
			continue
		}
		owned := slices.Clone(t.OwnedPaths)
		slices.Sort(owned)
		owned = slices.Compact(owned)
		out = append(out, SiblingTaskScope{
			TaskName:   t.Name,
			Status:     t.Status,
			Assignee:   t.Assignee,
			OwnedPaths: owned,
		})
	}
	slices.SortFunc(out, func(a, b SiblingTaskScope) int {
		return strings.Compare(a.TaskName, b.TaskName)
	})
	return out
}

func collectSiblingTaskScopesFromMap(taskMap map[string]*TaskRecord, excludeTaskName string) []SiblingTaskScope {
	if len(taskMap) == 0 {
		return nil
	}
	tasks := make([]*TaskRecord, 0, len(taskMap))
	for _, t := range taskMap {
		tasks = append(tasks, t)
	}
	return CollectSiblingTaskScopes(tasks, excludeTaskName)
}

// CollectSiblingTaskScopesFromSnapshot returns CollectSiblingTaskScopes over a
// detached SwarmSnapshot.
func CollectSiblingTaskScopesFromSnapshot(snap *SwarmSnapshot, excludeTaskName string) []SiblingTaskScope {
	if snap == nil {
		return nil
	}
	return collectSiblingTaskScopesFromMap(snap.Tasks, excludeTaskName)
}

// CollectSiblingTaskScopesLocked returns CollectSiblingTaskScopes under ls.mu.
func CollectSiblingTaskScopesLocked(ls *liveSwarm, excludeTaskName string) []SiblingTaskScope {
	if ls == nil || !ls.aggregate.Hydrated() {
		return nil
	}
	return collectSiblingTaskScopesFromMap(ls.aggregate.Tasks(), excludeTaskName)
}

// FormatTaskOwnedPathsContext formats a task's owned_paths alongside active
// sibling tasks' owned_paths so read-only verifiers do not misclassify
// concurrent sibling edits as defects.
func FormatTaskOwnedPathsContext(taskName string, taskOwned []string, siblings []SiblingTaskScope) string {
	var b strings.Builder
	b.WriteString("## Task Scope vs Sibling Active Tasks\n")
	if len(taskOwned) > 0 {
		fmt.Fprintf(&b, "- Task %q `owned_paths`: %s\n", taskName, strings.Join(taskOwned, ", "))
	} else {
		fmt.Fprintf(&b, "- Task %q `owned_paths`: (none / read-only)\n", taskName)
	}
	if len(siblings) == 0 {
		b.WriteString("- Sibling Active Tasks `owned_paths`: (none)\n")
		return b.String()
	}
	b.WriteString("- Sibling Active Tasks `owned_paths` (concurrent peer scope — do NOT dissent on unmerged changes in these paths):\n")
	const maxSiblingsListed = 16
	limit := min(len(siblings), maxSiblingsListed)
	for i := 0; i < limit; i++ {
		s := siblings[i]
		who := s.Assignee
		if who == "" {
			who = "-"
		} else if !strings.HasPrefix(who, "@") {
			who = "@" + who
		}
		fmt.Fprintf(&b, "  - `%s` (%s, %s): %s\n", s.TaskName, nonEmpty(s.Status, "active"), who, strings.Join(s.OwnedPaths, ", "))
	}
	if len(siblings) > maxSiblingsListed {
		fmt.Fprintf(&b, "  - ... (+%d more active sibling task(s))\n", len(siblings)-maxSiblingsListed)
	}
	return b.String()
}
