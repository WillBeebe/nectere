package swarm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/proof"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
)

const StreamingReportMediaType = proof.StreamingReportMediaType

const (
	// DefaultArtifactDiffMaxBytes bounds the unified diff returned by
	// ReadArtifact(IncludeDiff=true) when DiffMaxBytes is omitted or <= 0.
	DefaultArtifactDiffMaxBytes = 32 * 1024

	// MaxArtifactDiffMaxBytes is the hard ceiling for scoped diff attachments (128 KiB).
	MaxArtifactDiffMaxBytes = 128 * 1024

	// DefaultWakeDiffSummaryMaxLen bounds the concise diff summary appended to
	// witness wake briefs on ReportWork.
	DefaultWakeDiffSummaryMaxLen = 240

	defaultGitDiffTimeout      = 5 * time.Second
	maxUntrackedDiffFiles      = 64
	maxUntrackedSummaryReadCap = 512 * 1024
)

type ArtifactStore = proof.ArtifactStore

func OpenArtifactStore(dir string) (*ArtifactStore, error) { return proof.OpenArtifactStore(dir) }

func decodeAndVerifyStreamingReport(raw []byte, workerPub nex.Public, strict bool) (*nex.StreamingWorkReport, error) {
	return proof.DecodeAndVerifyStreamingReport(raw, workerPub, strict)
}

func writeFileAtomic(target string, content []byte, ensureDir bool) error {
	return proof.WriteFileAtomic(target, content, ensureDir)
}

func writeArtifactSidecarAtomic(target string, content []byte) error {
	return proof.WriteArtifactSidecarAtomic(target, content)
}

func isHex64(s string) bool { return proof.IsHex64(s) }

func isLowerHexRange(s string, minLen, maxLen int) bool {
	return proof.IsLowerHexRange(s, minLen, maxLen)
}

// ReadArtifactRequest reads a content-addressed task or digest artifact with
// optional byte slicing and an optional bounded unified git diff scoped strictly
// to the task's owned_paths.
type ReadArtifactRequest struct {
	SwarmID      string `json:"swarm_id"`
	TaskName     string `json:"task_name,omitempty"`
	Slot         string `json:"slot,omitempty"`
	Digest       string `json:"digest,omitempty"`
	Offset       int    `json:"offset,omitempty"`
	MaxBytes     int    `json:"max_bytes,omitempty"` // <= 0 reads all remaining bytes
	IncludeDiff  bool   `json:"include_diff,omitempty"`
	DiffMaxBytes int    `json:"diff_max_bytes,omitempty"` // <= 0 uses DefaultArtifactDiffMaxBytes
}

// ArtifactDiffSummary summarizes scoped git diff statistics for a task's owned_paths.
type ArtifactDiffSummary struct {
	FilesChanged int      `json:"files_changed"`
	Insertions   int      `json:"insertions"`
	Deletions    int      `json:"deletions"`
	Files        []string `json:"files,omitempty"`
	Untracked    []string `json:"untracked,omitempty"`
	Summary      string   `json:"summary"`
}

// ArtifactDiffAttachment contains a bounded unified diff scoped strictly to a
// task's owned_paths (including untracked files inside owned_paths).
type ArtifactDiffAttachment struct {
	WorkspaceRoot string              `json:"workspace_root,omitempty"`
	ScopedPaths   []string            `json:"scoped_paths,omitempty"`
	Diff          string              `json:"diff,omitempty"`
	TotalBytes    int                 `json:"total_bytes"`
	Truncated     bool                `json:"truncated,omitempty"`
	Summary       ArtifactDiffSummary `json:"summary"`
	Unavailable   string              `json:"unavailable,omitempty"`
}

// ReadArtifactResult holds a verified artifact read response plus optional scoped diff.
type ReadArtifactResult struct {
	SwarmID   string                  `json:"swarm_id"`
	TaskName  string                  `json:"task_name,omitempty"`
	Slot      string                  `json:"slot,omitempty"`
	Digest    string                  `json:"digest"`
	Content   string                  `json:"content"`
	TotalSize int                     `json:"total_size"`
	Size      int                     `json:"size"`
	Offset    int                     `json:"offset"`
	Truncated bool                    `json:"truncated"`
	Diff      *ArtifactDiffAttachment `json:"diff,omitempty"`
}

// ReadArtifact reads and cryptographically verifies a stored artifact by task
// name (and optional slot) or digest, optionally attaching a bounded unified
// git diff scoped strictly to the task's owned_paths (computed outside ls.mu).
func (m *Manager) ReadArtifact(req ReadArtifactRequest) (*ReadArtifactResult, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	swarmID := strings.TrimSpace(req.SwarmID)
	if swarmID == "" {
		return nil, errors.New("swarm_id is required")
	}
	taskName := strings.TrimSpace(req.TaskName)
	digest := strings.TrimSpace(req.Digest)
	resolvedSlot := sanitizeName(req.Slot)
	if digest == "" && taskName != "" {
		dig, sl, err := m.TaskArtifactDigestWithDiagnostic(swarmID, taskName, req.Slot)
		if err != nil {
			return nil, err
		}
		digest = dig
		resolvedSlot = sl
	}
	if digest == "" {
		return nil, errors.New("provide digest or task_name with a reported artifact")
	}
	fullDigest, raw, err := m.GetArtifactResolved(swarmID, digest)
	if err != nil {
		return nil, err
	}
	offset := req.Offset
	if offset < 0 {
		offset = 0
	}
	sliced, truncated := sliceBoundedBytes(raw, offset, req.MaxBytes)
	res := &ReadArtifactResult{
		SwarmID:   swarmID,
		TaskName:  taskName,
		Slot:      resolvedSlot,
		Digest:    fullDigest,
		Content:   string(sliced),
		TotalSize: len(raw),
		Size:      len(sliced),
		Offset:    offset,
		Truncated: truncated,
	}
	if req.IncludeDiff && taskName != "" {
		diffAtt, diffErr := m.TaskScopedDiff(swarmID, taskName, req.DiffMaxBytes)
		if diffErr != nil {
			res.Diff = &ArtifactDiffAttachment{Unavailable: diffErr.Error()}
		} else {
			res.Diff = diffAtt
		}
	}
	return res, nil
}

// TaskScopedDiff computes a bounded unified git diff scoped strictly to
// taskName's owned_paths, snapshotting task metadata under ls.mu.RLock and
// executing git strictly outside ls.mu.
func (m *Manager) TaskScopedDiff(swarmID, taskName string, maxBytes int) (*ArtifactDiffAttachment, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, err
	}
	cleanTask := sanitizeName(taskName)
	t := ls.aggregate.Task(cleanTask)
	if t == nil {
		t = ls.aggregate.Task(strings.TrimSpace(taskName))
	}
	if t == nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q not found in swarm %q", taskName, swarmID)
	}
	ownedPaths := slices.Clone(t.OwnedPaths)
	var mem *MemberRecord
	if t.Assignee != "" {
		mem = ls.aggregate.Member(t.Assignee)
	}
	wsRoot, baseRef := resolveTaskWorkspaceAndBaseRefLocked(ls, mem)
	ls.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), defaultGitDiffTimeout)
	defer cancel()
	return ComputeScopedGitDiff(ctx, wsRoot, baseRef, ownedPaths, maxBytes)
}

func sliceBoundedBytes(raw []byte, offset, maxBytes int) ([]byte, bool) {
	if offset < 0 {
		offset = 0
	}
	if offset >= len(raw) {
		return nil, false
	}
	rem := raw[offset:]
	if maxBytes > 0 && len(rem) > maxBytes {
		return rem[:maxBytes], true
	}
	return rem, false
}

func clampDiffMaxBytes(maxBytes int) int {
	if maxBytes <= 0 {
		return DefaultArtifactDiffMaxBytes
	}
	if maxBytes > MaxArtifactDiffMaxBytes {
		return MaxArtifactDiffMaxBytes
	}
	return maxBytes
}

func sanitizeDiffPathspecs(ownedPaths []string) []string {
	if len(ownedPaths) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(ownedPaths))
	out := make([]string, 0, len(ownedPaths))
	for _, raw := range ownedPaths {
		trimmed := strings.TrimSpace(strings.ReplaceAll(raw, `\`, "/"))
		for _, suffix := range []string{"/**/*", "/**", "/...", "/*"} {
			if strings.HasSuffix(trimmed, suffix) {
				trimmed = strings.TrimSuffix(trimmed, suffix)
				break
			}
		}
		if trimmed == "**" || trimmed == "..." || trimmed == "*" {
			trimmed = "."
		}
		clean, ok := cleanRelativeOwnedPath(trimmed)
		if !ok {
			continue
		}
		// Reject git pathspec magic prefixes (e.g. :(exclude), :!, :^).
		if strings.HasPrefix(clean, ":") {
			continue
		}
		if !seen[clean] {
			seen[clean] = true
			out = append(out, clean)
		}
	}
	slices.Sort(out)
	return out
}

type boundedBuffer struct {
	buf   bytes.Buffer
	limit int
	total int
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.total += len(p)
	if b.limit <= 0 {
		return b.buf.Write(p)
	}
	rem := b.limit - b.buf.Len()
	if rem > 0 {
		if len(p) <= rem {
			_, _ = b.buf.Write(p)
		} else {
			_, _ = b.buf.Write(p[:rem])
		}
	}
	return len(p), nil
}

func cleanGitEnv() []string {
	env := os.Environ()
	out := make([]string, 0, len(env))
	for _, entry := range env {
		eq := strings.IndexByte(entry, '=')
		if eq <= 0 {
			continue
		}
		key := strings.ToUpper(entry[:eq])
		if strings.HasPrefix(key, "GIT_") {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func runGitScoped(ctx context.Context, wsRoot string, stdoutLimit int, args ...string) (stdout []byte, totalStdout int, err error) {
	fullArgs := make([]string, 0, 2+len(args))
	fullArgs = append(fullArgs, "-C", wsRoot)
	fullArgs = append(fullArgs, args...)
	cmd := exec.CommandContext(ctx, "git", fullArgs...)
	cmd.Env = cleanGitEnv()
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

func isSafeGitRef(ref string) bool {
	ref = strings.TrimSpace(ref)
	if ref == "" || strings.HasPrefix(ref, "-") || strings.ContainsAny(ref, " \t\r\n\x00") {
		return false
	}
	return true
}

func resolveGitDiffBaseRef(ctx context.Context, wsRoot, baseRef string) (isGit bool, diffRef string) {
	out, _, err := runGitScoped(ctx, wsRoot, 256, "rev-parse", "--is-inside-work-tree")
	if err != nil || strings.TrimSpace(string(out)) != "true" {
		return false, ""
	}
	if isSafeGitRef(baseRef) {
		if _, _, err := runGitScoped(ctx, wsRoot, 256, "rev-parse", "--verify", "--quiet", strings.TrimSpace(baseRef)+"^{commit}"); err == nil {
			return true, strings.TrimSpace(baseRef)
		}
	}
	if _, _, err := runGitScoped(ctx, wsRoot, 256, "rev-parse", "--verify", "--quiet", "HEAD^{commit}"); err == nil {
		return true, "HEAD"
	}
	return true, ""
}

func parseGitNumstat(raw []byte) (files []string, insertions, deletions int) {
	seen := make(map[string]bool)
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		parts := strings.SplitN(line, "\t", 3)
		if len(parts) < 3 {
			continue
		}
		if ins, err := strconv.Atoi(strings.TrimSpace(parts[0])); err == nil && ins > 0 {
			insertions += ins
		}
		if del, err := strconv.Atoi(strings.TrimSpace(parts[1])); err == nil && del > 0 {
			deletions += del
		}
		f := strings.TrimSpace(parts[2])
		if f != "" && !seen[f] {
			seen[f] = true
			files = append(files, f)
		}
	}
	return files, insertions, deletions
}

func parseNullDelimitedPaths(raw []byte) []string {
	if len(raw) == 0 {
		return nil
	}
	parts := bytes.Split(raw, []byte{0})
	seen := make(map[string]bool, len(parts))
	var out []string
	for _, p := range parts {
		if len(p) == 0 {
			continue
		}
		s := filepath.ToSlash(strings.TrimSpace(string(p)))
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	slices.Sort(out)
	return out
}

func readContainedFileBounded(wsRoot, relPath string, limit int64) (data []byte, fileSize int64, ok bool) {
	realRoot, err := filepath.EvalSymlinks(wsRoot)
	if err != nil {
		return nil, 0, false
	}
	absPath := filepath.Join(wsRoot, filepath.FromSlash(relPath))
	realPath, err := filepath.EvalSymlinks(absPath)
	if err != nil {
		return nil, 0, false
	}
	rel, err := filepath.Rel(realRoot, realPath)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return nil, 0, false
	}
	info, err := os.Stat(realPath)
	if err != nil || info.IsDir() {
		return nil, 0, false
	}
	f, err := os.Open(realPath)
	if err != nil {
		return nil, 0, false
	}
	defer f.Close()
	buf, err := io.ReadAll(io.LimitReader(f, limit))
	if err != nil {
		return nil, 0, false
	}
	return buf, info.Size(), true
}

func countTextLines(data []byte) int {
	if len(data) == 0 {
		return 0
	}
	n := bytes.Count(data, []byte{'\n'})
	if data[len(data)-1] != '\n' {
		n++
	}
	return n
}

func formatUntrackedUnifiedDiff(relPath string, data []byte, fileSize int64) (chunk string, addedLines int) {
	var b strings.Builder
	fmt.Fprintf(&b, "diff --git a/%s b/%s\nnew file mode 100644\n", relPath, relPath)
	sample := data
	if len(sample) > 8192 {
		sample = sample[:8192]
	}
	if bytes.IndexByte(sample, 0) >= 0 {
		fmt.Fprintf(&b, "Binary files /dev/null and b/%s differ\n", relPath)
		return b.String(), 0
	}
	if fileSize == 0 || len(data) == 0 {
		fmt.Fprintf(&b, "--- /dev/null\n+++ b/%s\n", relPath)
		return b.String(), 0
	}
	lines := strings.Split(string(data), "\n")
	trailingNewline := data[len(data)-1] == '\n'
	if trailingNewline {
		lines = lines[:len(lines)-1]
	}
	addedLines = len(lines)
	fmt.Fprintf(&b, "--- /dev/null\n+++ b/%s\n@@ -0,0 +1,%d @@\n", relPath, addedLines)
	for _, ln := range lines {
		b.WriteByte('+')
		b.WriteString(ln)
		b.WriteByte('\n')
	}
	if !trailingNewline && int64(len(data)) == fileSize {
		b.WriteString("\\ No newline at end of file\n")
	}
	return b.String(), addedLines
}

func formatDiffSummaryLine(s ArtifactDiffSummary) string {
	if s.FilesChanged == 0 {
		return "no changes in owned_paths"
	}
	noun := "files"
	if s.FilesChanged == 1 {
		noun = "file"
	}
	var head string
	if len(s.Untracked) > 0 {
		head = fmt.Sprintf("%d %s (+%d/-%d, %d new)", s.FilesChanged, noun, s.Insertions, s.Deletions, len(s.Untracked))
	} else {
		head = fmt.Sprintf("%d %s (+%d/-%d)", s.FilesChanged, noun, s.Insertions, s.Deletions)
	}
	if len(s.Files) == 0 {
		return head
	}
	const maxListed = 5
	listed := s.Files
	suffix := ""
	if len(listed) > maxListed {
		suffix = fmt.Sprintf(", +%d more", len(listed)-maxListed)
		listed = listed[:maxListed]
	}
	return fmt.Sprintf("%s: %s%s", head, strings.Join(listed, ", "), suffix)
}

func truncateDiffUTF8(raw string, totalBytes, maxBytes int) (string, bool) {
	if len(raw) <= maxBytes && totalBytes <= maxBytes {
		return raw, false
	}
	if totalBytes < len(raw) {
		totalBytes = len(raw)
	}
	trailer := fmt.Sprintf("\n... [diff truncated: showing <=%d of %d bytes]\n", maxBytes, totalBytes)
	budget := maxBytes - len(trailer)
	if budget <= 0 {
		// Tiny maxBytes fallback: strictly respect maxBytes on valid UTF-8 boundary.
		cut := min(len(raw), maxBytes)
		for cut > 0 && !utf8.ValidString(raw[:cut]) {
			cut--
		}
		return raw[:cut], true
	}
	cut := min(len(raw), budget)
	for cut > 0 && !utf8.ValidString(raw[:cut]) {
		cut--
	}
	if nl := strings.LastIndexByte(raw[:cut], '\n'); nl > cut/2 {
		cut = nl + 1
	}
	shown := raw[:cut]
	exactTrailer := fmt.Sprintf("\n... [diff truncated: showing %d of %d bytes]\n", len(shown), totalBytes)
	if len(shown)+len(exactTrailer) > maxBytes {
		excess := len(shown) + len(exactTrailer) - maxBytes
		if excess < len(shown) {
			cut = len(shown) - excess
			for cut > 0 && !utf8.ValidString(raw[:cut]) {
				cut--
			}
			shown = raw[:cut]
			exactTrailer = fmt.Sprintf("\n... [diff truncated: showing %d of %d bytes]\n", len(shown), totalBytes)
		}
	}
	return shown + exactTrailer, true
}

type scopedDiffTarget struct {
	dir       string
	prefix    string
	diffRef   string
	pathspecs []string
}

func resolveScopedDiffTargets(ctx context.Context, wsRoot, baseRef string, pathspecs []string) []scopedDiffTarget {
	if isGit, diffRef := resolveGitDiffBaseRef(ctx, wsRoot, baseRef); isGit {
		return []scopedDiffTarget{{
			dir:       wsRoot,
			diffRef:   diffRef,
			pathspecs: pathspecs,
		}}
	}
	children, err := worktree.DiscoverChildGitRepos(wsRoot)
	if err != nil || len(children) == 0 {
		return nil
	}
	childSet := make(map[string]bool, len(children))
	for _, c := range children {
		childSet[c] = true
	}
	byChild := make(map[string][]string)
	for _, p := range pathspecs {
		head, rest, hasSlash := strings.Cut(p, "/")
		if !childSet[head] {
			continue
		}
		if !hasSlash || rest == "" {
			byChild[head] = append(byChild[head], ".")
		} else {
			byChild[head] = append(byChild[head], rest)
		}
	}
	if len(byChild) == 0 {
		return nil
	}
	matched := make([]string, 0, len(byChild))
	for c := range byChild {
		matched = append(matched, c)
	}
	slices.Sort(matched)
	targets := make([]scopedDiffTarget, 0, len(matched))
	for _, child := range matched {
		childDir := filepath.Join(wsRoot, child)
		isGit, diffRef := resolveGitDiffBaseRef(ctx, childDir, baseRef)
		if !isGit {
			continue
		}
		specs := byChild[child]
		slices.Sort(specs)
		specs = slices.Compact(specs)
		if slices.Contains(specs, ".") {
			specs = []string{"."}
		}
		targets = append(targets, scopedDiffTarget{
			dir:       childDir,
			prefix:    child + "/",
			diffRef:   diffRef,
			pathspecs: specs,
		})
	}
	return targets
}

// ComputeScopedGitDiff computes a bounded unified diff and diff statistics
// strictly scoped to ownedPaths within wsRoot (including untracked files inside
// ownedPaths and never leaking peer-owned dirty paths). When wsRoot is a
// non-git parent directory containing immediate child git repositories, paths
// are grouped and diffed per matching child repository with "<child>/" prefixes.
func ComputeScopedGitDiff(ctx context.Context, wsRoot, baseRef string, ownedPaths []string, maxBytes int) (*ArtifactDiffAttachment, error) {
	wsRoot = resolveWorkspaceRootURI(wsRoot)
	capBytes := clampDiffMaxBytes(maxBytes)
	pathspecs := sanitizeDiffPathspecs(ownedPaths)
	att := &ArtifactDiffAttachment{
		WorkspaceRoot: wsRoot,
		ScopedPaths:   pathspecs,
	}
	if len(pathspecs) == 0 {
		att.Summary = ArtifactDiffSummary{Summary: "no owned_paths"}
		return att, nil
	}
	if wsRoot == "" {
		att.Unavailable = "workspace root unavailable"
		return att, nil
	}
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), defaultGitDiffTimeout)
		defer cancel()
	}

	targets := resolveScopedDiffTargets(ctx, wsRoot, baseRef, pathspecs)
	if len(targets) == 0 {
		att.Unavailable = "workspace is not a git repository"
		return att, nil
	}

	captureLimit := capBytes + 4096
	combined := &boundedBuffer{limit: captureLimit}
	fileSet := make(map[string]bool)
	var allFiles, newFiles []string
	var ins, del int
	readLimit := int64(min(captureLimit, 256*1024))
	untrackedRemaining := maxUntrackedDiffFiles

	for _, target := range targets {
		numstatArgs := []string{"diff", "--no-ext-diff", "--no-textconv", "--no-color", "--numstat"}
		diffArgs := []string{"diff", "--no-ext-diff", "--no-textconv", "--no-color", "--unified=3"}
		if target.prefix != "" {
			diffArgs = append(diffArgs, "--src-prefix=a/"+target.prefix, "--dst-prefix=b/"+target.prefix)
		}
		if target.diffRef != "" {
			numstatArgs = append(numstatArgs, target.diffRef)
			diffArgs = append(diffArgs, target.diffRef)
		}
		numstatArgs = append(numstatArgs, "--")
		numstatArgs = append(numstatArgs, target.pathspecs...)
		diffArgs = append(diffArgs, "--")
		diffArgs = append(diffArgs, target.pathspecs...)

		numstatRaw, _, err := runGitScoped(ctx, target.dir, 256*1024, numstatArgs...)
		if err != nil {
			att.Unavailable = err.Error()
			return att, nil
		}
		trackedFiles, tIns, tDel := parseGitNumstat(numstatRaw)
		ins += tIns
		del += tDel

		var untrackedFiles []string
		if untrackedRemaining > 0 {
			lsArgs := append([]string{"ls-files", "--others", "--exclude-standard", "-z", "--"}, target.pathspecs...)
			untrackedRaw, _, _ := runGitScoped(ctx, target.dir, 256*1024, lsArgs...)
			untrackedFiles = parseNullDelimitedPaths(untrackedRaw)
			if len(untrackedFiles) > untrackedRemaining {
				untrackedFiles = untrackedFiles[:untrackedRemaining]
			}
			untrackedRemaining -= len(untrackedFiles)
		}

		// Keep stdoutLimit >= 1 because boundedBuffer treats <= 0 as unbounded.
		remLimit := max(1, captureLimit-combined.buf.Len())
		diffRaw, totalDiffBytes, err := runGitScoped(ctx, target.dir, remLimit, diffArgs...)
		if err != nil {
			att.Unavailable = err.Error()
			return att, nil
		}
		if len(diffRaw) > 0 && combined.buf.Len() > 0 && !bytes.HasSuffix(combined.buf.Bytes(), []byte{'\n'}) {
			_, _ = combined.Write([]byte{'\n'})
		}
		_, _ = combined.Write(diffRaw)
		if extra := totalDiffBytes - len(diffRaw); extra > 0 {
			combined.total += extra
		}

		for _, f := range trackedFiles {
			display := target.prefix + f
			if !fileSet[display] {
				fileSet[display] = true
				allFiles = append(allFiles, display)
			}
		}
		for _, rel := range untrackedFiles {
			display := target.prefix + rel
			if fileSet[display] {
				continue
			}
			data, fileSize, ok := readContainedFileBounded(target.dir, rel, readLimit)
			if !ok {
				continue
			}
			fileSet[display] = true
			allFiles = append(allFiles, display)
			newFiles = append(newFiles, display)
			chunk, added := formatUntrackedUnifiedDiff(display, data, fileSize)
			ins += added
			if combined.buf.Len() > 0 && !bytes.HasSuffix(combined.buf.Bytes(), []byte{'\n'}) {
				_, _ = combined.Write([]byte{'\n'})
			}
			_, _ = combined.Write([]byte(chunk))
			if fileSize > int64(len(data)) {
				combined.total += int(fileSize - int64(len(data)))
			}
		}
	}
	slices.Sort(allFiles)
	slices.Sort(newFiles)

	summary := ArtifactDiffSummary{
		FilesChanged: len(allFiles),
		Insertions:   ins,
		Deletions:    del,
		Files:        allFiles,
		Untracked:    newFiles,
	}
	summary.Summary = formatDiffSummaryLine(summary)
	att.Summary = summary
	att.TotalBytes = combined.total
	att.Diff, att.Truncated = truncateDiffUTF8(combined.buf.String(), combined.total, capBytes)
	return att, nil
}

// ComputeScopedDiffSummary computes a fast, bounded one-line diff summary for
// witness wake briefs without building the full unified patch payload.
func ComputeScopedDiffSummary(ctx context.Context, wsRoot, baseRef string, ownedPaths []string) string {
	wsRoot = resolveWorkspaceRootURI(wsRoot)
	pathspecs := sanitizeDiffPathspecs(ownedPaths)
	if wsRoot == "" || len(pathspecs) == 0 {
		return ""
	}
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
	}
	targets := resolveScopedDiffTargets(ctx, wsRoot, baseRef, pathspecs)
	if len(targets) == 0 {
		return ""
	}
	fileSet := make(map[string]bool)
	var allFiles, newFiles []string
	var ins, del int
	untrackedRemaining := maxUntrackedDiffFiles
	for _, target := range targets {
		numstatArgs := []string{"diff", "--no-ext-diff", "--no-textconv", "--no-color", "--numstat"}
		if target.diffRef != "" {
			numstatArgs = append(numstatArgs, target.diffRef)
		}
		numstatArgs = append(numstatArgs, "--")
		numstatArgs = append(numstatArgs, target.pathspecs...)
		numstatRaw, _, err := runGitScoped(ctx, target.dir, 256*1024, numstatArgs...)
		if err != nil {
			continue
		}
		trackedFiles, tIns, tDel := parseGitNumstat(numstatRaw)
		ins += tIns
		del += tDel
		for _, f := range trackedFiles {
			display := target.prefix + f
			if !fileSet[display] {
				fileSet[display] = true
				allFiles = append(allFiles, display)
			}
		}
		if untrackedRemaining <= 0 {
			continue
		}
		lsArgs := append([]string{"ls-files", "--others", "--exclude-standard", "-z", "--"}, target.pathspecs...)
		untrackedRaw, _, _ := runGitScoped(ctx, target.dir, 256*1024, lsArgs...)
		untrackedFiles := parseNullDelimitedPaths(untrackedRaw)
		if len(untrackedFiles) > untrackedRemaining {
			untrackedFiles = untrackedFiles[:untrackedRemaining]
		}
		untrackedRemaining -= len(untrackedFiles)
		for _, rel := range untrackedFiles {
			display := target.prefix + rel
			if fileSet[display] {
				continue
			}
			data, _, ok := readContainedFileBounded(target.dir, rel, maxUntrackedSummaryReadCap)
			if !ok {
				continue
			}
			fileSet[display] = true
			allFiles = append(allFiles, display)
			newFiles = append(newFiles, display)
			sample := data
			if len(sample) > 8192 {
				sample = sample[:8192]
			}
			if bytes.IndexByte(sample, 0) < 0 {
				ins += countTextLines(data)
			}
		}
	}
	if len(allFiles) == 0 {
		return ""
	}
	slices.Sort(allFiles)
	slices.Sort(newFiles)
	line := formatDiffSummaryLine(ArtifactDiffSummary{
		FilesChanged: len(allFiles),
		Insertions:   ins,
		Deletions:    del,
		Files:        allFiles,
		Untracked:    newFiles,
	})
	return truncateText(line, DefaultWakeDiffSummaryMaxLen)
}
