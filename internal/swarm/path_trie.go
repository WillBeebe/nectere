package swarm

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

const defaultWorkspaceTrieKey = "__default__"

type pathLeaseMode string

const (
	leaseModeWrite pathLeaseMode = "write"
	leaseModeRead  pathLeaseMode = "read"
)

type leaseKey struct {
	SwarmID  string
	TaskName string
}

type pathLease struct {
	RootSwarmID   string
	SwarmID       string
	AncestorTasks []TaskRef
	TaskName      string
	Assignee      string
	Mode          pathLeaseMode
	ReviewPin     bool
}

// ActivePathLease is a read-only point-in-time snapshot of a hard path lease,
// downgraded review_pin, or pending writer entry stored in pathLeaseIndex.
type ActivePathLease struct {
	WorkspaceKey  string    `json:"workspace_key"`
	RootSwarmID   string    `json:"root_swarm_id"`
	SwarmID       string    `json:"swarm_id"`
	AncestorTasks []TaskRef `json:"-"`
	TaskName      string    `json:"task_name"`
	Assignee      string    `json:"assignee"`
	Path          string    `json:"path"`
	Mode          string    `json:"mode"` // "write" | "read"
	ReviewPin     bool      `json:"review_pin,omitempty"`
	Pending       bool      `json:"pending,omitempty"`
}

type pathConflict struct {
	SwarmID   string
	TaskName  string
	Assignee  string
	Path      string
	Mode      pathLeaseMode
	ReviewPin bool
	Pending   bool
}

type pathLeaseRequest struct {
	RootSwarmID   string
	SwarmID       string
	AncestorTasks []TaskRef
	TaskName      string
	Assignee      string
	OwnedPaths    []string
	ReadPaths     []string
}

type pathTrieNode struct {
	children       map[string]*pathTrieNode
	writers        []pathLease
	readers        []pathLease
	pendingWriters map[leaseKey]struct{}
	waitingTasks   map[leaseKey]struct{}
}

func (n *pathTrieNode) isEmpty() bool {
	return n == nil || (len(n.children) == 0 && len(n.writers) == 0 && len(n.readers) == 0 && len(n.pendingWriters) == 0 && len(n.waitingTasks) == 0)
}

type taskPathBinding struct {
	wsKeys       []string
	writePaths   []string
	readPaths    []string
	pendingPaths []string
	waitingPaths []string
}

// pathLeaseIndex is a Manager-level, leaf-locked segment prefix trie keyed by
// normalized WorkspaceURI. It NEVER acquires Manager.mu or any liveSwarm.mu.
type pathLeaseIndex struct {
	mu      sync.Mutex
	roots   map[string]*pathTrieNode       // wsKey -> trie root (".")
	byTask  map[leaseKey]*taskPathBinding  // active leases & pendingWriters per (swarmID, taskName)
	bySwarm map[string]map[string]struct{} // swarmID -> set of taskNames present in byTask
	wsSwarm map[string]map[string]struct{} // wsKey -> set of swarmIDs that touched wsKey
}

func newPathLeaseIndex() *pathLeaseIndex {
	return &pathLeaseIndex{
		roots:   make(map[string]*pathTrieNode),
		byTask:  make(map[leaseKey]*taskPathBinding),
		bySwarm: make(map[string]map[string]struct{}),
		wsSwarm: make(map[string]map[string]struct{}),
	}
}

// NormalizePathLeaseMode validates and normalizes a SwarmSnapshot.PathLeaseMode string,
// defaulting empty to PathLeaseModeDowngradeToReadOnReport (Option C3).
func NormalizePathLeaseMode(mode string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", PathLeaseModeDowngradeToReadOnReport:
		return PathLeaseModeDowngradeToReadOnReport, nil
	case PathLeaseModeHoldThroughReview:
		return PathLeaseModeHoldThroughReview, nil
	case PathLeaseModeReleaseOnReport:
		return PathLeaseModeReleaseOnReport, nil
	default:
		return "", fmt.Errorf("invalid path_lease_mode %q (want %q, %q, or %q)",
			mode, PathLeaseModeDowngradeToReadOnReport, PathLeaseModeHoldThroughReview, PathLeaseModeReleaseOnReport)
	}
}

// SanitizePathPattern validates and canonicalizes a relative shared-filesystem
// path lease pattern:
//   - Rejects empty paths, NUL bytes, absolute paths (/, file://, drive letters),
//     and any ".." segment.
//   - Trailing "/**" or "/*" resolves cleanly to the parent directory prefix (or ".").
//   - Non-trailing or partial glob metacharacters (* ? [ {) collapse conservatively
//     to their longest literal parent directory prefix (or ".") so globs like
//     "internal/swarm/*_test.go" cannot silently slip past "internal/swarm/engine_test.go".
func SanitizePathPattern(raw string) (canonical string, collapsedGlob bool, err error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", false, errors.New("empty path pattern")
	}
	if strings.ContainsRune(s, '\x00') {
		return "", false, fmt.Errorf("invalid path pattern %q: contains NUL byte", raw)
	}
	low := strings.ToLower(s)
	if strings.HasPrefix(low, "file://") {
		return "", false, fmt.Errorf("invalid path pattern %q: URI/absolute paths are forbidden", raw)
	}
	if strings.HasPrefix(s, "/") || strings.HasPrefix(s, `\`) {
		return "", false, fmt.Errorf("invalid path pattern %q: absolute paths are forbidden", raw)
	}
	if len(s) >= 2 && ((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) && s[1] == ':' {
		return "", false, fmt.Errorf("invalid path pattern %q: drive-qualified absolute paths are forbidden", raw)
	}

	slash := strings.ReplaceAll(s, `\`, "/")
	rawSegs := strings.Split(slash, "/")

	// Reject any ".." segment upfront before any collapsing or cleaning.
	nonEmptySegs := make([]string, 0, len(rawSegs))
	for _, seg := range rawSegs {
		if seg == ".." {
			return "", false, fmt.Errorf("invalid path pattern %q: parent directory traversal ('..') is forbidden", raw)
		}
		if seg == "" || seg == "." {
			continue
		}
		nonEmptySegs = append(nonEmptySegs, seg)
	}
	if len(nonEmptySegs) == 0 {
		return ".", false, nil
	}

	// Strip pure trailing directory wildcards ("/**" or "/*").
	for len(nonEmptySegs) > 0 && (nonEmptySegs[len(nonEmptySegs)-1] == "**" || nonEmptySegs[len(nonEmptySegs)-1] == "*") {
		nonEmptySegs = nonEmptySegs[:len(nonEmptySegs)-1]
	}
	if len(nonEmptySegs) == 0 {
		return ".", false, nil
	}

	// Collapse any remaining glob metacharacters (* ? [ {) to their longest literal parent prefix.
	literal := make([]string, 0, len(nonEmptySegs))
	for _, seg := range nonEmptySegs {
		if strings.ContainsAny(seg, "*?[{") {
			collapsedGlob = true
			break
		}
		literal = append(literal, seg)
	}
	if len(literal) == 0 {
		return ".", collapsedGlob, nil
	}
	return strings.Join(literal, "/"), collapsedGlob, nil
}

// SanitizePathList validates, canonicalizes, and deduplicates a slice of path patterns.
// Blank whitespace-only entries are ignored; any invalid entry fails closed.
func SanitizePathList(paths []string) ([]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	var out []string
	for _, raw := range paths {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		canon, _, err := SanitizePathPattern(raw)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(out, canon) {
			out = append(out, canon)
		}
	}
	return out, nil
}

// pathCoveredByEnvelope reports whether candidate is validly sanitized and
// strictly contained within at least one path prefix in envelope.
// Empty envelope imposes no restriction (root swarm); invalid candidates or
// envelope entries containing non-trailing globs fail closed (preventing glob
// collapse from widening an envelope such as "src/*.go" -> "src").
func pathCoveredByEnvelope(candidate string, envelope []string) bool {
	cand, _, err := SanitizePathPattern(candidate)
	if err != nil {
		return false
	}
	if len(envelope) == 0 {
		return true
	}
	for _, rawEnv := range envelope {
		if strings.TrimSpace(rawEnv) == "" {
			continue
		}
		env, collapsedGlob, envErr := SanitizePathPattern(rawEnv)
		if envErr != nil || collapsedGlob {
			continue
		}
		if env == "." || cand == env || strings.HasPrefix(cand, env+"/") {
			return true
		}
	}
	return false
}

// PathCoveredByEnvelope exports pathCoveredByEnvelope for lineage narrowing callers (t6b).
func PathCoveredByEnvelope(candidate string, envelope []string) bool {
	return pathCoveredByEnvelope(candidate, envelope)
}

// ValidatePathEnvelope validates and canonicalizes a child swarm's PathEnvelope,
// rejecting non-trailing glob metacharacters (*?[{) that would silently widen
// an envelope prefix, and optionally verifying it is narrowed from parentEnvelope.
func ValidatePathEnvelope(candidateEnvelope, parentEnvelope []string) ([]string, error) {
	if len(parentEnvelope) > 0 {
		for _, rawParent := range parentEnvelope {
			if strings.TrimSpace(rawParent) == "" {
				continue
			}
			_, collapsedGlob, err := SanitizePathPattern(rawParent)
			if err != nil {
				return nil, fmt.Errorf("invalid parent path_envelope entry %q: %w", rawParent, err)
			}
			if collapsedGlob {
				return nil, fmt.Errorf("parent path_envelope entry %q must not contain non-trailing glob metacharacters (*?[{)", rawParent)
			}
		}
	}
	var clean []string
	for _, raw := range candidateEnvelope {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		canon, collapsedGlob, err := SanitizePathPattern(raw)
		if err != nil {
			return nil, fmt.Errorf("invalid path_envelope entry %q: %w", raw, err)
		}
		if collapsedGlob {
			return nil, fmt.Errorf("path_envelope entry %q must not contain non-trailing glob metacharacters (*?[{)", raw)
		}
		if !slices.Contains(clean, canon) {
			clean = append(clean, canon)
		}
	}
	if len(parentEnvelope) > 0 {
		for _, p := range clean {
			if !pathCoveredByEnvelope(p, parentEnvelope) {
				return nil, fmt.Errorf("path_envelope entry %q escapes parent path_envelope %v", p, parentEnvelope)
			}
		}
	}
	return clean, nil
}

// ValidateTaskPathsAgainstEnvelope enforces fail-closed path sanitization,
// ReadOnly consistency, PathEnvelope containment, and WorkspaceInherit child
// non-empty OwnedPaths checks.
func ValidateTaskPathsAgainstEnvelope(
	taskName string,
	ownedPaths, readPaths []string,
	readOnly bool,
	depth int,
	envelope []string,
	workspaceMode string,
	enforceInheritChildOwned bool,
) ([]string, []string, error) {
	cleanOwned, err := SanitizePathList(ownedPaths)
	if err != nil {
		return nil, nil, fmt.Errorf("task %q owned_paths: %w", taskName, err)
	}
	cleanRead, err := SanitizePathList(readPaths)
	if err != nil {
		return nil, nil, fmt.Errorf("task %q read_paths: %w", taskName, err)
	}
	if readOnly && len(cleanOwned) > 0 {
		return nil, nil, fmt.Errorf("task %q is marked read_only=true and cannot declare owned_paths %v", taskName, cleanOwned)
	}
	if len(envelope) > 0 {
		for _, p := range cleanOwned {
			if !pathCoveredByEnvelope(p, envelope) {
				return nil, nil, fmt.Errorf("task %q owned_paths entry %q is outside swarm path_envelope %v", taskName, p, envelope)
			}
		}
	}
	if enforceInheritChildOwned && depth > 0 && workspaceMode != WorkspaceWorktree && len(cleanOwned) == 0 && !readOnly {
		return nil, nil, fmt.Errorf("child task %q at depth=%d on workspace=inherit must declare non-empty owned_paths (or set read_only=true)", taskName, depth)
	}
	return cleanOwned, cleanRead, nil
}

// normalizeWorkspaceKeys converts WorkspaceURIs to canonical sorted deduplicated trie keys.
func normalizeWorkspaceKeys(uris []string) []string {
	if len(uris) == 0 {
		return []string{defaultWorkspaceTrieKey}
	}
	var out []string
	for _, raw := range uris {
		k := normalizeSingleWorkspaceURI(raw)
		if k == "" {
			continue
		}
		if !slices.Contains(out, k) {
			out = append(out, k)
		}
	}
	if len(out) == 0 {
		return []string{defaultWorkspaceTrieKey}
	}
	sort.Strings(out)
	return out
}

func normalizeSingleWorkspaceURI(raw string) string {
	return activeconv.NormalizeWorkspaceKey(raw)
}

func pathSegments(canon string) []string {
	if canon == "" || canon == "." {
		return nil
	}
	return strings.Split(canon, "/")
}

func isLeaseExempt(candKey leaseKey, candAncestors []TaskRef, otherKey leaseKey) bool {
	if candKey == otherKey {
		return true
	}
	if len(candAncestors) == 0 {
		return false
	}
	ref := TaskRef{SwarmID: otherKey.SwarmID, TaskName: otherKey.TaskName}
	return slices.Contains(candAncestors, ref)
}

func (idx *pathLeaseIndex) ensureRootLocked(wsKey string) *pathTrieNode {
	r, ok := idx.roots[wsKey]
	if !ok || r == nil {
		r = &pathTrieNode{}
		idx.roots[wsKey] = r
	}
	return r
}

func (idx *pathLeaseIndex) touchWorkspaceSwarmLocked(wsKey, swarmID string) {
	if swarmID == "" {
		return
	}
	set, ok := idx.wsSwarm[wsKey]
	if !ok {
		set = make(map[string]struct{})
		idx.wsSwarm[wsKey] = set
	}
	set[swarmID] = struct{}{}
}

// RegisterSwarmWorkspaces records that swarmID uses wsURIs so cross-swarm
// release/downgrade wakeups reach waiting tasks in sibling/child swarms.
func (idx *pathLeaseIndex) RegisterSwarmWorkspaces(swarmID string, wsURIs []string) {
	if idx == nil || swarmID == "" {
		return
	}
	wsKeys := normalizeWorkspaceKeys(wsURIs)
	idx.mu.Lock()
	for _, wk := range wsKeys {
		idx.touchWorkspaceSwarmLocked(wk, swarmID)
	}
	idx.mu.Unlock()
}

func (idx *pathLeaseIndex) findConflictInNodeLocked(
	node *pathTrieNode,
	candKey leaseKey,
	candAncestors []TaskRef,
	candPath string,
	wantMode pathLeaseMode,
	candIsPendingWriter bool,
) *pathConflict {
	if node == nil {
		return nil
	}
	// Writers always conflict with both readers and writers (unless self/ancestor-exempt).
	for _, w := range node.writers {
		okKey := leaseKey{SwarmID: w.SwarmID, TaskName: w.TaskName}
		if isLeaseExempt(candKey, candAncestors, okKey) {
			continue
		}
		return &pathConflict{
			SwarmID:   w.SwarmID,
			TaskName:  w.TaskName,
			Assignee:  w.Assignee,
			Path:      candPath,
			Mode:      w.Mode,
			ReviewPin: w.ReviewPin,
		}
	}
	if wantMode == leaseModeWrite {
		// Writers conflict with ALL non-exempt readers (including review_pin!).
		for _, r := range node.readers {
			okKey := leaseKey{SwarmID: r.SwarmID, TaskName: r.TaskName}
			if isLeaseExempt(candKey, candAncestors, okKey) {
				continue
			}
			return &pathConflict{
				SwarmID:   r.SwarmID,
				TaskName:  r.TaskName,
				Assignee:  r.Assignee,
				Path:      candPath,
				Mode:      r.Mode,
				ReviewPin: r.ReviewPin,
			}
		}
	}
	// Writer preference: pendingWriters block new readers (and non-pending competing writers)
	// so waiting gen+1 reclaims are never starved by incoming ReadPaths readers.
	if len(node.pendingWriters) > 0 && (wantMode == leaseModeRead || !candIsPendingWriter) {
		var keys []leaseKey
		for pk := range node.pendingWriters {
			if isLeaseExempt(candKey, candAncestors, pk) {
				continue
			}
			keys = append(keys, pk)
		}
		if len(keys) > 0 {
			sort.Slice(keys, func(i, j int) bool {
				if keys[i].SwarmID != keys[j].SwarmID {
					return keys[i].SwarmID < keys[j].SwarmID
				}
				return keys[i].TaskName < keys[j].TaskName
			})
			pk := keys[0]
			return &pathConflict{
				SwarmID:  pk.SwarmID,
				TaskName: pk.TaskName,
				Path:     candPath,
				Mode:     leaseModeWrite,
				Pending:  true,
			}
		}
	}
	return nil
}

func (idx *pathLeaseIndex) findConflictSubtreeLocked(
	node *pathTrieNode,
	candKey leaseKey,
	candAncestors []TaskRef,
	candPath string,
	wantMode pathLeaseMode,
	candIsPendingWriter bool,
) *pathConflict {
	if node == nil {
		return nil
	}
	if len(node.children) == 0 {
		return nil
	}
	// Deterministic traversal order for reproducible error messages and tests.
	names := make([]string, 0, len(node.children))
	for name := range node.children {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		child := node.children[name]
		if c := idx.findConflictInNodeLocked(child, candKey, candAncestors, candPath, wantMode, candIsPendingWriter); c != nil {
			return c
		}
		if c := idx.findConflictSubtreeLocked(child, candKey, candAncestors, candPath, wantMode, candIsPendingWriter); c != nil {
			return c
		}
	}
	return nil
}

func (idx *pathLeaseIndex) checkPathLocked(
	wsKey string,
	candKey leaseKey,
	candAncestors []TaskRef,
	canonPath string,
	wantMode pathLeaseMode,
	candIsPendingWriter bool,
) *pathConflict {
	root := idx.roots[wsKey]
	if root == nil {
		return nil
	}
	if c := idx.findConflictInNodeLocked(root, candKey, candAncestors, canonPath, wantMode, candIsPendingWriter); c != nil {
		return c
	}
	cur := root
	for _, seg := range pathSegments(canonPath) {
		if cur.children == nil {
			return nil
		}
		next, ok := cur.children[seg]
		if !ok || next == nil {
			return nil
		}
		cur = next
		if c := idx.findConflictInNodeLocked(cur, candKey, candAncestors, canonPath, wantMode, candIsPendingWriter); c != nil {
			return c
		}
	}
	return idx.findConflictSubtreeLocked(cur, candKey, candAncestors, canonPath, wantMode, candIsPendingWriter)
}

func (idx *pathLeaseIndex) getOrCreateNodeLocked(wsKey, canonPath string) *pathTrieNode {
	cur := idx.ensureRootLocked(wsKey)
	for _, seg := range pathSegments(canonPath) {
		if cur.children == nil {
			cur.children = make(map[string]*pathTrieNode)
		}
		next, ok := cur.children[seg]
		if !ok || next == nil {
			next = &pathTrieNode{}
			cur.children[seg] = next
		}
		cur = next
	}
	return cur
}

func (idx *pathLeaseIndex) mutateNodeAndPruneLocked(wsKey, canonPath string, fn func(*pathTrieNode)) {
	root := idx.roots[wsKey]
	if root == nil {
		return
	}
	segs := pathSegments(canonPath)
	stack := make([]*pathTrieNode, 0, len(segs)+1)
	stack = append(stack, root)
	cur := root
	for _, seg := range segs {
		if cur.children == nil {
			return
		}
		next, ok := cur.children[seg]
		if !ok || next == nil {
			return
		}
		stack = append(stack, next)
		cur = next
	}
	fn(cur)
	for i := len(segs) - 1; i >= 0; i-- {
		child := stack[i+1]
		parent := stack[i]
		if child.isEmpty() {
			delete(parent.children, segs[i])
			if len(parent.children) == 0 {
				parent.children = nil
			}
		} else {
			break
		}
	}
	if root.isEmpty() {
		delete(idx.roots, wsKey)
	}
}

func (idx *pathLeaseIndex) recordTaskLocked(k leaseKey, b *taskPathBinding) {
	idx.byTask[k] = b
	set, ok := idx.bySwarm[k.SwarmID]
	if !ok {
		set = make(map[string]struct{})
		idx.bySwarm[k.SwarmID] = set
	}
	set[k.TaskName] = struct{}{}
}

func (idx *pathLeaseIndex) untrackTaskLocked(k leaseKey) {
	delete(idx.byTask, k)
	if set, ok := idx.bySwarm[k.SwarmID]; ok {
		delete(set, k.TaskName)
		if len(set) == 0 {
			delete(idx.bySwarm, k.SwarmID)
		}
	}
}

func (idx *pathLeaseIndex) removeLeasesLocked(k leaseKey, clearPending bool) []string {
	b, ok := idx.byTask[k]
	if !ok || b == nil {
		return nil
	}
	removeByKey := func(list []pathLease) []pathLease {
		out := list[:0]
		for _, item := range list {
			if item.SwarmID == k.SwarmID && item.TaskName == k.TaskName {
				continue
			}
			out = append(out, item)
		}
		if len(out) == 0 {
			return nil
		}
		return out
	}

	wsKeys := slices.Clone(b.wsKeys)
	for _, wk := range b.wsKeys {
		for _, p := range b.writePaths {
			idx.mutateNodeAndPruneLocked(wk, p, func(n *pathTrieNode) {
				n.writers = removeByKey(n.writers)
				// A downgraded review_pin also lives in n.readers at writePaths.
				n.readers = removeByKey(n.readers)
			})
		}
		for _, p := range b.readPaths {
			idx.mutateNodeAndPruneLocked(wk, p, func(n *pathTrieNode) {
				n.readers = removeByKey(n.readers)
			})
		}
		if clearPending {
			for _, p := range b.pendingPaths {
				idx.mutateNodeAndPruneLocked(wk, p, func(n *pathTrieNode) {
					delete(n.pendingWriters, k)
					if len(n.pendingWriters) == 0 {
						n.pendingWriters = nil
					}
				})
			}
			for _, p := range b.waitingPaths {
				idx.mutateNodeAndPruneLocked(wk, p, func(n *pathTrieNode) {
					delete(n.waitingTasks, k)
					if len(n.waitingTasks) == 0 {
						n.waitingTasks = nil
					}
				})
			}
		}
	}
	b.writePaths = nil
	b.readPaths = nil
	if clearPending {
		b.pendingPaths = nil
		b.waitingPaths = nil
		idx.untrackTaskLocked(k)
	} else if len(b.pendingPaths) == 0 && len(b.waitingPaths) == 0 {
		idx.untrackTaskLocked(k)
	}
	return wsKeys
}

func collectWaiterSwarmsInNodeLocked(n *pathTrieNode, seen map[string]struct{}) {
	if n == nil {
		return
	}
	for pk := range n.pendingWriters {
		if pk.SwarmID != "" {
			seen[pk.SwarmID] = struct{}{}
		}
	}
	for wk := range n.waitingTasks {
		if wk.SwarmID != "" {
			seen[wk.SwarmID] = struct{}{}
		}
	}
}

func collectWaiterSwarmsSubtreeLocked(n *pathTrieNode, seen map[string]struct{}) {
	if n == nil || len(n.children) == 0 {
		return
	}
	for _, child := range n.children {
		collectWaiterSwarmsInNodeLocked(child, seen)
		collectWaiterSwarmsSubtreeLocked(child, seen)
	}
}

// affectedSwarmsLocked returns sorted unique swarm IDs that currently have a waiting
// lease (pendingWriters or waitingTasks) overlapping any released path prefix in wsKeys.
func (idx *pathLeaseIndex) affectedSwarmsLocked(wsKeys []string, releasedPaths []string) []string {
	if len(wsKeys) == 0 || len(releasedPaths) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	for _, wk := range wsKeys {
		root := idx.roots[wk]
		if root == nil {
			continue
		}
		for _, p := range releasedPaths {
			collectWaiterSwarmsInNodeLocked(root, seen)
			segs := pathSegments(p)
			if len(segs) == 0 {
				collectWaiterSwarmsSubtreeLocked(root, seen)
				continue
			}
			cur := root
			exhausted := false
			for _, seg := range segs {
				if cur.children == nil {
					exhausted = true
					break
				}
				next := cur.children[seg]
				if next == nil {
					exhausted = true
					break
				}
				cur = next
				collectWaiterSwarmsInNodeLocked(cur, seen)
			}
			if !exhausted {
				collectWaiterSwarmsSubtreeLocked(cur, seen)
			}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for sid := range seen {
		out = append(out, sid)
	}
	sort.Strings(out)
	return out
}

func (idx *pathLeaseIndex) checkRequestLocked(wsKeys []string, k leaseKey, anc []TaskRef, writePaths, readPaths []string, candIsPending bool) *pathConflict {
	for _, wk := range wsKeys {
		for _, p := range writePaths {
			if c := idx.checkPathLocked(wk, k, anc, p, leaseModeWrite, candIsPending); c != nil {
				return c
			}
		}
		for _, p := range readPaths {
			if slices.Contains(writePaths, p) {
				continue
			}
			if c := idx.checkPathLocked(wk, k, anc, p, leaseModeRead, candIsPending); c != nil {
				return c
			}
		}
	}
	return nil
}

func (idx *pathLeaseIndex) insertLeasesLocked(wsKeys []string, req pathLeaseRequest, writePaths, readPaths []string, reviewPinWrites bool) {
	k := leaseKey{SwarmID: req.SwarmID, TaskName: req.TaskName}
	anc := slices.Clone(req.AncestorTasks)
	var effReads []string
	for _, p := range readPaths {
		if !slices.Contains(writePaths, p) {
			effReads = append(effReads, p)
		}
	}
	for _, wk := range wsKeys {
		idx.touchWorkspaceSwarmLocked(wk, req.SwarmID)
		for _, p := range writePaths {
			n := idx.getOrCreateNodeLocked(wk, p)
			if reviewPinWrites {
				n.readers = append(n.readers, pathLease{
					RootSwarmID:   req.RootSwarmID,
					SwarmID:       req.SwarmID,
					AncestorTasks: anc,
					TaskName:      req.TaskName,
					Assignee:      req.Assignee,
					Mode:          leaseModeRead,
					ReviewPin:     true,
				})
			} else {
				n.writers = append(n.writers, pathLease{
					RootSwarmID:   req.RootSwarmID,
					SwarmID:       req.SwarmID,
					AncestorTasks: anc,
					TaskName:      req.TaskName,
					Assignee:      req.Assignee,
					Mode:          leaseModeWrite,
					ReviewPin:     false,
				})
			}
		}
		for _, p := range effReads {
			n := idx.getOrCreateNodeLocked(wk, p)
			n.readers = append(n.readers, pathLease{
				RootSwarmID:   req.RootSwarmID,
				SwarmID:       req.SwarmID,
				AncestorTasks: anc,
				TaskName:      req.TaskName,
				Assignee:      req.Assignee,
				Mode:          leaseModeRead,
				ReviewPin:     false,
			})
		}
	}
	if len(writePaths) == 0 && len(effReads) == 0 {
		idx.untrackTaskLocked(k)
		return
	}
	idx.recordTaskLocked(k, &taskPathBinding{
		wsKeys:     slices.Clone(wsKeys),
		writePaths: slices.Clone(writePaths),
		readPaths:  effReads,
	})
}

func (idx *pathLeaseIndex) addPendingWriterLocked(wsKeys []string, k leaseKey, writePaths []string) {
	b := idx.byTask[k]
	if b != nil && len(b.pendingPaths) > 0 {
		for _, wk := range b.wsKeys {
			for _, p := range b.pendingPaths {
				idx.mutateNodeAndPruneLocked(wk, p, func(n *pathTrieNode) {
					delete(n.pendingWriters, k)
					if len(n.pendingWriters) == 0 {
						n.pendingWriters = nil
					}
				})
			}
		}
		b.pendingPaths = nil
	}
	if len(writePaths) == 0 {
		if b != nil && len(b.writePaths) == 0 && len(b.readPaths) == 0 && len(b.waitingPaths) == 0 {
			idx.untrackTaskLocked(k)
		}
		return
	}
	for _, wk := range wsKeys {
		idx.touchWorkspaceSwarmLocked(wk, k.SwarmID)
		for _, p := range writePaths {
			n := idx.getOrCreateNodeLocked(wk, p)
			if n.pendingWriters == nil {
				n.pendingWriters = make(map[leaseKey]struct{})
			}
			n.pendingWriters[k] = struct{}{}
		}
	}
	if b == nil {
		b = &taskPathBinding{wsKeys: slices.Clone(wsKeys)}
	} else {
		b.wsKeys = slices.Clone(wsKeys)
	}
	b.pendingPaths = slices.Clone(writePaths)
	idx.recordTaskLocked(k, b)
}

func (idx *pathLeaseIndex) addWaitingTaskLocked(wsKeys []string, k leaseKey, writePaths, readPaths []string) {
	combined := make([]string, 0, len(writePaths)+len(readPaths))
	seen := make(map[string]struct{}, len(writePaths)+len(readPaths))
	for _, p := range writePaths {
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			combined = append(combined, p)
		}
	}
	for _, p := range readPaths {
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			combined = append(combined, p)
		}
	}
	if len(combined) == 0 {
		return
	}
	b := idx.byTask[k]
	if b != nil && len(b.waitingPaths) > 0 {
		for _, wk := range b.wsKeys {
			for _, p := range b.waitingPaths {
				idx.mutateNodeAndPruneLocked(wk, p, func(n *pathTrieNode) {
					delete(n.waitingTasks, k)
					if len(n.waitingTasks) == 0 {
						n.waitingTasks = nil
					}
				})
			}
		}
	}
	for _, wk := range wsKeys {
		idx.touchWorkspaceSwarmLocked(wk, k.SwarmID)
		for _, p := range combined {
			n := idx.getOrCreateNodeLocked(wk, p)
			if n.waitingTasks == nil {
				n.waitingTasks = make(map[leaseKey]struct{})
			}
			n.waitingTasks[k] = struct{}{}
		}
	}
	if b == nil {
		b = &taskPathBinding{wsKeys: slices.Clone(wsKeys)}
	} else if len(b.wsKeys) == 0 || (len(b.writePaths) == 0 && len(b.readPaths) == 0 && len(b.pendingPaths) == 0) {
		b.wsKeys = slices.Clone(wsKeys)
	}
	b.waitingPaths = combined
	idx.recordTaskLocked(k, b)
}

// RegisterWaitingTask indexes a waiting task across BOTH OwnedPaths and ReadPaths in
// waitingTasks (without adding writer-preference pendingWriters) so releasing any
// overlapping write or read path prefix wakes req.SwarmID for drain/auto-dispatch.
func (idx *pathLeaseIndex) RegisterWaitingTask(wsURIs []string, req pathLeaseRequest) {
	if idx == nil || (len(req.OwnedPaths) == 0 && len(req.ReadPaths) == 0) {
		return
	}
	writePaths, err1 := SanitizePathList(req.OwnedPaths)
	readPaths, err2 := SanitizePathList(req.ReadPaths)
	if err1 != nil || err2 != nil || (len(writePaths) == 0 && len(readPaths) == 0) {
		return
	}
	wsKeys := normalizeWorkspaceKeys(wsURIs)
	k := leaseKey{SwarmID: req.SwarmID, TaskName: req.TaskName}
	idx.mu.Lock()
	idx.addWaitingTaskLocked(wsKeys, k, writePaths, readPaths)
	idx.mu.Unlock()
}

// CheckConflict performs a read-only conflict check for req without mutating the trie.
func (idx *pathLeaseIndex) CheckConflict(wsURIs []string, req pathLeaseRequest) (*pathConflict, error) {
	if idx == nil || (len(req.OwnedPaths) == 0 && len(req.ReadPaths) == 0) {
		return nil, nil
	}
	writePaths, err := SanitizePathList(req.OwnedPaths)
	if err != nil {
		return nil, err
	}
	readPaths, err := SanitizePathList(req.ReadPaths)
	if err != nil {
		return nil, err
	}
	if len(writePaths) == 0 && len(readPaths) == 0 {
		return nil, nil
	}
	wsKeys := normalizeWorkspaceKeys(wsURIs)
	k := leaseKey{SwarmID: req.SwarmID, TaskName: req.TaskName}

	idx.mu.Lock()
	defer idx.mu.Unlock()
	candIsPending := false
	if b, ok := idx.byTask[k]; ok && b != nil && len(b.pendingPaths) > 0 {
		candIsPending = true
	}
	return idx.checkRequestLocked(wsKeys, k, req.AncestorTasks, writePaths, readPaths, candIsPending), nil
}

// TryAcquire atomically verifies zero conflicts across all OwnedPaths (write) and
// ReadPaths (read), drops any stale self lease/pendingWriter entry, and inserts
// the new leases into the prefix trie.
func (idx *pathLeaseIndex) TryAcquire(wsURIs []string, req pathLeaseRequest) (*pathConflict, error) {
	if idx == nil {
		return nil, nil
	}
	writePaths, err := SanitizePathList(req.OwnedPaths)
	if err != nil {
		return nil, err
	}
	readPaths, err := SanitizePathList(req.ReadPaths)
	if err != nil {
		return nil, err
	}
	wsKeys := normalizeWorkspaceKeys(wsURIs)
	k := leaseKey{SwarmID: req.SwarmID, TaskName: req.TaskName}

	idx.mu.Lock()
	defer idx.mu.Unlock()
	for _, wk := range wsKeys {
		idx.touchWorkspaceSwarmLocked(wk, req.SwarmID)
	}
	if len(writePaths) == 0 && len(readPaths) == 0 {
		return nil, nil
	}
	candIsPending := false
	if b, ok := idx.byTask[k]; ok && b != nil && len(b.pendingPaths) > 0 {
		candIsPending = true
	}
	if c := idx.checkRequestLocked(wsKeys, k, req.AncestorTasks, writePaths, readPaths, candIsPending); c != nil {
		idx.addWaitingTaskLocked(wsKeys, k, writePaths, readPaths)
		return c, nil
	}
	idx.removeLeasesLocked(k, true)
	idx.insertLeasesLocked(wsKeys, req, writePaths, readPaths, false)
	return nil, nil
}

// RestoreTaskLease restores a task's trie entry during startup recovery (loadExistingSwarms).
func (idx *pathLeaseIndex) RestoreTaskLease(wsURIs []string, req pathLeaseRequest, status, pathLeaseMode string) {
	if idx == nil {
		return
	}
	wsKeys := normalizeWorkspaceKeys(wsURIs)
	writePaths, err1 := SanitizePathList(req.OwnedPaths)
	readPaths, err2 := SanitizePathList(req.ReadPaths)
	if err1 != nil || err2 != nil {
		return
	}
	mode, _ := NormalizePathLeaseMode(pathLeaseMode)
	k := leaseKey{SwarmID: req.SwarmID, TaskName: req.TaskName}

	idx.mu.Lock()
	defer idx.mu.Unlock()
	for _, wk := range wsKeys {
		idx.touchWorkspaceSwarmLocked(wk, req.SwarmID)
	}
	switch status {
	case TaskStatusActive:
		idx.removeLeasesLocked(k, true)
		idx.insertLeasesLocked(wsKeys, req, writePaths, readPaths, false)
	case TaskStatusReported, TaskStatusReviewed:
		idx.removeLeasesLocked(k, true)
		switch mode {
		case PathLeaseModeHoldThroughReview:
			idx.insertLeasesLocked(wsKeys, req, writePaths, readPaths, false)
		case PathLeaseModeDowngradeToReadOnReport:
			idx.insertLeasesLocked(wsKeys, req, writePaths, readPaths, true)
		case PathLeaseModeReleaseOnReport:
			// Released at report time.
		}
	case TaskStatusWaitingPaths:
		idx.removeLeasesLocked(k, true)
		idx.addPendingWriterLocked(wsKeys, k, writePaths)
		idx.addWaitingTaskLocked(wsKeys, k, writePaths, readPaths)
	case TaskStatusUnclaimed:
		idx.removeLeasesLocked(k, true)
		idx.addWaitingTaskLocked(wsKeys, k, writePaths, readPaths)
	}
}

// DowngradeWriteToReviewPin atomically converts a reported task's exclusive write
// leases to shared ReviewPin=true read leases (Option C3 default), releases its
// explicit ReadPaths read leases so waiting_paths writers can drain, and returns
// affected swarm IDs for async dispatch.
func (idx *pathLeaseIndex) DowngradeWriteToReviewPin(swarmID, taskName string) []string {
	if idx == nil {
		return nil
	}
	k := leaseKey{SwarmID: swarmID, TaskName: taskName}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	b, ok := idx.byTask[k]
	if !ok || b == nil {
		return nil
	}
	wsKeys := slices.Clone(b.wsKeys)
	releasedPaths := make([]string, 0, len(b.writePaths)+len(b.readPaths))
	releasedPaths = append(releasedPaths, b.writePaths...)
	releasedPaths = append(releasedPaths, b.readPaths...)
	changed := false
	for _, wk := range b.wsKeys {
		for _, p := range b.writePaths {
			idx.mutateNodeAndPruneLocked(wk, p, func(n *pathTrieNode) {
				var kept []pathLease
				for _, w := range n.writers {
					if w.SwarmID == swarmID && w.TaskName == taskName {
						w.Mode = leaseModeRead
						w.ReviewPin = true
						n.readers = append(n.readers, w)
						changed = true
						continue
					}
					kept = append(kept, w)
				}
				n.writers = kept
			})
		}
		for _, p := range b.readPaths {
			idx.mutateNodeAndPruneLocked(wk, p, func(n *pathTrieNode) {
				var kept []pathLease
				for _, r := range n.readers {
					if r.SwarmID == swarmID && r.TaskName == taskName && !r.ReviewPin {
						changed = true
						continue
					}
					kept = append(kept, r)
				}
				n.readers = kept
			})
		}
	}
	b.readPaths = nil
	if len(b.writePaths) == 0 && len(b.pendingPaths) == 0 && len(b.waitingPaths) == 0 {
		idx.untrackTaskLocked(k)
	}
	if !changed {
		return nil
	}
	return idx.affectedSwarmsLocked(wsKeys, releasedPaths)
}

// ReclaimOrQueueWrite atomically drops the task's own review_pin/prior lease FIRST
// (preventing self-deadlock under C3 downgrade_to_read_on_report), then either:
//   - Acquires exclusive write + read leases immediately (returning acquired=true), OR
//   - Registers leaseKey in pendingWriters (writer preference against new ReadPaths
//     readers) and returns acquired=false + conflict so the caller parks the task
//     cleanly in TaskStatusWaitingPaths.
func (idx *pathLeaseIndex) ReclaimOrQueueWrite(wsURIs []string, req pathLeaseRequest) (acquired bool, conflict *pathConflict, affectedSwarms []string, err error) {
	if idx == nil {
		return true, nil, nil, nil
	}
	writePaths, err := SanitizePathList(req.OwnedPaths)
	if err != nil {
		return false, nil, nil, err
	}
	readPaths, err := SanitizePathList(req.ReadPaths)
	if err != nil {
		return false, nil, nil, err
	}
	wsKeys := normalizeWorkspaceKeys(wsURIs)
	k := leaseKey{SwarmID: req.SwarmID, TaskName: req.TaskName}

	idx.mu.Lock()
	defer idx.mu.Unlock()
	for _, wk := range wsKeys {
		idx.touchWorkspaceSwarmLocked(wk, req.SwarmID)
	}
	var prevPaths []string
	if prevB := idx.byTask[k]; prevB != nil {
		prevPaths = make([]string, 0, len(prevB.writePaths)+len(prevB.readPaths))
		prevPaths = append(prevPaths, prevB.writePaths...)
		prevPaths = append(prevPaths, prevB.readPaths...)
	}
	// Step 1: Atomically drop our own review_pin / prior lease first (zero self-deadlock!).
	prevWS := idx.removeLeasesLocked(k, false)
	if len(writePaths) == 0 && len(readPaths) == 0 {
		idx.removeLeasesLocked(k, true)
		return true, nil, idx.affectedSwarmsLocked(prevWS, prevPaths), nil
	}
	// Step 2: Check whether any other non-exempt reader/writer blocks us.
	if c := idx.checkRequestLocked(wsKeys, k, req.AncestorTasks, writePaths, readPaths, true); c != nil {
		// Step 3b: Register idempotent pendingWriter (writePaths only for writer preference)
		// AND waitingTasks across BOTH writePaths and readPaths so releasing any overlapping
		// read-blocking or write-blocking path wakes this swarm.
		idx.removeLeasesLocked(k, true)
		idx.addPendingWriterLocked(wsKeys, k, writePaths)
		idx.addWaitingTaskLocked(wsKeys, k, writePaths, readPaths)
		return false, c, idx.affectedSwarmsLocked(prevWS, prevPaths), nil
	}
	// Step 3a: Clear any prior pendingWriter entry and grant write+read leases immediately.
	idx.removeLeasesLocked(k, true)
	idx.insertLeasesLocked(wsKeys, req, writePaths, readPaths, false)
	return true, nil, nil, nil
}

// ReleaseTask removes all write, read, review_pin, and pendingWriters entries for
// (swarmID, taskName), prunes empty trie nodes, and returns affected swarm IDs.
func (idx *pathLeaseIndex) ReleaseTask(swarmID, taskName string) []string {
	if idx == nil {
		return nil
	}
	k := leaseKey{SwarmID: swarmID, TaskName: taskName}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	var releasedPaths []string
	if b := idx.byTask[k]; b != nil {
		releasedPaths = make([]string, 0, len(b.writePaths)+len(b.readPaths)+len(b.pendingPaths))
		releasedPaths = append(releasedPaths, b.writePaths...)
		releasedPaths = append(releasedPaths, b.readPaths...)
		releasedPaths = append(releasedPaths, b.pendingPaths...)
	}
	wsKeys := idx.removeLeasesLocked(k, true)
	if len(wsKeys) == 0 || len(releasedPaths) == 0 {
		return nil
	}
	return idx.affectedSwarmsLocked(wsKeys, releasedPaths)
}

// InspectReviewPin reports whether (swarmID, taskName) currently holds any
// ReviewPin=true read leases, returns the sorted pinned paths, and collects any
// distinct pendingWriter tasks ("swarmID:taskName") blocked on overlapping paths.
func (idx *pathLeaseIndex) InspectReviewPin(swarmID, taskName string) (hasPin bool, pinnedPaths []string, blockedWriters []string) {
	if idx == nil || swarmID == "" || taskName == "" {
		return false, nil, nil
	}
	k := leaseKey{SwarmID: swarmID, TaskName: taskName}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	b, ok := idx.byTask[k]
	if !ok || b == nil {
		return false, nil, nil
	}
	pinSet := make(map[string]struct{})
	blockedSet := make(map[string]struct{})
	collectPendingOnNode := func(n *pathTrieNode) {
		if n == nil {
			return
		}
		for pk := range n.pendingWriters {
			if pk == k {
				continue
			}
			blockedSet[pk.SwarmID+":"+pk.TaskName] = struct{}{}
		}
	}
	var collectSubtreePending func(n *pathTrieNode)
	collectSubtreePending = func(n *pathTrieNode) {
		if n == nil {
			return
		}
		for _, child := range n.children {
			collectPendingOnNode(child)
			collectSubtreePending(child)
		}
	}

	for _, wk := range b.wsKeys {
		root := idx.roots[wk]
		if root == nil {
			continue
		}
		for _, p := range b.writePaths {
			// Locate node at path p and verify a ReviewPin=true entry for k exists.
			cur := root
			reached := true
			for _, seg := range pathSegments(p) {
				if cur.children == nil {
					reached = false
					break
				}
				next := cur.children[seg]
				if next == nil {
					reached = false
					break
				}
				cur = next
			}
			if !reached {
				continue
			}
			foundPin := false
			for _, r := range cur.readers {
				if r.SwarmID == swarmID && r.TaskName == taskName && r.ReviewPin {
					foundPin = true
					break
				}
			}
			if !foundPin {
				continue
			}
			pinSet[p] = struct{}{}
			// Collect pendingWriters along ancestors + node + subtree overlapping p.
			collectPendingOnNode(root)
			walk := root
			for _, seg := range pathSegments(p) {
				walk = walk.children[seg]
				collectPendingOnNode(walk)
			}
			collectSubtreePending(cur)
		}
	}
	if len(pinSet) == 0 {
		return false, nil, nil
	}
	pinnedPaths = make([]string, 0, len(pinSet))
	for p := range pinSet {
		pinnedPaths = append(pinnedPaths, p)
	}
	sort.Strings(pinnedPaths)
	if len(blockedSet) > 0 {
		blockedWriters = make([]string, 0, len(blockedSet))
		for bw := range blockedSet {
			blockedWriters = append(blockedWriters, bw)
		}
		sort.Strings(blockedWriters)
	}
	return true, pinnedPaths, blockedWriters
}

// DropReviewPin removes ONLY ReviewPin=true read leases belonging to
// (swarmID, taskName) without disturbing active exclusive write leases or
// unrelated tasks, prunes empty trie nodes, and returns the dropped paths and
// affected swarm IDs so blocked waiting_paths writers can drain immediately.
func (idx *pathLeaseIndex) DropReviewPin(swarmID, taskName string) (droppedPaths []string, affectedSwarms []string) {
	if idx == nil || swarmID == "" || taskName == "" {
		return nil, nil
	}
	k := leaseKey{SwarmID: swarmID, TaskName: taskName}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	b, ok := idx.byTask[k]
	if !ok || b == nil {
		return nil, nil
	}
	wsKeys := slices.Clone(b.wsKeys)
	droppedSet := make(map[string]struct{})
	var remainingWritePaths []string
	for _, p := range b.writePaths {
		stillHasWrite := false
		for _, wk := range b.wsKeys {
			idx.mutateNodeAndPruneLocked(wk, p, func(n *pathTrieNode) {
				var kept []pathLease
				for _, r := range n.readers {
					if r.SwarmID == swarmID && r.TaskName == taskName && r.ReviewPin {
						droppedSet[p] = struct{}{}
						continue
					}
					kept = append(kept, r)
				}
				n.readers = kept
				for _, w := range n.writers {
					if w.SwarmID == swarmID && w.TaskName == taskName {
						stillHasWrite = true
						break
					}
				}
			})
		}
		if stillHasWrite {
			remainingWritePaths = append(remainingWritePaths, p)
		}
	}
	if len(droppedSet) == 0 {
		return nil, nil
	}
	b.writePaths = remainingWritePaths
	if len(b.writePaths) == 0 && len(b.readPaths) == 0 && len(b.pendingPaths) == 0 && len(b.waitingPaths) == 0 {
		idx.untrackTaskLocked(k)
	}
	droppedPaths = make([]string, 0, len(droppedSet))
	for p := range droppedSet {
		droppedPaths = append(droppedPaths, p)
	}
	sort.Strings(droppedPaths)
	return droppedPaths, idx.affectedSwarmsLocked(wsKeys, droppedPaths)
}

// ReleaseSwarm removes all leases and pendingWriters belonging to swarmID (used on
// finish, cancel, and prune) and returns affected swarm IDs for async drain.
func (idx *pathLeaseIndex) ReleaseSwarm(swarmID string) []string {
	if idx == nil || swarmID == "" {
		return nil
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	tasks := idx.bySwarm[swarmID]
	var allWS []string
	var allPaths []string
	if len(tasks) > 0 {
		taskNames := make([]string, 0, len(tasks))
		for tn := range tasks {
			taskNames = append(taskNames, tn)
		}
		for _, tn := range taskNames {
			tk := leaseKey{SwarmID: swarmID, TaskName: tn}
			if b := idx.byTask[tk]; b != nil {
				allPaths = append(allPaths, b.writePaths...)
				allPaths = append(allPaths, b.readPaths...)
				allPaths = append(allPaths, b.pendingPaths...)
			}
			wks := idx.removeLeasesLocked(tk, true)
			for _, wk := range wks {
				if !slices.Contains(allWS, wk) {
					allWS = append(allWS, wk)
				}
			}
		}
	}
	for wk, swSet := range idx.wsSwarm {
		if _, had := swSet[swarmID]; had {
			delete(swSet, swarmID)
			if !slices.Contains(allWS, wk) {
				allWS = append(allWS, wk)
			}
			if len(swSet) == 0 {
				delete(idx.wsSwarm, wk)
			}
		}
	}
	if len(allWS) == 0 || len(allPaths) == 0 {
		return nil
	}
	return idx.affectedSwarmsLocked(allWS, allPaths)
}

// PendingWriterCount returns the number of active pendingWriter tasks tracked for swarmID (testing/observability).
func (idx *pathLeaseIndex) PendingWriterCount(swarmID string) int {
	if idx == nil {
		return 0
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	count := 0
	for k, b := range idx.byTask {
		if (swarmID == "" || k.SwarmID == swarmID) && b != nil && len(b.pendingPaths) > 0 {
			count++
		}
	}
	return count
}

func sortActivePathLeases(leases []ActivePathLease) {
	sort.Slice(leases, func(i, j int) bool {
		a, b := leases[i], leases[j]
		if a.WorkspaceKey != b.WorkspaceKey {
			return a.WorkspaceKey < b.WorkspaceKey
		}
		if a.Path != b.Path {
			return a.Path < b.Path
		}
		if a.SwarmID != b.SwarmID {
			return a.SwarmID < b.SwarmID
		}
		if a.TaskName != b.TaskName {
			return a.TaskName < b.TaskName
		}
		if a.Mode != b.Mode {
			return a.Mode < b.Mode
		}
		if a.ReviewPin != b.ReviewPin {
			return !a.ReviewPin
		}
		if a.Pending != b.Pending {
			return !a.Pending
		}
		return a.Assignee < b.Assignee
	})
}

func appendNodeActiveLeases(out *[]ActivePathLease, wsKey, nodePath string, node *pathTrieNode) {
	if node == nil {
		return
	}
	for _, w := range node.writers {
		*out = append(*out, ActivePathLease{
			WorkspaceKey:  wsKey,
			RootSwarmID:   w.RootSwarmID,
			SwarmID:       w.SwarmID,
			AncestorTasks: slices.Clone(w.AncestorTasks),
			TaskName:      w.TaskName,
			Assignee:      w.Assignee,
			Path:          nodePath,
			Mode:          string(w.Mode),
			ReviewPin:     w.ReviewPin,
		})
	}
	for _, r := range node.readers {
		*out = append(*out, ActivePathLease{
			WorkspaceKey:  wsKey,
			RootSwarmID:   r.RootSwarmID,
			SwarmID:       r.SwarmID,
			AncestorTasks: slices.Clone(r.AncestorTasks),
			TaskName:      r.TaskName,
			Assignee:      r.Assignee,
			Path:          nodePath,
			Mode:          string(r.Mode),
			ReviewPin:     r.ReviewPin,
		})
	}
	if len(node.pendingWriters) > 0 {
		keys := make([]leaseKey, 0, len(node.pendingWriters))
		for pk := range node.pendingWriters {
			keys = append(keys, pk)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].SwarmID != keys[j].SwarmID {
				return keys[i].SwarmID < keys[j].SwarmID
			}
			return keys[i].TaskName < keys[j].TaskName
		})
		for _, pk := range keys {
			*out = append(*out, ActivePathLease{
				WorkspaceKey: wsKey,
				SwarmID:      pk.SwarmID,
				TaskName:     pk.TaskName,
				Path:         nodePath,
				Mode:         string(leaseModeWrite),
				Pending:      true,
			})
		}
	}
}

func collectSubtreeActiveLeases(out *[]ActivePathLease, wsKey, basePath string, node *pathTrieNode) {
	if node == nil || len(node.children) == 0 {
		return
	}
	names := make([]string, 0, len(node.children))
	for name := range node.children {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		child := node.children[name]
		childPath := name
		if basePath != "" && basePath != "." {
			childPath = basePath + "/" + name
		}
		appendNodeActiveLeases(out, wsKey, childPath, child)
		collectSubtreeActiveLeases(out, wsKey, childPath, child)
	}
}

// Snapshot returns a deterministically sorted read-only snapshot of all active
// write, read, review_pin, and pendingWriter leases for the given wsURIs (or
// across all workspaces when wsURIs is empty). Acquires only idx.mu.
func (idx *pathLeaseIndex) Snapshot(wsURIs []string) []ActivePathLease {
	if idx == nil {
		return nil
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()

	var wsKeys []string
	if len(wsURIs) == 0 {
		wsKeys = make([]string, 0, len(idx.roots))
		for wk := range idx.roots {
			wsKeys = append(wsKeys, wk)
		}
		sort.Strings(wsKeys)
	} else {
		wsKeys = normalizeWorkspaceKeys(wsURIs)
	}

	var out []ActivePathLease
	for _, wk := range wsKeys {
		root := idx.roots[wk]
		if root == nil {
			continue
		}
		appendNodeActiveLeases(&out, wk, ".", root)
		collectSubtreeActiveLeases(&out, wk, ".", root)
	}
	sortActivePathLeases(out)
	return out
}

// MatchPath collects every writer, review_pin, reader, and pendingWriter along
// ancestor prefix segments of rawRelPath AND in the subtree beneath rawRelPath
// within wsKey, deterministically sorted. Acquires only idx.mu.
func (idx *pathLeaseIndex) MatchPath(wsKey, rawRelPath string) []ActivePathLease {
	if idx == nil {
		return nil
	}
	canon, _, err := SanitizePathPattern(rawRelPath)
	if err != nil {
		return nil
	}
	wk := normalizeSingleWorkspaceURI(wsKey)
	if wk == "" {
		wk = defaultWorkspaceTrieKey
	}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	root := idx.roots[wk]
	if root == nil {
		return nil
	}
	var out []ActivePathLease
	appendNodeActiveLeases(&out, wk, ".", root)

	cur := root
	curPath := "."
	reached := true
	for _, seg := range pathSegments(canon) {
		if cur.children == nil {
			reached = false
			break
		}
		next, ok := cur.children[seg]
		if !ok || next == nil {
			reached = false
			break
		}
		if curPath == "." {
			curPath = seg
		} else {
			curPath = curPath + "/" + seg
		}
		cur = next
		appendNodeActiveLeases(&out, wk, curPath, cur)
	}
	if reached {
		collectSubtreeActiveLeases(&out, wk, curPath, cur)
	}
	sortActivePathLeases(out)
	return out
}
