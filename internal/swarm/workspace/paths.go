package workspace

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

const DefaultTrieKey = "__default__"
const defaultWorkspaceTrieKey = DefaultTrieKey

type LeaseMode string

const (
	LeaseModeWrite LeaseMode = "write"
	LeaseModeRead  LeaseMode = "read"
)

type LeaseKey struct{ SwarmID, TaskName string }

type pathLease struct {
	RootSwarmID, SwarmID, TaskName, Assignee string
	AncestorTasks                            []model.TaskRef
	Mode                                     LeaseMode
	ReviewPin                                bool
}

// ActivePathLease describes an active or pending path lease exposed for conflict/hook snapshots.
type ActivePathLease struct {
	WorkspaceKey  string          `json:"workspace_key"`
	RootSwarmID   string          `json:"root_swarm_id,omitempty"`
	SwarmID       string          `json:"swarm_id"`
	AncestorTasks []model.TaskRef `json:"ancestor_tasks,omitempty"`
	TaskName      string          `json:"task_name"`
	Assignee      string          `json:"assignee"`
	Path          string          `json:"path"`
	Mode          string          `json:"mode"`
	ReviewPin     bool            `json:"review_pin,omitempty"`
	Pending       bool            `json:"pending,omitempty"`
}

type Conflict struct {
	SwarmID, TaskName, Assignee, Path string
	Mode                              LeaseMode
	ReviewPin, Pending                bool
}

type LeaseRequest struct {
	RootSwarmID, SwarmID, TaskName, Assignee string
	AncestorTasks                            []model.TaskRef
	OwnedPaths, ReadPaths                    []string
}

type pathTrieNode struct {
	children                     map[string]*pathTrieNode
	writers, readers             []pathLease
	pendingWriters, waitingTasks map[LeaseKey]struct{}
}

func (n *pathTrieNode) isEmpty() bool {
	return n == nil || (len(n.children) == 0 && len(n.writers) == 0 && len(n.readers) == 0 && len(n.pendingWriters) == 0 && len(n.waitingTasks) == 0)
}

type taskPathBinding struct {
	wsKeys, writePaths, readPaths, pendingPaths, waitingPaths, waitingWritePaths []string
	ancestors                                                                    []model.TaskRef
}

func (b *taskPathBinding) allActivePaths(includePending bool) []string {
	if b == nil {
		return nil
	}
	out := append(slices.Clone(b.writePaths), b.readPaths...)
	if includePending {
		out = append(out, b.pendingPaths...)
	}
	return out
}

// PathReleaseWatcher tracks a cross-swarm 1-shot lease-release notification
// when a task or coordinator is blocked on an overlapping peer lease.
type PathReleaseWatcher struct {
	WatcherSwarmID string
	WatcherConvID  string
	TaskName       string
	HolderSwarmID  string
	Path           string
	WantWrite      bool
}

type RepoMount struct {
	ChildWSKey string
	Prefix     string
}

type childMountTarget struct {
	parentWSKey string
	prefix      string
}

// PathIndex is a leaf-locked segment prefix trie keyed by normalized WorkspaceURI.
// It NEVER acquires Manager.mu or liveSwarm.mu.
type PathIndex struct {
	mu            sync.Mutex
	epoch         atomic.Uint64
	roots         map[string]*pathTrieNode
	byTask        map[LeaseKey]*taskPathBinding
	bySwarm       map[string]map[string]struct{}
	wsSwarm       map[string]map[string]struct{}
	fencedSwarms  map[string]struct{}
	mounts        map[string][]RepoMount
	byChild       map[string][]childMountTarget
	watchers      []PathReleaseWatcher
	readyWatchers map[string][]PathReleaseWatcher
	snapEpoch     uint64
	snapCache     map[string][]ActivePathLease
}

func NewPathIndex() *PathIndex {
	return &PathIndex{
		roots: make(map[string]*pathTrieNode), byTask: make(map[LeaseKey]*taskPathBinding),
		bySwarm: make(map[string]map[string]struct{}), wsSwarm: make(map[string]map[string]struct{}),
		fencedSwarms: make(map[string]struct{}),
	}
}

func (idx *PathIndex) isFencedLocked(swarmID string) bool {
	if idx == nil || swarmID == "" || idx.fencedSwarms == nil {
		return false
	}
	_, fenced := idx.fencedSwarms[swarmID]
	return fenced
}

func (idx *PathIndex) Epoch() uint64 {
	if idx == nil {
		return 0
	}
	return idx.epoch.Load()
}

const maxRetainedMapClearLen = 256

func clearOrShrinkMap[K comparable, V any](m map[K]V) map[K]V {
	if len(m) > maxRetainedMapClearLen {
		return make(map[K]V)
	}
	clear(m)
	return m
}

func (idx *PathIndex) bumpEpochLocked() {
	idx.epoch.Add(1)
	idx.snapCache = clearOrShrinkMap(idx.snapCache)
}

func setMapAddKey[K, V comparable](m map[K]map[V]struct{}, outer K, inner V) {
	set := m[outer]
	if set == nil {
		set = make(map[V]struct{})
		m[outer] = set
	}
	set[inner] = struct{}{}
}

func setMapDelKey[K, V comparable](m map[K]map[V]struct{}, outer K, inner V) {
	if set := m[outer]; set != nil {
		if delete(set, inner); len(set) == 0 {
			delete(m, outer)
		}
	}
}

// NormalizePathLeaseMode normalizes PathLeaseMode, defaulting empty to downgrade_to_read_on_report.
func NormalizePathLeaseMode(mode string) (string, error) {
	switch m := strings.ToLower(strings.TrimSpace(mode)); m {
	case "", model.PathLeaseModeDowngradeToReadOnReport:
		return model.PathLeaseModeDowngradeToReadOnReport, nil
	case model.PathLeaseModeHoldThroughReview, model.PathLeaseModeReleaseOnReport:
		return m, nil
	default:
		return "", fmt.Errorf("invalid path_lease_mode %q (want %q, %q, or %q)",
			mode, model.PathLeaseModeDowngradeToReadOnReport, model.PathLeaseModeHoldThroughReview, model.PathLeaseModeReleaseOnReport)
	}
}

// SanitizePathPattern canonicalizes a relative path pattern, rejecting absolute/traversal inputs
// and collapsing glob segments to literal parent prefixes.
func SanitizePathPattern(raw string) (canonical string, collapsedGlob bool, err error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", false, errors.New("empty path pattern")
	}
	if strings.ContainsRune(s, '\x00') {
		return "", false, fmt.Errorf("invalid path pattern %q: contains NUL byte", raw)
	}
	isDrive := len(s) >= 2 && ((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) && s[1] == ':'
	if strings.HasPrefix(strings.ToLower(s), "file://") || strings.HasPrefix(s, "/") || strings.HasPrefix(s, `\`) || isDrive {
		return "", false, fmt.Errorf("invalid path pattern %q: absolute/URI paths are forbidden", raw)
	}
	segs := make([]string, 0, 8)
	for _, seg := range strings.Split(strings.ReplaceAll(s, `\`, "/"), "/") {
		if seg == ".." {
			return "", false, fmt.Errorf("invalid path pattern %q: parent directory traversal ('..') is forbidden", raw)
		}
		if seg != "" && seg != "." {
			segs = append(segs, seg)
		}
	}
	for len(segs) > 0 && (segs[len(segs)-1] == "**" || segs[len(segs)-1] == "*") {
		segs = segs[:len(segs)-1]
	}
	literal := segs[:0]
	for _, seg := range segs {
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

func sanitizePaths(paths []string, rejectGlob bool, errLabel string, envelope []string, escFmt string) ([]string, error) {
	var out []string
	for _, raw := range paths {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		canon, collapsedGlob, err := SanitizePathPattern(raw)
		if err != nil {
			if errLabel != "" {
				return nil, fmt.Errorf("invalid %s entry %q: %w", errLabel, raw, err)
			}
			return nil, err
		}
		if rejectGlob && collapsedGlob {
			return nil, fmt.Errorf("%s entry %q must not contain non-trailing glob metacharacters (*?[{)", errLabel, raw)
		}
		if len(envelope) > 0 && !pathCoveredByEnvelope(canon, envelope) {
			return nil, fmt.Errorf(escFmt, canon, envelope)
		}
		if !slices.Contains(out, canon) {
			out = append(out, canon)
		}
	}
	return out, nil
}

func SanitizePathList(paths []string) ([]string, error) {
	return sanitizePaths(paths, false, "", nil, "")
}

// SanitizeExpandedPaths canonicalizes self-service lease-expansion paths,
// rejecting non-trailing glob metacharacters (*?[{) instead of collapsing them
// to broad directory locks, and verifying every path falls inside envelope.
func SanitizeExpandedPaths(paths, envelope []string) ([]string, error) {
	return sanitizePaths(paths, true, "expand_lease path", envelope, "expand_lease path %q is outside swarm path_envelope %v")
}

func pathCoveredByEnvelope(candidate string, envelope []string) bool {
	cand, _, err := SanitizePathPattern(candidate)
	if err != nil {
		return false
	}
	if len(envelope) == 0 {
		return true
	}
	for _, rawEnv := range envelope {
		if strings.TrimSpace(rawEnv) != "" {
			if env, collapsedGlob, err := SanitizePathPattern(rawEnv); err == nil && !collapsedGlob && (env == "." || cand == env || strings.HasPrefix(cand, env+"/")) {
				return true
			}
		}
	}
	return false
}

func PathCoveredByEnvelope(candidate string, envelope []string) bool {
	return pathCoveredByEnvelope(candidate, envelope)
}

func ValidatePathEnvelope(candidateEnvelope, parentEnvelope []string) ([]string, error) {
	if len(parentEnvelope) > 0 {
		if _, err := sanitizePaths(parentEnvelope, true, "parent path_envelope", nil, ""); err != nil {
			return nil, err
		}
	}
	return sanitizePaths(candidateEnvelope, true, "path_envelope", parentEnvelope, "path_envelope entry %q escapes parent path_envelope %v")
}

func ValidateTaskPathsAgainstEnvelope(taskName string, ownedPaths, readPaths []string, readOnly bool, depth int, envelope []string, workspaceMode string, enforceInheritChildOwned bool) ([]string, []string, error) {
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
	if enforceInheritChildOwned && depth > 0 && workspaceMode != model.WorkspaceWorktree && len(cleanOwned) == 0 && !readOnly {
		return nil, nil, fmt.Errorf("child task %q at depth=%d on workspace=inherit must declare non-empty owned_paths (or set read_only=true)", taskName, depth)
	}
	return cleanOwned, cleanRead, nil
}

func normalizeSingleWorkspaceURI(raw string) string { return activeconv.NormalizeWorkspaceKey(raw) }

func normalizeWorkspaceKeys(uris []string) []string {
	var out []string
	for _, raw := range uris {
		if k := normalizeSingleWorkspaceURI(raw); k != "" && !slices.Contains(out, k) {
			out = append(out, k)
		}
	}
	if len(out) == 0 {
		return []string{defaultWorkspaceTrieKey}
	}
	slices.Sort(out)
	return out
}

func filterPathLeases(in []pathLease, keep func(pathLease) bool) ([]pathLease, bool) {
	if len(in) == 0 {
		return nil, false
	}
	before := len(in)
	out := slices.DeleteFunc(in, func(item pathLease) bool { return !keep(item) })
	if len(out) == 0 {
		return nil, before > 0
	}
	return out, len(out) != before
}

func isLeaseExempt(candKey LeaseKey, candAnc []model.TaskRef, otherKey LeaseKey) bool {
	return candKey == otherKey || (len(candAnc) > 0 && slices.Contains(candAnc, model.TaskRef{SwarmID: otherKey.SwarmID, TaskName: otherKey.TaskName}))
}

func sortLeaseKeys(keys []LeaseKey) {
	slices.SortFunc(keys, func(a, b LeaseKey) int {
		return cmp.Or(cmp.Compare(a.SwarmID, b.SwarmID), cmp.Compare(a.TaskName, b.TaskName))
	})
}

func (idx *PathIndex) touchWorkspacesLocked(wsKeys []string, swarmID string) {
	if swarmID != "" {
		for _, wk := range wsKeys {
			setMapAddKey(idx.wsSwarm, wk, swarmID)
		}
	}
}

func (idx *PathIndex) RegisterSwarmWorkspaces(swarmID string, wsURIs []string) {
	if idx == nil || swarmID == "" {
		return
	}
	wsKeys := normalizeWorkspaceKeys(wsURIs)
	idx.mu.Lock()
	idx.touchWorkspacesLocked(wsKeys, swarmID)
	idx.mu.Unlock()
}

func walkSortedSubtreeLocked(basePath string, node *pathTrieNode, visit func(path string, n *pathTrieNode) bool) bool {
	if node == nil {
		return true
	}
	for _, name := range slices.Sorted(maps.Keys(node.children)) {
		childPath := name
		if basePath != "" && basePath != "." {
			childPath = basePath + "/" + name
		}
		if child := node.children[name]; !visit(childPath, child) || !walkSortedSubtreeLocked(childPath, child, visit) {
			return false
		}
	}
	return true
}

func descendTrieLocked(root *pathTrieNode, canonPath string, create bool, visit func(path string, n *pathTrieNode) bool) (cur *pathTrieNode, stack []*pathTrieNode, segs []string, stopped bool) {
	if root == nil {
		return nil, nil, nil, false
	}
	if visit != nil && !visit(".", root) {
		return root, nil, nil, true
	}
	if canonPath != "" && canonPath != "." {
		segs = strings.Split(canonPath, "/")
	}
	stack = append(make([]*pathTrieNode, 0, len(segs)+1), root)
	cur, curPath := root, "."
	for _, seg := range segs {
		next := cur.children[seg]
		if next == nil {
			if !create {
				return nil, nil, nil, false
			}
			if cur.children == nil {
				cur.children = make(map[string]*pathTrieNode)
			}
			next = &pathTrieNode{}
			cur.children[seg] = next
		}
		cur = next
		stack = append(stack, cur)
		if visit != nil {
			if curPath == "." {
				curPath = seg
			} else {
				curPath += "/" + seg
			}
			if !visit(curPath, cur) {
				return cur, stack, segs, true
			}
		}
	}
	return cur, stack, segs, false
}

func walkPathAndSubtreeLocked(root *pathTrieNode, canonPath string, includeSubtree bool, visit func(path string, n *pathTrieNode) bool) *pathTrieNode {
	cur, _, _, stopped := descendTrieLocked(root, canonPath, false, visit)
	if cur != nil && !stopped && includeSubtree && visit != nil {
		walkSortedSubtreeLocked(canonPath, cur, visit)
	}
	return cur
}

type pathTarget struct {
	wsKey string
	path  string
}

func (idx *PathIndex) RegisterRepoMounts(parentWSKey string, mounts []RepoMount) {
	if idx == nil {
		return
	}
	parentKey := normalizeSingleWorkspaceURI(parentWSKey)
	if parentKey == "" || parentKey == defaultWorkspaceTrieKey {
		return
	}
	var cleanMounts []RepoMount
	for _, m := range mounts {
		ck := normalizeSingleWorkspaceURI(m.ChildWSKey)
		pfx := strings.Trim(strings.TrimSpace(m.Prefix), "/")
		if ck == "" || ck == defaultWorkspaceTrieKey || ck == parentKey || pfx == "" {
			continue
		}
		cleanMounts = append(cleanMounts, RepoMount{ChildWSKey: ck, Prefix: pfx})
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.mounts == nil {
		idx.mounts = make(map[string][]RepoMount)
	}
	if idx.byChild == nil {
		idx.byChild = make(map[string][]childMountTarget)
	}
	for _, old := range idx.mounts[parentKey] {
		rem := slices.DeleteFunc(idx.byChild[old.ChildWSKey], func(t childMountTarget) bool {
			return t.parentWSKey == parentKey
		})
		if len(rem) == 0 {
			delete(idx.byChild, old.ChildWSKey)
		} else {
			idx.byChild[old.ChildWSKey] = rem
		}
	}
	if len(cleanMounts) == 0 {
		delete(idx.mounts, parentKey)
		return
	}
	idx.mounts[parentKey] = cleanMounts
	for _, m := range cleanMounts {
		idx.byChild[m.ChildWSKey] = append(idx.byChild[m.ChildWSKey], childMountTarget{parentWSKey: parentKey, prefix: m.Prefix})
	}
}

func (idx *PathIndex) expandMountTargetsLocked(wsKeys, paths []string) []pathTarget {
	out := make([]pathTarget, 0, len(wsKeys)*len(paths))
	seen := make(map[pathTarget]struct{}, len(wsKeys)*len(paths))
	add := func(wk, p string) {
		if wk == "" || p == "" {
			return
		}
		pt := pathTarget{wsKey: wk, path: p}
		if _, dup := seen[pt]; !dup {
			seen[pt] = struct{}{}
			out = append(out, pt)
		}
	}
	for _, wk := range wsKeys {
		for _, p := range paths {
			add(wk, p)
			for _, cm := range idx.byChild[wk] {
				if tp, ok := translateRoomPath(p, cm.prefix, ""); ok {
					add(cm.parentWSKey, tp)
				}
			}
			for _, rm := range idx.mounts[wk] {
				if tp, ok := translateRoomPath(p, "", rm.Prefix); ok {
					add(rm.ChildWSKey, tp)
				}
			}
		}
	}
	return out
}

func (idx *PathIndex) checkRequestLocked(wsKeys []string, k LeaseKey, anc []model.TaskRef, writePaths, readPaths []string, candPending bool) *Conflict {
	var hit *Conflict
	check := func(wk, p, reportPath string, mode LeaseMode) bool {
		walkPathAndSubtreeLocked(idx.roots[wk], p, true, func(_ string, node *pathTrieNode) bool {
			lists := [][]pathLease{node.writers}
			if mode == LeaseModeWrite {
				lists = append(lists, node.readers)
			}
			for _, leases := range lists {
				for _, l := range leases {
					if !isLeaseExempt(k, anc, LeaseKey{l.SwarmID, l.TaskName}) {
						hit = &Conflict{SwarmID: l.SwarmID, TaskName: l.TaskName, Assignee: l.Assignee, Path: reportPath, Mode: l.Mode, ReviewPin: l.ReviewPin}
						return false
					}
				}
			}
			if len(node.pendingWriters) > 0 && (mode == LeaseModeRead || !candPending) {
				var keys []LeaseKey
				for pk := range node.pendingWriters {
					if isLeaseExempt(k, anc, pk) {
						continue
					}
					if mode == LeaseModeRead && idx.isPendingWriterBlockedOnReviewPinLocked(wk, pk) {
						continue
					}
					keys = append(keys, pk)
				}
				if len(keys) > 0 {
					sortLeaseKeys(keys)
					hit = &Conflict{SwarmID: keys[0].SwarmID, TaskName: keys[0].TaskName, Path: reportPath, Mode: LeaseModeWrite, Pending: true}
					return false
				}
			}
			return true
		})
		return hit != nil
	}
	for _, pt := range idx.expandMountTargetsLocked(wsKeys, writePaths) {
		if check(pt.wsKey, pt.path, pt.path, LeaseModeWrite) {
			return hit
		}
	}
	var readOnly []string
	for _, p := range readPaths {
		if !slices.Contains(writePaths, p) {
			readOnly = append(readOnly, p)
		}
	}
	for _, pt := range idx.expandMountTargetsLocked(wsKeys, readOnly) {
		if check(pt.wsKey, pt.path, pt.path, LeaseModeRead) {
			return hit
		}
	}
	return nil
}

func (idx *PathIndex) checkWaitingOwnersLocked(wsKeys []string, k LeaseKey, anc []model.TaskRef, writePaths []string) *Conflict {
	var hit *Conflict
	for _, pt := range idx.expandMountTargetsLocked(wsKeys, writePaths) {
		walkPathAndSubtreeLocked(idx.roots[pt.wsKey], pt.path, true, func(_ string, node *pathTrieNode) bool {
			if len(node.waitingTasks) == 0 {
				return true
			}
			var keys []LeaseKey
			for wkKey := range node.waitingTasks {
				if isLeaseExempt(k, anc, wkKey) {
					continue
				}
				wb := idx.byTask[wkKey]
				if wb == nil || len(wb.waitingWritePaths) == 0 {
					continue
				}
				if slices.ContainsFunc(wb.waitingWritePaths, func(wp string) bool { return canonPathsOverlap(pt.path, wp) }) {
					keys = append(keys, wkKey)
				}
			}
			if len(keys) > 0 {
				sortLeaseKeys(keys)
				hit = &Conflict{SwarmID: keys[0].SwarmID, TaskName: keys[0].TaskName, Path: pt.path, Mode: LeaseModeWrite, Pending: true}
				return false
			}
			return true
		})
		if hit != nil {
			return hit
		}
	}
	return nil
}

func (idx *PathIndex) checkExpandConflictsLocked(wsKeys []string, k LeaseKey, anc []model.TaskRef, paths []string) *Conflict {
	if c := idx.checkRequestLocked(wsKeys, k, anc, paths, nil, false); c != nil {
		return c
	}
	return idx.checkWaitingOwnersLocked(wsKeys, k, anc, paths)
}

func isPathAlreadyCovered(canon string, existing []string) bool {
	for _, ex := range existing {
		if ex == "." || canon == ex || strings.HasPrefix(canon, ex+"/") {
			return true
		}
	}
	return false
}

// TryExpandWritePaths atomically acquires exclusive write leases for newly
// requested paths when zero active, pending, or waiting tasks own overlapping paths.
func (idx *PathIndex) TryExpandWritePaths(wsURIs []string, req LeaseRequest, newPaths []string) (added []string, conflict *Conflict, err error) {
	cleanPaths, err := SanitizePathList(newPaths)
	if err != nil {
		return nil, nil, err
	}
	if len(cleanPaths) == 0 {
		return nil, nil, nil
	}
	if idx == nil {
		return slices.Clone(cleanPaths), nil, nil
	}
	wsKeys := normalizeWorkspaceKeys(wsURIs)
	k := LeaseKey{req.SwarmID, req.TaskName}

	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.isFencedLocked(k.SwarmID) {
		return nil, nil, fmt.Errorf("swarm %q is fenced (terminal) and cannot expand path leases", req.SwarmID)
	}
	idx.touchWorkspacesLocked(wsKeys, req.SwarmID)

	b := idx.byTask[k]
	var toAcquire []string
	sameWS := b != nil && slices.Equal(b.wsKeys, wsKeys)
	for _, p := range cleanPaths {
		if sameWS && isPathAlreadyCovered(p, b.writePaths) {
			continue
		}
		if b != nil && slices.Contains(b.writePaths, p) && sameWS {
			continue
		}
		if !slices.Contains(toAcquire, p) {
			toAcquire = append(toAcquire, p)
		}
	}
	if len(toAcquire) == 0 {
		return nil, nil, nil
	}
	if c := idx.checkExpandConflictsLocked(wsKeys, k, req.AncestorTasks, toAcquire); c != nil {
		return nil, c, nil
	}

	// Promote any matching existing read leases held by this task to write leases.
	leaseEntry := pathLease{
		RootSwarmID: req.RootSwarmID, SwarmID: req.SwarmID,
		AncestorTasks: slices.Clone(req.AncestorTasks), TaskName: req.TaskName,
		Assignee: req.Assignee, Mode: LeaseModeWrite,
	}
	isSelfReader := func(r pathLease) bool { return r.SwarmID == k.SwarmID && r.TaskName == k.TaskName }
	idx.walkMutateLocked(wsKeys, toAcquire, k.SwarmID, true, func(n *pathTrieNode) {
		n.readers, _ = filterPathLeases(n.readers, func(r pathLease) bool { return !isSelfReader(r) })
		n.writers = append(n.writers, leaseEntry)
	})
	if b == nil {
		b = &taskPathBinding{wsKeys: slices.Clone(wsKeys), writePaths: slices.Clone(toAcquire), ancestors: slices.Clone(req.AncestorTasks)}
	} else {
		for _, wk := range wsKeys {
			if !slices.Contains(b.wsKeys, wk) {
				b.wsKeys = append(b.wsKeys, wk)
			}
		}
		slices.Sort(b.wsKeys)
		for _, p := range toAcquire {
			if !slices.Contains(b.writePaths, p) {
				b.writePaths = append(b.writePaths, p)
			}
			b.readPaths = slices.DeleteFunc(b.readPaths, func(rp string) bool { return rp == p })
		}
	}
	idx.syncTaskBindingLocked(k, b)
	idx.bumpEpochLocked()
	return toAcquire, nil, nil
}

// FilterUnownedPaths returns the subset of canonical candidate paths that have zero
// active, pending, or waiting conflicts in the trie (and are not already owned by req).
func (idx *PathIndex) FilterUnownedPaths(wsURIs []string, req LeaseRequest, candidates []string) []string {
	clean, err := SanitizePathList(candidates)
	if err != nil || len(clean) == 0 {
		return nil
	}
	if idx == nil {
		return clean
	}
	wsKeys := normalizeWorkspaceKeys(wsURIs)
	k := LeaseKey{req.SwarmID, req.TaskName}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.isFencedLocked(k.SwarmID) {
		return nil
	}
	b := idx.byTask[k]
	var out []string
	for _, p := range clean {
		if b != nil && isPathAlreadyCovered(p, b.writePaths) {
			continue
		}
		if idx.checkExpandConflictsLocked(wsKeys, k, req.AncestorTasks, []string{p}) == nil {
			out = append(out, p)
		}
	}
	return out
}

func (idx *PathIndex) isPendingWriterBlockedOnReviewPinLocked(wk string, pk LeaseKey) bool {
	root := idx.roots[wk]
	b := idx.byTask[pk]
	if root == nil || b == nil || len(b.pendingPaths) == 0 {
		return false
	}
	blocked := false
	for _, pp := range b.pendingPaths {
		walkPathAndSubtreeLocked(root, pp, true, func(_ string, n *pathTrieNode) bool {
			for _, r := range n.readers {
				if r.ReviewPin && !isLeaseExempt(pk, b.ancestors, LeaseKey{r.SwarmID, r.TaskName}) {
					blocked = true
					return false
				}
			}
			return true
		})
		if blocked {
			return true
		}
	}
	return false
}

func canonPathsOverlap(a, b string) bool {
	return a == "." || b == "." || a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func (idx *PathIndex) walkMutateLocked(wsKeys, paths []string, swarmID string, create bool, fn func(*pathTrieNode)) {
	if create {
		idx.touchWorkspacesLocked(wsKeys, swarmID)
	}
	for _, wk := range wsKeys {
		for _, p := range paths {
			root := idx.roots[wk]
			if root == nil && create {
				root = &pathTrieNode{}
				idx.roots[wk] = root
			}
			cur, stack, segs, _ := descendTrieLocked(root, p, create, nil)
			if cur == nil {
				continue
			}
			fn(cur)
			if !create {
				for i := len(segs) - 1; i >= 0 && stack[i+1].isEmpty(); i-- {
					if delete(stack[i].children, segs[i]); len(stack[i].children) == 0 {
						stack[i].children = nil
					}
				}
				if root.isEmpty() {
					delete(idx.roots, wk)
				}
			}
		}
	}
}

func (idx *PathIndex) syncTaskBindingLocked(k LeaseKey, b *taskPathBinding) {
	if b == nil || (len(b.writePaths) == 0 && len(b.readPaths) == 0 && len(b.pendingPaths) == 0 && len(b.waitingPaths) == 0) {
		delete(idx.byTask, k)
		setMapDelKey(idx.bySwarm, k.SwarmID, k.TaskName)
		return
	}
	idx.byTask[k] = b
	setMapAddKey(idx.bySwarm, k.SwarmID, k.TaskName)
}

func markerSlot(n *pathTrieNode, pending bool) *map[LeaseKey]struct{} {
	if pending {
		return &n.pendingWriters
	}
	return &n.waitingTasks
}

func (idx *PathIndex) setTaskMarkersLocked(wsKeys []string, k LeaseKey, paths []string, pending bool) {
	b := idx.byTask[k]
	if b != nil {
		prev := b.waitingPaths
		if pending {
			prev, b.pendingPaths = b.pendingPaths, nil
		} else {
			b.waitingPaths = nil
			b.waitingWritePaths = nil
		}
		idx.walkMutateLocked(b.wsKeys, prev, "", false, func(n *pathTrieNode) {
			if m := markerSlot(n, pending); len(*m) > 0 {
				if delete(*m, k); len(*m) == 0 {
					*m = nil
				}
			}
		})
	}
	if len(paths) == 0 {
		idx.syncTaskBindingLocked(k, b)
		return
	}
	idx.walkMutateLocked(wsKeys, paths, k.SwarmID, true, func(n *pathTrieNode) {
		m := markerSlot(n, pending)
		if *m == nil {
			*m = make(map[LeaseKey]struct{})
		}
		(*m)[k] = struct{}{}
	})
	if b == nil {
		b = &taskPathBinding{wsKeys: slices.Clone(wsKeys)}
	} else if pending || len(b.wsKeys) == 0 || (len(b.writePaths) == 0 && len(b.readPaths) == 0 && len(b.pendingPaths) == 0) {
		b.wsKeys = slices.Clone(wsKeys)
	}
	if pending {
		b.pendingPaths = slices.Clone(paths)
	} else {
		b.waitingPaths = paths
	}
	idx.syncTaskBindingLocked(k, b)
	idx.bumpEpochLocked()
}

func (idx *PathIndex) addWaitingTaskLocked(wsKeys []string, k LeaseKey, writePaths, readPaths []string) {
	var combined []string
	for _, p := range append(slices.Clone(writePaths), readPaths...) {
		if !slices.Contains(combined, p) {
			combined = append(combined, p)
		}
	}
	if len(combined) > 0 {
		idx.setTaskMarkersLocked(wsKeys, k, combined, false)
		if b := idx.byTask[k]; b != nil {
			b.waitingWritePaths = slices.Clone(writePaths)
		}
	}
}

func (idx *PathIndex) removeLeasesLocked(k LeaseKey, clearPending bool) []string {
	b := idx.byTask[k]
	if b == nil {
		return nil
	}
	notKey := func(item pathLease) bool { return item.SwarmID != k.SwarmID || item.TaskName != k.TaskName }
	wsKeys := slices.Clone(b.wsKeys)
	idx.walkMutateLocked(b.wsKeys, b.writePaths, "", false, func(n *pathTrieNode) {
		n.writers, _ = filterPathLeases(n.writers, notKey)
		n.readers, _ = filterPathLeases(n.readers, notKey)
	})
	idx.walkMutateLocked(b.wsKeys, b.readPaths, "", false, func(n *pathTrieNode) {
		n.readers, _ = filterPathLeases(n.readers, notKey)
	})
	b.writePaths, b.readPaths = nil, nil
	if clearPending {
		idx.setTaskMarkersLocked(nil, k, nil, true)
		idx.setTaskMarkersLocked(nil, k, nil, false)
	} else {
		idx.syncTaskBindingLocked(k, b)
	}
	idx.bumpEpochLocked()
	return wsKeys
}

func (idx *PathIndex) RegisterCrossSwarmWatcher(wsURIs []string, w PathReleaseWatcher) {
	if idx == nil || w.WatcherSwarmID == "" || w.Path == "" {
		return
	}
	canon, _, err := SanitizePathPattern(w.Path)
	if err != nil || canon == "" {
		return
	}
	w.Path = canon
	wsKeys := normalizeWorkspaceKeys(wsURIs)
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.isFencedLocked(w.WatcherSwarmID) {
		return
	}
	idx.touchWorkspacesLocked(wsKeys, w.WatcherSwarmID)
	for _, cur := range idx.watchers {
		if cur.WatcherSwarmID == w.WatcherSwarmID && cur.TaskName == w.TaskName && cur.Path == w.Path && cur.HolderSwarmID == w.HolderSwarmID {
			return
		}
	}
	if len(idx.watchers) >= 512 {
		idx.watchers = idx.watchers[1:]
	}
	idx.watchers = append(idx.watchers, w)
}

func (idx *PathIndex) ClearTaskWatchers(swarmID, taskName string) {
	if idx == nil || swarmID == "" {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.watchers = slices.DeleteFunc(idx.watchers, func(w PathReleaseWatcher) bool {
		return w.WatcherSwarmID == swarmID && (taskName == "" || w.TaskName == taskName)
	})
	if len(idx.readyWatchers) > 0 {
		if taskName == "" {
			delete(idx.readyWatchers, swarmID)
		} else if list := idx.readyWatchers[swarmID]; len(list) > 0 {
			rem := slices.DeleteFunc(list, func(w PathReleaseWatcher) bool { return w.TaskName == taskName })
			if len(rem) == 0 {
				delete(idx.readyWatchers, swarmID)
			} else {
				idx.readyWatchers[swarmID] = rem
			}
		}
	}
}

func (idx *PathIndex) DrainReadyWatchers(swarmID string) []PathReleaseWatcher {
	if idx == nil || swarmID == "" {
		return nil
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	out := idx.readyWatchers[swarmID]
	delete(idx.readyWatchers, swarmID)
	return out
}

func (idx *PathIndex) affectedSwarmsLocked(wsKeys, releasedPaths []string) []string {
	if len(wsKeys) == 0 || len(releasedPaths) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	targets := idx.expandMountTargetsLocked(wsKeys, releasedPaths)
	for _, pt := range targets {
		walkPathAndSubtreeLocked(idx.roots[pt.wsKey], pt.path, true, func(_ string, n *pathTrieNode) bool {
			for pk := range n.pendingWriters {
				if pk.SwarmID != "" {
					seen[pk.SwarmID] = struct{}{}
				}
			}
			for wkKey := range n.waitingTasks {
				if wkKey.SwarmID != "" {
					seen[wkKey.SwarmID] = struct{}{}
				}
			}
			return true
		})
	}
	if len(idx.watchers) > 0 {
		kept := idx.watchers[:0]
		for _, w := range idx.watchers {
			if idx.isFencedLocked(w.WatcherSwarmID) {
				continue
			}
			overlaps := false
			for _, pt := range targets {
				if canonicalPathsOverlap(w.Path, pt.path) {
					overlaps = true
					break
				}
			}
			if !overlaps {
				kept = append(kept, w)
				continue
			}
			// Check whether watcher's path is now conflict-free across its registered workspaces.
			var watcherWS []string
			for wk, sws := range idx.wsSwarm {
				if _, ok := sws[w.WatcherSwarmID]; ok {
					watcherWS = append(watcherWS, wk)
				}
			}
			if len(watcherWS) == 0 {
				watcherWS = wsKeys
			}
			var wp, rp []string
			if w.WantWrite {
				wp = []string{w.Path}
			} else {
				rp = []string{w.Path}
			}
			if idx.checkRequestLocked(watcherWS, LeaseKey{w.WatcherSwarmID, w.TaskName}, nil, wp, rp, false) != nil {
				kept = append(kept, w)
				continue
			}
			if idx.readyWatchers == nil {
				idx.readyWatchers = make(map[string][]PathReleaseWatcher)
			}
			idx.readyWatchers[w.WatcherSwarmID] = append(idx.readyWatchers[w.WatcherSwarmID], w)
			seen[w.WatcherSwarmID] = struct{}{}
		}
		idx.watchers = kept
	}
	return slices.Sorted(maps.Keys(seen))
}

func (idx *PathIndex) insertLeasesLocked(wsKeys []string, req LeaseRequest, writePaths, readPaths []string, reviewPinWrites bool) {
	k, anc := LeaseKey{req.SwarmID, req.TaskName}, slices.Clone(req.AncestorTasks)
	var effReads []string
	for _, p := range readPaths {
		if !slices.Contains(writePaths, p) {
			effReads = append(effReads, p)
		}
	}
	mkLease := func(mode LeaseMode, pin bool) pathLease {
		return pathLease{RootSwarmID: req.RootSwarmID, SwarmID: req.SwarmID, AncestorTasks: anc, TaskName: req.TaskName, Assignee: req.Assignee, Mode: mode, ReviewPin: pin}
	}
	idx.walkMutateLocked(wsKeys, writePaths, req.SwarmID, true, func(n *pathTrieNode) {
		if reviewPinWrites {
			n.readers = append(n.readers, mkLease(LeaseModeRead, true))
		} else {
			n.writers = append(n.writers, mkLease(LeaseModeWrite, false))
		}
	})
	idx.walkMutateLocked(wsKeys, effReads, req.SwarmID, true, func(n *pathTrieNode) {
		n.readers = append(n.readers, mkLease(LeaseModeRead, false))
	})
	var b *taskPathBinding
	if len(writePaths) > 0 || len(effReads) > 0 {
		b = &taskPathBinding{wsKeys: slices.Clone(wsKeys), writePaths: slices.Clone(writePaths), readPaths: effReads}
	}
	idx.syncTaskBindingLocked(k, b)
	idx.bumpEpochLocked()
}

func sanitizeLeaseReq(wsURIs []string, req LeaseRequest) ([]string, []string, []string, LeaseKey, error) {
	writePaths, err := SanitizePathList(req.OwnedPaths)
	if err != nil {
		return nil, nil, nil, LeaseKey{}, err
	}
	readPaths, err := SanitizePathList(req.ReadPaths)
	if err != nil {
		return nil, nil, nil, LeaseKey{}, err
	}
	return normalizeWorkspaceKeys(wsURIs), writePaths, readPaths, LeaseKey{req.SwarmID, req.TaskName}, nil
}

func (idx *PathIndex) RegisterWaitingTask(wsURIs []string, req LeaseRequest) {
	if idx == nil || (len(req.OwnedPaths) == 0 && len(req.ReadPaths) == 0) {
		return
	}
	if wsKeys, writePaths, readPaths, k, err := sanitizeLeaseReq(wsURIs, req); err == nil && (len(writePaths) > 0 || len(readPaths) > 0) {
		idx.mu.Lock()
		if !idx.isFencedLocked(k.SwarmID) {
			idx.addWaitingTaskLocked(wsKeys, k, writePaths, readPaths)
		}
		idx.mu.Unlock()
	}
}

func (idx *PathIndex) CheckConflict(wsURIs []string, req LeaseRequest) (*Conflict, error) {
	if idx == nil || (len(req.OwnedPaths) == 0 && len(req.ReadPaths) == 0) {
		return nil, nil
	}
	wsKeys, writePaths, readPaths, k, err := sanitizeLeaseReq(wsURIs, req)
	if err != nil || (len(writePaths) == 0 && len(readPaths) == 0) {
		return nil, err
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	b := idx.byTask[k]
	return idx.checkRequestLocked(wsKeys, k, req.AncestorTasks, writePaths, readPaths, b != nil && len(b.pendingPaths) > 0), nil
}

func (idx *PathIndex) acquireLocked(wsURIs []string, req LeaseRequest, reclaim bool) (acquired bool, conflict *Conflict, affected []string, err error) {
	wsKeys, writePaths, readPaths, k, err := sanitizeLeaseReq(wsURIs, req)
	if err != nil {
		return false, nil, nil, err
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.isFencedLocked(k.SwarmID) {
		idx.removeLeasesLocked(k, true)
		return false, nil, nil, fmt.Errorf("swarm %q is fenced (terminal) and cannot acquire path leases", req.SwarmID)
	}
	idx.touchWorkspacesLocked(wsKeys, req.SwarmID)
	var prevPaths, prevWS []string
	var candPending bool
	if reclaim {
		prevPaths, prevWS, candPending = idx.byTask[k].allActivePaths(false), idx.removeLeasesLocked(k, false), true
		affected = idx.affectedSwarmsLocked(prevWS, prevPaths)
	} else if b := idx.byTask[k]; b != nil && len(b.pendingPaths) > 0 {
		candPending = true
	}
	if len(writePaths) == 0 && len(readPaths) == 0 {
		if reclaim {
			idx.removeLeasesLocked(k, true)
		}
		return true, nil, affected, nil
	}
	if c := idx.checkRequestLocked(wsKeys, k, req.AncestorTasks, writePaths, readPaths, candPending); c != nil {
		if reclaim {
			idx.removeLeasesLocked(k, true)
			idx.setTaskMarkersLocked(wsKeys, k, writePaths, true)
			if b := idx.byTask[k]; b != nil {
				b.ancestors = slices.Clone(req.AncestorTasks)
			}
		}
		idx.addWaitingTaskLocked(wsKeys, k, writePaths, readPaths)
		return false, c, affected, nil
	}
	idx.removeLeasesLocked(k, true)
	idx.insertLeasesLocked(wsKeys, req, writePaths, readPaths, false)
	idx.watchers = slices.DeleteFunc(idx.watchers, func(w PathReleaseWatcher) bool {
		return w.WatcherSwarmID == k.SwarmID && w.TaskName == k.TaskName
	})
	delete(idx.readyWatchers, k.SwarmID)
	return true, nil, nil, nil
}

func (idx *PathIndex) TryAcquire(wsURIs []string, req LeaseRequest) (*Conflict, error) {
	if idx == nil {
		return nil, nil
	}
	_, conflict, _, err := idx.acquireLocked(wsURIs, req, false)
	return conflict, err
}

func (idx *PathIndex) ReclaimOrQueueWrite(wsURIs []string, req LeaseRequest) (acquired bool, conflict *Conflict, affectedSwarms []string, err error) {
	if idx == nil {
		return true, nil, nil, nil
	}
	return idx.acquireLocked(wsURIs, req, true)
}

func (idx *PathIndex) RestoreTaskLease(wsURIs []string, req LeaseRequest, status, LeaseMode string) {
	if idx == nil {
		return
	}
	wsKeys, writePaths, readPaths, k, err := sanitizeLeaseReq(wsURIs, req)
	if err != nil {
		return
	}
	mode, _ := NormalizePathLeaseMode(LeaseMode)
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.isFencedLocked(k.SwarmID) {
		idx.removeLeasesLocked(k, true)
		return
	}
	idx.touchWorkspacesLocked(wsKeys, req.SwarmID)
	idx.removeLeasesLocked(k, true)
	switch status {
	case model.TaskStatusActive:
		idx.insertLeasesLocked(wsKeys, req, writePaths, readPaths, false)
	case model.TaskStatusReported, model.TaskStatusReviewed:
		if mode == model.PathLeaseModeHoldThroughReview || mode == model.PathLeaseModeDowngradeToReadOnReport {
			idx.insertLeasesLocked(wsKeys, req, writePaths, readPaths, mode == model.PathLeaseModeDowngradeToReadOnReport)
		}
	case model.TaskStatusWaitingPaths, model.TaskStatusUnclaimed:
		if status == model.TaskStatusWaitingPaths {
			idx.setTaskMarkersLocked(wsKeys, k, writePaths, true)
			if b := idx.byTask[k]; b != nil {
				b.ancestors = slices.Clone(req.AncestorTasks)
			}
		}
		idx.addWaitingTaskLocked(wsKeys, k, writePaths, readPaths)
	}
}

func (idx *PathIndex) DowngradeWriteToReviewPin(swarmID, taskName string) []string {
	if idx == nil {
		return nil
	}
	k := LeaseKey{swarmID, taskName}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	b := idx.byTask[k]
	if b == nil {
		return nil
	}
	wsKeys, releasedPaths, changed := slices.Clone(b.wsKeys), b.allActivePaths(false), false
	idx.walkMutateLocked(b.wsKeys, b.writePaths, "", false, func(n *pathTrieNode) {
		var did bool
		n.writers, did = filterPathLeases(n.writers, func(w pathLease) bool {
			if w.SwarmID == swarmID && w.TaskName == taskName {
				w.Mode, w.ReviewPin = LeaseModeRead, true
				n.readers = append(n.readers, w)
				return false
			}
			return true
		})
		changed = changed || did
	})
	idx.walkMutateLocked(b.wsKeys, b.readPaths, "", false, func(n *pathTrieNode) {
		var did bool
		n.readers, did = filterPathLeases(n.readers, func(r pathLease) bool { return !(r.SwarmID == swarmID && r.TaskName == taskName && !r.ReviewPin) })
		changed = changed || did
	})
	b.readPaths = nil
	idx.syncTaskBindingLocked(k, b)
	if !changed {
		return nil
	}
	idx.bumpEpochLocked()
	return idx.affectedSwarmsLocked(wsKeys, releasedPaths)
}

func (idx *PathIndex) ReleaseTask(swarmID, taskName string) []string {
	if idx == nil {
		return nil
	}
	k := LeaseKey{swarmID, taskName}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	releasedPaths := idx.byTask[k].allActivePaths(true)
	wsKeys := idx.removeLeasesLocked(k, true)
	if len(wsKeys) == 0 || len(releasedPaths) == 0 {
		return nil
	}
	return idx.affectedSwarmsLocked(wsKeys, releasedPaths)
}

func (idx *PathIndex) reviewPinOpLocked(swarmID, taskName string, drop bool) (paths, extra []string) {
	if idx == nil || swarmID == "" || taskName == "" {
		return nil, nil
	}
	k := LeaseKey{swarmID, taskName}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	b := idx.byTask[k]
	if b == nil {
		return nil, nil
	}
	wsKeys, pathSet, blockedSet := slices.Clone(b.wsKeys), make(map[string]struct{}), make(map[string]struct{})
	var remaining []string
	for _, p := range b.writePaths {
		if drop {
			stillWrite := false
			idx.walkMutateLocked(b.wsKeys, []string{p}, "", false, func(n *pathTrieNode) {
				var did bool
				n.readers, did = filterPathLeases(n.readers, func(r pathLease) bool { return !(r.SwarmID == swarmID && r.TaskName == taskName && r.ReviewPin) })
				if did {
					pathSet[p] = struct{}{}
				}
				stillWrite = stillWrite || slices.ContainsFunc(n.writers, func(w pathLease) bool { return w.SwarmID == swarmID && w.TaskName == taskName })
			})
			if stillWrite {
				remaining = append(remaining, p)
			}
			continue
		}
		for _, wk := range b.wsKeys {
			if target := walkPathAndSubtreeLocked(idx.roots[wk], p, false, nil); target != nil && slices.ContainsFunc(target.readers, func(r pathLease) bool { return r.SwarmID == swarmID && r.TaskName == taskName && r.ReviewPin }) {
				pathSet[p] = struct{}{}
				walkPathAndSubtreeLocked(idx.roots[wk], p, true, func(_ string, n *pathTrieNode) bool {
					for pk := range n.pendingWriters {
						if pk != k {
							blockedSet[pk.SwarmID+":"+pk.TaskName] = struct{}{}
						}
					}
					for wkKey := range n.waitingTasks {
						if wkKey != k && wkKey.SwarmID != swarmID {
							if wb := idx.byTask[wkKey]; wb != nil && slices.ContainsFunc(wb.waitingWritePaths, func(wp string) bool { return canonPathsOverlap(p, wp) }) {
								blockedSet[wkKey.SwarmID+":"+wkKey.TaskName] = struct{}{}
							}
						}
					}
					return true
				})
			}
		}
	}
	if len(pathSet) == 0 {
		return nil, nil
	}
	outPaths := slices.Sorted(maps.Keys(pathSet))
	if drop {
		b.writePaths = remaining
		idx.syncTaskBindingLocked(k, b)
		idx.bumpEpochLocked()
		return outPaths, idx.affectedSwarmsLocked(wsKeys, outPaths)
	}
	return outPaths, slices.Sorted(maps.Keys(blockedSet))
}

func (idx *PathIndex) InspectReviewPin(swarmID, taskName string) (hasPin bool, pinnedPaths, blockedWriters []string) {
	pinnedPaths, blockedWriters = idx.reviewPinOpLocked(swarmID, taskName, false)
	return len(pinnedPaths) > 0, pinnedPaths, blockedWriters
}

func (idx *PathIndex) DropReviewPin(swarmID, taskName string) (droppedPaths, affectedSwarms []string) {
	return idx.reviewPinOpLocked(swarmID, taskName, true)
}

func (idx *PathIndex) releaseSwarmLocked(swarmID string) []string {
	idx.watchers = slices.DeleteFunc(idx.watchers, func(w PathReleaseWatcher) bool {
		return w.WatcherSwarmID == swarmID
	})
	delete(idx.readyWatchers, swarmID)
	var allWS, allPaths []string
	for _, tn := range slices.Sorted(maps.Keys(idx.bySwarm[swarmID])) {
		tk := LeaseKey{swarmID, tn}
		allPaths = append(allPaths, idx.byTask[tk].allActivePaths(true)...)
		for _, wk := range idx.removeLeasesLocked(tk, true) {
			if !slices.Contains(allWS, wk) {
				allWS = append(allWS, wk)
			}
		}
	}
	for wk := range idx.wsSwarm {
		if _, had := idx.wsSwarm[wk][swarmID]; had {
			setMapDelKey(idx.wsSwarm, wk, swarmID)
			if !slices.Contains(allWS, wk) {
				allWS = append(allWS, wk)
			}
		}
	}
	if len(allWS) == 0 || len(allPaths) == 0 {
		return nil
	}
	return idx.affectedSwarmsLocked(allWS, allPaths)
}

func (idx *PathIndex) ReleaseSwarm(swarmID string) []string {
	if idx == nil || swarmID == "" {
		return nil
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.releaseSwarmLocked(swarmID)
}

// FenceAndReleaseSwarm permanently fences swarmID against any concurrent or subsequent
// path lease acquisitions, waiting registrations, or restores before releasing all
// existing leases and waiting markers held by swarmID.
func (idx *PathIndex) FenceAndReleaseSwarm(swarmID string) []string {
	if idx == nil || swarmID == "" {
		return nil
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.fencedSwarms == nil {
		idx.fencedSwarms = make(map[string]struct{})
	}
	idx.fencedSwarms[swarmID] = struct{}{}
	affected := idx.releaseSwarmLocked(swarmID)
	idx.bumpEpochLocked()
	return affected
}

// IsSwarmFenced reports whether swarmID has been fenced against future lease acquisitions.
func (idx *PathIndex) IsSwarmFenced(swarmID string) bool {
	if idx == nil || swarmID == "" {
		return false
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.isFencedLocked(swarmID)
}

func (idx *PathIndex) PendingWriterCount(swarmID string) int {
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

func cmpBool(a, b bool) int {
	if a == b {
		return 0
	}
	if !a {
		return -1
	}
	return 1
}

func (idx *PathIndex) appendSortedWalkLeasesLocked(wsKeys []string, startPath string) []ActivePathLease {
	var out []ActivePathLease
	for _, wk := range wsKeys {
		walkPathAndSubtreeLocked(idx.roots[wk], startPath, true, func(nodePath string, node *pathTrieNode) bool {
			for _, list := range [][]pathLease{node.writers, node.readers} {
				for _, l := range list {
					out = append(out, ActivePathLease{
						WorkspaceKey: wk, RootSwarmID: l.RootSwarmID, SwarmID: l.SwarmID,
						AncestorTasks: slices.Clone(l.AncestorTasks), TaskName: l.TaskName,
						Assignee: l.Assignee, Path: nodePath, Mode: string(l.Mode), ReviewPin: l.ReviewPin,
					})
				}
			}
			if len(node.pendingWriters) > 0 {
				keys := slices.Collect(maps.Keys(node.pendingWriters))
				sortLeaseKeys(keys)
				for _, pk := range keys {
					out = append(out, ActivePathLease{
						WorkspaceKey: wk, SwarmID: pk.SwarmID, TaskName: pk.TaskName, Path: nodePath, Mode: string(LeaseModeWrite), Pending: true,
					})
				}
			}
			return true
		})
	}
	slices.SortFunc(out, func(a, b ActivePathLease) int {
		return cmp.Or(
			cmp.Compare(a.WorkspaceKey, b.WorkspaceKey), cmp.Compare(a.Path, b.Path),
			cmp.Compare(a.SwarmID, b.SwarmID), cmp.Compare(a.TaskName, b.TaskName),
			cmp.Compare(a.Mode, b.Mode), cmpBool(a.ReviewPin, b.ReviewPin),
			cmpBool(a.Pending, b.Pending), cmp.Compare(a.Assignee, b.Assignee),
		)
	})
	return out
}

func (idx *PathIndex) Snapshot(wsURIs []string) []ActivePathLease {
	if idx == nil {
		return nil
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	wsKeys, cacheKey := slices.Sorted(maps.Keys(idx.roots)), "*"
	if len(wsURIs) > 0 {
		wsKeys = normalizeWorkspaceKeys(wsURIs)
		cacheKey = strings.Join(wsKeys, "\x00")
	}
	curEpoch := idx.epoch.Load()
	if idx.snapEpoch == curEpoch && idx.snapCache != nil {
		if cached, ok := idx.snapCache[cacheKey]; ok {
			return slices.Clone(cached)
		}
	}
	out := idx.appendSortedWalkLeasesLocked(wsKeys, ".")
	if idx.snapCache == nil {
		idx.snapCache = make(map[string][]ActivePathLease, 16)
	} else if idx.snapEpoch != curEpoch || len(idx.snapCache) >= 128 {
		idx.snapCache = clearOrShrinkMap(idx.snapCache)
	}
	idx.snapEpoch, idx.snapCache[cacheKey] = curEpoch, out
	return slices.Clone(out)
}

func (idx *PathIndex) MatchPath(wsKey, rawRelPath string) []ActivePathLease {
	if idx == nil {
		return nil
	}
	canon, _, err := SanitizePathPattern(rawRelPath)
	if err != nil {
		return nil
	}
	wk := cmp.Or(normalizeSingleWorkspaceURI(wsKey), defaultWorkspaceTrieKey)
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.appendSortedWalkLeasesLocked([]string{wk}, canon)
}

// IndexStats reports resident coordination metadata without exposing mutable maps.
type IndexStats struct{ Workspaces, Tasks int }

func (idx *PathIndex) Stats() IndexStats {
	if idx == nil {
		return IndexStats{}
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return IndexStats{len(idx.roots), len(idx.byTask)}
}
