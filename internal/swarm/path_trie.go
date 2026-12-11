package swarm

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

const defaultWorkspaceTrieKey = "__default__"

type pathLeaseMode string

const (
	leaseModeWrite pathLeaseMode = "write"
	leaseModeRead  pathLeaseMode = "read"
)

type leaseKey struct{ SwarmID, TaskName string }

type pathLease struct {
	RootSwarmID, SwarmID, TaskName, Assignee string
	AncestorTasks                            []TaskRef
	Mode                                     pathLeaseMode
	ReviewPin                                bool
}

// ActivePathLease describes an active or pending path lease exposed for conflict/hook snapshots.
type ActivePathLease struct {
	WorkspaceKey  string    `json:"workspace_key"`
	RootSwarmID   string    `json:"root_swarm_id,omitempty"`
	SwarmID       string    `json:"swarm_id"`
	AncestorTasks []TaskRef `json:"ancestor_tasks,omitempty"`
	TaskName      string    `json:"task_name"`
	Assignee      string    `json:"assignee"`
	Path          string    `json:"path"`
	Mode          string    `json:"mode"`
	ReviewPin     bool      `json:"review_pin,omitempty"`
	Pending       bool      `json:"pending,omitempty"`
}

type pathConflict struct {
	SwarmID, TaskName, Assignee, Path string
	Mode                              pathLeaseMode
	ReviewPin, Pending                bool
}

type pathLeaseRequest struct {
	RootSwarmID, SwarmID, TaskName, Assignee string
	AncestorTasks                            []TaskRef
	OwnedPaths, ReadPaths                    []string
}

type pathTrieNode struct {
	children                     map[string]*pathTrieNode
	writers, readers             []pathLease
	pendingWriters, waitingTasks map[leaseKey]struct{}
}

func (n *pathTrieNode) isEmpty() bool {
	return n == nil || (len(n.children) == 0 && len(n.writers) == 0 && len(n.readers) == 0 && len(n.pendingWriters) == 0 && len(n.waitingTasks) == 0)
}

type taskPathBinding struct {
	wsKeys, writePaths, readPaths, pendingPaths, waitingPaths []string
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

// pathLeaseIndex is a leaf-locked segment prefix trie keyed by normalized WorkspaceURI.
// It NEVER acquires Manager.mu or liveSwarm.mu.
type pathLeaseIndex struct {
	mu           sync.Mutex
	epoch        atomic.Uint64
	roots        map[string]*pathTrieNode
	byTask       map[leaseKey]*taskPathBinding
	bySwarm      map[string]map[string]struct{}
	wsSwarm      map[string]map[string]struct{}
	fencedSwarms map[string]struct{}
	snapEpoch    uint64
	snapCache    map[string][]ActivePathLease
}

func newPathLeaseIndex() *pathLeaseIndex {
	return &pathLeaseIndex{
		roots: make(map[string]*pathTrieNode), byTask: make(map[leaseKey]*taskPathBinding),
		bySwarm: make(map[string]map[string]struct{}), wsSwarm: make(map[string]map[string]struct{}),
		fencedSwarms: make(map[string]struct{}),
	}
}

func (idx *pathLeaseIndex) isFencedLocked(swarmID string) bool {
	if idx == nil || swarmID == "" || idx.fencedSwarms == nil {
		return false
	}
	_, fenced := idx.fencedSwarms[swarmID]
	return fenced
}

func (idx *pathLeaseIndex) Epoch() uint64 {
	if idx == nil {
		return 0
	}
	return idx.epoch.Load()
}

func (idx *pathLeaseIndex) bumpEpochLocked() {
	idx.epoch.Add(1)
	clear(idx.snapCache)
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
	case "", PathLeaseModeDowngradeToReadOnReport:
		return PathLeaseModeDowngradeToReadOnReport, nil
	case PathLeaseModeHoldThroughReview, PathLeaseModeReleaseOnReport:
		return m, nil
	default:
		return "", fmt.Errorf("invalid path_lease_mode %q (want %q, %q, or %q)",
			mode, PathLeaseModeDowngradeToReadOnReport, PathLeaseModeHoldThroughReview, PathLeaseModeReleaseOnReport)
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
	if enforceInheritChildOwned && depth > 0 && workspaceMode != WorkspaceWorktree && len(cleanOwned) == 0 && !readOnly {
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

func isLeaseExempt(candKey leaseKey, candAnc []TaskRef, otherKey leaseKey) bool {
	return candKey == otherKey || (len(candAnc) > 0 && slices.Contains(candAnc, TaskRef{SwarmID: otherKey.SwarmID, TaskName: otherKey.TaskName}))
}

func sortLeaseKeys(keys []leaseKey) {
	slices.SortFunc(keys, func(a, b leaseKey) int {
		return cmp.Or(cmp.Compare(a.SwarmID, b.SwarmID), cmp.Compare(a.TaskName, b.TaskName))
	})
}

func (idx *pathLeaseIndex) touchWorkspacesLocked(wsKeys []string, swarmID string) {
	if swarmID != "" {
		for _, wk := range wsKeys {
			setMapAddKey(idx.wsSwarm, wk, swarmID)
		}
	}
}

func (idx *pathLeaseIndex) RegisterSwarmWorkspaces(swarmID string, wsURIs []string) {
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

func (idx *pathLeaseIndex) checkRequestLocked(wsKeys []string, k leaseKey, anc []TaskRef, writePaths, readPaths []string, candPending bool) *pathConflict {
	var hit *pathConflict
	check := func(wk, p string, mode pathLeaseMode) bool {
		walkPathAndSubtreeLocked(idx.roots[wk], p, true, func(_ string, node *pathTrieNode) bool {
			lists := [][]pathLease{node.writers}
			if mode == leaseModeWrite {
				lists = append(lists, node.readers)
			}
			for _, leases := range lists {
				for _, l := range leases {
					if !isLeaseExempt(k, anc, leaseKey{l.SwarmID, l.TaskName}) {
						hit = &pathConflict{SwarmID: l.SwarmID, TaskName: l.TaskName, Assignee: l.Assignee, Path: p, Mode: l.Mode, ReviewPin: l.ReviewPin}
						return false
					}
				}
			}
			if len(node.pendingWriters) > 0 && (mode == leaseModeRead || !candPending) {
				var keys []leaseKey
				for pk := range node.pendingWriters {
					if !isLeaseExempt(k, anc, pk) {
						keys = append(keys, pk)
					}
				}
				if len(keys) > 0 {
					sortLeaseKeys(keys)
					hit = &pathConflict{SwarmID: keys[0].SwarmID, TaskName: keys[0].TaskName, Path: p, Mode: leaseModeWrite, Pending: true}
					return false
				}
			}
			return true
		})
		return hit != nil
	}
	for _, wk := range wsKeys {
		for _, p := range writePaths {
			if check(wk, p, leaseModeWrite) {
				return hit
			}
		}
		for _, p := range readPaths {
			if !slices.Contains(writePaths, p) && check(wk, p, leaseModeRead) {
				return hit
			}
		}
	}
	return nil
}

func (idx *pathLeaseIndex) walkMutateLocked(wsKeys, paths []string, swarmID string, create bool, fn func(*pathTrieNode)) {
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

func (idx *pathLeaseIndex) syncTaskBindingLocked(k leaseKey, b *taskPathBinding) {
	if b == nil || (len(b.writePaths) == 0 && len(b.readPaths) == 0 && len(b.pendingPaths) == 0 && len(b.waitingPaths) == 0) {
		delete(idx.byTask, k)
		setMapDelKey(idx.bySwarm, k.SwarmID, k.TaskName)
		return
	}
	idx.byTask[k] = b
	setMapAddKey(idx.bySwarm, k.SwarmID, k.TaskName)
}

func markerSlot(n *pathTrieNode, pending bool) *map[leaseKey]struct{} {
	if pending {
		return &n.pendingWriters
	}
	return &n.waitingTasks
}

func (idx *pathLeaseIndex) setTaskMarkersLocked(wsKeys []string, k leaseKey, paths []string, pending bool) {
	b := idx.byTask[k]
	if b != nil {
		prev := b.waitingPaths
		if pending {
			prev, b.pendingPaths = b.pendingPaths, nil
		} else {
			b.waitingPaths = nil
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
			*m = make(map[leaseKey]struct{})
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

func (idx *pathLeaseIndex) addWaitingTaskLocked(wsKeys []string, k leaseKey, writePaths, readPaths []string) {
	var combined []string
	for _, p := range append(slices.Clone(writePaths), readPaths...) {
		if !slices.Contains(combined, p) {
			combined = append(combined, p)
		}
	}
	if len(combined) > 0 {
		idx.setTaskMarkersLocked(wsKeys, k, combined, false)
	}
}

func (idx *pathLeaseIndex) removeLeasesLocked(k leaseKey, clearPending bool) []string {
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

func (idx *pathLeaseIndex) affectedSwarmsLocked(wsKeys, releasedPaths []string) []string {
	if len(wsKeys) == 0 || len(releasedPaths) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	for _, wk := range wsKeys {
		for _, p := range releasedPaths {
			walkPathAndSubtreeLocked(idx.roots[wk], p, true, func(_ string, n *pathTrieNode) bool {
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
	}
	return slices.Sorted(maps.Keys(seen))
}

func (idx *pathLeaseIndex) insertLeasesLocked(wsKeys []string, req pathLeaseRequest, writePaths, readPaths []string, reviewPinWrites bool) {
	k, anc := leaseKey{req.SwarmID, req.TaskName}, slices.Clone(req.AncestorTasks)
	var effReads []string
	for _, p := range readPaths {
		if !slices.Contains(writePaths, p) {
			effReads = append(effReads, p)
		}
	}
	mkLease := func(mode pathLeaseMode, pin bool) pathLease {
		return pathLease{RootSwarmID: req.RootSwarmID, SwarmID: req.SwarmID, AncestorTasks: anc, TaskName: req.TaskName, Assignee: req.Assignee, Mode: mode, ReviewPin: pin}
	}
	idx.walkMutateLocked(wsKeys, writePaths, req.SwarmID, true, func(n *pathTrieNode) {
		if reviewPinWrites {
			n.readers = append(n.readers, mkLease(leaseModeRead, true))
		} else {
			n.writers = append(n.writers, mkLease(leaseModeWrite, false))
		}
	})
	idx.walkMutateLocked(wsKeys, effReads, req.SwarmID, true, func(n *pathTrieNode) {
		n.readers = append(n.readers, mkLease(leaseModeRead, false))
	})
	var b *taskPathBinding
	if len(writePaths) > 0 || len(effReads) > 0 {
		b = &taskPathBinding{wsKeys: slices.Clone(wsKeys), writePaths: slices.Clone(writePaths), readPaths: effReads}
	}
	idx.syncTaskBindingLocked(k, b)
	idx.bumpEpochLocked()
}

func sanitizeLeaseReq(wsURIs []string, req pathLeaseRequest) ([]string, []string, []string, leaseKey, error) {
	writePaths, err := SanitizePathList(req.OwnedPaths)
	if err != nil {
		return nil, nil, nil, leaseKey{}, err
	}
	readPaths, err := SanitizePathList(req.ReadPaths)
	if err != nil {
		return nil, nil, nil, leaseKey{}, err
	}
	return normalizeWorkspaceKeys(wsURIs), writePaths, readPaths, leaseKey{req.SwarmID, req.TaskName}, nil
}

func (idx *pathLeaseIndex) RegisterWaitingTask(wsURIs []string, req pathLeaseRequest) {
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

func (idx *pathLeaseIndex) CheckConflict(wsURIs []string, req pathLeaseRequest) (*pathConflict, error) {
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

func (idx *pathLeaseIndex) acquireLocked(wsURIs []string, req pathLeaseRequest, reclaim bool) (acquired bool, conflict *pathConflict, affected []string, err error) {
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
		}
		idx.addWaitingTaskLocked(wsKeys, k, writePaths, readPaths)
		return false, c, affected, nil
	}
	idx.removeLeasesLocked(k, true)
	idx.insertLeasesLocked(wsKeys, req, writePaths, readPaths, false)
	return true, nil, nil, nil
}

func (idx *pathLeaseIndex) TryAcquire(wsURIs []string, req pathLeaseRequest) (*pathConflict, error) {
	if idx == nil {
		return nil, nil
	}
	_, conflict, _, err := idx.acquireLocked(wsURIs, req, false)
	return conflict, err
}

func (idx *pathLeaseIndex) ReclaimOrQueueWrite(wsURIs []string, req pathLeaseRequest) (acquired bool, conflict *pathConflict, affectedSwarms []string, err error) {
	if idx == nil {
		return true, nil, nil, nil
	}
	return idx.acquireLocked(wsURIs, req, true)
}

func (idx *pathLeaseIndex) RestoreTaskLease(wsURIs []string, req pathLeaseRequest, status, pathLeaseMode string) {
	if idx == nil {
		return
	}
	wsKeys, writePaths, readPaths, k, err := sanitizeLeaseReq(wsURIs, req)
	if err != nil {
		return
	}
	mode, _ := NormalizePathLeaseMode(pathLeaseMode)
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.isFencedLocked(k.SwarmID) {
		idx.removeLeasesLocked(k, true)
		return
	}
	idx.touchWorkspacesLocked(wsKeys, req.SwarmID)
	idx.removeLeasesLocked(k, true)
	switch status {
	case TaskStatusActive:
		idx.insertLeasesLocked(wsKeys, req, writePaths, readPaths, false)
	case TaskStatusReported, TaskStatusReviewed:
		if mode == PathLeaseModeHoldThroughReview || mode == PathLeaseModeDowngradeToReadOnReport {
			idx.insertLeasesLocked(wsKeys, req, writePaths, readPaths, mode == PathLeaseModeDowngradeToReadOnReport)
		}
	case TaskStatusWaitingPaths, TaskStatusUnclaimed:
		if status == TaskStatusWaitingPaths {
			idx.setTaskMarkersLocked(wsKeys, k, writePaths, true)
		}
		idx.addWaitingTaskLocked(wsKeys, k, writePaths, readPaths)
	}
}

func (idx *pathLeaseIndex) DowngradeWriteToReviewPin(swarmID, taskName string) []string {
	if idx == nil {
		return nil
	}
	k := leaseKey{swarmID, taskName}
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
				w.Mode, w.ReviewPin = leaseModeRead, true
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

func (idx *pathLeaseIndex) ReleaseTask(swarmID, taskName string) []string {
	if idx == nil {
		return nil
	}
	k := leaseKey{swarmID, taskName}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	releasedPaths := idx.byTask[k].allActivePaths(true)
	wsKeys := idx.removeLeasesLocked(k, true)
	if len(wsKeys) == 0 || len(releasedPaths) == 0 {
		return nil
	}
	return idx.affectedSwarmsLocked(wsKeys, releasedPaths)
}

func (idx *pathLeaseIndex) reviewPinOpLocked(swarmID, taskName string, drop bool) (paths, extra []string) {
	if idx == nil || swarmID == "" || taskName == "" {
		return nil, nil
	}
	k := leaseKey{swarmID, taskName}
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

func (idx *pathLeaseIndex) InspectReviewPin(swarmID, taskName string) (hasPin bool, pinnedPaths, blockedWriters []string) {
	pinnedPaths, blockedWriters = idx.reviewPinOpLocked(swarmID, taskName, false)
	return len(pinnedPaths) > 0, pinnedPaths, blockedWriters
}

func (idx *pathLeaseIndex) DropReviewPin(swarmID, taskName string) (droppedPaths, affectedSwarms []string) {
	return idx.reviewPinOpLocked(swarmID, taskName, true)
}

func (idx *pathLeaseIndex) releaseSwarmLocked(swarmID string) []string {
	var allWS, allPaths []string
	for _, tn := range slices.Sorted(maps.Keys(idx.bySwarm[swarmID])) {
		tk := leaseKey{swarmID, tn}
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

func (idx *pathLeaseIndex) ReleaseSwarm(swarmID string) []string {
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
func (idx *pathLeaseIndex) FenceAndReleaseSwarm(swarmID string) []string {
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
func (idx *pathLeaseIndex) IsSwarmFenced(swarmID string) bool {
	if idx == nil || swarmID == "" {
		return false
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.isFencedLocked(swarmID)
}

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

func cmpBool(a, b bool) int {
	if a == b {
		return 0
	}
	if !a {
		return -1
	}
	return 1
}

func (idx *pathLeaseIndex) appendSortedWalkLeasesLocked(wsKeys []string, startPath string) []ActivePathLease {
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
						WorkspaceKey: wk, SwarmID: pk.SwarmID, TaskName: pk.TaskName, Path: nodePath, Mode: string(leaseModeWrite), Pending: true,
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

func (idx *pathLeaseIndex) Snapshot(wsURIs []string) []ActivePathLease {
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
		clear(idx.snapCache)
	}
	idx.snapEpoch, idx.snapCache[cacheKey] = curEpoch, out
	return slices.Clone(out)
}

func (idx *pathLeaseIndex) MatchPath(wsKey, rawRelPath string) []ActivePathLease {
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
