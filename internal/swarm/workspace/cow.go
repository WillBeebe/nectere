package workspace

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

// CoWWorkspaceRecord captures Workspace Bus metadata for an active local CoW
// worker workspace provisioned by a host CoW runtime (for example,
// internal/workspacecow wired at the internal/swarm composition layer).
type CoWWorkspaceRecord struct {
	ID              string    `json:"id"`
	SwarmID         string    `json:"swarm_id"`
	WorkerName      string    `json:"worker_name"`
	TaskName        string    `json:"task_name,omitempty"`
	RepoRoot        string    `json:"repo_root"`
	CommonGitDir    string    `json:"common_git_dir"`
	Path            string    `json:"path"`
	Backend         string    `json:"backend"`
	BaseCommit      string    `json:"base_commit"`
	Branch          string    `json:"branch,omitempty"`
	GoCacheDir      string    `json:"gocache_dir,omitempty"`
	OverlayLowerDir string    `json:"overlay_lower_dir,omitempty"`
	OverlayUpperDir string    `json:"overlay_upper_dir,omitempty"`
	OverlayWorkDir  string    `json:"overlay_work_dir,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
}

// WorktreeInfo returns a worktree.Info projection for Workspace Bus indexing.
func (r CoWWorkspaceRecord) WorktreeInfo() *worktree.Info {
	if strings.TrimSpace(r.Path) == "" {
		return nil
	}
	return &worktree.Info{
		Path:         r.Path,
		URI:          "file://" + filepath.ToSlash(r.Path),
		Branch:       r.Branch,
		BaseCommit:   r.BaseCommit,
		RepoRoot:     r.RepoRoot,
		CommonGitDir: r.CommonGitDir,
	}
}

// CoWRuntime is an optional host-injected CoW runtime (implemented at the
// internal/swarm facade using internal/workspacecow) so Coordinator teardown
// and CloseCoW cleanly release active overlay mounts and git worktrees without
// creating a reverse or out-of-boundary dependency from internal/swarm/workspace.
type CoWRuntime interface {
	TeardownWorkspace(ctx context.Context, wsID string) error
	TeardownSwarm(ctx context.Context, swarmID string) error
	Close(ctx context.Context) error
}

// CoWPathTeardownRequest describes a registered, persisted, or discovered CoW
// checkout path to tear down via the host CoW runtime.
type CoWPathTeardownRequest struct {
	Record       *CoWWorkspaceRecord
	RepoRoot     string
	Path         string
	Branch       string
	CoWRootDir   string
	ForceOverlay bool
}

// CoWPathTeardownRuntime is an optional CoWRuntime extension attached to
// Coordinator so Remove, TeardownCoW, and TeardownSwarmCoW route live,
// damaged, and post-restart CoW slots through the host CoW manager.
type CoWPathTeardownRuntime interface {
	TeardownCoWPath(ctx context.Context, req CoWPathTeardownRequest) (handled bool, err error)
}

type coordinatorCoWEntry struct {
	mu          sync.Mutex
	runtime     CoWRuntime
	pathRuntime CoWPathTeardownRuntime
	loadedDisk  bool
	byID        map[string]CoWWorkspaceRecord
	byKey       map[string]string // "swarmID\x00workerName" -> wsID
}

var (
	coordinatorCoWRegistry sync.Map // *Coordinator -> *coordinatorCoWEntry
	cowRecordTmpSeq        atomic.Uint64
)

func cowWorkerKey(swarmID, workerName string) string {
	return strings.TrimSpace(swarmID) + "\x00" + strings.TrimSpace(workerName)
}

func (c *Coordinator) cowRecordsDir() string {
	root := c.CoWRootDir()
	if root == "" {
		return ""
	}
	return filepath.Join(root, "records")
}

func (c *Coordinator) cowRecordPath(wsID string) string {
	dir := c.cowRecordsDir()
	id := strings.TrimSpace(wsID)
	if dir == "" || id == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(id))
	return filepath.Join(dir, hex.EncodeToString(sum[:])+".json")
}

func (c *Coordinator) persistCoWRecord(rec CoWWorkspaceRecord) {
	dst := c.cowRecordPath(rec.ID)
	if dst == "" {
		return
	}
	raw, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return
	}
	raw = append(raw, '\n')
	_ = atomicWriteStream0600(dst, &cowRecordTmpSeq, func(w io.Writer) error {
		_, wErr := w.Write(raw)
		return wErr
	})
}

func (c *Coordinator) deletePersistedCoWRecord(wsID string) {
	dst := c.cowRecordPath(wsID)
	if dst == "" {
		return
	}
	_ = os.Remove(dst)
}

func loadPersistedCoWRecords(recordsDir string, ent *coordinatorCoWEntry) {
	if strings.TrimSpace(recordsDir) == "" || ent == nil {
		return
	}
	entries, err := os.ReadDir(recordsDir)
	if err != nil {
		return
	}
	for _, de := range entries {
		if de.IsDir() || !strings.HasSuffix(de.Name(), ".json") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(recordsDir, de.Name()))
		if err != nil {
			continue
		}
		var rec CoWWorkspaceRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			continue
		}
		rec.ID = strings.TrimSpace(rec.ID)
		rec.SwarmID = strings.TrimSpace(rec.SwarmID)
		rec.WorkerName = strings.TrimSpace(rec.WorkerName)
		rec.Path = strings.TrimSpace(rec.Path)
		if rec.ID == "" || rec.Path == "" {
			continue
		}
		if _, exists := ent.byID[rec.ID]; exists {
			continue
		}
		ent.byID[rec.ID] = rec
		if rec.SwarmID != "" && rec.WorkerName != "" {
			key := cowWorkerKey(rec.SwarmID, rec.WorkerName)
			if _, exists := ent.byKey[key]; !exists {
				ent.byKey[key] = rec.ID
			}
		}
	}
}

func (c *Coordinator) cowEntry(create bool) (*coordinatorCoWEntry, error) {
	if c == nil {
		return nil, errors.New("workspace: coordinator is nil")
	}
	if raw, ok := coordinatorCoWRegistry.Load(c); ok {
		ent := raw.(*coordinatorCoWEntry)
		if create {
			ent.mu.Lock()
			if !ent.loadedDisk {
				loadPersistedCoWRecords(c.cowRecordsDir(), ent)
				ent.loadedDisk = true
			}
			ent.mu.Unlock()
		}
		return ent, nil
	}
	if !create {
		return nil, nil
	}
	ent := &coordinatorCoWEntry{
		byID:  make(map[string]CoWWorkspaceRecord),
		byKey: make(map[string]string),
	}
	loadPersistedCoWRecords(c.cowRecordsDir(), ent)
	ent.loadedDisk = true
	actual, loaded := coordinatorCoWRegistry.LoadOrStore(c, ent)
	res := actual.(*coordinatorCoWEntry)
	if loaded {
		res.mu.Lock()
		if !res.loadedDisk {
			loadPersistedCoWRecords(c.cowRecordsDir(), res)
			res.loadedDisk = true
		}
		res.mu.Unlock()
	}
	return res, nil
}

// CoWRootDir returns the default storage root for CoW worker workspaces under
// this Coordinator's plugin data directory, or "" when unavailable.
func (c *Coordinator) CoWRootDir() string {
	if c == nil {
		return ""
	}
	base := strings.TrimSpace(c.pluginDataDir)
	if base == "" {
		return ""
	}
	return filepath.Join(base, "cow")
}

// CoWSupportStatus probes whether local fuse-overlayfs CoW isolation is
// supported on this host.
func (c *Coordinator) CoWSupportStatus(ctx context.Context) worktree.OverlayProbeResult {
	return worktree.ProbeOverlaySupport(ctx)
}

// AttachCoWRuntime registers the host CoW teardown runtime on this Coordinator.
func (c *Coordinator) AttachCoWRuntime(rt CoWRuntime) {
	if c == nil || rt == nil {
		return
	}
	ent, err := c.cowEntry(true)
	if err != nil || ent == nil {
		return
	}
	ent.mu.Lock()
	ent.runtime = rt
	if prt, ok := rt.(CoWPathTeardownRuntime); ok {
		ent.pathRuntime = prt
	}
	ent.mu.Unlock()
}

// AttachCoWPathRuntime registers an optional path-based CoW teardown runtime on
// this Coordinator so Remove and post-restart recovery route CoW slots through
// internal/workspacecow without being overwritten by AttachCoWRuntime.
func (c *Coordinator) AttachCoWPathRuntime(rt CoWPathTeardownRuntime) {
	if c == nil || rt == nil {
		return
	}
	ent, err := c.cowEntry(true)
	if err != nil || ent == nil {
		return
	}
	ent.mu.Lock()
	ent.pathRuntime = rt
	ent.mu.Unlock()
}

// RegisterCoWWorkspace records an active local CoW workspace on this
// Coordinator and indexes its checkout with the Workspace Bus so sibling
// sessions observe its repo and CommonGitDir ownership.
func (c *Coordinator) RegisterCoWWorkspace(rec CoWWorkspaceRecord) error {
	ent, err := c.cowEntry(true)
	if err != nil {
		return err
	}
	rec.ID = strings.TrimSpace(rec.ID)
	rec.SwarmID = strings.TrimSpace(rec.SwarmID)
	rec.WorkerName = strings.TrimSpace(rec.WorkerName)
	rec.Path = strings.TrimSpace(rec.Path)
	if rec.ID == "" {
		return errors.New("workspace/cow: workspace ID is required")
	}
	if rec.Path == "" {
		return errors.New("workspace/cow: workspace path is required")
	}
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now().UTC()
	}

	var replacedID string
	ent.mu.Lock()
	if ent.byID == nil {
		ent.byID = make(map[string]CoWWorkspaceRecord)
	}
	if ent.byKey == nil {
		ent.byKey = make(map[string]string)
	}
	if rec.SwarmID != "" && rec.WorkerName != "" {
		key := cowWorkerKey(rec.SwarmID, rec.WorkerName)
		if prevID, exists := ent.byKey[key]; exists && prevID != rec.ID {
			delete(ent.byID, prevID)
			replacedID = prevID
		}
		ent.byKey[key] = rec.ID
	}
	ent.byID[rec.ID] = rec
	ent.mu.Unlock()

	if replacedID != "" {
		c.deletePersistedCoWRecord(replacedID)
	}
	c.persistCoWRecord(rec)

	if wtInfo := rec.WorktreeInfo(); wtInfo != nil {
		c.RegisterWorktreeWorkspace(rec.SwarmID, wtInfo)
	}
	return nil
}

// LookupCoWWorkspace returns the active local CoW workspace record for
// (swarmID, workerName), if registered.
func (c *Coordinator) LookupCoWWorkspace(swarmID, workerName string) (CoWWorkspaceRecord, bool) {
	ent, err := c.cowEntry(true)
	if err != nil || ent == nil {
		return CoWWorkspaceRecord{}, false
	}
	key := cowWorkerKey(swarmID, workerName)
	ent.mu.Lock()
	defer ent.mu.Unlock()
	wsID, ok := ent.byKey[key]
	if !ok {
		return CoWWorkspaceRecord{}, false
	}
	rec, ok := ent.byID[wsID]
	return rec, ok
}

// LookupCoWWorkspaceByID returns an active local CoW workspace record by ID.
func (c *Coordinator) LookupCoWWorkspaceByID(wsID string) (CoWWorkspaceRecord, bool) {
	ent, err := c.cowEntry(true)
	if err != nil || ent == nil {
		return CoWWorkspaceRecord{}, false
	}
	ent.mu.Lock()
	defer ent.mu.Unlock()
	rec, ok := ent.byID[strings.TrimSpace(wsID)]
	return rec, ok
}

// ActiveCoWWorkspaces lists active local CoW workspaces registered on this
// Coordinator (filtered by swarmID when non-empty).
func (c *Coordinator) ActiveCoWWorkspaces(swarmID string) []CoWWorkspaceRecord {
	ent, err := c.cowEntry(true)
	if err != nil || ent == nil {
		return nil
	}
	filter := strings.TrimSpace(swarmID)
	ent.mu.Lock()
	out := make([]CoWWorkspaceRecord, 0, len(ent.byID))
	for _, rec := range ent.byID {
		if filter != "" && rec.SwarmID != filter {
			continue
		}
		out = append(out, rec)
	}
	ent.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// UnregisterCoWWorkspace removes wsID from the Coordinator's CoW registry.
func (c *Coordinator) UnregisterCoWWorkspace(wsID string) (CoWWorkspaceRecord, bool) {
	ent, err := c.cowEntry(true)
	if err != nil || ent == nil {
		return CoWWorkspaceRecord{}, false
	}
	id := strings.TrimSpace(wsID)
	ent.mu.Lock()
	rec, ok := ent.byID[id]
	if ok {
		delete(ent.byID, id)
		if rec.SwarmID != "" && rec.WorkerName != "" {
			key := cowWorkerKey(rec.SwarmID, rec.WorkerName)
			if ent.byKey[key] == id {
				delete(ent.byKey, key)
			}
		}
	}
	ent.mu.Unlock()
	if ok {
		c.deletePersistedCoWRecord(id)
	}
	return rec, ok
}

// TeardownCoW unregisters wsID and delegates physical unmount/removal to the
// attached CoWRuntime (if any) or post-restart CoW slot recovery.
func (c *Coordinator) TeardownCoW(ctx context.Context, wsID string) error {
	id := strings.TrimSpace(wsID)
	if c == nil || id == "" {
		return nil
	}
	ent, err := c.cowEntry(true)
	if err != nil || ent == nil {
		return nil
	}
	ent.mu.Lock()
	rec, hasRec := ent.byID[id]
	rt := ent.runtime
	pathRT := ent.pathRuntime
	ent.mu.Unlock()

	if pathRT != nil && hasRec {
		cp := rec
		handled, pErr := pathRT.TeardownCoWPath(ctx, CoWPathTeardownRequest{
			Record:       &cp,
			RepoRoot:     rec.RepoRoot,
			Path:         rec.Path,
			Branch:       rec.Branch,
			CoWRootDir:   c.CoWRootDir(),
			ForceOverlay: true,
		})
		if pErr != nil {
			return pErr
		}
		if handled {
			c.UnregisterCoWWorkspace(id)
			return nil
		}
	}
	if rt != nil {
		if err := rt.TeardownWorkspace(ctx, id); err != nil {
			return err
		}
	}
	if hasRec && cowRecordExistsOnDisk(rec) {
		if err := teardownCoWRecordLocal(ctx, rec); err != nil {
			return err
		}
	}
	c.UnregisterCoWWorkspace(id)
	return nil
}

// TeardownWorkerCoW tears down the registered CoW workspace for (swarmID, workerName).
func (c *Coordinator) TeardownWorkerCoW(ctx context.Context, swarmID, workerName string) error {
	rec, ok := c.LookupCoWWorkspace(swarmID, workerName)
	if !ok {
		return nil
	}
	return c.TeardownCoW(ctx, rec.ID)
}

// TeardownSwarmCoW unregisters all CoW workspaces belonging to swarmID and
// delegates physical unmount/removal to the attached CoWRuntime (if any).
func (c *Coordinator) TeardownSwarmCoW(ctx context.Context, swarmID string) error {
	id := strings.TrimSpace(swarmID)
	if c == nil || id == "" {
		return nil
	}
	ent, err := c.cowEntry(true)
	if err != nil || ent == nil {
		return nil
	}
	ent.mu.Lock()
	rt := ent.runtime
	pathRT := ent.pathRuntime
	var recs []CoWWorkspaceRecord
	for _, rec := range ent.byID {
		if rec.SwarmID == id {
			recs = append(recs, rec)
		}
	}
	ent.mu.Unlock()

	if rt != nil {
		if err := rt.TeardownSwarm(ctx, id); err != nil {
			return err
		}
	}
	for i := range recs {
		rec := recs[i]
		if pathRT != nil {
			cp := rec
			if _, err := pathRT.TeardownCoWPath(ctx, CoWPathTeardownRequest{
				Record:       &cp,
				RepoRoot:     rec.RepoRoot,
				Path:         rec.Path,
				Branch:       rec.Branch,
				CoWRootDir:   c.CoWRootDir(),
				ForceOverlay: true,
			}); err != nil {
				return err
			}
		} else if cowRecordExistsOnDisk(rec) {
			if err := teardownCoWRecordLocal(ctx, rec); err != nil {
				return err
			}
		}
		c.UnregisterCoWWorkspace(rec.ID)
	}
	return nil
}

// AnnotateCoWLandingError enriches CoW landing errors (such as
// *worktree.DirtyOverlapError) with live Workspace Bus peer ownership details.
func (c *Coordinator) AnnotateCoWLandingError(parentDir string, err error) error {
	if c == nil || err == nil {
		return err
	}
	parentDir = strings.TrimSpace(parentDir)
	if parentDir == "" {
		return err
	}
	return c.AnnotateDirtyOverlapError(parentDir, err)
}

// CloseCoW releases this Coordinator's CoW registry entry and closes any
// attached CoWRuntime so zero overlay mounts or worktrees leak.
func (c *Coordinator) CloseCoW(ctx context.Context) error {
	if c == nil {
		return nil
	}
	raw, loaded := coordinatorCoWRegistry.LoadAndDelete(c)
	if !loaded {
		return nil
	}
	ent := raw.(*coordinatorCoWEntry)
	ent.mu.Lock()
	rt := ent.runtime
	recs := make([]CoWWorkspaceRecord, 0, len(ent.byID))
	for _, rec := range ent.byID {
		recs = append(recs, rec)
	}
	ent.runtime = nil
	ent.pathRuntime = nil
	ent.byID = nil
	ent.byKey = nil
	ent.mu.Unlock()
	if rt == nil {
		return nil
	}
	if err := rt.Close(ctx); err != nil {
		return fmt.Errorf("workspace/cow: close: %w", err)
	}
	for _, rec := range recs {
		if !cowRecordExistsOnDisk(rec) {
			c.deletePersistedCoWRecord(rec.ID)
		}
	}
	return nil
}

// RemoveMemberWorkspace tears down a member's isolated checkout, detecting live,
// persisted, damaged, and post-restart CoW workspaces and routing them through
// CoW teardown while preserving genuine git worktree removal via c.trees.Remove.
func (c *Coordinator) RemoveMemberWorkspace(ctx context.Context, repo, path, base string, force, knownCoW bool, swarmID, workerName string) (*worktree.Status, error) {
	if c == nil {
		return nil, nil
	}
	trimmedPath := strings.TrimSpace(path)
	if trimmedPath == "" {
		if knownCoW && strings.TrimSpace(swarmID) != "" && strings.TrimSpace(workerName) != "" {
			return nil, c.TeardownWorkerCoW(ctx, swarmID, workerName)
		}
		if c.trees == nil {
			return nil, errors.New("worktree: path is required")
		}
		return c.trees.Remove(ctx, repo, path, base, force)
	}

	normPath := normalizeCleanAbsPath(trimmedPath)
	var recPtr *CoWWorkspaceRecord
	var rt CoWRuntime
	var pathRT CoWPathTeardownRuntime

	if ent, err := c.cowEntry(true); err == nil && ent != nil {
		ent.mu.Lock()
		rt = ent.runtime
		pathRT = ent.pathRuntime
		for _, rec := range ent.byID {
			if normalizeCleanAbsPath(rec.Path) == normPath {
				cp := rec
				recPtr = &cp
				break
			}
		}
		if recPtr == nil && knownCoW && strings.TrimSpace(swarmID) != "" && strings.TrimSpace(workerName) != "" {
			if wsID, ok := ent.byKey[cowWorkerKey(swarmID, workerName)]; ok {
				if rec, ok := ent.byID[wsID]; ok {
					cp := rec
					recPtr = &cp
				}
			}
		}
		ent.mu.Unlock()
	}

	if pathRT != nil {
		var branch string
		if recPtr != nil {
			branch = recPtr.Branch
		}
		handled, err := pathRT.TeardownCoWPath(ctx, CoWPathTeardownRequest{
			Record:       recPtr,
			RepoRoot:     repo,
			Path:         trimmedPath,
			Branch:       branch,
			CoWRootDir:   c.CoWRootDir(),
			ForceOverlay: knownCoW || recPtr != nil,
		})
		if err != nil {
			return nil, err
		}
		if handled {
			if recPtr != nil {
				c.UnregisterCoWWorkspace(recPtr.ID)
			}
			return nil, nil
		}
	} else {
		slotDir, backend, detected := detectCoWSlotLocal(trimmedPath, c.CoWRootDir())
		if recPtr != nil || knownCoW || detected {
			if recPtr != nil && rt != nil {
				if err := rt.TeardownWorkspace(ctx, recPtr.ID); err != nil {
					return nil, err
				}
			}
			if recPtr != nil {
				if cowRecordExistsOnDisk(*recPtr) {
					if err := teardownCoWRecordLocal(ctx, *recPtr); err != nil {
						return nil, err
					}
				}
				c.UnregisterCoWWorkspace(recPtr.ID)
				return nil, nil
			}
			if err := teardownCoWPathLocal(ctx, repo, trimmedPath, slotDir, backend); err != nil {
				return nil, err
			}
			return nil, nil
		}
	}

	if c.trees == nil {
		return nil, errors.New("worktree manager unavailable")
	}
	return c.trees.Remove(ctx, repo, path, base, force)
}

func normalizeCleanAbsPath(p string) string {
	tr := strings.TrimSpace(p)
	if tr == "" {
		return ""
	}
	cl := filepath.Clean(tr)
	if abs, err := filepath.Abs(cl); err == nil {
		return filepath.Clean(abs)
	}
	return cl
}

func cowSlotDirForRecord(rec CoWWorkspaceRecord) string {
	for _, candidate := range []string{rec.OverlayUpperDir, rec.OverlayWorkDir} {
		if strings.TrimSpace(candidate) != "" {
			return filepath.Dir(filepath.Clean(candidate))
		}
	}
	cleanPath := filepath.Clean(strings.TrimSpace(rec.Path))
	base := filepath.Base(cleanPath)
	if base == "merged" || base == "wt" {
		return filepath.Dir(cleanPath)
	}
	return ""
}

func cowRecordExistsOnDisk(rec CoWWorkspaceRecord) bool {
	if slot := cowSlotDirForRecord(rec); slot != "" {
		if _, err := os.Lstat(slot); err == nil {
			return true
		}
	}
	if p := strings.TrimSpace(rec.Path); p != "" {
		if _, err := os.Lstat(p); err == nil {
			return true
		}
		if mounts, err := worktree.ListMountedOverlays([]string{p}); err == nil {
			cleanP := normalizeCleanAbsPath(p)
			for _, mt := range mounts {
				if normalizeCleanAbsPath(mt.MountPoint) == cleanP {
					return true
				}
			}
		}
	}
	return false
}

func detectCoWSlotLocal(path, cowRootDir string) (slotDir, backend string, ok bool) {
	cleanPath := normalizeCleanAbsPath(path)
	if cleanPath == "" {
		return "", "", false
	}
	base := filepath.Base(cleanPath)
	if base == "merged" || base == "wt" {
		candSlot := filepath.Dir(cleanPath)
		if meta, has := worktree.ReadOverlaySidecar(candSlot); has {
			b := strings.TrimSpace(meta.Backend)
			if b == "" {
				if base == "wt" {
					b = worktree.BackendWorktree
				} else {
					b = worktree.BackendOverlay
				}
			}
			return cmp.Or(strings.TrimSpace(meta.SlotDir), candSlot), b, true
		}
		if cowRootDir != "" {
			slotsRoot := normalizeCleanAbsPath(filepath.Join(cowRootDir, "slots"))
			if rel, rErr := filepath.Rel(slotsRoot, cleanPath); rErr == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				parts := strings.Split(filepath.ToSlash(rel), "/")
				if len(parts) == 2 && (parts[1] == "merged" || parts[1] == "wt") {
					b := worktree.BackendOverlay
					if parts[1] == "wt" {
						b = worktree.BackendWorktree
					}
					return filepath.Join(slotsRoot, parts[0]), b, true
				}
			}
		}
	}
	if mounts, err := worktree.ListMountedOverlays([]string{cleanPath}); err == nil {
		for _, mt := range mounts {
			if normalizeCleanAbsPath(mt.MountPoint) == cleanPath {
				candSlot := ""
				if base == "merged" {
					candSlot = filepath.Dir(cleanPath)
				}
				return candSlot, worktree.BackendOverlay, true
			}
		}
	}
	return "", "", false
}

func teardownCoWRecordLocal(ctx context.Context, rec CoWWorkspaceRecord) error {
	slotDir := cowSlotDirForRecord(rec)
	backend := strings.TrimSpace(rec.Backend)
	if backend == "" && filepath.Base(filepath.Clean(rec.Path)) == "wt" {
		backend = worktree.BackendWorktree
	}
	if backend == worktree.BackendWorktree {
		return teardownFallbackSlotLocal(ctx, rec.RepoRoot, slotDir, rec.Path, rec.Branch)
	}
	return worktree.TeardownOverlayGitWorktree(ctx, worktree.TeardownOverlayWorktreeRequest{
		BaseRepoDir: rec.RepoRoot,
		SlotDir:     slotDir,
		MergedDir:   rec.Path,
		Branch:      rec.Branch,
		GitFlags:    worktree.LocalSafeGitFlags,
	})
}

func teardownCoWPathLocal(ctx context.Context, repoRoot, path, slotDir, backend string) error {
	cleanPath := filepath.Clean(strings.TrimSpace(path))
	if slotDir == "" && cleanPath != "" && (filepath.Base(cleanPath) == "merged" || filepath.Base(cleanPath) == "wt") {
		slotDir = filepath.Dir(cleanPath)
	}
	if slotDir != "" {
		if sidecar, ok := worktree.ReadOverlaySidecar(slotDir); ok {
			repoRoot = cmp.Or(strings.TrimSpace(repoRoot), strings.TrimSpace(sidecar.BaseRepoDir))
			backend = cmp.Or(strings.TrimSpace(sidecar.Backend), backend)
		}
	}
	if backend == "" && filepath.Base(cleanPath) == "wt" {
		backend = worktree.BackendWorktree
	}
	if backend == worktree.BackendWorktree {
		return teardownFallbackSlotLocal(ctx, repoRoot, slotDir, cleanPath, "")
	}
	return worktree.TeardownOverlayGitWorktree(ctx, worktree.TeardownOverlayWorktreeRequest{
		BaseRepoDir: repoRoot,
		SlotDir:     slotDir,
		MergedDir:   cleanPath,
		GitFlags:    worktree.LocalSafeGitFlags,
	})
}

func teardownFallbackSlotLocal(ctx context.Context, repoRoot, slotDir, wtPath, branch string) error {
	var firstErr error
	if wtPath != "" && (slotDir == "" || filepath.Clean(wtPath) != filepath.Join(filepath.Clean(slotDir), "wt")) {
		makeWritableLocal(wtPath)
		if err := os.RemoveAll(wtPath); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if slotDir != "" {
		makeWritableLocal(slotDir)
		if err := os.RemoveAll(slotDir); err != nil && firstErr == nil {
			firstErr = err
		}
		_ = os.Remove(filepath.Dir(slotDir))
	}
	if strings.TrimSpace(repoRoot) != "" && worktree.IsGitRepoDir(repoRoot) {
		if ctx == nil {
			ctx = context.Background()
		}
		args := append(append([]string(nil), worktree.LocalSafeGitFlags...), "worktree", "prune")
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = repoRoot
		_ = cmd.Run()
		if strings.TrimSpace(branch) != "" {
			bArgs := append(append([]string(nil), worktree.LocalSafeGitFlags...), "branch", "-D", "--", strings.TrimSpace(branch))
			bCmd := exec.CommandContext(ctx, "git", bArgs...)
			bCmd.Dir = repoRoot
			_ = bCmd.Run()
		}
	}
	return firstErr
}

func makeWritableLocal(root string) {
	_ = filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err != nil || info == nil || info.Mode()&os.ModeSymlink != 0 {
			return nil
		}
		if info.IsDir() {
			_ = os.Chmod(p, info.Mode().Perm()|0o700)
		} else {
			_ = os.Chmod(p, info.Mode().Perm()|0o600)
		}
		return nil
	})
}
