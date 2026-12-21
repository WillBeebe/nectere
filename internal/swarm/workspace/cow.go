package workspace

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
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

type coordinatorCoWEntry struct {
	mu      sync.Mutex
	runtime CoWRuntime
	byID    map[string]CoWWorkspaceRecord
	byKey   map[string]string // "swarmID\x00workerName" -> wsID
}

var coordinatorCoWRegistry sync.Map // *Coordinator -> *coordinatorCoWEntry

func cowWorkerKey(swarmID, workerName string) string {
	return strings.TrimSpace(swarmID) + "\x00" + strings.TrimSpace(workerName)
}

func (c *Coordinator) cowEntry(create bool) (*coordinatorCoWEntry, error) {
	if c == nil {
		return nil, errors.New("workspace: coordinator is nil")
	}
	if raw, ok := coordinatorCoWRegistry.Load(c); ok {
		return raw.(*coordinatorCoWEntry), nil
	}
	if !create {
		return nil, nil
	}
	ent := &coordinatorCoWEntry{
		byID:  make(map[string]CoWWorkspaceRecord),
		byKey: make(map[string]string),
	}
	actual, _ := coordinatorCoWRegistry.LoadOrStore(c, ent)
	return actual.(*coordinatorCoWEntry), nil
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
		}
		ent.byKey[key] = rec.ID
	}
	ent.byID[rec.ID] = rec
	ent.mu.Unlock()

	if wtInfo := rec.WorktreeInfo(); wtInfo != nil {
		c.RegisterWorktreeWorkspace(rec.SwarmID, wtInfo)
	}
	return nil
}

// LookupCoWWorkspace returns the active local CoW workspace record for
// (swarmID, workerName), if registered.
func (c *Coordinator) LookupCoWWorkspace(swarmID, workerName string) (CoWWorkspaceRecord, bool) {
	ent, err := c.cowEntry(false)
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
	ent, err := c.cowEntry(false)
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
	ent, err := c.cowEntry(false)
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
	ent, err := c.cowEntry(false)
	if err != nil || ent == nil {
		return CoWWorkspaceRecord{}, false
	}
	id := strings.TrimSpace(wsID)
	ent.mu.Lock()
	defer ent.mu.Unlock()
	rec, ok := ent.byID[id]
	if !ok {
		return CoWWorkspaceRecord{}, false
	}
	delete(ent.byID, id)
	if rec.SwarmID != "" && rec.WorkerName != "" {
		key := cowWorkerKey(rec.SwarmID, rec.WorkerName)
		if ent.byKey[key] == id {
			delete(ent.byKey, key)
		}
	}
	return rec, true
}

// TeardownCoW unregisters wsID and delegates physical unmount/removal to the
// attached CoWRuntime (if any).
func (c *Coordinator) TeardownCoW(ctx context.Context, wsID string) error {
	id := strings.TrimSpace(wsID)
	if c == nil || id == "" {
		return nil
	}
	ent, err := c.cowEntry(false)
	if err != nil || ent == nil {
		return nil
	}
	c.UnregisterCoWWorkspace(id)
	ent.mu.Lock()
	rt := ent.runtime
	ent.mu.Unlock()
	if rt == nil {
		return nil
	}
	return rt.TeardownWorkspace(ctx, id)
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
	ent, err := c.cowEntry(false)
	if err != nil || ent == nil {
		return nil
	}
	ent.mu.Lock()
	rt := ent.runtime
	for wsID, rec := range ent.byID {
		if rec.SwarmID != id {
			continue
		}
		delete(ent.byID, wsID)
		if rec.WorkerName != "" {
			key := cowWorkerKey(rec.SwarmID, rec.WorkerName)
			if ent.byKey[key] == wsID {
				delete(ent.byKey, key)
			}
		}
	}
	ent.mu.Unlock()
	if rt == nil {
		return nil
	}
	return rt.TeardownSwarm(ctx, id)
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
	ent.runtime = nil
	ent.byID = nil
	ent.byKey = nil
	ent.mu.Unlock()
	if rt == nil {
		return nil
	}
	if err := rt.Close(ctx); err != nil {
		return fmt.Errorf("workspace/cow: close: %w", err)
	}
	return nil
}
