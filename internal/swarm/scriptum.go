package swarm

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/scriptum"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Scriptum is opt-in. An MCP request can declare workspace_uris, so it must
// never be sufficient by itself to grant the daemon filesystem access.
const EnvScriptumRoot = "NECTERE_SCRIPTUM_ROOT"

type ScriptumRequest struct {
	TaskName     string   `json:"task_name"`
	Path         string   `json:"path"`
	Contributors []string `json:"contributors"`
	Replicated   bool     `json:"replicated"`
	Backend      string   `json:"backend,omitempty"`
	FariID       string   `json:"fari_id"`
	scriptum.Edit
}

type ScriptumResponse struct {
	Backend  string             `json:"backend,omitempty"`
	Action   string             `json:"action"`
	TaskName string             `json:"task_name"`
	Revision string             `json:"revision,omitempty"`
	Draft    *scriptum.Snapshot `json:"draft,omitempty"`
}

type scriptumDraft interface {
	ReadFor(string) scriptum.Snapshot
	Knows(string, string, bool) bool
	Propose(nex.Identity, scriptum.Edit, *scriptum.Citation, bool) (string, error)
	Seal(string, func(string) (nex.Identity, error)) (scriptum.Submission, error)
	ReplaySubmission(scriptum.Submission) (scriptum.Snapshot, error)
	Prepare(string, scriptum.Submission, nex.TaskHandoffV3, string) (*scriptum.Publication, error)
}

type sharedScriptum struct{ *scriptum.Registry }

func (d sharedScriptum) ReadFor(string) scriptum.Snapshot { return d.Read() }

type scriptumSession struct {
	registry            scriptumDraft
	root, path, base    string
	task, taskID, owner string
	ownerID, draftID    string
	generation          uint64
	writers             map[string]string // pinned public ID -> member name
	busy                bool
}

func (s *scriptumSession) close() {
	if s == nil {
		return
	}
	if cluster, ok := s.registry.(interface{ Close() error }); ok {
		if err := cluster.Close(); err != nil {
			log.Printf("[swarm] close Scriptum replicas: %v", err)
		}
	}
}

// A session doing work outside ls.mu is closed by the returning operation.
func (ls *liveSwarm) detachScriptumLocked() *scriptumSession {
	s := ls.scriptum
	ls.scriptum = nil
	cleanupScriptumSyncState(ls)
	if !ls.active.Load() && ls.dir != "" {
		removeScriptumDraftFile(ls.swarmID, ls.dir)
	}
	if s != nil && s.busy {
		return nil
	}
	return s
}

// An ordinary work report cannot substitute a hand-written success payload
// for a live draft. Failures and unrelated task generations remain reportable.
func (ls *liveSwarm) matchesScriptumLocked(t *TaskRecord, submitted *scriptumSession) bool {
	s := ls.scriptum
	if s == nil || s.taskID != t.TaskID || s.generation != t.Generation {
		return submitted == nil
	}
	return submitted == s
}

func scriptumRoot(uris []string) (string, error) {
	raw := os.Getenv(EnvScriptumRoot)
	var allowed []string
	for _, entry := range filepath.SplitList(raw) {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		clean := filepath.Clean(entry)
		if !filepath.IsAbs(clean) || clean == "/" {
			return "", fmt.Errorf("scriptum: set %s to absolute checkout directory path(s) on the daemon", EnvScriptumRoot)
		}
		allowed = append(allowed, clean)
	}
	if len(allowed) == 0 {
		return "", fmt.Errorf("scriptum: set %s to the absolute checkout directory on the daemon", EnvScriptumRoot)
	}
	for _, uri := range uris {
		norm := normalizeSingleWorkspaceURI(uri)
		if norm != "" && slices.Contains(allowed, norm) {
			return norm, nil
		}
	}
	return "", errors.New("scriptum: swarm workspace does not match the configured checkout")
}

func (m *Manager) openScriptumLocked(ls *liveSwarm, t *TaskRecord, req ScriptumRequest) (*scriptumSession, error) {
	if ls.scriptum != nil {
		return nil, errors.New("scriptum: apply or discard the current draft first")
	}
	if req.Backend != "" && req.Backend != "codex" {
		return nil, errors.New("scriptum: unknown backend")
	}
	if req.Backend == "codex" && req.Replicated {
		return nil, errors.New("scriptum: choose backend=codex or replicated=true")
	}
	if req.Replicated && (len(req.Contributors) < 1 || len(req.Contributors) > 2) {
		return nil, errors.New("scriptum: replicated drafts require 1 or 2 contributors in addition to the leased worker")
	}
	if len(t.RequiredWitnesses) == 0 {
		return nil, errors.New("scriptum: an independent witness is required")
	}
	if !slices.Equal(t.Outputs, []string{"patch", "scriptum"}) || taskMethod(t).slot != "" {
		return nil, errors.New("scriptum: declare task outputs [patch, scriptum]")
	}
	root, err := scriptumRoot(ls.aggregate.WorkspaceURIs())
	if err != nil {
		return nil, err
	}
	clean, glob, err := SanitizePathPattern(req.Path)
	if err != nil || glob || clean != req.Path || t.ReadOnly || len(t.OwnedPaths) == 0 || !PathCoveredByEnvelope(req.Path, t.OwnedPaths) {
		return nil, errors.New("scriptum: file outside task owned_paths")
	}
	if !slices.ContainsFunc(m.pathIndex.MatchPath(root, req.Path), func(l ActivePathLease) bool {
		return l.SwarmID == ls.swarmID && l.TaskName == t.Name && l.Assignee == t.Assignee && l.Mode == "write" && !l.Pending
	}) {
		return nil, errors.New("scriptum: task needs the active local write lease")
	}
	s := &scriptumSession{root: root, path: req.Path, task: t.Name, taskID: t.TaskID, owner: t.Assignee, generation: t.Generation, writers: make(map[string]string)}
	var pins []nex.Public
	for _, name := range append([]string{t.Assignee}, req.Contributors...) {
		member := ls.aggregate.Member(name)
		if member == nil || member.State == MemberStateKilled || member.Role != RoleWorker || memberBypassesLocalPathIndex(member) || slices.Contains(t.RequiredWitnesses, name) {
			return nil, fmt.Errorf("scriptum: %q must be a local worker distinct from the witnesses", name)
		}
		pub, ok, err := ls.vault.PublicKey(name)
		if err != nil || !ok || pub.ID() != member.PublicID || s.writers[pub.ID()] != "" {
			return nil, fmt.Errorf("scriptum: missing or duplicate worker key for %q", name)
		}
		s.writers[pub.ID()] = name
		pins = append(pins, pub)
	}
	if pins[0].ID() != t.Lease.WorkerID {
		return nil, errors.New("scriptum: lease worker changed")
	}
	base, err := scriptum.ReadBase(root, req.Path)
	if err != nil {
		return nil, err
	}
	s.base = base
	s.ownerID = pins[0].ID()
	if req.Backend == "codex" {
		// RingPlan pins one specific independent approval. Nexum still
		// enforces every additional witness required by the task.
		name := t.RequiredWitnesses[0]
		member := ls.aggregate.Member(name)
		witness, ok, keyErr := ls.vault.PublicKey(name)
		if keyErr != nil || !ok || member == nil || member.State == MemberStateKilled || witness.ID() != member.PublicID {
			return nil, errors.New("scriptum: Codex needs a pinned independent witness")
		}
		s.registry, err = scriptum.NewCodexDraft(req.Path, base, t.TaskID, t.Generation, pins, witness)
	} else if req.Replicated {
		s.registry, err = scriptum.NewCluster(req.Path, base, t.TaskID, t.Generation, pins)
	} else {
		var registry *scriptum.Registry
		registry, err = scriptum.New(req.Path, base, t.TaskID, t.Generation, pins)
		s.registry = sharedScriptum{registry}
	}
	if err != nil {
		return nil, err
	}
	s.draftID = s.registry.ReadFor(s.ownerID).Revision
	ls.scriptum = s
	return s, nil
}

// Read the exact submitted bytes without relying on the proof metadata cache.
func scriptumArtifacts(arts *ArtifactStore, t *TaskRecord) (scriptum.Submission, error) {
	var sub scriptum.Submission
	for slot, out := range map[string]*string{"patch": &sub.Patch, "scriptum": &sub.Evidence} {
		ref := t.Artifacts[slot]
		if ref.Size == 0 || ref.Size > MaxOutcomePatchBytes {
			return sub, fmt.Errorf("scriptum: invalid %s artifact size", slot)
		}
		raw, err := arts.GetVerified(ref)
		if err != nil {
			return sub, fmt.Errorf("scriptum: read %s: %w", slot, err)
		}
		*out = string(raw)
	}
	return sub, nil
}

func (s *scriptumSession) prepare(ls *liveSwarm, vault *KeyVault, arts *ArtifactStore, t *TaskRecord, revision string) (*scriptum.Publication, error) {
	sub, err := scriptumArtifacts(arts, t)
	if err != nil {
		return nil, err
	}
	if t.Result == nil || t.Result.Head == "" {
		return nil, errors.New("scriptum: accepted task result required")
	}
	claim, ok := vault.ClaimV3(taskResultProtocolID(t))
	if !ok {
		return nil, errors.New("scriptum: missing signed V3 claim")
	}
	stores, _, release, err := ls.residency.Acquire()
	if err != nil {
		return nil, err
	}
	handoff, err := stores.Coordination.ExportHandoffV3(claim, t.Result.Head, nex.TrustedSoDContextV3{RequireCausalSoD: claim.RequireCausalSoD})
	release()
	if err != nil {
		return nil, err
	}
	return s.registry.Prepare(revision, sub, handoff, t.ResultHash)
}

// Only invoke while holding ls.mu. Keep other draft mutations out while
// releasing the swarm lock for verification, artifact I/O and report delivery.
func (s *scriptumSession) outsideLock(ls *liveSwarm, work func() error) error {
	s.busy = true
	ls.mu.Unlock()
	defer func() {
		ls.mu.Lock()
		s.busy = false
	}()
	return work()
}

// Scriptum keeps one draft per live swarm. Only the leased integrator reports
// work. An invitation permits proposals, never direct checkout writes.
func (m *Manager) Scriptum(ctx context.Context, swarmID, callerConvID, action string, req ScriptumRequest) (*ScriptumResponse, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	if err := m.syncScriptumSession(ls); err != nil {
		return nil, err
	}
	ls.mu.Lock()
	s := ls.scriptum
	removePersisted := false
	defer func() {
		// If shutdown detached our busy session, the operation has now
		// finished. Release its resources without holding the swarm lock.
		detached := s != nil && s != ls.scriptum
		if detached {
			ls.closeFariLocked(s.draftID)
		}
		ls.mu.Unlock()
		if detached {
			s.close()
		}
		if removePersisted {
			removeScriptumDraftFile(ls.swarmID, ls.dir)
		}
	}()
	mem := ls.aggregate.Member(caller)
	if m.closing.Load() || !ls.active.Load() || mem == nil || mem.ConversationID != callerConvID || mem.State == MemberStateKilled {
		return nil, errors.New("scriptum: active swarm membership required")
	}
	coord := mem.Role == RoleCoordinator && ls.aggregate.CoordinatorConvID() == callerConvID
	if (action == "scriptum_open" || action == "scriptum_apply" || action == "scriptum_discard") && !coord {
		return nil, errors.New("scriptum: coordinator required")
	}
	res := &ScriptumResponse{Action: action, TaskName: req.TaskName}
	if s != nil {
		if _, ok := s.registry.(*scriptum.CodexDraft); ok {
			res.Backend = "codex"
		}
	}
	if action != "scriptum_open" && (s == nil || s.task != req.TaskName) {
		return nil, errors.New("scriptum: no open draft for this task")
	}
	if s != nil && s.busy {
		return nil, errors.New("scriptum: operation in progress")
	}
	if action == "scriptum_discard" {
		ls.scriptum = nil
		removePersisted = true
		return res, nil
	}
	t := ls.aggregate.Task(req.TaskName)
	if t == nil || ls.aggregate.TaskOperationToken(req.TaskName) != 0 {
		return nil, errors.New("scriptum: missing or busy task")
	}
	if action != "scriptum_read" && action != "scriptum_apply" && (t.Status != TaskStatusActive || t.Lease == nil || t.Lease.Generation != t.Generation) {
		return nil, errors.New("scriptum: active task lease required")
	}
	if action == "scriptum_open" {
		s, err = m.openScriptumLocked(ls, t, req)
		if err != nil {
			return nil, err
		}
		snap, expErr := s.exportPersisted(ls.swarmID)
		if expErr != nil {
			ls.scriptum = nil
			return nil, expErr
		}
		if pErr := s.outsideLock(ls, func() error {
			return m.persistScriptumSnapshot(ls, snap)
		}); pErr != nil {
			if ls.scriptum == s {
				ls.scriptum = nil
			}
			if !ls.active.Load() || ls.scriptum == nil {
				removePersisted = true
			}
			return nil, pErr
		}
		if ls.scriptum != s || !ls.active.Load() || m.closing.Load() {
			if ls.scriptum == s {
				ls.scriptum = nil
			}
			if !ls.active.Load() || ls.scriptum == nil {
				removePersisted = true
			}
			return nil, errors.New("scriptum: swarm closed during open")
		}
		res.Backend = req.Backend
	}
	if t.TaskID != s.taskID || t.Generation != s.generation || t.Assignee != s.owner {
		return nil, errors.New("scriptum: task generation changed, discard this draft")
	}
	invited := s.writers[mem.PublicID] == caller && mem.Role == RoleWorker && !slices.Contains(t.RequiredWitnesses, caller)
	switch action {
	case "scriptum_open", "scriptum_read":
		if !coord && !invited && !slices.Contains(t.RequiredWitnesses, caller) {
			return nil, errors.New("scriptum: caller is not a participant")
		}
		arts := ls.artifacts
		var v scriptum.Snapshot
		if t.Status == TaskStatusReported || t.Status == TaskStatusReviewed || t.Status == TaskStatusAccepted {
			err = s.outsideLock(ls, func() error {
				sub, err := scriptumArtifacts(arts, t)
				if err != nil {
					return err
				}
				v, err = s.registry.ReplaySubmission(sub)
				return err
			})
			if err != nil {
				return nil, err
			}
		} else {
			id := s.ownerID
			if invited {
				id = mem.PublicID
			}
			v = s.registry.ReadFor(id)
		}
		res.Revision, res.Draft = v.Revision, &v
	case "scriptum_edit", "scriptum_resolve":
		if !invited {
			return nil, errors.New("scriptum: invited worker required")
		}
		key, pub, ok, err := ls.vault.Identity(caller)
		if err != nil || !ok || pub.ID() != mem.PublicID {
			return nil, errors.New("scriptum: worker key changed")
		}
		resolve := action == "scriptum_resolve"
		if resolve && caller != s.owner {
			return nil, errors.New("scriptum: only the leased worker can resolve conflicts")
		}
		if _, ok := s.registry.(*scriptum.Cluster); resolve && !ok {
			return nil, errors.New("scriptum: resolve requires a replicated draft")
		}
		var ref *scriptum.Citation
		if req.FariID != "" {
			ref, err = ls.citeFariLocked(s, mem.PublicID, &req, resolve)
			if err != nil {
				return nil, err
			}
		}
		var prevSnap persistedScriptumDraft
		hasPrev := false
		if durable, _ := scriptumDurableFromEnv(); durable && ls.dir != "" && len(m.vaultKey) > 0 {
			if prev, pErr := s.exportPersisted(ls.swarmID); pErr == nil {
				prevSnap, hasPrev = prev, true
			}
		}
		res.Revision, err = s.registry.Propose(key, req.Edit, ref, resolve)
		if err != nil {
			return nil, err
		}
		snap, expErr := s.exportPersisted(ls.swarmID)
		if expErr != nil {
			return nil, expErr
		}
		if pErr := s.outsideLock(ls, func() error {
			return m.persistScriptumSnapshot(ls, snap)
		}); pErr != nil {
			if !ls.active.Load() {
				removePersisted = true
			}
			if hasPrev && ls.scriptum == s {
				if rolledReg, rErr := restoreScriptumRegistry(prevSnap); rErr == nil {
					oldReg := s.registry
					s.registry = rolledReg
					if cl, ok := oldReg.(interface{ Close() error }); ok {
						_ = cl.Close()
					}
				}
			}
			return nil, pErr
		}
		if !ls.active.Load() {
			removePersisted = true
			return nil, errors.New("scriptum: swarm ended during edit")
		}
	case "scriptum_sync":
		if !coord && !invited {
			return nil, errors.New("scriptum: only the coordinator or an invited worker can sync")
		}
		cluster, ok := s.registry.(interface {
			Sync(context.Context) (scriptum.Snapshot, error)
		})
		if !ok {
			return nil, errors.New("scriptum: sync requires a replicated draft")
		}
		var view scriptum.Snapshot
		err = s.outsideLock(ls, func() error {
			var err error
			view, err = cluster.Sync(ctx)
			if err != nil {
				return err
			}
			snap, expErr := s.exportPersisted(ls.swarmID)
			if expErr != nil {
				return expErr
			}
			return m.persistScriptumSnapshot(ls, snap)
		})
		if err != nil {
			return nil, err
		}
		current := ls.aggregate.Task(s.task)
		if s != ls.scriptum || !ls.active.Load() || current == nil || current.Status != TaskStatusActive ||
			current.TaskID != s.taskID || current.Generation != s.generation || current.Lease == nil ||
			current.Lease.WorkerID != s.ownerID || current.Lease.Generation != s.generation {
			return nil, errors.New("scriptum: lease changed during sync")
		}
		res.Revision, res.Draft = view.Revision, &view
	case "scriptum_report":
		if !invited || caller != s.owner {
			return nil, errors.New("scriptum: only the leased worker can report")
		}
		vault := ls.vault
		err = s.outsideLock(ls, func() error {
			sub, err := s.registry.Seal(req.Revision, func(id string) (nex.Identity, error) {
				key, pub, ok, err := vault.Identity(s.writers[id])
				if err != nil || !ok || pub.ID() != id {
					return nex.Identity{}, errors.New("scriptum: worker key changed")
				}
				return key, nil
			})
			if err != nil {
				return err
			}
			_, err = m.reportWorkWithExpectedGen(ReportWorkRequest{
				scriptum: s,
				SwarmID:  ls.swarmID, CallerConvID: callerConvID, TaskName: t.Name,
				Slot: "patch", Content: sub.Patch, MediaType: "text/plain",
				AdditionalSlots: map[string]string{"scriptum": sub.Evidence},
				Summary:         "Scriptum " + s.path + " at " + req.Revision,
			}, s.generation)
			if err != nil {
				return err
			}
			if snap, expErr := s.exportPersisted(ls.swarmID); expErr == nil {
				_ = m.persistScriptumSnapshot(ls, snap)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		res.Revision = req.Revision
	case "scriptum_apply":
		if t.Status != TaskStatusAccepted || t.Result == nil {
			return nil, errors.New("scriptum: accepted task required")
		}
		vault, arts := ls.vault, ls.artifacts
		var publication *scriptum.Publication
		err = s.outsideLock(ls, func() error {
			var err error
			publication, err = s.prepare(ls, vault, arts, t, req.Revision)
			return err
		})
		if err != nil {
			return nil, err
		}
		current := ls.aggregate.Task(t.Name)
		root, err := scriptumRoot(ls.aggregate.WorkspaceURIs())
		if err != nil || s.root != root || !ls.active.Load() || s != ls.scriptum || current == nil || current.Status != TaskStatusAccepted ||
			current.Generation != s.generation || current.ResultHash != t.ResultHash || ls.aggregate.CoordinatorConvID() != callerConvID {
			return nil, errors.New("scriptum: workspace or acceptance changed during verification")
		}
		// Settlement releases the task lease. Acquire the file again before
		// publishing so other workers and swarms keep their normal protection.
		lease := ls.buildPathLeaseReqLocked(t, t.Assignee)
		lease.OwnedPaths, lease.ReadPaths = []string{s.path}, nil
		conflict, err := m.pathIndex.TryAcquire(ls.aggregate.WorkspaceURIs(), lease)
		if err != nil {
			return nil, err
		}
		if conflict != nil {
			m.pathIndex.ReleaseTask(ls.swarmID, t.Name)
			return nil, fmt.Errorf("scriptum: path leased by task %q", conflict.TaskName)
		}
		err = publication.Materialize(root)
		affected := m.pathIndex.ReleaseTask(ls.swarmID, t.Name)
		m.scheduleDrainWaitingPathsAndDispatch(affected)
		if err != nil {
			return nil, err
		}
		ls.scriptum = nil
		removePersisted = true
		res.Revision = req.Revision
	default:
		return nil, errors.New("scriptum: unknown action")
	}
	return res, nil
}
