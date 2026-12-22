package swarm

import (
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/scriptum"
)

// EnvScriptumDurable controls whether an active local Scriptum draft persists
// encrypted across daemon restarts. Unset or 1 keeps it on disk (default);
// 0 keeps Scriptum drafts strictly in memory.
const EnvScriptumDurable = "NECTERE_SCRIPTUM_DURABLE"

const (
	scriptumDraftVersion  = 1
	scriptumDraftDomain   = "nectere/scriptum-draft/v1"
	scriptumDraftFile     = "scriptum-draft.aead"
	scriptumDraftRejected = ".rejected"
)

type scriptumSyncState struct {
	mu     sync.Mutex
	synced bool
}

var (
	scriptumDurableMu sync.Mutex
	scriptumSyncMap   = make(map[*liveSwarm]*scriptumSyncState)
)

func scriptumSyncFor(ls *liveSwarm) *scriptumSyncState {
	scriptumDurableMu.Lock()
	defer scriptumDurableMu.Unlock()
	st := scriptumSyncMap[ls]
	if st == nil {
		st = &scriptumSyncState{}
		scriptumSyncMap[ls] = st
	}
	return st
}

func cleanupScriptumSyncState(ls *liveSwarm) {
	scriptumDurableMu.Lock()
	delete(scriptumSyncMap, ls)
	scriptumDurableMu.Unlock()
}

func scriptumDurableFromEnv() (bool, error) {
	switch strings.TrimSpace(os.Getenv(EnvScriptumDurable)) {
	case "", "1":
		return true, nil
	case "0":
		return false, nil
	default:
		return false, fmt.Errorf("%s must be 0 or 1", EnvScriptumDurable)
	}
}

func scriptumDraftAEAD(vaultKey []byte, swarmID string) (cipher.AEAD, error) {
	key, err := hkdf.Key(sha256.New, vaultKey, nil, scriptumDraftDomain+":"+swarmID, 32)
	if err != nil {
		return nil, err
	}
	defer clear(key)
	return getOrNewVaultAEAD(key)
}

func scriptumDraftAAD(swarmID string) []byte {
	return []byte(fmt.Sprintf("%s:%d:%s", scriptumDraftDomain, len(swarmID), swarmID))
}

func scriptumDraftPath(dir string) string {
	return filepath.Join(dir, scriptumDraftFile)
}

type persistedScriptumDraft struct {
	Version    int                       `json:"version"`
	SwarmID    string                    `json:"swarm_id"`
	Mode       string                    `json:"mode"` // "shared", "replicated", or "codex"
	Root       string                    `json:"root"`
	Path       string                    `json:"path"`
	Base       string                    `json:"base"`
	Task       string                    `json:"task"`
	TaskID     string                    `json:"task_id"`
	Owner      string                    `json:"owner"`
	OwnerID    string                    `json:"owner_id"`
	DraftID    string                    `json:"draft_id"`
	Generation uint64                    `json:"generation"`
	Writers    map[string]string         `json:"writers"` // pinned pubID -> member name
	Shared     *scriptum.RegistryState   `json:"shared,omitempty"`
	Replicated *scriptum.ClusterState    `json:"replicated,omitempty"`
	Codex      *scriptum.CodexDraftState `json:"codex,omitempty"`
}

func (s *scriptumSession) exportPersisted(swarmID string) (persistedScriptumDraft, error) {
	snap := persistedScriptumDraft{
		Version:    scriptumDraftVersion,
		SwarmID:    swarmID,
		Root:       s.root,
		Path:       s.path,
		Base:       s.base,
		Task:       s.task,
		TaskID:     s.taskID,
		Owner:      s.owner,
		OwnerID:    s.ownerID,
		DraftID:    s.draftID,
		Generation: s.generation,
		Writers:    maps.Clone(s.writers),
	}
	switch r := s.registry.(type) {
	case sharedScriptum:
		st := r.ExportState()
		snap.Mode = "shared"
		snap.Shared = &st
	case *scriptum.Cluster:
		st, err := r.ExportState()
		if err != nil {
			return persistedScriptumDraft{}, err
		}
		snap.Mode = "replicated"
		snap.Replicated = &st
	case *scriptum.CodexDraft:
		st, err := r.ExportState()
		if err != nil {
			return persistedScriptumDraft{}, err
		}
		snap.Mode = "codex"
		snap.Codex = &st
	default:
		return persistedScriptumDraft{}, errors.New("scriptum: unsupported draft backend")
	}
	return snap, nil
}

func (m *Manager) persistScriptumSnapshot(ls *liveSwarm, snap persistedScriptumDraft) error {
	durable, err := scriptumDurableFromEnv()
	if err != nil {
		return err
	}
	if !durable || ls.dir == "" || len(m.vaultKey) == 0 {
		return nil
	}
	if m.closing.Load() || !ls.active.Load() {
		return errors.New("scriptum: swarm closed")
	}
	aead, err := scriptumDraftAEAD(m.vaultKey, ls.swarmID)
	if err != nil {
		return fmt.Errorf("scriptum: durable key: %w", err)
	}
	path := scriptumDraftPath(ls.dir)
	if err := writeSealedVaultJSON(aead, nil, scriptumDraftAAD(ls.swarmID), path, snap); err != nil {
		return fmt.Errorf("scriptum: persist draft: %w", err)
	}
	return syncFariDir(ls.dir)
}

func removeScriptumDraftFile(swarmID, dir string) {
	if dir == "" {
		return
	}
	path := scriptumDraftPath(dir)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("[swarm] scriptum: remove stored draft of swarm %s: %v", swarmID, err)
		return
	}
	_ = syncFariDir(dir)
}

func quarantineScriptumFile(swarmID, path string, reason error) {
	if renameErr := os.Rename(path, path+scriptumDraftRejected); renameErr != nil {
		_ = os.Remove(path)
	}
	log.Printf("[swarm] scriptum: stored draft of swarm %s was not restored and is set aside: %v", swarmID, reason)
}

// syncScriptumSession restores an encrypted Scriptum draft once per live swarm
// after daemon restart. Caller must NOT hold ls.mu.
func (m *Manager) syncScriptumSession(ls *liveSwarm) error {
	st := scriptumSyncFor(ls)
	st.mu.Lock()
	defer st.mu.Unlock()
	durable, err := scriptumDurableFromEnv()
	if err != nil {
		return err
	}
	if !durable {
		if ls.dir != "" {
			removeScriptumDraftFile(ls.swarmID, ls.dir)
		}
		st.synced = true
		return nil
	}
	if st.synced || ls.dir == "" || len(m.vaultKey) == 0 || m.closing.Load() || !ls.active.Load() {
		return nil
	}
	path := scriptumDraftPath(ls.dir)
	aead, err := scriptumDraftAEAD(m.vaultKey, ls.swarmID)
	if err != nil {
		return fmt.Errorf("scriptum: durable key: %w", err)
	}
	var snap persistedScriptumDraft
	found, err := readSealedVaultJSON(aead, nil, scriptumDraftAAD(ls.swarmID), path, &snap)
	if err != nil {
		quarantineScriptumFile(ls.swarmID, path, err)
		st.synced = true
		return nil
	}
	if !found {
		st.synced = true
		return nil
	}
	restored, restoreErr := m.restoreScriptumSession(ls, snap)
	if restoreErr != nil {
		quarantineScriptumFile(ls.swarmID, path, restoreErr)
		st.synced = true
		return nil
	}
	ls.mu.Lock()
	if !ls.active.Load() || m.closing.Load() || ls.scriptum != nil {
		ls.mu.Unlock()
		restored.close()
		st.synced = true
		return nil
	}
	ls.scriptum = restored
	ls.mu.Unlock()
	st.synced = true
	log.Printf("[swarm] scriptum: restored %s draft for task %q (gen %d) of swarm %s", snap.Mode, restored.task, restored.generation, ls.swarmID)
	return nil
}

func (m *Manager) restoreScriptumSession(ls *liveSwarm, snap persistedScriptumDraft) (*scriptumSession, error) {
	if snap.Version != scriptumDraftVersion || snap.SwarmID != ls.swarmID || snap.Task == "" || snap.TaskID == "" || snap.Owner == "" || snap.OwnerID == "" || snap.DraftID == "" || snap.Generation == 0 || len(snap.Writers) == 0 {
		return nil, errors.New("invalid scriptum draft header")
	}
	ls.mu.RLock()
	t := ls.aggregate.Task(snap.Task)
	if t == nil || t.TaskID != snap.TaskID {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("task %q missing or ID changed", snap.Task)
	}
	for pubID, name := range snap.Writers {
		mem := ls.aggregate.Member(name)
		if mem == nil || mem.State == MemberStateKilled || mem.Role != RoleWorker || mem.PublicID != pubID {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("writer %q missing or identity changed", name)
		}
		pub, ok, err := ls.vault.PublicKey(name)
		if err != nil || !ok || pub.ID() != pubID {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("writer %q vault key mismatch", name)
		}
	}
	ls.mu.RUnlock()

	reg, err := restoreScriptumRegistry(snap)
	if err != nil {
		return nil, err
	}

	return &scriptumSession{
		registry:   reg,
		root:       snap.Root,
		path:       snap.Path,
		base:       snap.Base,
		task:       snap.Task,
		taskID:     snap.TaskID,
		owner:      snap.Owner,
		ownerID:    snap.OwnerID,
		draftID:    snap.DraftID,
		generation: snap.Generation,
		writers:    maps.Clone(snap.Writers),
	}, nil
}

func restoreScriptumRegistry(snap persistedScriptumDraft) (scriptumDraft, error) {
	switch snap.Mode {
	case "shared":
		if snap.Shared == nil {
			return nil, errors.New("missing shared registry state")
		}
		r, err := scriptum.RestoreRegistry(*snap.Shared, snap.Base)
		if err != nil {
			return nil, err
		}
		return sharedScriptum{r}, nil
	case "replicated":
		if snap.Replicated == nil {
			return nil, errors.New("missing replicated cluster state")
		}
		return scriptum.RestoreCluster(*snap.Replicated, snap.Base)
	case "codex":
		if snap.Codex == nil {
			return nil, errors.New("missing codex draft state")
		}
		return scriptum.RestoreCodexDraft(*snap.Codex, snap.Base)
	default:
		return nil, fmt.Errorf("unknown scriptum draft mode %q", snap.Mode)
	}
}
