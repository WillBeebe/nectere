package claude

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/harness"
)

const claudeSessionsSubdir = "claude-sessions"

// persistedSessionMeta stores non-secret session security and resume metadata
// under <DataDir>/claude-sessions/<slug>.json so daemon restarts rehydrate
// exact readOnly/scopedMember/started flags instead of escalating privileges.
type persistedSessionMeta struct {
	ID             string `json:"id"`
	CLISessionID   string `json:"cli_session_id,omitempty"`
	AgentName      string `json:"agent_name,omitempty"`
	Model          string `json:"model,omitempty"`
	WorkDir        string `json:"work_dir,omitempty"`
	ReadOnly       bool   `json:"read_only"`
	RemoteOnly     bool   `json:"remote_only,omitempty"`
	ScopedMember   bool   `json:"scoped_member"`
	FariScope      string `json:"fari_scope,omitempty"`
	SwarmID        string `json:"swarm_id,omitempty"`
	MemberName     string `json:"member_name,omitempty"`
	Started        bool   `json:"started,omitempty"`
	TranscriptPath string `json:"transcript_path,omitempty"`
	ParentID       string `json:"parent_id,omitempty"`
	RootID         string `json:"root_id,omitempty"`
	ForkFromID     string `json:"fork_from_id,omitempty"`
	ForkPending    bool   `json:"fork_pending,omitempty"`
}

func (st *sessionState) toPersistedMeta() persistedSessionMeta {
	return persistedSessionMeta{
		ID:             st.id,
		CLISessionID:   st.cliSessionID,
		AgentName:      st.agentName,
		Model:          st.model,
		WorkDir:        st.workDir,
		ReadOnly:       st.readOnly,
		RemoteOnly:     st.remoteOnly,
		ScopedMember:   st.scopedMember,
		FariScope:      st.fariScope,
		SwarmID:        st.swarmID,
		MemberName:     st.memberName,
		Started:        st.started,
		TranscriptPath: st.transcriptPath,
		ParentID:       st.parentID,
		RootID:         st.rootID,
		ForkFromID:     st.forkFromID,
		ForkPending:    st.forkPending,
	}
}

func (d *Driver) sessionMetaRoot() string {
	base := strings.TrimSpace(d.cfg.DataDir)
	if base == "" {
		base = strings.TrimSpace(d.cfg.PluginDataDir)
	}
	if base == "" {
		return ""
	}
	return filepath.Join(filepath.Clean(base), claudeSessionsSubdir)
}

// saveSessionMeta persists non-secret session metadata atomically off-lock.
// When neither DataDir nor PluginDataDir is configured, persistence is a no-op
// so tests without a data directory never write outside their temp dir.
func (d *Driver) saveSessionMeta(meta persistedSessionMeta) {
	if d == nil || strings.TrimSpace(meta.ID) == "" {
		return
	}
	root := d.sessionMetaRoot()
	if root == "" {
		return
	}
	if err := harness.EnsurePrivateDir(root, claudeSessionsSubdir); err != nil {
		return
	}
	target := filepath.Join(root, harness.SafeWorkerDirSlug(meta.ID)+".json")
	_ = harness.WritePrivateJSONAtomic(target, meta)
}

func (d *Driver) loadSessionMeta(sessionID string) (*persistedSessionMeta, bool) {
	if d == nil || strings.TrimSpace(sessionID) == "" {
		return nil, false
	}
	root := d.sessionMetaRoot()
	if root == "" {
		return nil, false
	}
	rInfo, err := os.Lstat(root)
	if err != nil || rInfo.Mode()&os.ModeSymlink != 0 || !rInfo.IsDir() {
		return nil, false
	}
	target := filepath.Join(root, harness.SafeWorkerDirSlug(sessionID)+".json")
	info, err := os.Lstat(target)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, false
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		return nil, false
	}
	var meta persistedSessionMeta
	if err := json.Unmarshal(raw, &meta); err != nil || meta.ID != sessionID {
		return nil, false
	}
	return &meta, true
}

// ensureSessionForSend guarantees d.sessions[convID] exists before a turn starts.
// If convID is not yet in memory (for example after a daemon restart), it loads
// persisted session security metadata off-lock or fails closed (readOnly=true,
// scopedMember=true), and marks started=true when an on-disk transcript exists
// so the CLI resumes with --resume rather than --session-id.
func (d *Driver) ensureSessionForSend(convID string) {
	d.mu.Lock()
	_, exists := d.sessions[convID]
	d.mu.Unlock()
	if exists {
		return
	}

	meta, hasMeta := d.loadSessionMeta(convID)
	cliHint := convID
	if hasMeta && strings.TrimSpace(meta.CLISessionID) != "" {
		cliHint = strings.TrimSpace(meta.CLISessionID)
	}
	foundTranscript := d.findTranscriptFile(convID, cliHint)

	d.mu.Lock()
	if d.sessions == nil {
		d.sessions = make(map[string]*sessionState)
	}
	if _, already := d.sessions[convID]; !already {
		st := &sessionState{
			id:             convID,
			cliSessionID:   convID,
			status:         "CASCADE_RUN_STATUS_IDLE",
			itemIndex:      make(map[string]int),
			completedTurns: make(map[string]bool),
		}
		if hasMeta {
			st.cliSessionID = firstNonEmpty(meta.CLISessionID, convID)
			st.agentName = meta.AgentName
			st.model = meta.Model
			st.workDir = meta.WorkDir
			st.readOnly = meta.ReadOnly
			st.remoteOnly = meta.RemoteOnly
			st.scopedMember = meta.ScopedMember
			st.fariScope = meta.FariScope
			st.swarmID = meta.SwarmID
			st.memberName = meta.MemberName
			st.started = meta.Started
			st.transcriptPath = meta.TranscriptPath
			st.parentID = meta.ParentID
			st.rootID = meta.RootID
			st.forkFromID = meta.ForkFromID
			st.forkPending = meta.ForkPending
		} else {
			// Fail closed for unknown/unpersisted sessions: never silently
			// escalate to writable or fall back to sidecar convAuth headers.
			st.readOnly = true
			st.scopedMember = true
		}
		if foundTranscript != "" {
			st.started = true
			st.forkPending = false
			if st.transcriptPath == "" {
				st.transcriptPath = foundTranscript
			}
		}
		d.sessions[convID] = st
	}
	d.mu.Unlock()
}
