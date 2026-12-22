package swarm

import (
	"encoding/json"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/farirecord"
)

// Keep this projection an allowlist. In particular never marshal entire
// member/task records, requests, credentials, workspace paths or transcripts.
type fariStateHeader struct {
	Status   string `json:"status"`
	BoardSeq uint64 `json:"board_seq"`
	Paused   bool   `json:"paused"`
}

type fariStateConfig struct {
	Permission string             `json:"permission_policy"`
	Placement  string             `json:"placement_policy"`
	Consensus  string             `json:"consensus_mode"`
	Dispatch   bool               `json:"auto_dispatch"`
	Settle     bool               `json:"auto_settle"`
	Taper      DynamicModelPolicy `json:"taper"`
}

type fariMember struct {
	State     string `json:"state"`
	Role      string `json:"role"`
	Model     string `json:"model,omitempty"`
	Transport string `json:"transport,omitempty"`
	PinSHA    string `json:"pin_sha256,omitempty"`
}

type fariTask struct {
	Status     string `json:"status"`
	Assignee   string `json:"assignee,omitempty"`
	Generation uint64 `json:"generation"`
	Revision   int    `json:"revision"`
	Head       string `json:"protocol_head,omitempty"`
	ModelSHA   string `json:"claim_model_sha256,omitempty"`
	GuideSHA   string `json:"guide_sha256,omitempty"`
}

type fariStateDelta struct {
	fariStateHeader
	Full           bool                  `json:"full"`
	Config         *fariStateConfig      `json:"config,omitempty"`
	Members        map[string]fariMember `json:"members,omitempty"`
	Tasks          map[string]fariTask   `json:"tasks,omitempty"`
	DeletedMembers []string              `json:"deleted_members,omitempty"`
	DeletedTasks   []string              `json:"deleted_tasks,omitempty"`
}

type fariProjection struct {
	recorder    *farirecord.Recorder
	session     uint64
	privateOnly bool
	controller  *dynamicModelController
	header      fariStateHeader
	config      fariStateConfig
	members     map[string]fariMember
	tasks       map[string]fariTask
}

// CaptureFariState establishes a fresh replay baseline on start or resume.
// Only instruction recordings include the task, model and policy projection.
func (m *Manager) CaptureFariState(id string) {
	ls, err := m.getLiveRaw(id)
	if err != nil {
		return
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	r := m.fariRecorder.Load()
	if r == nil || !ls.active.Load() || !ls.aggregate.Hydrated() {
		return
	}
	p := &fariProjection{controller: m.dynamicModel, recorder: r, session: r.Session(id, false)}
	var snap *SwarmSnapshot
	if p.session != 0 {
		snap = ls.snapshotLocked()
	} else {
		p.privateOnly = true
		if p.session = r.Session(id, true); p.session == 0 {
			return
		}
	}
	ls.fariState = p
	ls.recordFariStateLocked(snap, SwarmDirtySet{All: true})
}

// A host-level change also takes effect on swarms without an override, even
// when it does not dirty any persisted row.
func (m *Manager) recordFariPolicyChange() {
	r := m.fariRecorder.Load()
	if r == nil {
		return
	}
	var recording []*liveSwarm
	m.mu.RLock()
	for id, ls := range m.swarms {
		if ls.active.Load() && r.Enabled(id) {
			recording = append(recording, ls)
		}
	}
	m.mu.RUnlock()
	for _, ls := range recording {
		ls.mu.Lock()
		if ls.active.Load() && ls.aggregate.Hydrated() {
			ls.recordFariStateLocked(nil, SwarmDirtySet{})
		}
		ls.mu.Unlock()
	}
}

// Reuse the detached rows passed to the successful persistence operation.
// Durable journal writes are full snapshots even for one task. Diff those
// too so an unrelated update never recopies all peers into the recording.
func (ls *liveSwarm) recordFariStateLocked(snap *SwarmSnapshot, dirty SwarmDirtySet) {
	p := ls.fariState
	if p == nil {
		return
	}
	r := p.recorder
	if r.Session(ls.swarmID, p.privateOnly) != p.session {
		ls.fariState = nil
		return
	}
	a := &ls.aggregate
	d := fariStateDelta{
		fariStateHeader: fariStateHeader{a.Status(), a.BoardSeq(), a.Paused()},
		Full:            p.header.Status == "",
	}
	if !p.privateOnly {
		config := fariStateConfig{a.PermissionPolicy(), a.PlacementPolicy(), a.ConsensusMode(), a.AutoDispatch(), a.AutoSettle(), p.controller.effectivePolicyLocked(ls)}
		if d.Full || p.config != config {
			p.config = config
			d.Config = &config
		}
		if snap != nil {
			d.Members, d.DeletedMembers = changedFariRows(&p.members, snap.Members, dirty.All, dirty.DeletedMembers, func(m *MemberRecord) fariMember {
				return fariMember{m.State, m.Role, m.ModelEnum, m.Transport, m.PinDecision.SourceSHA256}
			})
			d.Tasks, d.DeletedTasks = changedFariRows(&p.tasks, snap.Tasks, dirty.All, dirty.DeletedTasks, func(t *TaskRecord) fariTask {
				return fariTask{t.Status, t.Assignee, t.Generation, t.SpecRevision, t.ProtocolHead, t.ClaimModelSHA256, t.ModelGuide.Digest}
			})
		}
	}
	if !ls.active.Load() {
		ls.fariState = nil
	}
	if p.header == d.fariStateHeader && d.Config == nil && len(d.Members)+len(d.Tasks)+len(d.DeletedMembers)+len(d.DeletedTasks) == 0 {
		return
	}
	p.header = d.fariStateHeader
	state, err := json.Marshal(d)
	if err == nil {
		r.Capture(ls.swarmID, farirecord.Frame{Session: p.session, At: time.Now().UnixMilli(), Op: "recording_state", State: string(state)})
	}
}

func changedFariRows[T any, V comparable](cache *map[string]V, rows map[string]*T, full bool, deleted map[string]struct{}, project func(*T) V) (changes map[string]V, removed []string) {
	if *cache == nil {
		*cache = make(map[string]V, len(rows))
	}
	for name, row := range rows {
		if row == nil {
			continue
		}
		next := project(row)
		if old, ok := (*cache)[name]; ok && old == next {
			continue
		}
		if changes == nil {
			changes = make(map[string]V)
		}
		(*cache)[name], changes[name] = next, next
	}
	if full {
		for name := range *cache {
			if rows[name] == nil {
				removed = append(removed, name)
			}
		}
	} else {
		for name := range deleted {
			removed = append(removed, name)
		}
	}
	slices.Sort(removed)
	for _, name := range removed {
		delete(*cache, name)
	}
	return changes, removed
}
