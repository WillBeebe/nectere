package engine

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/schema"
)

// Keep the original prefix and current state even for a very long run.
// Beyond the limit each new tip commits to the displaced tip in Folded.
// Only the retained prefix and latest state are independently inspectable.
const (
	maxRunCheckpoints = 2048
	maxNodeChanges    = 64
)

// RunEvidence lives in the same atomic snapshot as the run. A missing chain
// on an old run is different from a chain that failed authentication.
type RunEvidence struct {
	Checkpoints []RunCheckpoint `json:"checkpoints,omitempty"`
	InvalidAt   int             `json:"invalid_at,omitempty"`
	Partial     bool            `json:"partial"`
}

// RunCheckpoint records one distinct scheduler snapshot. The config and
// state are keyed commitments so low-entropy secrets cannot be tested offline.
type RunCheckpoint struct {
	Status     string     `json:"status"`
	Build      string     `json:"build"`
	Config     string     `json:"config"`
	State      string     `json:"state"`
	Hash       string     `json:"hash,omitempty"`
	Folded     string     `json:"folded,omitempty"`
	Changed    []string   `json:"changed"`
	Updates    []NodeMark `json:"updates,omitempty"`
	Sequence   int        `json:"sequence"`
	At         int64      `json:"at"`
	More       int        `json:"more,omitempty"`
	ForcedGate bool       `json:"forced_gate,omitempty"`
}

// NodeMark corresponds to the same index in Changed. Model and receipt
// commitments show when a switch or handoff occurred without disclosing it.
type NodeMark struct {
	Status   string `json:"status"`
	Model    string `json:"model,omitempty"`
	Receipt  string `json:"receipt,omitempty"`
	Started  int64  `json:"started,omitempty"`
	Finished int64  `json:"finished,omitempty"`
	Attempts int    `json:"attempts,omitempty"`
}

func (e *RunEvidence) clone() *RunEvidence {
	if e == nil {
		return nil
	}
	c := *e
	c.Checkpoints = slices.Clone(e.Checkpoints)
	for i := range c.Checkpoints {
		p := &c.Checkpoints[i]
		p.Changed = slices.Clone(p.Changed)
		p.Updates = slices.Clone(p.Updates)
	}
	return &c
}

type evidenceKey []byte

func (m *Manager) evidenceKey() evidenceKey {
	if len(m.vaultKey) != 32 {
		return nil
	}
	h := hmac.New(sha256.New, m.vaultKey)
	h.Write([]byte("nectere/pipeline-evidence/v1"))
	return h.Sum(nil)
}

// JSON is over typed data only. encoding/json sorts map keys. The domain
// and all variable-length values are framed together as one JSON array.
func (key evidenceKey) tag(domain string, values ...any) string {
	if len(key) == 0 {
		return ""
	}
	raw, err := json.Marshal([]any{domain, values})
	if err != nil {
		return ""
	}
	h := hmac.New(sha256.New, key)
	h.Write(raw)
	return hex.EncodeToString(h.Sum(nil))
}

func (key evidenceKey) sign(st *RunState, prior string, cp RunCheckpoint) string {
	cp.Hash = ""
	return key.tag("checkpoint", st.RunID, st.Evidence.Partial, prior, cp)
}

// Commit all persisted fields, including gate proofs and worker outputs.
// Never recursively hash the evidence itself.
func (key evidenceKey) observe(st *RunState, forced bool) (config, state string, nodes map[string]string) {
	models := make(map[string][2]string, len(st.Nodes))
	nodes = make(map[string]string, len(st.Nodes))
	for id, n := range st.Nodes {
		if n != nil {
			models[id] = [2]string{n.ModelRequested, n.ModelEnum}
		}
		nodes[id] = key.tag("node", id, n)
		if nodes[id] == "" {
			return "", "", nil
		}
	}
	config = key.tag("config", st.Pipeline, st.Inputs, st.WorkspaceURIs, st.Layers, models, forced)
	s := *st
	s.Evidence, s.Nodes, s.Inputs, s.WorkspaceURIs, s.Layers = nil, nil, nil, nil, nil
	s.Pipeline = schema.Pipeline{}
	state = key.tag("state", &s, config, nodes)
	return
}

func (key evidenceKey) mark(n *NodeRunState) NodeMark {
	if n == nil {
		return NodeMark{Status: "removed"}
	}
	u := NodeMark{Status: n.Status, Attempts: n.Attempts}
	if n.StartedAt != nil {
		u.Started = n.StartedAt.UnixMilli()
	}
	if n.FinishedAt != nil {
		u.Finished = n.FinishedAt.UnixMilli()
	}
	if n.ModelEnum != "" || n.ModelRequested != "" {
		u.Model = key.tag("model", n.ModelRequested, n.ModelEnum)
	}
	if n.Finalized != nil || n.WorkerReceipt != nil || n.HandoffDigest != "" {
		u.Receipt = key.tag("receipt", n.HandoffDigest, n.NexumHead, n.WorkerGrantDigest, n.FabricaTranscriptDigest)
	}
	return u
}

func (m *Manager) checkpoint(st *RunState, forced bool) {
	key := m.evidenceKey()
	if len(key) == 0 {
		return
	}
	if st.Evidence == nil {
		st.Evidence = &RunEvidence{Partial: true}
	}
	e := st.Evidence
	if e.InvalidAt != 0 {
		return
	}
	config, state, nodes := key.observe(st, forced)
	cp := RunCheckpoint{
		Status: st.Status, Build: activeconv.BinaryVersion, Config: config, State: state,
		Sequence: 1, At: time.Now().UnixMilli(), ForcedGate: forced, Changed: []string{},
	}
	prior := ""
	n := len(e.Checkpoints)
	if n != 0 {
		last := e.Checkpoints[n-1]
		if last.State == state && state != "" && last.Build == cp.Build {
			return
		}
		cp.Sequence = last.Sequence + 1
		prior = last.Hash
		if n == maxRunCheckpoints {
			cp.Folded = prior
			prior = e.Checkpoints[n-2].Hash
			n--
			// An asynchronous disk writer may still be reading the old tip.
			e.Checkpoints = slices.Clip(e.Checkpoints[:n])
		}
	}
	for id, hash := range nodes {
		if hash != st.evidenceNodes[id] {
			cp.Changed = append(cp.Changed, id)
		}
	}
	for id := range st.evidenceNodes {
		if _, exists := nodes[id]; !exists {
			cp.Changed = append(cp.Changed, id)
		}
	}
	slices.Sort(cp.Changed)
	if len(cp.Changed) > maxNodeChanges {
		cp.More = len(cp.Changed) - maxNodeChanges
		cp.Changed = slices.Clone(cp.Changed[:maxNodeChanges])
	}
	for _, id := range cp.Changed {
		cp.Updates = append(cp.Updates, key.mark(st.Nodes[id]))
	}
	cp.Hash = key.sign(st, prior, cp)
	if config == "" || state == "" || cp.Hash == "" {
		e.InvalidAt = cp.Sequence
		return
	}
	e.Checkpoints = append(e.Checkpoints[:n], cp)
	st.evidenceNodes = nodes
}

// Verify every link and the actual current state before accepting an imported
// checkpoint as a predecessor. Failure freezes this chain, but does not
// change execution, including the independent Nexum receipt checks.
func (m *Manager) verifyEvidence(st *RunState) {
	e := st.Evidence
	if e == nil || e.InvalidAt != 0 {
		return
	}
	if len(e.Checkpoints) == 0 || len(e.Checkpoints) > maxRunCheckpoints {
		e.InvalidAt = 1
		return
	}
	key := m.evidenceKey()
	prior := ""
	for i, cp := range e.Checkpoints {
		expected := key.sign(st, prior, cp)
		if expected == "" || !hmac.Equal([]byte(expected), []byte(cp.Hash)) {
			e.InvalidAt = i + 1
			return
		}
		prior = cp.Hash
	}
	tip := e.Checkpoints[len(e.Checkpoints)-1]
	config, state, nodes := key.observe(st, tip.ForcedGate)
	if config != tip.Config || state != tip.State {
		e.InvalidAt = tip.Sequence
		return
	}
	st.evidenceNodes = nodes
}

// PlaybackEvidence contains only authenticated checkpoint details. Invalid
// histories expose the failure index instead of unauthenticated fields.
type PlaybackEvidence struct {
	RunEvidence
	Root     string `json:"root,omitempty"`
	Config   string `json:"config,omitempty"`
	Verified bool   `json:"verified"`
}

func (m *Manager) playbackEvidence(st *RunState) *PlaybackEvidence {
	e := st.Evidence
	if e == nil {
		return nil
	}
	m.verifyEvidence(st)
	if e.InvalidAt != 0 {
		return &PlaybackEvidence{RunEvidence: RunEvidence{InvalidAt: e.InvalidAt, Partial: true}}
	}
	tip := e.Checkpoints[len(e.Checkpoints)-1]
	view := &PlaybackEvidence{RunEvidence: *e, Root: tip.Hash, Config: tip.Config, Verified: true}
	view.Partial = e.Partial || tip.Folded != "" || slices.ContainsFunc(e.Checkpoints, func(cp RunCheckpoint) bool { return cp.More != 0 })
	return view
}
