package engine

import (
	"cmp"
	"maps"
	"slices"
	"time"
)

// PlaybackRunSummary is the dashboard's run picker. Keep all playback types
// separate from the execution payloads, which include prompts and outputs.
type PlaybackRunSummary struct {
	RunID        string     `json:"run_id"`
	PipelineName string     `json:"pipeline_name"`
	Status       string     `json:"status"`
	CreatedAt    time.Time  `json:"created_at"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
}

// PlaybackRun contains scheduler timing, node labels and checkpoint evidence.
type PlaybackRun struct {
	PlaybackRunSummary
	Evidence *PlaybackEvidence `json:"evidence,omitempty"`
	Nodes    []PlaybackNode    `json:"nodes"`
}

// PlaybackNode includes prior passes in the order in which they occurred.
type PlaybackNode struct {
	NodeInterval
	ID       string         `json:"id"`
	Name     string         `json:"name"`
	Agent    string         `json:"agent"`
	Previous []NodeInterval `json:"previous,omitempty"`
}

func (s runSummary) playback() PlaybackRunSummary {
	return PlaybackRunSummary{
		RunID: s.RunID, PipelineName: s.PipelineName, Status: s.Status,
		CreatedAt: s.CreatedAt, FinishedAt: cloneTimePtr(s.FinishedAt),
	}
}

// PlaybackRuns lists newest runs first without loading cold snapshots or
// cloning active node state.
func (m *Manager) PlaybackRuns() []PlaybackRunSummary {
	m.mu.Lock()
	out := make([]PlaybackRunSummary, 0, len(m.runIndex))
	for _, st := range m.runs {
		out = append(out, summarizeRunState(st).playback())
	}
	for id, s := range m.runIndex {
		if _, active := m.runs[id]; !active {
			out = append(out, s.playback())
		}
	}
	m.mu.Unlock()
	slices.SortFunc(out, func(a, b PlaybackRunSummary) int {
		return cmp.Or(b.CreatedAt.Compare(a.CreatedAt), cmp.Compare(a.RunID, b.RunID))
	})
	return out
}

// PlaybackRun reads an isolated snapshot without scheduling or resuming work.
func (m *Manager) PlaybackRun(id string) (*PlaybackRun, bool) {
	st, ok := m.getOrLoadRun(id)
	if !ok {
		return nil, false
	}
	out := &PlaybackRun{
		PlaybackRunSummary: summarizeRunState(st).playback(),
		Evidence:           m.playbackEvidence(st),
		Nodes:              make([]PlaybackNode, 0, len(st.Nodes)),
	}
	// getOrLoadRun returns a private clone. Consume its map in plan order,
	// then include nodes from snapshots with missing or incomplete layers.
	appendNode := func(id string) {
		if n := st.Nodes[id]; n != nil {
			out.Nodes = append(out.Nodes, PlaybackNode{
				ID: id, Name: n.Name, Agent: n.Agent,
				NodeInterval: n.interval(), Previous: n.Previous,
			})
			delete(st.Nodes, id)
		}
	}
	for _, layer := range st.Layers {
		for _, id := range layer {
			appendNode(id)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(st.Nodes)) {
		appendNode(id)
	}
	return out, true
}
