package timing

import (
	"context"
	"errors"
	"path/filepath"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph"
	_ "modernc.org/sqlite"
)

const (
	operator = "timing-demo-operator"
	target   = "timing_check"
	reason   = "Operator approved timing check"
)

// graph owns one disposable swarm. No CLI input can select a task, data
// directory, remote database, operator, or action in an existing deployment.
type graph struct {
	manager *swarm.Manager
	voice   *voicegraph.VoiceSession
	id      string
}

func openGraph(ctx context.Context, dir, id string) (*graph, error) {
	key, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dir, "vault.key"))
	if err != nil {
		return nil, err
	}
	backend, err := swarm.NewSQLiteFileBackend(filepath.Join(dir, "swarms"), "sqlite", "", key)
	if err != nil {
		return nil, err
	}
	m, err := swarm.NewManager(nil, dir, dir, backend)
	if err != nil {
		return nil, err
	}
	g := &graph{manager: m, id: id}
	ready := false
	defer func() {
		if !ready {
			m.Close()
		}
	}()
	if id == "" {
		dispatch := false
		snap, err := m.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title: "Four-track conversation", GoalPurpose: "Check one local call",
			CoordinatorConvID: operator, WorkspaceURIs: []string{dir}, AutoDispatch: &dispatch,
		})
		if err != nil {
			return nil, err
		}
		g.id = snap.SwarmID
		if _, err := m.CreateTask(swarm.CreateTaskRequest{SwarmID: g.id, CallerConvID: operator, Name: target, Purpose: "Check alignment", CostTier: "trivial"}); err != nil {
			return nil, err
		}
	}
	snap, ok := m.GetSwarmReadOnly(g.id)
	if !ok || snap.CoordinatorConvID != operator || snap.Tasks[target] == nil {
		return nil, errDenied
	}
	loop, err := m.EnableTurnLoop(ctx, swarm.TurnLoopConfig{HostRuntime: contract.RuntimeExec})
	if err != nil {
		return nil, err
	}
	loop.SetSwarmScope(g.id, false)
	g.voice, err = voicegraph.NewVoiceSession(g.id)
	if err != nil {
		return nil, err
	}
	ready = true
	return g, nil
}

func (g *graph) request() swarm.HoldTaskRequest {
	return swarm.HoldTaskRequest{SwarmID: g.id, CallerConvID: operator, TaskName: target, Reason: reason}
}

func (g *graph) prepare(p *Pair, expires time.Time) (*Authorization, error) {
	return Prepare(g.manager, g.voice, p, g.request(), expires)
}

func (g *graph) apply(ctx context.Context, p *Pair, a *Authorization, e Evidence) error {
	if a == nil || a.manager != g.manager || a.pair != p {
		return errDenied
	}
	_, err := a.Apply(ctx, e)
	return err
}

func (g *graph) lookup(ctx context.Context, b Binding) (contract.TurnEvent, bool, error) {
	return lookup(ctx, g.manager, b)
}

// verify reads the durable TurnLoop observation and counts real board
// commits. It never submits another edit.
func (g *graph) verify(ctx context.Context, b Binding) (int, int, error) {
	rows, _, err := g.manager.ReadBoard(g.id, operator, 0, "", target, "", 100)
	if err != nil {
		return 0, 0, err
	}
	held := 0
	for _, row := range rows {
		if row.Action == "task_held" && row.TaskName == target {
			held++
		}
	}
	event, ok, err := g.lookup(ctx, b)
	if err != nil || !ok {
		return held, 0, err
	}
	if len(event.EvidenceRefs) != 1 || event.EvidenceRefs[0].Kind != "fari5" || len(event.EvidenceRefs[0].Digest) != 64 || event.TaskName != target || event.SwarmID != g.id || event.Progress != (contract.ProgressDelta{VerifiedCheckpoints: 1}) {
		return held, 0, errors.New("invalid checkpoint")
	}
	return held, event.Progress.VerifiedCheckpoints, nil
}
