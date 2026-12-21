package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

type failingReplayTransport struct{}

func (failingReplayTransport) Name() string { return "replay-test" }
func (failingReplayTransport) CreateDecision(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
	return decisions.CreateDecisionResponse{}, errors.New("unavailable test evaluator")
}

func TestJevReplayIsolatesBreakerAndSharesOnlyTheStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg := decisions.DefaultConfig(t.TempDir())
	cfg.Mode = decisions.ModeShadow
	cfg.Transport = decisions.NewCircuitBreakerTransport(failingReplayTransport{}, 1, time.Minute)
	cfg.FallbackModel = cfg.Model
	cfg.MaxQPS = -1
	live, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	replay, err := live.NewIsolatedRunner()
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if replay.Store() == nil || replay.Store() != live.Store() {
		t.Fatal("replay must publish results to the same scorecard store")
	}
	if !replay.SubmitPrompt(decisions.BuildCostRouterPrompt(decisions.CostRouterInput{TaskName: "replay"}), decisions.ShadowMeta{RunID: "replay"}) {
		t.Fatal("failed to enqueue replay")
	}
	if err := replay.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if !replay.CircuitOpen() || live.CircuitOpen() || live.Stats().Enqueued != 0 {
		t.Fatalf("breaker or queue state leaked into live runner: replay=%+v live=%+v", replay.Stats(), live.Stats())
	}
	if err := replay.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := live.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{}); err != nil {
		t.Fatalf("closing replay also closed the live store: %v", err)
	}

	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := runIsolatedJevReplay(canceled, live, t.TempDir(), ReplayOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation error = %v", err)
	}
	if err := live.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := runIsolatedJevReplay(ctx, live, t.TempDir(), ReplayOptions{}); !errors.Is(err, decisions.ErrShadowRunnerClosed) {
		t.Fatalf("closed live runner error = %v", err)
	}
}
