package swarm

import (
	"context"
	"log"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/harness"
)

// Codex has transcript events but no live mid-turn switch API. Compare a
// hypothetical effort change with the host's actual keep policy in shadow.
func (c *dynamicModelController) observeCodexTaper(ctx context.Context, ls *liveSwarm, backend decisions.TaperBackend, key taperTaskKey, member, conv string, generation uint64, claimed time.Time) (bool, string, error) {
	provider, ok := c.mgr.ls.(harness.TranscriptProvider)
	if !ok {
		return false, "", nil
	}
	transcript, err := provider.GetTranscript(ctx, conv)
	if err != nil || transcript == nil {
		return false, "", err
	}
	in := decisions.ModelTaperInput{SwarmID: key.swarmID, TaskName: key.taskName, Generation: generation, CanTaperThinking: true, CanEscalate: true}
	var recent [3]bool
	steps := 0
	for _, item := range transcript.Items {
		when, err := time.Parse(time.RFC3339Nano, item.Timestamp)
		if err != nil || when.Before(claimed) {
			continue
		}
		switch item.Kind {
		case "fileChange", "file_change":
			in.EditCount++
		case "commandExecution", "command_execution":
			in.TestRunCount++
		default:
			continue
		}
		recent[steps%len(recent)] = item.Status == "failed" || item.Status == "declined"
		steps++
	}
	for _, failed := range recent {
		if failed {
			in.RecentErrorCount++
		}
	}
	if steps == 0 {
		return false, "", nil
	}
	branches := taperBranches(ls, key, generation)
	_, in.GraphReworkObserved, err = cogitamus.ExploreSwarm(ctx, branches, cogitamus.Memory{})
	if err != nil {
		return false, "", err
	}
	ls.mu.RLock()
	task := ls.aggregate.Task(key.taskName)
	active := task != nil && task.Status == TaskStatusActive && task.Assignee == member && task.Generation == generation
	ls.mu.RUnlock()
	if !active {
		return false, "", nil
	}
	res, err := backend.EvaluateTaper(ctx, in, decisions.ShadowMeta{SwarmID: key.swarmID, TaskName: key.taskName, RunID: conv, NodeID: member, BaselineLabel: "keep"})
	if err != nil {
		return false, "", err
	}
	action, _, ok := res.ChoiceAnswer("taper_action")
	if !ok {
		return false, "", nil
	}
	cogitamus.ObserveNativeKeep(action)
	log.Printf("cogitamus_shadow swarm=%s task=%s generation=%d edits=%d commands=%d recent_errors=%d graph_rework=%t baseline=keep action=%s receipt=%s", key.swarmID, key.taskName, generation, in.EditCount, in.TestRunCount, in.RecentErrorCount, in.GraphReworkObserved, action, res.DecisionID)
	return false, action, nil
}
