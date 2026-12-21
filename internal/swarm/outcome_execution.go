package swarm

import (
	"slices"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/swarm/views/progress"
	"github.com/WillBeebe/nexum/v3/nex"
)

func executionKey(s *SwarmSnapshot, t *TaskRecord, digest string) string {
	return ProofCacheKey("outcome/execution/v1", []byte(s.SwarmID), []byte(s.NexumGoalID), []byte(t.TaskID),
		[]byte(t.ProtocolID), []byte(nex.Hash(t.Generation)), []byte(t.Assignee), []byte(digest))
}

// ObserveBrokerExecution is invoked by the authenticated verify endpoint
// after the broker returned. Only attach direct, locally measured runs.
// In particular, never promote a caller-supplied tree or replayed cache hit.
func ObserveBrokerExecution(s *SwarmSnapshot, member, task string, b *buildbroker.Broker, req buildbroker.RunRequest, res buildbroker.RunResult) {
	if s == nil || b == nil || member == "" || task == "" || res.CacheHit || res.Coalesced || res.Shared ||
		req.BaseCommitSHA != "" || req.TreeSHA256 != "" || req.PkgClosureHash != "" {
		return
	}
	t := s.Tasks[task]
	actor := s.Members[member]
	if t == nil || actor == nil || t.Status != TaskStatusActive || t.Assignee != member || t.Generation == 0 || t.ProtocolID == "" ||
		t.TaskID == "" || t.Lease == nil || t.Lease.TaskID != t.TaskID || t.Lease.ProtocolID != t.ProtocolID || t.Lease.Generation != t.Generation ||
		t.Lease.WorkerID == "" || t.Lease.WorkerID != actor.PublicID || t.Lease.GoalID != s.NexumGoalID {
		return
	}
	r := res.Receipt
	if r.RunnerID != b.RunnerID() || r.RunnerID == actor.PublicID || buildbroker.VerifyExecutionReceipt(r, b.PublicKey()) != nil {
		return
	}
	cmd, err := b.ValidateCommand(req.WorkspaceDir, req.Argv, req.Env)
	if err != nil || !slices.Equal(cmd.Argv, r.CommandArgv) || r.CacheKey != res.CacheKey ||
		r.CacheKey != buildbroker.ComputeCacheKey(r.TreeSHA256, r.PkgClosureHash, cmd.Argv, cmd.EnvSubset) {
		return
	}
	if req.WorkspaceKey != "" && req.WorkspaceKey != cmd.WorkspaceDir || r.WorkspaceKey != cmd.WorkspaceDir {
		return
	}
	digest, err := nex.TryHash(r)
	if err != nil {
		return
	}
	code := r.ExitCode
	row := progress.OutcomeEvidence{Kind: "execution", Scope: "recorded input", State: "recorded", Ref: digest,
		TreeRef: r.TreeSHA256, CommandRef: nex.Hash(r.CommandArgv), OutputRef: r.StdoutSHA256, ExitCode: &code}
	outcomeEvidenceIndex.Put(executionKey(s, t, digest), row, 768)
}

func checkedExecution(s *SwarmSnapshot, t *TaskRecord, digest string) (progress.OutcomeEvidence, bool) {
	val, ok := outcomeEvidenceIndex.Get(executionKey(s, t, digest))
	row, valid := val.(progress.OutcomeEvidence)
	if !ok || !valid || row.ExitCode == nil {
		return progress.OutcomeEvidence{}, false
	}
	code := *row.ExitCode
	row.ExitCode = &code
	return row, true
}
