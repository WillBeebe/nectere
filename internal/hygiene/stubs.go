package hygiene

import (
	"context"
	"errors"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

// Temporary stubs so dependents compile against the contract in api.go.
// The internal/hygiene implementation task deletes this file.

var errNotImplemented = errors.New("hygiene: not implemented")

func resolveEnv(e Env) Env           { return e }
func policyFromEnv() Policy          { return Policy{} }
func protectedPaths(string) []string { return nil }
func defaultRules() []Rule           { return nil }
func registerRule(Rule)              {}

func scanGoCacheStats(context.Context, string, TrimOptions) (GoCacheStats, error) {
	return GoCacheStats{}, errNotImplemented
}
func trimGoCache(context.Context, string, TrimOptions) (TrimResult, error) {
	return TrimResult{}, errNotImplemented
}
func reapGoTemp(context.Context, string, ReapOptions) (ReapResult, error) {
	return ReapResult{}, errNotImplemented
}
func checkDeletable(string, SafetyEnv) error                  { return errNotImplemented }
func processesUsing(string, string) ([]int, error)            { return nil, errNotImplemented }
func removeTreeSafely(string, SafetyEnv, bool) (int64, error) { return 0, errNotImplemented }
func run(context.Context, RunOptions) (RunReport, error) {
	return RunReport{Shard: activeconv.HostHygieneShard{Schema: activeconv.HostHygieneSchema}}, errNotImplemented
}
