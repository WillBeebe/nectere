package main

import (
	"encoding/json"
	"io"
	"os"
	"strings"
	"testing"
)

func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	orig := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	os.Stdout = w
	done := make(chan string, 1)
	go func() {
		b, _ := io.ReadAll(r)
		done <- string(b)
	}()
	fn()
	_ = w.Close()
	os.Stdout = orig
	return <-done
}

func TestV3CLI_PrettyFormatters(t *testing.T) {
	statsRaw, _ := json.Marshal(map[string]any{
		"swarm_id": "swm-v3-cli",
		"store_stats": map[string]any{
			"goal_store_mode": "sharded",
			"shard_count":     16,
			"sharded_tasks":   42,
			"sharded_bytes":   8192,
			"consensus_mode":  "hotstuff_bft",
			"epoch_height":    5,
			"epoch_head":      "abcdef0123456789",
			"state_root":      "fedcba9876543210",
			"sharded": map[string]any{
				"enabled":           true,
				"backend":           "local",
				"shard_count":       16,
				"max_shard_bytes":   1024,
				"total_shard_bytes": 8192,
				"avg_shard_bytes":   512,
				"total_tasks":       42,
				"pending_tasks":     10,
				"ready_tasks":       4,
				"completed_tasks":   28,
				"log_appends":       42,
				"compactions":       1,
				"heap_alloc_bytes":  65536,
				"cache_bytes":       4096,
			},
			"total": map[string]any{
				"checkpoint_reads":  10,
				"checkpoint_writes": 5,
			},
		},
	})
	statsOut := captureStdout(t, func() { printSwarmStatsPretty(statsRaw) })
	for _, want := range []string{
		"ShardedGoalStore: mode=sharded backend=local shards=16 tasks=42",
		"Consensus: mode=hotstuff_bft epoch=#5",
	} {
		if !strings.Contains(statsOut, want) {
			t.Fatalf("printSwarmStatsPretty missing %q in:\n%s", want, statsOut)
		}
	}

	verifyRaw, _ := json.Marshal(map[string]any{
		"swarm_id":             "swm-v3-cli",
		"protocol_version":     3,
		"goal_store_mode":      "sharded",
		"consensus_mode":       "hotstuff_bft",
		"goal_plan_verified":   true,
		"causal_sod_verified":  true,
		"epoch_chain_verified": true,
		"epoch_height":         5,
		"state_root":           "fedcba9876543210",
		"shard_count":          16,
		"all_verified":         true,
		"total_checked":        2,
		"items": []map[string]any{
			{"kind": "causal_sod", "name": "causal_sod_graph", "outcome": "stages=2", "head": "1234567890abcdef", "verified": true},
			{"kind": "epoch_chain", "name": "swm-v3-cli-authority", "outcome": "hotstuff_bft height=5", "head": "abcdef1234567890", "verified": true},
		},
	})
	verifyOut := captureStdout(t, func() { printSwarmVerifyPretty(verifyRaw) })
	for _, want := range []string{
		"Verify [PASS]: swarm=swm-v3-cli checked=2 goal_plan=true protocol=v3 goal_store=sharded shards=16 consensus=hotstuff_bft causal_sod=true epoch_chain=true epoch=#5",
		"causal_sod_graph",
		"swm-v3-cli-authority",
	} {
		if !strings.Contains(verifyOut, want) {
			t.Fatalf("printSwarmVerifyPretty missing %q in:\n%s", want, verifyOut)
		}
	}
}
