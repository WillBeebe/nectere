package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestStarterAdapterReadMemoriaHistoryEndToEnd(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	base := time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC)

	insertSwarmDB := func(id string, created, updated time.Time, status, title, goal, parent string, readOnly bool, owned []string, deps int, dur time.Duration) {
		t.Helper()
		dbPath := filepath.Join(dir, id, "nexum.db")
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
			t.Fatal(err)
		}
		db, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		exec := func(q string, args ...any) {
			t.Helper()
			if _, err := db.Exec(q, args...); err != nil {
				t.Fatalf("exec %q: %v", q, err)
			}
		}
		exec("CREATE TABLE swarm_meta(swarm_id TEXT, status TEXT, updated_at TEXT, meta_json BLOB)")
		exec("CREATE TABLE swarm_tasks(swarm_id TEXT, name TEXT, status TEXT, generation INTEGER, task_json BLOB)")

		metaRaw, _ := json.Marshal(map[string]any{
			"created_at":   created,
			"task_order":   []string{"task-secret"},
			"title":        title,
			"goal_purpose": goal,
			"lineage":      map[string]string{"parent_swarm_id": parent},
		})
		exec("INSERT INTO swarm_meta VALUES(?,?,?,?)", id, status, updated.Format(time.RFC3339Nano), metaRaw)

		var depList []map[string]string
		for i := 0; i < deps; i++ {
			depList = append(depList, map[string]string{"task_name": fmt.Sprintf("dep-%d", i)})
		}
		recRaw, _ := json.Marshal(map[string]any{
			"created_at":        created,
			"claimed_at":        created.Add(time.Second),
			"reported_at":       created.Add(time.Second + dur),
			"updated_at":        created.Add(2*time.Second + dur),
			"read_only":         readOnly,
			"code_rework_count": 0,
			"owned_paths":       owned,
			"pending_deps":      depList,
			"purpose":           "secret prompt: leak /srv/workspace/secret.go",
			"report_summary":    "alice@example.com secret summary",
		})
		exec("INSERT INTO swarm_tasks VALUES(?,?,?,?,?)", id, "task-secret", swarm.TaskStatusAccepted, 1, recRaw)
	}

	// 10 live completed roots + non-live/child/active entries that ReadMemoriaHistory filters.
	for i := 0; i < 10; i++ {
		st := base.Add(time.Duration(i) * time.Hour)
		en := st.Add(30 * time.Minute)
		dur := 30 * time.Second
		if i%3 == 1 {
			dur = 120 * time.Second
		} else if i%3 == 2 {
			dur = 400 * time.Second
		}
		insertSwarmDB(
			fmt.Sprintf("swm-20261110-%02d", i),
			st, en, swarm.SwarmStatusCompleted,
			"secret title /var/private/key.pem", "alice@example.com", "",
			i%2 == 0, []string{"/srv/workspace/private.go"}, i%3, dur,
		)
	}
	insertSwarmDB("swm-replay-99", base, base.Add(time.Hour), swarm.SwarmStatusCompleted, "", "", "", true, nil, 0, 10*time.Second)
	insertSwarmDB("swm-bench-99", base, base.Add(time.Hour), swarm.SwarmStatusCompleted, "[BENCHMARK-SOAK] run", "", "", true, nil, 0, 10*time.Second)
	insertSwarmDB("swm-child-99", base, base.Add(time.Hour), swarm.SwarmStatusCompleted, "", "", "swm-20261110-00", true, nil, 0, 10*time.Second)
	insertSwarmDB("swm-active-99", base, base.Add(time.Hour), swarm.SwarmStatusActive, "", "", "", true, nil, 0, 10*time.Second)

	snaps, err := swarm.ReadMemoriaHistory(t.Context(), dir)
	if err != nil {
		t.Fatalf("ReadMemoriaHistory: %v", err)
	}
	if len(snaps) != 10 {
		t.Fatalf("expected 10 live completed roots from ReadMemoriaHistory, got %d", len(snaps))
	}

	rawSnaps, err := json.Marshal(snaps)
	if err != nil {
		t.Fatalf("marshal snapshots: %v", err)
	}

	opts := StarterAdapterOptions{
		Salt:        []byte("adapter-test-salt-16b!"),
		DatasetID:   "read-memoria-history-test",
		SourceClass: training.StarterSourceLocalOnly,
	}
	proj, err := ProjectSwarmHistoryJSON(rawSnaps, opts)
	if err != nil {
		t.Fatalf("ProjectSwarmHistoryJSON: %v", err)
	}
	// ReadMemoriaHistory strips cost_tier and exact owned_paths length, so rework_risk
	// must be excluded (UnprovenContext == 10) rather than approximated.
	if proj.Exclusions.UnprovenContext != 10 {
		t.Fatalf("expected 10 unproven rework contexts from stripped ReadMemoriaHistory, got %+v", proj.Exclusions)
	}

	res, err := training.BuildStarterSplit(proj.Rows, proj.BuildSplitOptions(opts))
	if err != nil {
		t.Fatalf("BuildStarterSplit: %v", err)
	}
	if res.Manifest.SourceClass != training.StarterSourceLocalOnly || res.Manifest.ReleaseEligible {
		t.Fatalf("expected local-only non-release-eligible manifest, got %+v", res.Manifest)
	}
	dur := res.Manifest.AggregateSupport.Duration
	if dur.Train.DistinctRoots != 6 || dur.Validation.DistinctRoots != 2 || dur.Test.DistinctRoots != 2 {
		t.Fatalf("expected 6/2/2 duration split, got %d/%d/%d",
			dur.Train.DistinctRoots, dur.Validation.DistinctRoots, dur.Test.DistinctRoots)
	}

	// Verify zero leakage of raw secrets in rows or sealed manifest.
	allJSON, _ := json.Marshal(res)
	low := strings.ToLower(string(allJSON))
	for _, secret := range []string{"swm-", "task-secret", "/srv/workspace", "/var/private", "alice@example.com", "prompt:"} {
		if strings.Contains(low, secret) {
			t.Fatalf("adapter/split output leaked secret substring %q", secret)
		}
	}
}

func TestStarterAdapterFullSwarmHistoryChildrenReworkAndExclusions(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 11, 11, 0, 0, 0, 0, time.UTC)
	c1 := base.Add(time.Minute)
	r1 := base.Add(5 * time.Minute)
	u1 := base.Add(10 * time.Minute)

	snaps := []HistorySwarmSnapshot{
		{
			SwarmID:   "swm-root-1",
			Status:    "completed",
			CreatedAt: base,
			UpdatedAt: base.Add(time.Hour),
			Tasks: map[string]*HistoryTaskRecord{
				// Clean accepted task with independent review -> Duration=1, Rework=0.
				"t_clean": {
					Name:       "t_clean",
					Status:     "accepted",
					Assignee:   "worker-a",
					CostTier:   "standard",
					OwnedPaths: []string{"a.go"},
					Reviews:    []HistoryReviewRecord{{WitnessID: "ver-1", Dissent: false}},
					CreatedAt:  base,
					UpdatedAt:  u1,
					ClaimedAt:  &c1,
					ReportedAt: &r1,
				},
				// Accepted task with no recorded review/witness -> Duration=1, Rework unknown (excluded!).
				"t_no_verdict": {
					Name:       "t_no_verdict",
					Status:     "accepted",
					Assignee:   "worker-a",
					CostTier:   "standard",
					OwnedPaths: []string{"b.go"},
					CreatedAt:  base,
					UpdatedAt:  u1,
					ClaimedAt:  &c1,
					ReportedAt: &r1,
				},
				// Self-certified review (witness == assignee) -> Rework excluded as SelfCertified.
				"t_self_cert": {
					Name:      "t_self_cert",
					Status:    "reported",
					Assignee:  "worker-a",
					CostTier:  "standard",
					ReadOnly:  true,
					Reviews:   []HistoryReviewRecord{{WitnessID: "worker-a", Dissent: false}},
					CreatedAt: base,
					UpdatedAt: u1,
				},
			},
		},
		// Child swarm of swm-root-1: must group with swm-root-1 and inherit root window.
		{
			SwarmID:   "swm-child-1",
			Status:    "completed",
			CreatedAt: base.Add(15 * time.Minute),
			UpdatedAt: base.Add(45 * time.Minute),
			Lineage: &HistoryLineage{
				ParentSwarmID: "swm-root-1",
				RootSwarmID:   "swm-root-1",
				Depth:         1,
			},
			Tasks: map[string]*HistoryTaskRecord{
				// Independent dissent -> Rework=1.
				"t_child_rework": {
					Name:            "t_child_rework",
					Status:          "accepted",
					Assignee:        "worker-b",
					CostTier:        "complex",
					OwnedPaths:      []string{"c.go", "d.go", "e.go"},
					CodeReworkCount: 1,
					Reviews:         []HistoryReviewRecord{{WitnessID: "ver-2", Dissent: true}},
					CreatedAt:       base.Add(15 * time.Minute),
					UpdatedAt:       base.Add(40 * time.Minute),
					ClaimedAt:       ptrTime(base.Add(16 * time.Minute)),
					ReportedAt:      ptrTime(base.Add(26 * time.Minute)),
				},
			},
		},
		// Orphan child swarm without root -> excluded as MissingLineage.
		{
			SwarmID:   "swm-orphan",
			Status:    "completed",
			CreatedAt: base,
			UpdatedAt: base.Add(time.Hour),
			Lineage:   &HistoryLineage{ParentSwarmID: "swm-missing", Depth: 1},
			Tasks: map[string]*HistoryTaskRecord{
				"t_x": {Name: "t_x", Status: "accepted", CostTier: "trivial", ReadOnly: true},
			},
		},
	}

	opts := StarterAdapterOptions{
		Salt:        []byte("child-grouping-salt-16b"),
		SourceClass: training.StarterSourceReleaseEligible,
	}
	proj, err := ProjectSwarmHistorySnapshots(snaps, opts)
	if err != nil {
		t.Fatalf("ProjectSwarmHistorySnapshots: %v", err)
	}
	if proj.Exclusions.SelfCertified != 1 || proj.Exclusions.MissingLineage != 1 {
		t.Fatalf("expected 1 self-certified and 1 missing-lineage exclusion, got %+v", proj.Exclusions)
	}

	res, err := training.BuildStarterSplit(proj.Rows, proj.BuildSplitOptions(opts))
	if err != nil {
		t.Fatalf("BuildStarterSplit: %v", err)
	}
	if res.Manifest.Exclusions.UnknownLabel != 1 {
		t.Fatalf("expected 1 unknown rework label excluded (not negative), got %+v", res.Manifest.Exclusions)
	}
	// All tasks (including child swarm's t_child_rework) share the single root swm-root-1!
	if res.Train.DistinctRoots != 1 {
		t.Fatalf("expected child grouped into single root (1 distinct root), got %d", res.Train.DistinctRoots)
	}
	rw := res.Manifest.AggregateSupport.ReworkRisk.Train
	if rw.DistinctRoots != 1 || rw.TaskCount != 2 || math.Abs(rw.WeightedMass-1.0) > 1e-9 {
		t.Fatalf("expected 1 root, 2 rework tasks, mass=1.0, got %+v", rw)
	}
}

func TestStarterAdapterDataDirRunsEventsAndAggregateGuard(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	base := time.Date(2026, 11, 12, 0, 0, 0, 0, time.UTC)

	if err := os.MkdirAll(filepath.Join(dir, "runs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "events"), 0o755); err != nil {
		t.Fatal(err)
	}

	// Valid run with explicit root timestamps, scope, cost tier, multi-attempt first claim, and ops retry.
	writeRunJSON(t, filepath.Join(dir, "runs", "run-1.json"), map[string]any{
		"run_id":        "run-1",
		"nexum_goal_id": "swm-run-secret-1",
		"status":        "completed",
		"created_at":    base.Format(time.RFC3339Nano),
		"finished_at":   base.Add(30 * time.Minute).Format(time.RFC3339Nano),
		"pipeline": map[string]any{
			"nodes": []map[string]any{
				{"id": "n1", "read_only": false, "owned_paths": []string{"/srv/secret/a.go"}, "cost_tier": "standard"},
			},
		},
		"nodes": map[string]any{
			"n1": map[string]any{
				"id":           "n1",
				"status":       "completed",
				"outcome":      "accepted",
				"retry_reason": "infra_lease_expiry",
				"lease_worker": "worker-1",
				"witness_id":   "ver-1",
				"witness_role": "verifier",
				"attempts":     2,
				"previous":     []map[string]any{{"started_at": base.Add(time.Minute).Format(time.RFC3339Nano), "status": "failed"}},
				"started_at":   base.Add(10 * time.Minute).Format(time.RFC3339Nano),
				"finished_at":  base.Add(12 * time.Minute).Format(time.RFC3339Nano),
			},
		},
	})

	// Run missing root timestamps and unprovable scope -> must exclude rather than approximate.
	writeRunJSON(t, filepath.Join(dir, "runs", "run-missing.json"), map[string]any{
		"run_id":        "run-missing",
		"nexum_goal_id": "swm-run-missing",
		"status":        "completed",
		"nodes": map[string]any{
			"n1": map[string]any{"id": "n1", "status": "completed", "outcome": "accepted"},
		},
	})

	// Events: 1 valid line + 1 missing root timestamps + 1 remote_events.jsonl (must be ignored).
	evLines := []string{
		mustJSONStr(t, map[string]any{
			"author": "worker-2",
			"record": map[string]any{
				"outcome": "rejected",
				"attrs": map[string]any{
					"root_id":          "swm-ev-secret-2",
					"task_id":          "t-ev-1",
					"root_started_utc": base.Add(time.Hour).Format(time.RFC3339Nano),
					"root_ended_utc":   base.Add(2 * time.Hour).Format(time.RFC3339Nano),
					"witness_id":       "ver-2",
					"witness_role":     "verifier",
					"read_only":        true,
					"owned_path_count": 0,
					"upstream_deps":    1,
					"cost_tier":        "trivial",
				},
			},
		}),
		mustJSONStr(t, map[string]any{
			"record": map[string]any{
				"outcome": "accepted",
				"attrs": map[string]any{
					"root_id":    "swm-ev-notime",
					"task_id":    "t-notime",
					"witness_id": "ver-2",
				},
			},
		}),
	}
	if err := os.WriteFile(filepath.Join(dir, "events", "events.jsonl"), []byte(strings.Join(evLines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "events", "remote_events.jsonl"), []byte(`{"record":{"outcome":"accepted","attrs":{"root_id":"swm-remote","task_id":"t-rem","root_started_utc":"2026-11-12T03:00:00Z","root_ended_utc":"2026-11-12T04:00:00Z","witness_id":"ver-r","read_only":true,"owned_path_count":0,"upstream_deps":0,"cost_tier":"trivial"}}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Cumulative memoria snapshot in memoria/task-elapsed-v1/.
	st := experience.NewStore(filepath.Join(dir, "memoria", experience.Room))
	var evs [12]memoria.Event
	for i := range evs {
		evs[i] = memoria.Event{A: i % 3, B: (i + 1) % 3, Outcome: i % 3}
	}
	if err := st.Learn("swm-mem-only", evs[:]); err != nil {
		t.Fatalf("experience.Store.Learn: %v", err)
	}

	opts := StarterAdapterOptions{
		Salt:        []byte("datadir-adapter-salt-16"),
		SourceClass: training.StarterSourceLocalOnly,
	}
	proj, err := ProjectDataDirStarterRows(dir, opts)
	if err != nil {
		t.Fatalf("ProjectDataDirStarterRows: %v", err)
	}
	if proj.Exclusions.MissingTimestamp != 2 || proj.Exclusions.AggregateOnlySkipped == 0 {
		t.Fatalf("expected 2 missing timestamps and aggregate memoria skipped, got %+v", proj.Exclusions)
	}

	res, err := training.BuildStarterSplit(proj.Rows, proj.BuildSplitOptions(opts))
	if err != nil {
		t.Fatalf("BuildStarterSplit from dataDir: %v", err)
	}
	// Verify remote_events.jsonl did NOT enter (only 2 roots: run-1 and ev-2).
	if res.Manifest.AggregateSupport.TotalDistinctRoots != 2 {
		t.Fatalf("expected 2 distinct roots (remote_events excluded), got %d", res.Manifest.AggregateSupport.TotalDistinctRoots)
	}
	// Multi-attempt duration from previous[0].started_at (1m) -> finished_at (12m) = 11m >= 300s (outcome 2).
	// Ops retry infra_lease_expiry must NOT be counted as rework defect (rework outcome 0).
	var foundRunDur2, foundRunRW0 bool
	for _, wr := range res.Train.Rows {
		if wr.Row.Source == "local_runs" && wr.Row.Specialist == startermemoria.SpecialistDuration && wr.Row.Outcome == 2 {
			foundRunDur2 = true
		}
		if wr.Row.Source == "local_runs" && wr.Row.Specialist == startermemoria.SpecialistReworkRisk && wr.Row.Outcome == 0 {
			foundRunRW0 = true
		}
	}
	if !foundRunDur2 || !foundRunRW0 {
		t.Fatalf("expected multi-attempt duration bucket 2 and ops-retry rework=0, got rows=%+v", res.Train.Rows)
	}

	// Explicitly requesting cumulative memoria alongside underlying events must fail closed.
	mixOpts := opts
	mixOpts.IncludeAggregateMemoria = true
	mixProj, err := ProjectDataDirStarterRows(dir, mixOpts)
	if err != nil {
		t.Fatalf("ProjectDataDirStarterRows(IncludeAggregateMemoria): %v", err)
	}
	if _, err := training.BuildStarterSplit(mixProj.Rows, mixProj.BuildSplitOptions(mixOpts)); !errors.Is(err, training.ErrCumulativeSnapshotMixed) {
		t.Fatalf("expected ErrCumulativeSnapshotMixed, got %v", err)
	}

	// Aggregate-only data without underlying events cannot be marked release-eligible.
	aggOnlyDir := t.TempDir()
	aggStore := experience.NewStore(filepath.Join(aggOnlyDir, "memoria", experience.Room))
	if err := aggStore.Learn("swm-agg-only", evs[:]); err != nil {
		t.Fatal(err)
	}
	aggOpts := StarterAdapterOptions{
		Salt:                    []byte("agg-only-salt-16b!"),
		SourceClass:             training.StarterSourceReleaseEligible,
		IncludeAggregateMemoria: true,
	}
	aggProj, err := ProjectDataDirStarterRows(aggOnlyDir, aggOpts)
	if err != nil {
		t.Fatalf("ProjectDataDirStarterRows(aggOnly): %v", err)
	}
	if _, err := training.BuildStarterSplit(aggProj.Rows, aggProj.BuildSplitOptions(aggOpts)); !errors.Is(err, training.ErrAggregateIneligible) {
		t.Fatalf("expected ErrAggregateIneligible, got %v", err)
	}
}

func TestStarterAdapterCrossSourceDedupConflictAndExposureRecords(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC)
	salt := []byte("cross-source-salt-16b!")
	opts := StarterAdapterOptions{
		Salt:        salt,
		SourceClass: training.StarterSourceLocalOnly,
	}

	// Valid ExposureRecord + missing-timestamp ExposureRecord.
	validExp := TimestampedExposureRecord{
		RootStartedUTC: base,
		RootEndedUTC:   base.Add(20 * time.Minute),
		Source:         "exposure_log",
		Record: training.ExposureRecord{
			RootID:       "rt_shared_1",
			TaskID:       "tk_shared_1",
			TaskAuthorID: "au_worker_1",
			CostTier:     "standard",
			Proposal: &training.ProposalStage{
				ProposalID:     "pr_1",
				Cogito:         training.CogitoDuration,
				ProposedAction: rework.ActionNormal,
				Features:       []float64{1.0, 0.2, 1.0},
				RawProbability: 0.45,
				CalibratedProb: 0.45,
				RiskBPS:        4500,
				ContextIndex:   0,
				PreClaimOnly:   true,
			},
			Arbitration: &training.ArbitrationStage{
				ArbitrationID:    "ar_1",
				ArbitratedAction: rework.ActionNormal,
				Permitted:        true,
			},
			Exposure: &training.ActualExposureStage{
				ExposureID:        "ex_1",
				AppliedAction:     rework.ActionNormal,
				AttemptCount:      1,
				DurationMS:        15000, // 15s -> duration outcome 0
				AppliedPrediction: true,
			},
			Outcome: &training.IndependentOutcomeStage{
				OutcomeID:           "ou_1",
				WitnessID:           "wt_verifier_1",
				WitnessRole:         "verifier",
				LabelSource:         "independent_witness",
				RetryReason:         training.RetryNone,
				FirstGenAccepted:    true,
				AcceptedGeneration:  1,
				IndependentApproved: true,
			},
		},
	}
	missingTS := validExp
	missingTS.RootStartedUTC = time.Time{}

	expProj, err := ProjectTimestampedExposureRecords([]TimestampedExposureRecord{validExp, missingTS}, opts)
	if err != nil {
		t.Fatalf("ProjectTimestampedExposureRecords: %v", err)
	}
	if len(expProj.Rows) != 1 || expProj.Exclusions.MissingTimestamp != 1 {
		t.Fatalf("unexpected exposure projection: rows=%d excl=%+v", len(expProj.Rows), expProj.Exclusions)
	}

	// Identical observation from SwarmHistory -> must deduplicate cleanly.
	snap := HistorySwarmSnapshot{
		SwarmID:   "rt_shared_1",
		Status:    "completed",
		CreatedAt: base,
		UpdatedAt: base.Add(20 * time.Minute),
		Tasks: map[string]*HistoryTaskRecord{
			"tk_shared_1": {
				Name:       "tk_shared_1",
				Status:     "accepted",
				ReadOnly:   true,
				CreatedAt:  base,
				UpdatedAt:  base.Add(10 * time.Minute),
				ClaimedAt:  ptrTime(base.Add(time.Minute)),
				ReportedAt: ptrTime(base.Add(time.Minute + 15*time.Second)),
			},
		},
	}
	snapProj, err := ProjectSwarmHistorySnapshots([]HistorySwarmSnapshot{snap}, opts)
	if err != nil {
		t.Fatalf("ProjectSwarmHistorySnapshots: %v", err)
	}

	merged := MergeStarterProjections(expProj, snapProj)
	res, err := training.BuildStarterSplit(merged.Rows, merged.BuildSplitOptions(opts))
	if err != nil {
		t.Fatalf("BuildStarterSplit(merged): %v", err)
	}
	if res.Manifest.Exclusions.DuplicateFacts != 1 || res.Manifest.AggregateSupport.Duration.Train.TaskCount != 1 {
		t.Fatalf("expected 1 duplicate deduped and 1 task, got excl=%+v train=%+v",
			res.Manifest.Exclusions, res.Manifest.AggregateSupport.Duration.Train)
	}

	// Conflicting duration outcome from second source -> ErrStarterSplitConflict.
	snap.Tasks["tk_shared_1"].ReportedAt = ptrTime(base.Add(10 * time.Minute)) // bucket 2 != bucket 0
	conflictProj, err := ProjectSwarmHistorySnapshots([]HistorySwarmSnapshot{snap}, opts)
	if err != nil {
		t.Fatal(err)
	}
	badMerged := MergeStarterProjections(expProj, conflictProj)
	if _, err := training.BuildStarterSplit(badMerged.Rows, badMerged.BuildSplitOptions(opts)); !errors.Is(err, training.ErrStarterSplitConflict) {
		t.Fatalf("expected ErrStarterSplitConflict on cross-source mismatch, got %v", err)
	}
}

func ptrTime(t time.Time) *time.Time { return &t }

func writeRunJSON(t *testing.T, path string, obj any) {
	t.Helper()
	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func mustJSONStr(t *testing.T, obj any) string {
	t.Helper()
	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
