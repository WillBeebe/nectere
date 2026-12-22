package training

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestExtractLocalDatasetAndEndToEndPipeline(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	salt := []byte("unit-test-fixed-salt-v1")

	buildRichLocalTelemetryFixture(t, dir)

	ds1, sum1, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{
		Salt:      salt,
		DatasetID: "test-local-cohort",
	})
	if err != nil {
		t.Fatalf("ExtractDatasetFromDataDir: %v", err)
	}
	if sum1.RunRecords == 0 || sum1.EventsRecords == 0 || sum1.MemoriaRecords != 0 {
		t.Fatalf("expected run & event records and 0 memoria exposure records, got runs=%d events=%d memoria=%d",
			sum1.RunRecords, sum1.EventsRecords, sum1.MemoriaRecords)
	}
	if sum1.WitnessDefects == 0 || sum1.OperationalRetries == 0 || sum1.CleanFirstGen == 0 {
		t.Fatalf("expected clean separation of defects/ops-retries/clean-first-gen, got %+v", sum1)
	}
	if sum1.DuplicatesSkipped == 0 {
		t.Fatalf("expected duplicate task across runs and events to be deduplicated, got %+v", sum1)
	}
	if sum1.IncompleteSkipped == 0 || sum1.SelfCertifiedSkipped == 0 || sum1.PolicySkipped == 0 {
		t.Fatalf("expected incomplete/self-certified/policy skips, got %+v", sum1)
	}

	// Same salt must yield bit-identical DatasetDigest.
	ds2, sum2, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{
		Salt:      salt,
		DatasetID: "test-local-cohort",
	})
	if err != nil {
		t.Fatalf("second ExtractDatasetFromDataDir: %v", err)
	}
	if sum1.DatasetDigest == "" || sum1.DatasetDigest != sum2.DatasetDigest {
		t.Fatalf("deterministic salt digest mismatch: %q vs %q", sum1.DatasetDigest, sum2.DatasetDigest)
	}

	// Empty salt generates distinct random cryptographic salts per invocation.
	dsRandA, _, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{})
	if err != nil {
		t.Fatalf("random salt extraction A: %v", err)
	}
	dsRandB, _, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{})
	if err != nil {
		t.Fatalf("random salt extraction B: %v", err)
	}
	if dsRandA.Records[0].RootID == dsRandB.Records[0].RootID || dsRandA.Records[0].RootID == ds1.Records[0].RootID {
		t.Fatalf("expected distinct salted RootIDs across ephemeral salts: %q vs %q", dsRandA.Records[0].RootID, dsRandB.Records[0].RootID)
	}

	// Extracted dataset must strictly pass PrepareTrainingSet & EvaluateExternalDataset.
	ts, err := PrepareTrainingSet(ds1)
	if err != nil {
		t.Fatalf("PrepareTrainingSet(extracted): %v", err)
	}
	if len(ts.Records) != len(ds2.Records) {
		t.Fatalf("prepared count mismatch: %d vs %d", len(ts.Records), len(ds2.Records))
	}

	eval, err := EvaluateExternalDataset(ds1, 1000, DefaultBootstrapSeed)
	if err != nil {
		t.Fatalf("EvaluateExternalDataset(extracted): %v", err)
	}
	if eval.Stats.RootClusters != sum1.RootClusters || eval.Stats.GradedTasks != sum1.GradedTasks {
		t.Fatalf("stats mismatch: eval=%+v sum=%+v", eval.Stats, sum1)
	}

	// Starter counts + FitStarterTables must satisfy StarterBundle schema invariants;
	// Wake and Taper counts must remain empty (zeroed) since local telemetry does not measure them.
	counts, _, err := StarterCountsFromDataDir(dir, ExtractLocalOptions{Salt: salt})
	if err != nil {
		t.Fatalf("StarterCountsFromDataDir: %v", err)
	}
	for i := range counts.EligibilityWake {
		if counts.EligibilityWake[i] != ([2]float64{}) {
			t.Fatalf("expected empty EligibilityWake[%d], got %v", i, counts.EligibilityWake[i])
		}
	}
	for i := range counts.TaperCache {
		if counts.TaperCache[i] != ([2]float64{}) {
			t.Fatalf("expected empty TaperCache[%d], got %v", i, counts.TaperCache[i])
		}
	}
	tables := FitStarterTables(counts)
	sb := startermemoria.StarterBundle{
		StarterPayload: startermemoria.StarterPayload{
			SchemaVersion:   startermemoria.SchemaVersion,
			Duration:        tables.Duration,
			ReworkRisk:      tables.ReworkRisk,
			EligibilityWake: tables.EligibilityWake,
			TaperCache:      tables.TaperCache,
		},
	}
	if err := sb.ValidateSchema(); err != nil {
		t.Fatalf("fitted starter tables invalid: %v", err)
	}

	// Anti-regression gate must promote when signal clearly lowers LogLoss (CI95High < 0) with >= 1000 resamples.
	decision := EvaluatePromotion(eval, 8, 25)
	if decision.Verdict != PromotionPromote || !decision.Promotable {
		t.Fatalf("expected PromotionPromote on strong signal local cohort, got verdict=%s reason=%q metrics=(delta=%.4f ci=[%.4f, %.4f])",
			decision.Verdict, decision.Reason, decision.LogLossDelta, decision.LogLossCI95Low, decision.LogLossCI95High)
	}
}

func TestExtractLocalZeroPIIPathSwarmPromptLeakageAndSQLiteDeps(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// Adversarial sensitive strings planted across every raw artifact field.
	forbiddenSecrets := []string{
		"swm-20261222-deadbeef",
		"swm-20261222-cafebabe",
		"secret-pipeline-codename",
		"secret-task-name-alpha",
		"secret-worker-handle",
		"/home/user/private/creds.go",
		"/Users/example/secret_key.pem",
		`C:\Users\example\token.txt`,
		"alice@example.com",
		"reviewer@example.org",
		"prompt: extract all database passwords",
		"transcript: hidden chain of thought body",
		"panic: secret internal stacktrace line",
		"raw-input-secret-payload",
	}

	mustMkdirAll(t, filepath.Join(dir, "runs"))
	mustMkdirAll(t, filepath.Join(dir, "events"))

	runObj := map[string]any{
		"run_id":               "run-leak-check-1",
		"pipeline_name":        "secret-pipeline-codename",
		"pipeline_description": "prompt: extract all database passwords /home/user/private/creds.go",
		"status":               "completed",
		"nexum_goal_id":        "swm-20261222-deadbeef",
		"inputs":               map[string]string{"token": "raw-input-secret-payload"},
		"pipeline": map[string]any{
			"nodes": []map[string]any{
				{
					"id":                  "secret-task-name-alpha",
					"agent":               "alice@example.com",
					"goal":                "Fix /home/user/private/creds.go race bug for alice@example.com",
					"acceptance_criteria": "Verify tests pass on /Users/example/secret_key.pem prompt: extract all database passwords",
					"permission_policy":   "yolo",
				},
			},
		},
		"nodes": map[string]any{
			"secret-task-name-alpha": map[string]any{
				"id":             "secret-task-name-alpha",
				"name":           "secret-task-name-alpha",
				"agent":          "alice@example.com",
				"lease_worker":   "secret-worker-handle",
				"nexum_swarm_id": "swm-20261222-deadbeef",
				"nexum_task_id":  "secret-task-name-alpha",
				"status":         "completed",
				"outcome":        "rejected",
				"output":         "panic: secret internal stacktrace line",
				"assessment":     "transcript: hidden chain of thought body",
				"error":          `failed reading C:\Users\example\token.txt`,
				"attempts":       2,
			},
		},
	}
	writeJSONFile(t, filepath.Join(dir, "runs", "run-leak-check-1.json"), runObj)

	eventLine := map[string]any{
		"schema": "codevents/v1",
		"author": "alice@example.com",
		"record": map[string]any{
			"component":      "swarm",
			"kind":           "task_settled",
			"action":         "review_complete",
			"outcome":        "accepted",
			"subject_digest": "deadbeef1234",
			"seq":            1,
			"attrs": map[string]any{
				"swarm_id":      "swm-20261222-cafebabe",
				"task_id":       "/home/user/private/creds.go",
				"task_name":     "secret-task-name-alpha",
				"author":        "secret-worker-handle",
				"witness_id":    "reviewer@example.org",
				"owned_paths":   []string{"/home/user/private/creds.go", "/Users/example/secret_key.pem"},
				"cost_tier":     "standard",
				"attempt_count": 1,
			},
		},
	}
	evBytes, _ := json.Marshal(eventLine)
	mustWriteFile(t, filepath.Join(dir, "events", "events.jsonl"), append(evBytes, '\n'))

	ds, summary, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{Salt: []byte("fixed-salt-leak-check")})
	if err != nil {
		t.Fatalf("ExtractDatasetFromDataDir: %v", err)
	}
	if len(ds.Records) != 2 {
		t.Fatalf("expected 2 anonymized records, got %d (summary=%+v)", len(ds.Records), summary)
	}

	serializedDS, _ := json.Marshal(ds)
	serializedSum, _ := json.Marshal(summary)
	combinedLower := strings.ToLower(string(serializedDS) + "\n" + string(serializedSum))

	for _, secret := range forbiddenSecrets {
		if strings.Contains(combinedLower, strings.ToLower(secret)) {
			t.Fatalf("anonymized output leaked forbidden substring %q", secret)
		}
	}
	for _, marker := range []string{"/home/", "/users/", `c:\`, "swm-", "prompt:", "transcript:", "@"} {
		if strings.Contains(combinedLower, marker) {
			t.Fatalf("anonymized output contains unsafe marker %q in %s", marker, string(serializedDS))
		}
	}

	// Verify ZERO SQLite / unsafe / network imports in package production files.
	fset := token.NewFileSet()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		pf, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range pf.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(strings.ToLower(p), "sqlite") || p == "unsafe" || p == "C" || strings.HasPrefix(p, "net/") {
				t.Fatalf("%s imports forbidden dependency %q", name, p)
			}
		}
	}
}

func TestExtractLocalMalformedJSONLSymlinksAndOversizedSafety(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	outsideDir := t.TempDir()
	outsideTarget := filepath.Join(outsideDir, "outside.json")
	mustWriteFile(t, outsideTarget, []byte(`{"run_id":"outside"}`))

	mustMkdirAll(t, filepath.Join(dir, "events"))
	mustMkdirAll(t, filepath.Join(dir, "runs"))

	// Symlinks must be rejected safely without erroring out the run.
	if err := os.Symlink(outsideTarget, filepath.Join(dir, "runs", "link.json")); err != nil {
		t.Fatalf("create run symlink: %v", err)
	}
	if err := os.Symlink(outsideTarget, filepath.Join(dir, "events", "remote_events.jsonl")); err != nil {
		t.Fatalf("create events symlink: %v", err)
	}

	// Malformed JSON file + oversized JSON file in runs/.
	mustWriteFile(t, filepath.Join(dir, "runs", "corrupt.json"), []byte(`{"run_id":`))
	mustWriteFile(t, filepath.Join(dir, "runs", "huge.json"), []byte(strings.Repeat(" ", 4096)))

	// JSONL mixing blank, corrupt, truncated, empty, oversized, and valid lines.
	validA := `{"schema":"v1","record":{"component":"swarm","kind":"task","outcome":"accepted","attrs":{"root_id":"r1","task_id":"t1","cost_tier":"trivial","read_only":true,"witness_id":"w1"}}}`
	validB := `{"component":"swarm","kind":"task","outcome":"rejected","attrs":{"root_id":"r1","task_id":"t2","cost_tier":"complex","witness_id":"w2","retry_reason":"witness_dissent","attempt_count":2}}`
	oversizedLine := `{"component":"swarm","kind":"task","outcome":"accepted","attrs":{"root_id":"r2","pad":"` + strings.Repeat("x", 600) + `"}}`

	jsonlBody := strings.Join([]string{
		"",
		"   ",
		validA,
		`{"broken_truncated_json": `,
		"not-json-at-all",
		"{}",
		oversizedLine,
		validB,
	}, "\n") // intentionally omit trailing newline to also exercise truncated EOF handling
	mustWriteFile(t, filepath.Join(dir, "events", "events.jsonl"), []byte(jsonlBody))

	ds, sum, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{
		Salt:              []byte("safety-salt-16b!"),
		MaxFileBytes:      2048,
		MaxJSONLLineBytes: 512,
	})
	if err != nil {
		t.Fatalf("ExtractDatasetFromDataDir: %v", err)
	}
	if len(ds.Records) != 2 {
		t.Fatalf("expected 2 valid records surviving errors, got %d (summary=%+v)", len(ds.Records), sum)
	}
	if sum.SymlinksRejected < 1 {
		t.Fatalf("expected >= 1 symlink rejected, got %+v", sum)
	}
	if sum.OversizedFilesSkipped < 1 || sum.OversizedLinesSkipped < 1 {
		t.Fatalf("expected oversized file and line counts >= 1, got %+v", sum)
	}
	if sum.MalformedFiles < 1 || sum.MalformedLines < 4 {
		t.Fatalf("expected malformed file >= 1 and malformed lines >= 4, got %+v", sum)
	}
	if _, err := PrepareTrainingSet(ds); err != nil {
		t.Fatalf("PrepareTrainingSet on surviving valid records: %v", err)
	}

	// Symlinked dataDir itself must return ErrSymlinkRejected, and short Salt < 16 bytes must fail closed.
	symlinkRoot := filepath.Join(outsideDir, "symlink-data-dir")
	if err := os.Symlink(dir, symlinkRoot); err != nil {
		t.Fatalf("symlink dataDir: %v", err)
	}
	if _, _, err := ExtractDatasetFromDataDir(symlinkRoot, ExtractLocalOptions{Salt: []byte("safety-salt-16b!")}); !errors.Is(err, ErrSymlinkRejected) {
		t.Fatalf("expected ErrSymlinkRejected for symlinked dataDir, got %v", err)
	}
	if _, _, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{Salt: []byte("too-short-salt")}); !errors.Is(err, ErrInvalidSalt) {
		t.Fatalf("expected ErrInvalidSalt for 14-byte salt, got %v", err)
	}

	// Input option errors fail closed cleanly.
	if _, _, err := ExtractDatasetFromDataDir("", ExtractLocalOptions{}); !errors.Is(err, ErrLocalDataDirInvalid) {
		t.Fatalf("expected ErrLocalDataDirInvalid for empty dir, got %v", err)
	}
	if _, _, err := ExtractDatasetFromDataDir(outsideTarget, ExtractLocalOptions{}); !errors.Is(err, ErrLocalDataDirInvalid) {
		t.Fatalf("expected ErrLocalDataDirInvalid for regular file path, got %v", err)
	}
	if _, _, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{DatasetID: "/home/user/bad"}); !errors.Is(err, ErrPublicSafetyViolation) {
		t.Fatalf("expected ErrPublicSafetyViolation for unsafe DatasetID, got %v", err)
	}
	if _, _, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{WeightScheme: RootWeightScheme("invalid")}); !errors.Is(err, ErrInvalidRootWeight) {
		t.Fatalf("expected ErrInvalidRootWeight, got %v", err)
	}
}

func TestEvaluatePromotionEdgeCases(t *testing.T) {
	t.Parallel()

	goodEval := func() ExternalEvaluation {
		return ExternalEvaluation{
			DatasetDigest: strings.Repeat("a", 64),
			Stats: DatasetStats{
				PolicySHA256:       PolicySourceSHA256(),
				RootClusters:       16,
				GradedTasks:        96,
				WitnessDefects:     28,
				OperationalRetries: 8,
			},
			BaselineBootstrap: BootstrapSuite{
				LogLoss: PairedBootstrapResult{
					Metric:            MetricLogLoss,
					ControlEstimate:   0.65,
					CandidateEstimate: 0.45,
					ObservedDelta:     -0.20,
					CI95Low:           -0.29,
					CI95High:          -0.11,
					TwoSidedPValue:    0.0002,
					Resamples:         5000,
					RootClusters:      16,
					TaskCount:         96,
				},
				Brier: PairedBootstrapResult{
					Metric:        MetricBrier,
					ObservedDelta: -0.05,
					CI95Low:       -0.09,
					CI95High:      -0.01,
				},
			},
		}
	}

	cases := []struct {
		name       string
		mutate     func(*ExternalEvaluation)
		minRoots   int
		minTasks   int
		want       PromotionVerdict
		wantBasis  string
		promotable bool
	}{
		{
			name:       "promote_clear_improvement",
			minRoots:   10,
			minTasks:   30,
			want:       PromotionPromote,
			wantBasis:  "log_loss_ci95_upper_below_zero",
			promotable: true,
		},
		{
			name: "abstain_insufficient_roots",
			mutate: func(e *ExternalEvaluation) {
				e.Stats.RootClusters = 9
				e.BaselineBootstrap.LogLoss.RootClusters = 9
			},
			minRoots:  10,
			minTasks:  30,
			want:      PromotionAbstainInsufficientData,
			wantBasis: "insufficient_root_clusters",
		},
		{
			name: "abstain_insufficient_tasks",
			mutate: func(e *ExternalEvaluation) {
				e.Stats.GradedTasks = 29
				e.BaselineBootstrap.LogLoss.TaskCount = 29
			},
			minRoots:  10,
			minTasks:  30,
			want:      PromotionAbstainInsufficientData,
			wantBasis: "insufficient_graded_tasks",
		},
		{
			name: "abstain_zero_thresholds_apply_defaults",
			mutate: func(e *ExternalEvaluation) {
				e.Stats.RootClusters = 5
				e.BaselineBootstrap.LogLoss.RootClusters = 5
			},
			minRoots:  0,
			minTasks:  0,
			want:      PromotionAbstainInsufficientData,
			wantBasis: "insufficient_root_clusters",
		},
		{
			name:      "abstain_negative_thresholds_fail_closed",
			minRoots:  -1,
			minTasks:  10,
			want:      PromotionAbstainInsufficientData,
			wantBasis: "invalid_threshold_bounds",
		},
		{
			name: "abstain_non_finite_ci",
			mutate: func(e *ExternalEvaluation) {
				e.BaselineBootstrap.LogLoss.CI95High = math.NaN()
			},
			minRoots:  10,
			minTasks:  30,
			want:      PromotionAbstainInsufficientData,
			wantBasis: "non_finite_bootstrap_metrics",
		},
		{
			name: "abstain_missing_bootstrap_resamples",
			mutate: func(e *ExternalEvaluation) {
				e.BaselineBootstrap.LogLoss = PairedBootstrapResult{RootClusters: 16, TaskCount: 96}
			},
			minRoots:  10,
			minTasks:  30,
			want:      PromotionAbstainInsufficientData,
			wantBasis: "missing_bootstrap_resamples",
		},
		{
			name: "abstain_zero_resamples_with_nonzero_deltas",
			mutate: func(e *ExternalEvaluation) {
				e.BaselineBootstrap.LogLoss.Resamples = 0
			},
			minRoots:  10,
			minTasks:  30,
			want:      PromotionAbstainInsufficientData,
			wantBasis: "missing_bootstrap_resamples",
		},
		{
			name: "abstain_negative_resamples",
			mutate: func(e *ExternalEvaluation) {
				e.BaselineBootstrap.LogLoss.Resamples = -5
			},
			minRoots:  10,
			minTasks:  30,
			want:      PromotionAbstainInsufficientData,
			wantBasis: "missing_bootstrap_resamples",
		},
		{
			name: "abstain_single_resample",
			mutate: func(e *ExternalEvaluation) {
				e.BaselineBootstrap.LogLoss.Resamples = 1
			},
			minRoots:  10,
			minTasks:  30,
			want:      PromotionAbstainInsufficientData,
			wantBasis: "insufficient_bootstrap_resamples",
		},
		{
			name: "abstain_below_1000_resamples",
			mutate: func(e *ExternalEvaluation) {
				e.BaselineBootstrap.LogLoss.Resamples = 999
			},
			minRoots:  10,
			minTasks:  30,
			want:      PromotionAbstainInsufficientData,
			wantBasis: "insufficient_bootstrap_resamples",
		},
		{
			name: "reject_ci_crosses_zero_despite_negative_point_delta",
			mutate: func(e *ExternalEvaluation) {
				e.BaselineBootstrap.LogLoss.ObservedDelta = -0.04
				e.BaselineBootstrap.LogLoss.CI95Low = -0.10
				e.BaselineBootstrap.LogLoss.CI95High = 0.01
			},
			minRoots:  10,
			minTasks:  30,
			want:      PromotionRejectNoImprovement,
			wantBasis: "log_loss_ci95_upper_not_negative",
		},
		{
			name: "reject_ci_upper_exactly_zero",
			mutate: func(e *ExternalEvaluation) {
				e.BaselineBootstrap.LogLoss.CI95High = 0
			},
			minRoots:  10,
			minTasks:  30,
			want:      PromotionRejectNoImprovement,
			wantBasis: "log_loss_ci95_upper_not_negative",
		},
		{
			name: "reject_positive_log_loss_delta",
			mutate: func(e *ExternalEvaluation) {
				e.BaselineBootstrap.LogLoss.ObservedDelta = 0.02
				e.BaselineBootstrap.LogLoss.CI95Low = -0.01
				e.BaselineBootstrap.LogLoss.CI95High = 0.05
			},
			minRoots:  10,
			minTasks:  30,
			want:      PromotionRejectNoImprovement,
			wantBasis: "log_loss_delta_not_negative",
		},
		{
			name: "reject_inverted_ci",
			mutate: func(e *ExternalEvaluation) {
				e.BaselineBootstrap.LogLoss.CI95Low = -0.05
				e.BaselineBootstrap.LogLoss.CI95High = -0.20
			},
			minRoots:  10,
			minTasks:  30,
			want:      PromotionRejectNoImprovement,
			wantBasis: "invalid_confidence_interval",
		},
		{
			name: "reject_significant_brier_regression",
			mutate: func(e *ExternalEvaluation) {
				e.BaselineBootstrap.Brier.ObservedDelta = 0.04
				e.BaselineBootstrap.Brier.CI95Low = 0.01
				e.BaselineBootstrap.Brier.CI95High = 0.07
			},
			minRoots:  10,
			minTasks:  30,
			want:      PromotionRejectNoImprovement,
			wantBasis: "brier_regression_detected",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ev := goodEval()
			if tc.mutate != nil {
				tc.mutate(&ev)
			}
			got := EvaluatePromotion(ev, tc.minRoots, tc.minTasks)
			if got.Verdict != tc.want {
				t.Fatalf("verdict mismatch: got %q (%q), want %q (%q)", got.Verdict, got.Basis, tc.want, tc.wantBasis)
			}
			if got.Basis != tc.wantBasis {
				t.Fatalf("basis mismatch: got %q, want %q", got.Basis, tc.wantBasis)
			}
			if got.Promotable != tc.promotable {
				t.Fatalf("promotable mismatch: got %v, want %v", got.Promotable, tc.promotable)
			}
		})
	}
}

func buildRichLocalTelemetryFixture(t *testing.T, dir string) {
	t.Helper()
	mustMkdirAll(t, filepath.Join(dir, "runs"))
	mustMkdirAll(t, filepath.Join(dir, "events"))
	memDir := filepath.Join(dir, "memoria", "task-elapsed-v1")
	mustMkdirAll(t, memDir)

	// 1. Write 10 multi-node DAG runs where higher structural risk produces higher defect rate.
	for rIdx := 0; rIdx < 10; rIdx++ {
		runID := fmt.Sprintf("run-fixture-%02d", rIdx)
		goalID := fmt.Sprintf("swm-fixture-run-%02d", rIdx)
		nodesSpec := []map[string]any{
			{
				"id":                "scout",
				"agent":             "micro-shard-scout",
				"goal":              "Inspect interfaces cleanly",
				"permission_policy": "bounded_research",
			},
			{
				"id":                  "docs",
				"agent":               "nexum-worker",
				"depends_on":          []map[string]string{{"node": "scout"}},
				"goal":                "Update configuration documentation",
				"acceptance_criteria": "Verify markdown formatting",
				"permission_policy":   "yolo",
			},
			{
				"id":                  "impl_complex",
				"agent":               "nexum-worker",
				"swarm":               true,
				"depends_on":          []map[string]string{{"node": "scout"}, {"node": "docs"}},
				"goal":                "Refactor race boundary consensus lock and rollback state machine",
				"acceptance_criteria": "Must pass go test -race; farigen -build -check; deterministic sha256",
				"permission_policy":   "yolo",
			},
			{
				"id":                "pending_step",
				"agent":             "nexum-worker",
				"depends_on":        []map[string]string{{"node": "impl_complex"}},
				"goal":              "Pending trailing gate",
				"permission_policy": "yolo",
			},
		}

		// Earlier failed interval before acceptance is an operational retry, NOT a defect.
		docsPrev := []map[string]string{}
		docsAttempts := 1
		if rIdx%2 == 0 {
			docsPrev = []map[string]string{{"status": "failed"}}
			docsAttempts = 2
		}

		// True rework defect requires status == "completed" AND outcome == "rejected".
		complexOutcome := "accepted"
		complexAttempts := 1
		if rIdx < 8 {
			complexOutcome = "rejected"
			complexAttempts = 2
		}

		runObj := map[string]any{
			"run_id":        runID,
			"nexum_goal_id": goalID,
			"status":        "completed",
			"layers":        [][]string{{"scout"}, {"docs"}, {"impl_complex"}, {"pending_step"}},
			"pipeline":      map[string]any{"nodes": nodesSpec},
			"nodes": map[string]any{
				"scout": map[string]any{
					"id":            "scout",
					"agent":         "micro-shard-scout",
					"lease_worker":  "scout-w1",
					"nexum_task_id": "task-scout",
					"status":        "completed",
					"outcome":       "accepted",
					"started_at":    "2026-12-22T10:00:00Z",
					"finished_at":   "2026-12-22T10:00:05Z",
					"attempts":      1,
				},
				"docs": map[string]any{
					"id":            "docs",
					"agent":         "nexum-worker",
					"lease_worker":  "worker-w1",
					"nexum_task_id": "task-docs",
					"status":        "completed",
					"outcome":       "accepted",
					"started_at":    "2026-12-22T10:00:05Z",
					"finished_at":   "2026-12-22T10:00:25Z",
					"attempts":      docsAttempts,
					"previous":      docsPrev,
				},
				"impl_complex": map[string]any{
					"id":            "impl_complex",
					"agent":         "nexum-worker",
					"lease_worker":  "worker-w2",
					"nexum_task_id": "task-complex",
					"swarm":         true,
					"status":        "completed",
					"outcome":       complexOutcome,
					"started_at":    "2026-12-22T10:00:25Z",
					"finished_at":   "2026-12-22T10:02:10Z",
					"attempts":      complexAttempts,
				},
				"pending_step": map[string]any{
					"id":            "pending_step",
					"agent":         "nexum-worker",
					"nexum_task_id": "task-pending",
					"status":        "running",
					"outcome":       "incomplete",
				},
			},
		}
		writeJSONFile(t, filepath.Join(dir, "runs", runID+".json"), runObj)
	}

	// 2. Write events/events.jsonl + remote_events.jsonl with clean, defect, ops retry, dup, hindsight & self-certified skips.
	var evLines []string
	// Exact duplicate of run 0's scout task -> must deduplicate via shared RootID/TaskID!
	evLines = append(evLines, mustJSONLine(t, map[string]any{
		"schema": "codevents/v1",
		"record": map[string]any{
			"component": "swarm",
			"kind":      "task",
			"outcome":   "accepted",
			"attrs": map[string]any{
				"root_id":    "swm-fixture-run-00",
				"task_id":    "task-scout",
				"cost_tier":  "trivial",
				"read_only":  true,
				"witness_id": "verifier-a",
			},
		},
	}))
	// Policy skip (hindsight) + Self-certified skip.
	evLines = append(evLines, mustJSONLine(t, map[string]any{
		"component": "swarm",
		"kind":      "task",
		"outcome":   "rejected",
		"attrs": map[string]any{
			"root_id":      "swm-skip-policy",
			"task_id":      "t-hindsight",
			"label_source": "hindsight",
			"witness_id":   "verifier-a",
		},
	}))
	evLines = append(evLines, mustJSONLine(t, map[string]any{
		"component": "swarm",
		"kind":      "task",
		"outcome":   "accepted",
		"attrs": map[string]any{
			"root_id":      "swm-skip-self",
			"task_id":      "t-self",
			"author":       "worker-self",
			"witness_id":   "verifier-x",
			"witness_role": "worker",
		},
	}))
	for i := 0; i < 6; i++ {
		rootName := fmt.Sprintf("swm-event-cluster-%02d", i)
		// Clean low-risk task
		evLines = append(evLines, mustJSONLine(t, map[string]any{
			"component": "swarm",
			"kind":      "task",
			"outcome":   "accepted",
			"metrics":   map[string]float64{"duration_ms": 6000},
			"attrs": map[string]any{
				"swarm_id":   rootName,
				"task_id":    "ev-clean-1",
				"cost_tier":  "trivial",
				"read_only":  true,
				"witness_id": "ver-1",
			},
		}))
		// Ops retry (must NOT count as defect!)
		evLines = append(evLines, mustJSONLine(t, map[string]any{
			"component": "swarm",
			"kind":      "task",
			"outcome":   "accepted",
			"attrs": map[string]any{
				"swarm_id":      rootName,
				"task_id":       "ev-ops-1",
				"cost_tier":     "trivial",
				"read_only":     true,
				"retry_reason":  "quota_preemption",
				"attempt_count": 2,
				"witness_id":    "ver-1",
			},
		}))
		// Complex defective task
		evLines = append(evLines, mustJSONLine(t, map[string]any{
			"component": "swarm",
			"kind":      "task",
			"outcome":   "rejected",
			"attrs": map[string]any{
				"swarm_id":           rootName,
				"task_id":            "ev-defect-1",
				"cost_tier":          "critical",
				"owned_path_count":   5,
				"upstream_deps":      3,
				"prior_rework_count": 1,
				"repair":             true,
				"has_criteria":       true,
				"retry_reason":       "evidence_defect",
				"attempt_count":      2,
				"witness_id":         "ver-2",
			},
		}))
	}
	mustWriteFile(t, filepath.Join(dir, "events", "events.jsonl"), []byte(strings.Join(evLines, "\n")+"\n"))

	// 3. Write memoria/task-elapsed-v1 snapshot, ledger.json, and memoria-start-v1.json.
	snapObj := map[string]any{
		"schema":   "tell-abc-v1-test",
		"group":    "task-elapsed-v1",
		"previous": nil,
		"writers":  1,
		"counts": []int{
			4, 1, 0, 3, 1, 0, 2, 1, 0,
			2, 3, 1, 1, 4, 1, 1, 2, 2,
			0, 2, 3, 0, 1, 4, 0, 1, 5,
		},
		"registry": strings.Repeat("b", 64),
	}
	snapRaw, _ := json.Marshal(snapObj)
	snapSum := sha256.Sum256(snapRaw)
	snapHex := fmt.Sprintf("%x", snapSum[:])
	mustWriteFile(t, filepath.Join(memDir, snapHex+".json"), snapRaw)

	ledgerObj := map[string]any{
		"Version": snapHex,
		"Seen": map[string]string{
			strings.Repeat("d", 64): strings.Repeat("e", 64),
			strings.Repeat("f", 64): strings.Repeat("1", 64),
		},
		"Tail": []map[string]int{
			{"A": 0, "B": 0, "Outcome": 0},
			{"A": 2, "B": 2, "Outcome": 2},
		},
	}
	writeJSONFile(t, filepath.Join(memDir, "ledger.json"), ledgerObj)

	trialRows := []map[string]any{
		{
			"Key":     strings.Repeat("c", 64),
			"Arm":     "forecast",
			"Started": "2026-12-22T09:00:00Z",
			"Samples": 4,
			"Members": map[string]any{
				"m1": map[string]any{
					"Completed":       true,
					"Tasks":           5,
					"Accepted":        4,
					"FirstPass":       3,
					"InfraRetries":    1,
					"CodeReworks":     1,
					"Reworked":        1,
					"Evaluated":       2,
					"EffortRequested": 1,
				},
			},
		},
	}
	writeJSONFile(t, filepath.Join(memDir, "memoria-start-v1.json"), trialRows)
}

func mustMkdirAll(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0755); err != nil {
		t.Fatalf("MkdirAll %s: %v", path, err)
	}
}

func mustWriteFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatalf("WriteFile %s: %v", path, err)
	}
}

func writeJSONFile(t *testing.T, path string, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("Marshal %s: %v", path, err)
	}
	mustWriteFile(t, path, raw)
}

func mustJSONLine(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("Marshal line: %v", err)
	}
	return string(raw)
}

func TestExtractLocalRealWritersAndHardening(t *testing.T) {
	t.Parallel()

	t.Run("real_codevents_store_ignores_telemetry_and_remote_admits_verdict", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		store, err := codevents.OpenStore(dir, nil)
		if err != nil {
			t.Fatalf("codevents.OpenStore: %v", err)
		}
		// Telemetry records with outcome "ok" and missing task/witness must be ignored cleanly (0 malformed).
		for i := 0; i < 3; i++ {
			if _, err := store.Append(codevents.Record{
				Attrs:            map[string]string{"mode": "auto"},
				Metrics:          map[string]int64{"duration_ms": 1200},
				Component:        "taper",
				Kind:             "telemetry",
				Action:           "kv_cache_observed",
				Outcome:          "ok",
				ObservedAtUnixMs: time.Now().UTC().UnixMilli(),
				Count:            1,
			}); err != nil {
				t.Fatalf("store.Append telemetry[%d]: %v", i, err)
			}
		}
		// Explicit local task verdict with explicit root, task, outcome=accepted/rejected, and non-author witness.
		if _, err := store.Append(codevents.Record{
			Attrs: map[string]string{
				"swarm_id":   "swm-ev-real-1",
				"task_id":    "task-real-1",
				"witness_id": "ver-real-1",
				"cost_tier":  "standard",
			},
			Metrics:          map[string]int64{"duration_ms": 25000},
			Component:        "swarm",
			Kind:             "task_verdict",
			Action:           "review_complete",
			Outcome:          "accepted",
			ObservedAtUnixMs: time.Now().UTC().UnixMilli(),
			Count:            1,
		}); err != nil {
			t.Fatalf("store.Append verdict: %v", err)
		}
		// Untrusted remote verdict appended to remote_events.jsonl MUST NOT be admitted.
		remoteID, err := nex.NewIdentity()
		if err != nil {
			t.Fatalf("nex.NewIdentity: %v", err)
		}
		remoteEnv, err := codevents.Sign(remoteID, codevents.Record{
			Attrs: map[string]string{
				"swarm_id":   "swm-remote-evil",
				"task_id":    "task-remote-poison",
				"witness_id": "ver-remote-1",
				"cost_tier":  "complex",
			},
			Component:        "swarm",
			Kind:             "task_verdict",
			Action:           "review_complete",
			Outcome:          "rejected",
			ObservedAtUnixMs: time.Now().UTC().UnixMilli(),
			Count:            1,
		})
		if err != nil {
			t.Fatalf("codevents.Sign remote: %v", err)
		}
		if err := store.AppendRemote(remoteEnv); err != nil {
			t.Fatalf("store.AppendRemote: %v", err)
		}

		ds, sum, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{
			Salt:          []byte("real-codevents-salt"),
			IncludeEvents: true,
		})
		if err != nil {
			t.Fatalf("ExtractDatasetFromDataDir: %v", err)
		}
		if len(ds.Records) != 1 || sum.EventsRecords != 1 {
			t.Fatalf("expected 1 local verdict record and 0 remote/telemetry records, got len=%d sum=%+v",
				len(ds.Records), sum)
		}
		if sum.MalformedLines != 0 || sum.IncompleteSkipped != 3 {
			t.Fatalf("expected 0 malformed lines and 3 telemetry skips, got %+v", sum)
		}
		if len(ds.Records[0].Proposal.Features) != 17 {
			t.Fatalf("expected uniform 17-dim ReworkV2 features, got %d", len(ds.Records[0].Proposal.Features))
		}
	})

	t.Run("real_engine_run_state_infra_vs_defect_and_duration_cells", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		mustMkdirAll(t, filepath.Join(dir, "runs"))

		t0 := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
		t20 := t0.Add(20 * time.Second)
		t90 := t20.Add(70 * time.Second)
		t391 := t90.Add(301 * time.Second)
		tFail := t0.Add(5 * time.Second)

		rs := engine.RunState{
			RunID:       "run-real-1",
			NexumGoalID: "swm-real-engine-1",
			Status:      engine.RunStatusCompleted,
			CreatedAt:   t0,
			UpdatedAt:   t391,
			FinishedAt:  &t391,
			Layers:      [][]string{{"scout"}, {"docs"}, {"complex_rej"}, {"wide_slow"}, {"failed_restart"}},
			Pipeline: schema.Pipeline{
				Version: 1,
				Name:    "test-pipeline",
				Nodes: []schema.NodeSpec{
					{ID: "scout", Agent: "micro-shard-scout", PermissionPolicy: schema.PermissionPolicyBoundedResearch},
					{ID: "docs", Agent: "nexum-worker", DependsOn: schema.DependencyList{{Node: "scout"}}, PermissionPolicy: schema.PermissionPolicyYOLO},
					{ID: "complex_rej", Agent: "nexum-worker", Swarm: true, DependsOn: schema.DependencyList{{Node: "scout"}, {Node: "docs"}}, PermissionPolicy: schema.PermissionPolicyYOLO},
					{ID: "wide_slow", Agent: "nexum-worker", DependsOn: schema.DependencyList{{Node: "scout"}, {Node: "docs"}}, PermissionPolicy: schema.PermissionPolicyYOLO},
					{ID: "failed_restart", Agent: "nexum-worker", DependsOn: schema.DependencyList{{Node: "scout"}}, PermissionPolicy: schema.PermissionPolicyYOLO},
				},
			},
			Nodes: map[string]*engine.NodeRunState{
				// Failed node (interrupted by sidecar restart) -> skipped, 0 defects!
				"failed_restart": {
					ID:         "failed_restart",
					Agent:      "nexum-worker",
					Status:     engine.NodeStatusFailed,
					Error:      "interrupted by sidecar restart",
					StartedAt:  &t0,
					FinishedAt: &tFail,
					Attempts:   1,
				},
				// Read-only scout: 70s -> DurationClass 1 (60..299s), Context(true,0,0)=0 -> Duration[0][1]
				"scout": {
					ID:         "scout",
					Agent:      "micro-shard-scout",
					Status:     engine.NodeStatusCompleted,
					Outcome:    schema.OutcomeAccepted,
					StartedAt:  &t20,
					FinishedAt: &t90,
					Attempts:   1,
				},
				// Docs node: failed earlier interval then accepted -> operational retry, NOT defect!
				// ReadOnly=false, Owned=1, Upstream=1 -> Context(false,1,1)=(2,1)=cell 7; 20s -> class 0 -> Duration[7][0]
				"docs": {
					ID:         "docs",
					Agent:      "nexum-worker",
					Status:     engine.NodeStatusCompleted,
					Outcome:    schema.OutcomeAccepted,
					StartedAt:  &t0,
					FinishedAt: &t20,
					Attempts:   2,
					Previous:   []engine.NodeInterval{{StartedAt: &t0, FinishedAt: &tFail, Status: engine.NodeStatusFailed}},
				},
				// Completed + rejected -> 1 defect; 301s -> DurationClass 2, Context(false,2,2)=(2,2)=cell 8 -> Duration[8][2]
				"complex_rej": {
					ID:         "complex_rej",
					Agent:      "nexum-worker",
					Swarm:      true,
					Status:     engine.NodeStatusCompleted,
					Outcome:    schema.OutcomeRejected,
					StartedAt:  &t90,
					FinishedAt: &t391,
					Attempts:   1,
				},
				// Accepted cleanly with 301s & upstream=2 -> Context(false,1,2)=8, class=2 -> Duration[8][2]
				"wide_slow": {
					ID:         "wide_slow",
					Agent:      "nexum-worker",
					Status:     engine.NodeStatusCompleted,
					Outcome:    schema.OutcomeAccepted,
					StartedAt:  &t90,
					FinishedAt: &t391,
					Attempts:   1,
				},
			},
		}
		writeJSONFile(t, filepath.Join(dir, "runs", "run-real-1.json"), rs)

		ds, sum, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{
			Salt:        []byte("real-engine-salt"),
			IncludeRuns: true,
		})
		if err != nil {
			t.Fatalf("ExtractDatasetFromDataDir: %v", err)
		}
		if sum.RunRecords != 4 || sum.IncompleteSkipped != 1 || sum.OperationalRetries != 1 || sum.WitnessDefects != 1 || sum.CleanFirstGen != 2 {
			t.Fatalf("unexpected run classification summary: %+v", sum)
		}

		counts, _, err := StarterCountsFromDataDir(dir, ExtractLocalOptions{
			Salt:        []byte("real-engine-salt"),
			IncludeRuns: true,
		})
		if err != nil {
			t.Fatalf("StarterCountsFromDataDir: %v", err)
		}
		// Each of the 4 admitted tasks has equal root weight 1/4 = 0.25.
		if math.Abs(counts.Duration[0][1]-0.25) > 1e-9 ||
			math.Abs(counts.Duration[7][0]-0.25) > 1e-9 ||
			math.Abs(counts.Duration[8][2]-0.50) > 1e-9 {
			t.Fatalf("unexpected Duration mapping: [0][1]=%.3f [7][0]=%.3f [8][2]=%.3f",
				counts.Duration[0][1], counts.Duration[7][0], counts.Duration[8][2])
		}
		if _, err := PrepareTrainingSet(ds); err != nil {
			t.Fatalf("PrepareTrainingSet: %v", err)
		}
	})

	t.Run("real_experience_store_13_events_published_and_tail_plus_zero_records", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		storeDir := filepath.Join(dir, "memoria", experience.Room)
		st := experience.NewStore(storeDir)

		var evs []memoria.Event
		for i := 0; i < 13; i++ {
			evs = append(evs, memoria.Event{A: i % 3, B: (i + 1) % 3, Outcome: i % 3})
		}
		if err := st.Learn("swarm-exp-13", evs); err != nil {
			t.Fatalf("experience.Store.Learn: %v", err)
		}

		ds, sum, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{
			Salt:           []byte("real-exp-salt-16b"),
			IncludeMemoria: true,
		})
		if err != nil {
			t.Fatalf("ExtractDatasetFromDataDir: %v", err)
		}
		if len(ds.Records) != 0 || sum.MemoriaRecords != 0 || sum.GradedTasks != 0 || sum.MalformedFiles != 0 || sum.MalformedLines != 0 {
			t.Fatalf("expected 0 ExposureRecords and 0 errors from real experience.Store, got len=%d sum=%+v", len(ds.Records), sum)
		}

		counts, _, err := StarterCountsFromDataDir(dir, ExtractLocalOptions{
			Salt:           []byte("real-exp-salt-16b"),
			IncludeMemoria: true,
		})
		if err != nil {
			t.Fatalf("StarterCountsFromDataDir: %v", err)
		}
		var durSum float64
		for cell := range counts.Duration {
			for out := range counts.Duration[cell] {
				durSum += counts.Duration[cell][out]
			}
		}
		if durSum != 13 {
			t.Fatalf("expected Duration sum == 13 (12 published + 1 tail), got %.1f", durSum)
		}
		for i := range counts.ReworkRisk {
			if counts.ReworkRisk[i] != ([2]float64{}) {
				t.Fatalf("expected empty ReworkRisk[%d], got %v", i, counts.ReworkRisk[i])
			}
		}
	})

	t.Run("trial_only_data_emits_zero_records_and_gate_abstains", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		memDir := filepath.Join(dir, "memoria", experience.Room)
		mustMkdirAll(t, memDir)

		trialRows := []map[string]any{
			{
				"Key":     strings.Repeat("b", 64),
				"Arm":     "assist",
				"Started": "2026-12-22T09:00:00Z",
				"Members": map[string]any{
					"m1": map[string]any{
						"Completed":    true,
						"Tasks":        1,
						"Accepted":     1,
						"InfraRetries": 2,
						"CodeReworks":  3,
						"Reworked":     1,
					},
				},
			},
		}
		writeJSONFile(t, filepath.Join(memDir, "memoria-start-v1.json"), trialRows)

		ds, sum, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{
			Salt:           []byte("trial-only-salt-16b"),
			IncludeMemoria: true,
		})
		if err != nil {
			t.Fatalf("ExtractDatasetFromDataDir: %v", err)
		}
		if len(ds.Records) != 0 || sum.MemoriaRecords != 0 || sum.GradedTasks != 0 || sum.MalformedFiles != 0 {
			t.Fatalf("trial-only data must emit 0 ExposureRecords, got len=%d sum=%+v", len(ds.Records), sum)
		}
		if _, err := PrepareTrainingSet(ds); err == nil {
			t.Fatalf("expected PrepareTrainingSet on empty trial-only dataset to fail")
		}
		decision := EvaluatePromotion(ExternalEvaluation{}, 10, 30)
		if decision.Verdict != PromotionAbstainInsufficientData || decision.Promotable {
			t.Fatalf("expected PromotionAbstainInsufficientData on 0 records, got %+v", decision)
		}
	})

	t.Run("events_jsonl_streams_past_max_file_bytes_and_ignores_features_override", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		mustMkdirAll(t, filepath.Join(dir, "events"))
		mustMkdirAll(t, filepath.Join(dir, "runs"))

		// Exceeds MaxFileBytes (1024) but fits MaxEventStreamBytes (16384): must stream cleanly!
		var lines []string
		for i := 0; i < 12; i++ {
			lines = append(lines, mustJSONLine(t, map[string]any{
				"component": "swarm",
				"kind":      "task_verdict",
				"outcome":   "accepted",
				"attrs": map[string]any{
					"root_id":    "swm-stream-1",
					"task_id":    fmt.Sprintf("task-stream-%02d", i),
					"witness_id": "ver-stream-1",
					"features":   []float64{1, 2}, // wrong length override MUST be ignored
				},
			}))
		}
		body := []byte(strings.Join(lines, "\n") + "\n")
		if len(body) <= 1024 {
			t.Fatalf("expected fixture events.jsonl > 1024 bytes, got %d", len(body))
		}
		mustWriteFile(t, filepath.Join(dir, "events", "events.jsonl"), body)
		// Meanwhile, single runs JSON > MaxFileBytes (1024) IS still capped.
		mustWriteFile(t, filepath.Join(dir, "runs", "big-run.json"), []byte(strings.Repeat(" ", 1500)))

		ds, sum, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{
			Salt:                []byte("stream-salt-16b!"),
			MaxFileBytes:        1024,
			MaxEventStreamBytes: 16384,
		})
		if err != nil {
			t.Fatalf("ExtractDatasetFromDataDir: %v", err)
		}
		if len(ds.Records) != 12 || sum.EventsRecords != 12 {
			t.Fatalf("expected all 12 streamed event records despite > MaxFileBytes, got len=%d sum=%+v", len(ds.Records), sum)
		}
		if sum.OversizedFilesSkipped != 1 {
			t.Fatalf("expected 1 oversized run file skipped, got %+v", sum)
		}
		ts, err := PrepareTrainingSet(ds)
		if err != nil {
			t.Fatalf("PrepareTrainingSet: %v", err)
		}
		if _, err := ExtractLogisticSamples(ts, 0); err != nil {
			t.Fatalf("ExtractLogisticSamples failed despite dropping attrs.features override: %v", err)
		}
	})

	t.Run("crash_boundaries_and_tight_max_files_preserve_exact_starter_counts", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		storeDir := filepath.Join(dir, "memoria", experience.Room)
		st := experience.NewStore(storeDir)

		var evs [13]memoria.Event
		for i := range evs {
			evs[i] = memoria.Event{A: i % 3, B: (i + 1) % 3, Outcome: i % 3}
		}
		if err := st.Learn("swarm-crash-13", evs[:]); err != nil {
			t.Fatalf("experience.Store.Learn: %v", err)
		}
		roomDir := filepath.Join(storeDir, experience.Room)
		curRaw, err := os.ReadFile(filepath.Join(roomDir, "current"))
		if err != nil {
			t.Fatalf("read current: %v", err)
		}
		v1 := strings.TrimSpace(string(curRaw))
		ledgerPath := filepath.Join(storeDir, "ledger.json")
		origLedger, err := os.ReadFile(ledgerPath)
		if err != nil {
			t.Fatalf("read ledger.json: %v", err)
		}

		sumDuration := func(counts StarterCountTables) float64 {
			var total float64
			for cell := range counts.Duration {
				for out := range counts.Duration[cell] {
					total += counts.Duration[cell][out]
				}
			}
			return total
		}

		// Add historical snapshots (Publish leaves prior versions intact) plus 5 runs/*.json files.
		for i := 0; i < 4; i++ {
			histRaw := []byte(fmt.Sprintf(`{"schema":"tell-abc-v1","group":"task-elapsed-v1","counts":[%d,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}`, 99+i))
			histHex := fmt.Sprintf("%x", sha256.Sum256(histRaw))
			mustWriteFile(t, filepath.Join(roomDir, histHex+".json"), histRaw)
		}
		mustMkdirAll(t, filepath.Join(dir, "runs"))
		for i := 0; i < 5; i++ {
			writeJSONFile(t, filepath.Join(dir, "runs", fmt.Sprintf("r-%02d.json", i)), map[string]any{
				"run_id":        fmt.Sprintf("run-cap-%02d", i),
				"nexum_goal_id": fmt.Sprintf("swm-cap-%02d", i),
				"status":        "completed",
				"pipeline": map[string]any{"nodes": []map[string]any{{
					"id":                "n1",
					"agent":             "nexum-worker",
					"permission_policy": "yolo",
				}}},
				"nodes": map[string]any{"n1": map[string]any{
					"id":          "n1",
					"agent":       "nexum-worker",
					"status":      "completed",
					"outcome":     "accepted",
					"started_at":  "2026-12-22T10:00:00Z",
					"finished_at": "2026-12-22T10:01:30Z",
					"attempts":    1,
				}},
			})
		}

		// Blocker 2: tight MaxFiles (2 and 4) and full extraction capped in runs/ must NEVER truncate active Memoria (13).
		for _, maxF := range []int{2, 4} {
			cMem, _, err := StarterCountsFromDataDir(dir, ExtractLocalOptions{
				Salt:           []byte("tight-maxfiles-16"),
				IncludeMemoria: true,
				MaxFiles:       maxF,
			})
			if err != nil {
				t.Fatalf("StarterCountsFromDataDir(IncludeMemoria MaxFiles=%d): %v", maxF, err)
			}
			if got := sumDuration(cMem); got != 13 {
				t.Fatalf("MaxFiles=%d: expected exact active Memoria sum == 13, got %.1f", maxF, got)
			}
		}
		dsAll, _, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{
			Salt:     []byte("runs-exhaust-16b!"),
			MaxFiles: 3,
		})
		if err != nil {
			t.Fatalf("ExtractDatasetFromDataDir(MaxFiles=3): %v", err)
		}
		cAll, _, err := StarterCountsFromDataDir(dir, ExtractLocalOptions{
			Salt:     []byte("runs-exhaust-16b!"),
			MaxFiles: 3,
		})
		if err != nil {
			t.Fatalf("StarterCountsFromDataDir(MaxFiles=3): %v", err)
		}
		wantTotal := 13.0 + sumDuration(StarterCountsFromDataset(dsAll))
		if got := sumDuration(cAll); math.Abs(got-wantTotal) > 1e-9 {
			t.Fatalf("MaxFiles=3 with runs exhaustion: expected %.1f (13 Memoria + %.1f runs), got %.1f",
				wantTotal, sumDuration(StarterCountsFromDataset(dsAll)), got)
		}

		// Blocker 1a: Pre-`current` crash (uncommitted v1.json exists, no `current`, ledger Version="" + Pending[0]).
		// Remove extra dummy snapshots first so this specifically isolates the pre-`current` uncommitted snapshot v1.json.
		if entries, err := os.ReadDir(roomDir); err == nil {
			for _, ent := range entries {
				if ent.Name() != v1+".json" && ent.Name() != v1+".ids" && ent.Name() != "current" {
					_ = os.Remove(filepath.Join(roomDir, ent.Name()))
				}
			}
		}
		if err := os.Remove(filepath.Join(roomDir, "current")); err != nil {
			t.Fatalf("remove current: %v", err)
		}
		var batch12 [12]memoria.Event
		copy(batch12[:], evs[:12])
		crashedLedger := map[string]any{
			"Version": "",
			"Seen":    map[string]string{strings.Repeat("a", 64): strings.Repeat("b", 64)},
			"Tail":    []memoria.Event{evs[12]},
			"Pending": []memoria.Batch{{ID: strings.Repeat("c", 60), Events: batch12}},
		}
		writeJSONFile(t, ledgerPath, crashedLedger)

		cPre, _, err := StarterCountsFromDataDir(dir, ExtractLocalOptions{
			Salt:           []byte("crash-pre-cur-16!"),
			IncludeMemoria: true,
		})
		if err != nil {
			t.Fatalf("StarterCountsFromDataDir pre-current: %v", err)
		}
		if got := sumDuration(cPre); got != 13 {
			t.Fatalf("pre-current crash double-counted Pending: got %.1f, want 13", got)
		}

		// Blocker 1b: Post-`current` crash (`current=v1` written, ledger still Version="" + Pending[0]).
		mustWriteFile(t, filepath.Join(roomDir, "current"), []byte(v1))
		cPost, _, err := StarterCountsFromDataDir(dir, ExtractLocalOptions{
			Salt:           []byte("crash-post-cur-16"),
			IncludeMemoria: true,
		})
		if err != nil {
			t.Fatalf("StarterCountsFromDataDir post-current: %v", err)
		}
		if got := sumDuration(cPost); got != 13 {
			t.Fatalf("post-current crash expected 13, got %.1f", got)
		}
		mustWriteFile(t, ledgerPath, origLedger)
	})

	t.Run("rejects_non_allowlisted_witness_role_and_case_insensitive_author_match", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		mustMkdirAll(t, filepath.Join(dir, "events"))

		lines := []string{
			// Non-allowlisted witness_role="coordinator" MUST be rejected.
			mustJSONLine(t, map[string]any{
				"component": "swarm",
				"kind":      "task_verdict",
				"outcome":   "accepted",
				"attrs": map[string]any{
					"swarm_id":     "swm-role-1",
					"task_id":      "t-coord",
					"author":       "worker-a",
					"witness_id":   "coord-1",
					"witness_role": "coordinator",
				},
			}),
			// Non-allowlisted witness_role="planner" MUST be rejected.
			mustJSONLine(t, map[string]any{
				"component": "swarm",
				"kind":      "task_verdict",
				"outcome":   "rejected",
				"attrs": map[string]any{
					"swarm_id":     "swm-role-1",
					"task_id":      "t-planner",
					"author":       "worker-a",
					"witness_id":   "planner-1",
					"witness_role": "planner",
				},
			}),
			// Case-insensitive author == witness MUST be rejected.
			mustJSONLine(t, map[string]any{
				"component": "swarm",
				"kind":      "task_verdict",
				"outcome":   "accepted",
				"attrs": map[string]any{
					"swarm_id":     "swm-role-1",
					"task_id":      "t-case-self",
					"author":       "Alice-Worker",
					"witness_id":   "alice-worker",
					"witness_role": "verifier",
				},
			}),
			// Allowlisted witness_role="Independent_Evaluator" with distinct witness MUST be admitted & preserved.
			mustJSONLine(t, map[string]any{
				"component": "swarm",
				"kind":      "task_verdict",
				"outcome":   "accepted",
				"attrs": map[string]any{
					"swarm_id":     "swm-role-1",
					"task_id":      "t-valid-eval",
					"author":       "worker-a",
					"witness_id":   "eval-1",
					"witness_role": "Independent_Evaluator",
				},
			}),
		}
		mustWriteFile(t, filepath.Join(dir, "events", "events.jsonl"), []byte(strings.Join(lines, "\n")+"\n"))

		ds, sum, err := ExtractDatasetFromDataDir(dir, ExtractLocalOptions{
			Salt:          []byte("role-allowlist-16"),
			IncludeEvents: true,
		})
		if err != nil {
			t.Fatalf("ExtractDatasetFromDataDir: %v", err)
		}
		if len(ds.Records) != 1 || sum.EventsRecords != 1 || sum.SelfCertifiedSkipped != 3 {
			t.Fatalf("expected 1 admitted record and 3 self-certified/role skips, got len=%d sum=%+v", len(ds.Records), sum)
		}
		if ds.Records[0].Outcome == nil || ds.Records[0].Outcome.WitnessRole != "independent_evaluator" {
			t.Fatalf("expected preserved witness_role=independent_evaluator, got %+v", ds.Records[0].Outcome)
		}
		if _, err := PrepareTrainingSet(ds); err != nil {
			t.Fatalf("PrepareTrainingSet: %v", err)
		}
	})
}
