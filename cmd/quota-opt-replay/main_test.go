package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/replay"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

func seedCLIDB(t *testing.T, dbPath string, badAA bool) time.Time {
	t.Helper()
	ctx := context.Background()
	st, err := decisions.OpenStore(dbPath)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = st.Close() }()

	base := time.Date(2026, 12, 20, 18, 0, 0, 0, time.UTC)
	boolTrue := true

	if err := st.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID: "cli-tr-1", ExperimentID: "exp-cli", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
		Arm: "treatment", SwarmID: "swm-cli", TaskName: "t1", InitialModel: "flash-next", FinalModel: "pro-next",
		OutcomeStatus: "accepted", CostEstimateUSD: 1.10, CostValid: &boolTrue, TotalModelCalls: 6,
		Generation: 1, Accepted: true, Gen1Accepted: true, StartedAt: base, CompletedAt: base.Add(time.Minute), CreatedAt: base,
		Switches: []decisions.TaperSwitchEvent{{At: base.Add(5 * time.Second), Action: "taper_start", FromModel: "flash-next", ToModel: "pro-next", CacheColdBefore: true}},
	}); err != nil {
		t.Fatalf("RecordTaperTrial: %v", err)
	}

	if err := st.RecordUsageSegment(ctx, decisions.UsageSegment{
		SegmentID: "cli-seg-1", SchemaVersion: 1, ScopeKey: "cli-host", SwarmID: "swm-cli", TaskName: "t1",
		RoleGroup: "worker", BucketID: "bucket-google-flash", Unit: "calls",
		StartedAtNs: base.UnixNano(), EndedAtNs: base.Add(time.Minute).UnixNano(), CloseReason: "report",
		ModelCalls: 6, CallsValid: true, CreatedAtNs: base.Add(time.Minute).UnixNano(),
	}); err != nil {
		t.Fatalf("RecordUsageSegment: %v", err)
	}

	_, err = st.RecordQuotaCycleSummaryIdempotent(ctx, decisions.QuotaCycleSummary{
		ScopeKey: "cli-host", BucketID: "bucket-google-flash", Family: "google",
		CycleStartNs: base.Add(-20 * time.Hour).UnixNano(), CycleEndNs: base.Add(2 * time.Minute).UnixNano(),
		PrevResetAtNs: base.Add(2 * time.Minute).UnixNano(), ObservedRolloverNs: base.Add(3 * time.Minute).UnixNano(),
		EvidenceSource: "anchor_advance", Confidence: "confirmed", Unit: "calls", Capacity: 20000,
		CoveragePct: 100, EpochKey: "cli-host|bucket-google-flash|1", ExpiredUnusedPct: 20, ResetToPct: 100,
		SampleCount: 10, CreatedAtNs: base.Add(3 * time.Minute).UnixNano(),
	})
	if err != nil {
		t.Fatalf("RecordQuotaCycleSummaryIdempotent: %v", err)
	}

	bucketsJSON := `[{"reset_at":"2026-12-21T14:00:00Z","bucket_id":"bucket-google-flash","family":"google","unit":"calls","window":"24h","capacity":20000,"quota_pct":80,"remaining_units":16000,"target_reserve_units":1000,"window_hours":24,"freeze_floor_pct":5,"soft_floor_pct":15,"quota_known":true,"fresh":true,"known_deadline":true}]`
	eligJSON := `[{"model_enum":"MODEL_SYNTH_FLASH_NEXT","alias":"flash-next","bucket_id":"bucket-google-flash","family":"google","quota_pct":80,"rank":2,"quality_eligible":true}]`
	flagsJSON := `{"taper_mode":"active","shadow_window_policy":false}`

	tr := decisions.RouteTrace{
		DecisionID: "cli-rt-1", SwarmID: "swm-cli", TaskName: "t1", MemberName: "w1",
		EntryPoint: "explicit_claim", Role: "worker",
		BaselineModel: "MODEL_SYNTH_FLASH_NEXT", BaselineBucket: "bucket-google-flash", BaselineOperator: "explicit_claim",
		EligibleCandidatesJSON: eligJSON, RejectedCandidatesJSON: `[]`, BucketsJSON: bucketsJSON, ResolvedFlagsJSON: flagsJSON,
		QueueReady: 1, CreatedAtNs: base.Add(10 * time.Second).UnixNano(),
	}
	if badAA {
		tr.ShadowModel = "MODEL_SYNTH_PRO_NEXT"
		tr.ShadowDiffers = true
	}
	if err := st.RecordRouteTrace(ctx, tr); err != nil {
		t.Fatalf("RecordRouteTrace: %v", err)
	}
	return base.Add(10 * time.Minute)
}

func TestCLI_DeterministicBothFormatsAndValidation(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "decisions.sqlite")
	cutoff := seedCLIDB(t, dbPath, false)

	// Validation: missing inputs -> exit 2.
	var out, errBuf bytes.Buffer
	if code := run(nil, &out, &errBuf); code != 2 {
		t.Fatalf("missing inputs exit=%d, want 2", code)
	}
	// Validation: bad cutoff -> exit 2.
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"-decisions-db", dbPath, "-cutoff", "not-a-timestamp"}, &out, &errBuf); code != 2 {
		t.Fatalf("bad cutoff exit=%d, want 2", code)
	}

	// Deterministic replay across two separate runs into out1 and out2.
	out1 := filepath.Join(tmp, "out1")
	out2 := filepath.Join(tmp, "out2")
	args1 := []string{"-decisions-db", dbPath, "-cutoff", cutoff.Format(time.RFC3339), "-out", out1, "-format", "both", "-strict"}
	args2 := []string{"-decisions-db", dbPath, "-cutoff", cutoff.Format(time.RFC3339), "-out", out2, "-format", "both", "-strict"}

	out.Reset()
	errBuf.Reset()
	if code := run(args1, &out, &errBuf); code != 0 {
		t.Fatalf("run 1 exit=%d stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "verdict=GO") {
		t.Fatalf("unexpected stdout summary: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := run(args2, &out, &errBuf); code != 0 {
		t.Fatalf("run 2 exit=%d stderr=%s", code, errBuf.String())
	}

	j1, err := os.ReadFile(filepath.Join(out1, "scorecard.json"))
	if err != nil {
		t.Fatal(err)
	}
	j2, err := os.ReadFile(filepath.Join(out2, "scorecard.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(j1, j2) {
		t.Fatalf("CLI scorecard.json not byte-identical across runs")
	}
	m1, err := os.ReadFile(filepath.Join(out1, "scorecard.md"))
	if err != nil {
		t.Fatal(err)
	}
	m2, err := os.ReadFile(filepath.Join(out2, "scorecard.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(m1, m2) {
		t.Fatalf("CLI scorecard.md not byte-identical across runs")
	}

	var rep replay.Report
	if err := json.Unmarshal(j1, &rep); err != nil {
		t.Fatalf("unmarshal scorecard.json: %v", err)
	}
	if rep.Scorecard.Verdict != replay.VerdictGo || !rep.Inputs.ReadOnlyMode {
		t.Fatalf("unexpected CLI report: verdict=%s ro=%t", rep.Scorecard.Verdict, rep.Inputs.ReadOnlyMode)
	}

	// Stdout-only JSON mode.
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"-decisions-db", dbPath, "-cutoff", cutoff.Format(time.RFC3339), "-format", "json"}, &out, &errBuf); code != 0 {
		t.Fatalf("stdout json exit=%d stderr=%s", code, errBuf.String())
	}
	if !bytes.Equal(out.Bytes(), j1) {
		t.Fatalf("stdout JSON differs from file JSON")
	}
}

func TestCLI_StrictExits3OnNoGo(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "bad.sqlite")
	cutoff := seedCLIDB(t, dbPath, true)

	var out, errBuf bytes.Buffer
	code := run([]string{"-decisions-db", dbPath, "-cutoff", cutoff.Format(time.RFC3339), "-format", "json", "-strict"}, &out, &errBuf)
	if code != 3 {
		t.Fatalf("expected exit 3 for strict NO_GO, got %d (stderr=%s)", code, errBuf.String())
	}
	var rep replay.Report
	if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal NO_GO stdout json: %v", err)
	}
	if rep.Scorecard.Verdict != replay.VerdictNoGo {
		t.Fatalf("expected NO_GO verdict, got %s", rep.Scorecard.Verdict)
	}
}

func TestCLI_RejectsCutoffPrefixJunk(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "decisions.sqlite")
	_ = seedCLIDB(t, dbPath, false)

	var out, errBuf bytes.Buffer
	if code := run([]string{"-decisions-db", dbPath, "-cutoff", "1700000000junk"}, &out, &errBuf); code != 2 {
		t.Fatalf("expected exit 2 for trailing-junk epoch cutoff, got %d (stderr=%s)", code, errBuf.String())
	}
}

func TestCLI_RefusesInputOverwritePreservesBytes(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "decisions.sqlite")
	cutoff := seedCLIDB(t, dbPath, false)

	swarmsDir := filepath.Join(tmp, "swarms")
	swarmDB := filepath.Join(swarmsDir, "swm-cli", "nexum.db")
	if err := os.MkdirAll(filepath.Dir(swarmDB), 0o755); err != nil {
		t.Fatal(err)
	}
	sdb, err := sql.Open("sqlite", swarmDB)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Exec(`CREATE TABLE swarm_meta (swarm_id TEXT PRIMARY KEY, status TEXT, board_seq INTEGER, updated_at TEXT, meta_json BLOB)`); err != nil {
		t.Fatal(err)
	}
	_ = sdb.Close()

	symDB := filepath.Join(tmp, "sym-decisions.json")
	if err := os.Symlink(dbPath, symDB); err != nil {
		t.Fatal(err)
	}
	hardSwarm := filepath.Join(tmp, "hard-swarm.md")
	if err := os.Link(swarmDB, hardSwarm); err != nil {
		t.Fatal(err)
	}

	dbBefore, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	swarmBefore, err := os.ReadFile(swarmDB)
	if err != nil {
		t.Fatal(err)
	}
	untouchedJSON := filepath.Join(tmp, "untouched.json")

	badCalls := [][]string{
		{"-decisions-db", dbPath, "-cutoff", cutoff.Format(time.RFC3339), "-json-out", dbPath},
		{"-decisions-db", dbPath, "-cutoff", cutoff.Format(time.RFC3339), "-json-out", symDB},
		{"-decisions-db", dbPath, "-swarms-dir", swarmsDir, "-cutoff", cutoff.Format(time.RFC3339), "-format", "both", "-json-out", untouchedJSON, "-md-out", hardSwarm},
	}
	for i, args := range badCalls {
		var out, errBuf bytes.Buffer
		if code := run(args, &out, &errBuf); code != 2 {
			t.Fatalf("case %d: expected exit 2, got %d (stderr=%s)", i, code, errBuf.String())
		}
		if !strings.Contains(errBuf.String(), "refusing to overwrite") {
			t.Fatalf("case %d: expected overwrite refusal message, got %q", i, errBuf.String())
		}
	}

	if _, err := os.Stat(untouchedJSON); !os.IsNotExist(err) {
		t.Fatalf("non-colliding output %s must not be written when sibling output collides", untouchedJSON)
	}
	dbAfter, _ := os.ReadFile(dbPath)
	swarmAfter, _ := os.ReadFile(swarmDB)
	if !bytes.Equal(dbBefore, dbAfter) {
		t.Fatal("decisions DB was modified despite overwrite protection")
	}
	if !bytes.Equal(swarmBefore, swarmAfter) {
		t.Fatal("discovered swarm DB was modified despite hardlink overwrite protection")
	}
}

func TestCLI_FormatBothPartialFileKeepsStdoutPure(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "decisions.sqlite")
	cutoff := seedCLIDB(t, dbPath, false)

	// Case 1: -format both -md-out only -> pure JSON on stdout, summary on stderr, Markdown in file.
	mdFile := filepath.Join(tmp, "only.md")
	var out, errBuf bytes.Buffer
	code := run([]string{"-decisions-db", dbPath, "-cutoff", cutoff.Format(time.RFC3339), "-format", "both", "-md-out", mdFile}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("-format both -md-out exit=%d stderr=%s", code, errBuf.String())
	}
	if strings.Contains(out.String(), "quota-opt-replay ok:") {
		t.Fatalf("stdout JSON polluted with summary line: %q", out.String())
	}
	var rep replay.Report
	if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
		t.Fatalf("stdout must be pure valid JSON, got err=%v raw=%q", err, out.String())
	}
	if !strings.Contains(errBuf.String(), "quota-opt-replay ok:") {
		t.Fatalf("expected summary line on stderr when stdout carries JSON, got %q", errBuf.String())
	}
	mdBytes, err := os.ReadFile(mdFile)
	if err != nil || !strings.Contains(string(mdBytes), "## Go/No-Go Gates") {
		t.Fatalf("expected markdown written to %s, err=%v", mdFile, err)
	}

	// Case 2: -format both -json-out only -> pure Markdown on stdout, summary on stderr, JSON in file.
	jsonFile := filepath.Join(tmp, "only.json")
	out.Reset()
	errBuf.Reset()
	code = run([]string{"-decisions-db", dbPath, "-cutoff", cutoff.Format(time.RFC3339), "-format", "both", "-json-out", jsonFile}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("-format both -json-out exit=%d stderr=%s", code, errBuf.String())
	}
	if strings.Contains(out.String(), "quota-opt-replay ok:") {
		t.Fatalf("stdout Markdown polluted with summary line: %q", out.String())
	}
	if out.String() != replay.RenderMarkdown(rep) {
		t.Fatalf("stdout Markdown did not match pure RenderMarkdown output")
	}
	if !strings.Contains(errBuf.String(), "quota-opt-replay ok:") {
		t.Fatalf("expected summary line on stderr when stdout carries Markdown, got %q", errBuf.String())
	}
	jBytes, err := os.ReadFile(jsonFile)
	if err != nil {
		t.Fatal(err)
	}
	var rep2 replay.Report
	if err := json.Unmarshal(jBytes, &rep2); err != nil {
		t.Fatalf("json file unmarshal failed: %v", err)
	}
	if rep2.ReportDigest != rep.ReportDigest {
		t.Fatalf("digest mismatch between stdout JSON and file JSON: %s vs %s", rep.ReportDigest, rep2.ReportDigest)
	}
}

func TestCLI_SymlinkedDBProtectsCanonicalSidecars(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	realDir := filepath.Join(tmp, "real")
	aliasDir := filepath.Join(tmp, "alias")
	if err := os.MkdirAll(realDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(aliasDir, 0o755); err != nil {
		t.Fatal(err)
	}

	realDB := filepath.Join(realDir, "real.db")
	cutoff := seedCLIDB(t, realDB, false)

	// Open real.db in WAL mode and keep it open so real.db-wal and real.db-shm
	// hold real committed SQLite WAL state while alias.db is replayed.
	st, err := decisions.OpenStore(realDB)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.RecordQuota429Event(ctx, decisions.Quota429Event{
		BucketID: "bucket-google-flash", CreatedAtNs: cutoff.Add(-time.Minute).UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}

	// Add a PERSIST-mode swarm DB with a real -journal sidecar file on disk.
	realSwarmDB := filepath.Join(realDir, "swarm_real.db")
	sdb, err := sql.Open("sqlite", realSwarmDB)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`PRAGMA journal_mode=PERSIST`,
		`CREATE TABLE swarm_meta (swarm_id TEXT PRIMARY KEY, status TEXT NOT NULL, board_seq INTEGER NOT NULL, updated_at TEXT NOT NULL, meta_json BLOB NOT NULL)`,
		`CREATE TABLE swarm_tasks (swarm_id TEXT NOT NULL, name TEXT NOT NULL, status TEXT NOT NULL, assignee TEXT NOT NULL, generation INTEGER NOT NULL, task_json BLOB NOT NULL, PRIMARY KEY (swarm_id, name))`,
		`INSERT INTO swarm_meta VALUES ('swm-cli', 'active', 1, '2026-12-20T18:00:00Z', '{}')`,
	} {
		if _, err := sdb.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	if err := sdb.Close(); err != nil {
		t.Fatal(err)
	}

	aliasDB := filepath.Join(aliasDir, "alias.db")
	if err := os.Symlink(realDB, aliasDB); err != nil {
		t.Fatal(err)
	}
	aliasSwarmDB := filepath.Join(aliasDir, "swarm_alias.db")
	if err := os.Symlink(realSwarmDB, aliasSwarmDB); err != nil {
		t.Fatal(err)
	}

	realWAL := realDB + "-wal"
	realSHM := realDB + "-shm"
	realJournal := realDB + "-journal"
	swarmJournal := realSwarmDB + "-journal"

	realBefore, err := os.ReadFile(realDB)
	if err != nil {
		t.Fatal(err)
	}
	walBefore, err := os.ReadFile(realWAL)
	if err != nil || len(walBefore) == 0 {
		t.Fatalf("expected non-empty live %s, err=%v len=%d", realWAL, err, len(walBefore))
	}
	shmBefore, err := os.ReadFile(realSHM)
	if err != nil || len(shmBefore) == 0 {
		t.Fatalf("expected non-empty live %s, err=%v len=%d", realSHM, err, len(shmBefore))
	}
	swarmBefore, err := os.ReadFile(realSwarmDB)
	if err != nil {
		t.Fatal(err)
	}
	swarmJournalBefore, err := os.ReadFile(swarmJournal)
	if err != nil {
		t.Fatalf("expected %s: %v", swarmJournal, err)
	}
	untouchedJSON := filepath.Join(tmp, "untouched.json")

	// First run a non-colliding replay via symlinked alias DBs to confirm committed WAL data is read.
	safeJSON := filepath.Join(tmp, "safe-scorecard.json")
	var out, errBuf bytes.Buffer
	if code := run([]string{"-decisions-db", aliasDB, "-swarm-db", aliasSwarmDB, "-cutoff", cutoff.Format(time.RFC3339), "-format", "json", "-json-out", safeJSON}, &out, &errBuf); code != 0 {
		t.Fatalf("safe replay via symlinked DBs failed: exit=%d stderr=%s", code, errBuf.String())
	}
	raw, err := os.ReadFile(safeJSON)
	if err != nil {
		t.Fatal(err)
	}
	var rep replay.Report
	if err := json.Unmarshal(raw, &rep); err != nil {
		t.Fatal(err)
	}
	if rep.Inputs.RowCounts["jev_quota_429_events"] != 1 {
		t.Fatalf("expected symlinked CLI replay to read committed WAL 429 event, got %+v", rep.Inputs.RowCounts)
	}

	// Capture shm bytes before collision rejections (SQLite maps shm during read-only WAL attach above,
	// whereas rejected overwrite attempts must fail preflight before opening or touching any sidecar).
	shmBeforeCollisions, err := os.ReadFile(realSHM)
	if err != nil || len(shmBeforeCollisions) == 0 {
		t.Fatalf("read %s before collision checks: err=%v len=%d", realSHM, err, len(shmBeforeCollisions))
	}

	for _, args := range [][]string{
		{"-decisions-db", aliasDB, "-swarm-db", aliasSwarmDB, "-cutoff", cutoff.Format(time.RFC3339), "-json-out", realWAL},
		{"-decisions-db", aliasDB, "-swarm-db", aliasSwarmDB, "-cutoff", cutoff.Format(time.RFC3339), "-json-out", realSHM},
		{"-decisions-db", aliasDB, "-swarm-db", aliasSwarmDB, "-cutoff", cutoff.Format(time.RFC3339), "-json-out", realJournal},
		{"-decisions-db", aliasDB, "-swarm-db", aliasSwarmDB, "-cutoff", cutoff.Format(time.RFC3339), "-format", "both", "-json-out", untouchedJSON, "-md-out", swarmJournal},
		{"-decisions-db", aliasDB, "-swarm-db", aliasSwarmDB, "-cutoff", cutoff.Format(time.RFC3339), "-json-out", aliasDB + "-wal"},
		{"-decisions-db", aliasDB, "-swarm-db", aliasSwarmDB, "-cutoff", cutoff.Format(time.RFC3339), "-md-out", aliasDB + "-journal"},
	} {
		out.Reset()
		errBuf.Reset()
		if code := run(args, &out, &errBuf); code != 2 {
			t.Fatalf("expected exit 2 for sidecar collision %v, got %d (stderr=%s)", args, code, errBuf.String())
		}
		if !strings.Contains(errBuf.String(), "refusing to overwrite") {
			t.Fatalf("expected overwrite refusal for %v, got %q", args, errBuf.String())
		}
	}

	if _, err := os.Stat(untouchedJSON); !os.IsNotExist(err) {
		t.Fatalf("non-colliding output %s must not be written", untouchedJSON)
	}
	realAfter, _ := os.ReadFile(realDB)
	walAfter, _ := os.ReadFile(realWAL)
	shmAfter, _ := os.ReadFile(realSHM)
	swarmAfter, _ := os.ReadFile(realSwarmDB)
	swarmJournalAfter, _ := os.ReadFile(swarmJournal)
	if !bytes.Equal(realBefore, realAfter) {
		t.Fatal("real.db bytes modified")
	}
	if !bytes.Equal(walBefore, walAfter) {
		t.Fatal("real.db-wal bytes modified")
	}
	if !bytes.Equal(shmBeforeCollisions, shmAfter) {
		t.Fatal("real.db-shm bytes modified during collision checks")
	}
	if !bytes.Equal(swarmBefore, swarmAfter) {
		t.Fatal("swarm_real.db bytes modified")
	}
	if !bytes.Equal(swarmJournalBefore, swarmJournalAfter) {
		t.Fatal("swarm_real.db-journal bytes modified")
	}
}

func TestCLI_Phase2E0E1ScorecardAndStrictStop(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	now := time.Date(2026, 12, 22, 14, 0, 0, 0, time.UTC)

	seedPhase2CLIDB := func(name string, stopRegression bool) string {
		p := filepath.Join(tmp, name+".sqlite")
		st, err := decisions.OpenStore(p)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = st.Close() }()

		elBytes, _ := json.Marshal([]map[string]any{
			{"model_enum": "MODEL_SYNTH_PRO_NEXT", "model_label": "Synthetic Pro Next", "alias": "pro-next", "bucket_id": "bucket-google-pro", "family": "google", "rank": 3, "quality_eligible": true, "same_window": false, "quota_pct": 80.0},
			{"model_enum": "MODEL_SYNTH_FLASH_NEXT", "model_label": "Synthetic Flash Next", "alias": "flash-next", "bucket_id": "bucket-google-flash", "family": "google", "rank": 2, "quality_eligible": true, "same_window": true, "quota_pct": 95.0},
		})
		bktBytes, _ := json.Marshal([]map[string]any{
			{"reset_at": now.Add(10 * time.Hour).Format(time.RFC3339Nano), "bucket_id": "bucket-google-pro", "family": "google", "unit": "calls", "capacity": 1000.0, "remaining_units": 800.0, "quota_pct": 80.0, "window_hours": 10.0, "quota_known": true, "fresh": true, "known_deadline": true},
			{"reset_at": now.Add(2 * time.Hour).Format(time.RFC3339Nano), "bucket_id": "bucket-google-flash", "family": "google", "unit": "calls", "capacity": 20000.0, "remaining_units": 19000.0, "quota_pct": 95.0, "window_hours": 2.0, "quota_known": true, "fresh": true, "known_deadline": true},
		})

		eps := []string{
			replay.RouteEntrySpawn, replay.RouteEntryPreparedStart, replay.RouteEntryExplicitClaim,
			replay.RouteEntryNextReady, replay.RouteEntryAutoDispatch, replay.RouteEntryRecovery, replay.RouteEntryDAGNode,
		}
		for idx, arm := range []string{placement.Phase2WindowArmControl, placement.Phase2WindowArmTreatment} {
			for i := range 5 {
				ep := eps[(idx*5+i)%len(eps)]
				tName := arm + "-t-" + string(rune('a'+i))
				ts := now.Add(time.Duration(i) * time.Minute)
				granted := arm == placement.Phase2WindowArmTreatment
				fcModel, fcBkt, rfReason := "MODEL_SYNTH_PRO_NEXT", "bucket-google-pro", "start_v2_fast_standard"
				acc, rew, wtu := true, 0, 1.0
				if granted {
					rfReason = placement.Phase2E1RankFloorReason
					fcModel, fcBkt = "MODEL_SYNTH_FLASH_NEXT", "bucket-google-flash"
					wtu = 0.25
					if stopRegression {
						wtu = 2.0
						if i >= 3 {
							acc = false
							rew = 1
						}
					}
				}
				flBytes, _ := json.Marshal(map[string]any{
					"taper_mode": "active", "annealing_mode": "balanced",
					"phase2_window_mode": placement.Phase2WindowModeCanary,
					"phase2_experiment_id": placement.DefaultPhase2FlashNextLiftExperimentID,
					"phase2_assigned_arm": arm, "phase2_canary_pct": 50,
					"phase2_e1_relief_granted": granted,
					"shadow_window_policy": true, "start_routing_enabled": true,
				})
				if err := st.RecordRouteTrace(ctx, decisions.RouteTrace{
					DecisionID: name + "-" + arm + "-" + string(rune('a'+i)),
					SwarmID: "swm-cli", TaskName: tName, MemberName: "w1",
					EntryPoint: ep, Role: "worker", DeclaredCostTier: "standard", EffectiveCostTier: "standard",
					OwnedPathsCount: 1, DistinctPkgs: 1, Generation: 1,
					PreArbiterProfile: func() string {
						if ep == replay.RouteEntrySpawn || ep == replay.RouteEntryRecovery {
							return "standard"
						}
						return "fast_standard"
					}(),
					RankFloorReason: rfReason, BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
					ShadowModel: "MODEL_SYNTH_FLASH_NEXT", ShadowBucket: "bucket-google-flash", ShadowDiffers: true,
					EligibleCandidatesJSON: string(elBytes), RejectedCandidatesJSON: "[]", BucketsJSON: string(bktBytes),
					QueueReady: 1, ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID, AssignedArm: arm,
					FlagActuallyRead: true, ResolvedFlagsJSON: string(flBytes),
					FirstCallModel: fcModel, FirstCallBucket: fcBkt, OutcomeStatus: "accepted",
					CreatedAtNs: ts.UnixNano(),
				}); err != nil {
					t.Fatal(err)
				}
				trStatus := "accepted"
				if !acc {
					trStatus = "rejected"
				}
				if err := st.RecordTaperTrial(ctx, decisions.TaperTrial{
					TrialID: name + "-tr-" + tName, ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID,
					Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier", Arm: arm, SwarmID: "swm-cli", TaskName: tName,
					Mode: "active", Strategy: "balanced", StartProfile: "fast_standard",
					InitialModel: fcModel, FinalModel: fcModel, OutcomeStatus: trStatus,
					Generation: 1, Accepted: acc, Gen1Accepted: acc && rew == 0, ReworkCount: rew,
					TotalModelCalls: 2, CostEstimateUSD: 0.02, StartedAt: ts, CompletedAt: ts.Add(15 * time.Second), CreatedAt: ts,
				}); err != nil {
					t.Fatal(err)
				}
				if err := st.RecordUsageSegment(ctx, decisions.UsageSegment{
					SegmentID: name + "-seg-" + tName, SchemaVersion: 1, ScopeKey: "host-cli",
					SwarmID: "swm-cli", TaskName: tName, MemberName: "w1", RoleGroup: "worker",
					ModelEnum: fcModel, BucketID: fcBkt, Unit: "WTU",
					StartedAtNs: ts.UnixNano(), EndedAtNs: ts.Add(10 * time.Second).UnixNano(), CloseReason: "task_report",
					ModelCalls: 2, CallsValid: true, WTUWeight: wtu, WTUEst: wtu, WTUValid: true, CreatedAtNs: ts.Add(10 * time.Second).UnixNano(),
				}); err != nil {
					t.Fatal(err)
				}
			}
		}
		return p
	}

	cutoffStr := now.Add(30 * time.Minute).Format(time.RFC3339)
	passDB := seedPhase2CLIDB("cli_e1_pass", false)
	stopDB := seedPhase2CLIDB("cli_e1_stop", true)

	jsonPath := filepath.Join(tmp, "out", "report.json")
	mdPath := filepath.Join(tmp, "out", "report.md")
	var out, errBuf bytes.Buffer
	code := run([]string{
		"-decisions-db", passDB, "-cutoff", cutoffStr,
		"-format", "both", "-json-out", jsonPath, "-md-out", mdPath,
	}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("expected exit 0 on E1 PASS CLI run, got %d (stderr=%s)", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "e0=PASS (7/7 eps)") || !strings.Contains(out.String(), "e1=PASS") {
		t.Fatalf("expected CLI summary with e0=PASS (7/7 eps) and e1=PASS, got %q", out.String())
	}

	rawJSON, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatal(err)
	}
	var decoded replay.Report
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("invalid JSON report: %v", err)
	}
	if !decoded.E0Matrix.AllCanonicalCovered || decoded.E0Matrix.Status != replay.GatePass || decoded.E1Readout.GateStatus != replay.E1GatePass {
		t.Fatalf("unexpected decoded Phase 2 fields: e0=%+v e1=%+v", decoded.E0Matrix, decoded.E1Readout)
	}

	rawMD, err := os.ReadFile(mdPath)
	if err != nil {
		t.Fatal(err)
	}
	mdStr := string(rawMD)
	for _, want := range []string{
		"## Phase 2 E0 Entry-Point Exposure Matrix",
		"## Phase 2 E1 Eligible-Cohort Readout",
		"### E1 Eligible Canary Arm Comparison (Treatment vs Control)",
		"### E1 Pass/Stop Gates",
		"`flash_next_first_call_lift`",
	} {
		if !strings.Contains(mdStr, want) {
			t.Fatalf("missing Markdown section %q in:\n%s", want, mdStr)
		}
	}

	// Verify -strict returns exit code 3 on E1 STOP.
	out.Reset()
	errBuf.Reset()
	if stopCode := run([]string{"-decisions-db", stopDB, "-cutoff", cutoffStr, "-format", "json", "-strict"}, &out, &errBuf); stopCode != 3 {
		t.Fatalf("expected exit 3 with -strict on E1 STOP, got %d (stderr=%s)", stopCode, errBuf.String())
	}
	var stopRep replay.Report
	if err := json.Unmarshal(out.Bytes(), &stopRep); err != nil {
		t.Fatalf("invalid stop JSON: %v", err)
	}
	if stopRep.E1Readout.GateStatus != replay.E1GateStop {
		t.Fatalf("expected E1 STOP in strict failure report, got %+v", stopRep.E1Readout)
	}
}
