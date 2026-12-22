package replay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

func TestReplay_StructLayout(t *testing.T) {
	var hasPtr func(reflect.Type) bool
	hasPtr = func(rt reflect.Type) bool {
		switch rt.Kind() {
		case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
			return true
		case reflect.Array:
			return rt.Len() > 0 && hasPtr(rt.Elem())
		case reflect.Struct:
			for i := range rt.NumField() {
				if hasPtr(rt.Field(i).Type) {
					return true
				}
			}
		}
		return false
	}

	types := []reflect.Type{
		reflect.TypeOf(Config{}),
		reflect.TypeOf(Report{}),
		reflect.TypeOf(InputSummary{}),
		reflect.TypeOf(WindowFunnel{}),
		reflect.TypeOf(RoleGroupNativeUsage{}),
		reflect.TypeOf(NativeUnitUsageSummary{}),
		reflect.TypeOf(PolicyOptAudit{}),
		reflect.TypeOf(AAParityArmStats{}),
		reflect.TypeOf(ShadowMismatchBreakdown{}),
		reflect.TypeOf(E0EntryPointStats{}),
		reflect.TypeOf(E0ExposureMatrix{}),
		reflect.TypeOf(E1ProtectionReasonCount{}),
		reflect.TypeOf(E1CohortStats{}),
		reflect.TypeOf(E1CanaryArmStats{}),
		reflect.TypeOf(E1ArmDeltas{}),
		reflect.TypeOf(E1PassStopGate{}),
		reflect.TypeOf(E1CohortReadout{}),
		reflect.TypeOf(AAParityReport{}),
		reflect.TypeOf(UnknownFieldMask{}),
		reflect.TypeOf(UnknownMaskReport{}),
		reflect.TypeOf(DemandUncertaintyBand{}),
		reflect.TypeOf(ScorecardGate{}),
		reflect.TypeOf(Phase1Scorecard{}),
		reflect.TypeOf(OutputPlan{}),
		reflect.TypeOf(replayData{}),
		reflect.TypeOf(quotaLedgerLine{}),
		reflect.TypeOf(quotaLedgerBucket{}),
		reflect.TypeOf(parsedLedgerRecord{}),
		reflect.TypeOf(replayRouteFlags{}),
		reflect.TypeOf(replayRouteCandidate{}),
		reflect.TypeOf(replayRouteBucket{}),
		reflect.TypeOf(replayAssignment{}),
		reflect.TypeOf(replayExpTrial{}),
		reflect.TypeOf(replayJevObs{}),
		reflect.TypeOf(replayJevOutcome{}),
		reflect.TypeOf(replaySwarmTask{}),
		reflect.TypeOf(replayModelPos{}),
	}
	for _, typ := range types {
		seenScalar := false
		for i := range typ.NumField() {
			f := typ.Field(i)
			if hasPtr(f.Type) {
				if seenScalar {
					t.Fatalf("%s field %s (%s) contains pointer after scalar field", typ.Name(), f.Name, f.Type)
				}
			} else {
				seenScalar = true
			}
		}
	}
}

func fileSHA256(t *testing.T, p string) string {
	t.Helper()
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func makeCompleteTraceJSONs(t *testing.T, now time.Time, shadowOn bool) (eligJSON, rejJSON, bucketsJSON, flagsJSON string, shadowDec placement.ShadowWindowDecision) {
	t.Helper()
	expiringReset := now.Add(30 * time.Minute)
	farReset := now.Add(18 * time.Hour)
	buckets := []replayRouteBucket{
		{
			ResetAt:                farReset,
			BucketID:               "bucket-google-flash",
			Family:                 "google",
			Unit:                   "calls",
			Window:                 "24h",
			Capacity:               20000,
			QuotaPct:               20,
			RemainingUnits:         4000,
			TargetReserveUnits:     1000,
			OutstandingCommitUnits: 24,
			WindowHours:            24,
			FreezeFloorPct:         5,
			SoftFloorPct:           15,
			QuotaKnown:             true,
			Fresh:                  true,
			KnownDeadline:          true,
		},
		{
			ResetAt:                expiringReset,
			BucketID:               "bucket-google-pro",
			Family:                 "google",
			Unit:                   "calls",
			Window:                 "24h",
			Capacity:               10000,
			QuotaPct:               50,
			RemainingUnits:         5000,
			TargetReserveUnits:     500,
			OutstandingCommitUnits: 0,
			WindowHours:            24,
			FreezeFloorPct:         5,
			SoftFloorPct:           15,
			QuotaKnown:             true,
			Fresh:                  true,
			KnownDeadline:          true,
		},
		{
			ResetAt:                farReset,
			BucketID:               "bucket-3p-wtu",
			Family:                 "thirdparty",
			Unit:                   "WTU",
			Window:                 "24h",
			Capacity:               1000,
			QuotaPct:               70,
			RemainingUnits:         700,
			TargetReserveUnits:     150,
			OutstandingCommitUnits: 0,
			WindowHours:            24,
			FreezeFloorPct:         15,
			SoftFloorPct:           25,
			QuotaKnown:             true,
			Fresh:                  true,
			KnownDeadline:          true,
		},
	}
	elig := []replayRouteCandidate{
		{
			ModelEnum:       "MODEL_SYNTH_FLASH_NEXT",
			ModelLabel:      "Synth Flash Next",
			Alias:           "flash-next",
			BucketID:        "bucket-google-flash",
			Family:          "google",
			QuotaPct:        20,
			Rank:            2,
			QualityEligible: true,
		},
		{
			ModelEnum:       "MODEL_SYNTH_PRO_NEXT",
			ModelLabel:      "Synth Pro Next",
			Alias:           "pro-next",
			BucketID:        "bucket-google-pro",
			Family:          "google",
			QuotaPct:        50,
			Rank:            4,
			QualityEligible: true,
		},
	}
	rej := []replayRouteCandidate{
		{
			ModelEnum:        "MODEL_SYNTH_FLASH_LITE",
			ModelLabel:       "Synth Flash Lite",
			Alias:            "flash-lite",
			BucketID:         "bucket-google-flash",
			Family:           "google",
			RejectReason:     "rank_floor_blocked",
			QuotaPct:         20,
			Rank:             1,
			QualityEligible:  false,
			RankFloorBlocked: true,
		},
	}
	flags := replayRouteFlags{
		TaperMode:          "active",
		AnnealingMode:      "balanced",
		ShadowWindowPolicy: shadowOn,
	}

	bRaw, err := json.Marshal(buckets)
	if err != nil {
		t.Fatal(err)
	}
	eRaw, err := json.Marshal(elig)
	if err != nil {
		t.Fatal(err)
	}
	rRaw, err := json.Marshal(rej)
	if err != nil {
		t.Fatal(err)
	}
	fRaw, err := json.Marshal(flags)
	if err != nil {
		t.Fatal(err)
	}

	if shadowOn {
		sBuckets := make(map[string]placement.ShadowBucketState, len(buckets))
		fcByBucket := make(map[string]placement.DemandForecast, len(buckets))
		for _, b := range buckets {
			sBuckets[b.BucketID] = placement.ShadowBucketState{
				ResetAt:                b.ResetAt,
				BucketID:               b.BucketID,
				Unit:                   b.Unit,
				Capacity:               b.Capacity,
				RemainingUnits:         b.RemainingUnits,
				TargetReserveUnits:     b.TargetReserveUnits,
				OutstandingCommitUnits: b.OutstandingCommitUnits,
				WindowHours:            b.WindowHours,
				Fresh:                  b.Fresh,
				KnownDeadline:          b.KnownDeadline,
			}
			if b.Unit == "calls" {
				hrsLeft := max(0.0, b.ResetAt.Sub(now).Hours())
				fcByBucket[b.BucketID] = placement.EstimateDemandForecast(hrsLeft, 2, nil, defaultEstCallsPerTask, defaultEstCallsPerTask*2.0)
			}
		}
		var cands []placement.ShadowCandidate
		for _, c := range append(elig, rej...) {
			cands = append(cands, placement.ShadowCandidate{
				ModelEnum:        c.ModelEnum,
				ModelLabel:       c.ModelLabel,
				Alias:            c.Alias,
				BucketID:         c.BucketID,
				Family:           c.Family,
				Rank:             c.Rank,
				QualityEligible:  c.QualityEligible,
				RankFloorBlocked: c.RankFloorBlocked,
			})
		}
		shadowDec = placement.EvaluateShadowWindowPolicy(placement.ShadowWindowInput{
			Now:              now,
			BaselineModel:    "MODEL_SYNTH_FLASH_NEXT",
			BaselineBucket:   "bucket-google-flash",
			Buckets:          sBuckets,
			Candidates:       cands,
			ForecastByBucket: fcByBucket,
		})
	}
	return string(eRaw), string(rRaw), string(bRaw), string(fRaw), shadowDec
}

func seed59Trial35SwitchFixture(t *testing.T, ctx context.Context, st *decisions.Store, baseTime time.Time) (wantCost float64) {
	t.Helper()
	boolPtr := func(v bool) *bool { return &v }
	busted := false
	preserved := true

	// 1. 22 trials with upward cold_start_upgrade taper_start switches.
	type upCase struct{ from, to, cat, group string }
	upCases := []upCase{
		{"flash-next", "pro-next", decisions.CategoryModelTier, "next-tier"},
		{"flash", "pro-max", decisions.CategoryModelTier, "next-tier"},
		{"flash-lite", "flash", decisions.CategoryModelTier, "next-tier"},
		{"flash-lite", "pro-next", decisions.CategoryModelTier, "next-tier"},
		{"MODEL_SYNTH_FLASH_NEXT", "MODEL_SYNTH_PRO_NEXT", decisions.CategoryModelTier, "next-tier"},
	}
	for i := range 22 {
		uc := upCases[i%len(upCases)]
		cost := 0.50 + float64(i)*0.05
		var cv *bool
		notes := ""
		switch {
		case i < 10:
			wantCost += cost
		case i < 18:
			cv = boolPtr(true)
			wantCost += cost
		case i < 20:
			cv = boolPtr(false)
		default:
			cv = boolPtr(true)
			notes = "remote_aggregate_only"
		}
		tr := decisions.TaperTrial{
			TrialID:         fmt.Sprintf("up-start-%02d", i),
			ExperimentID:    "exp-59",
			Category:        uc.cat,
			CheckpointGroup: uc.group,
			Arm:             "treatment",
			SwarmID:         "swm-59",
			TaskName:        fmt.Sprintf("t-up-%02d", i),
			InitialModel:    uc.from,
			FinalModel:      uc.to,
			OutcomeStatus:   "accepted",
			Notes:           notes,
			CostEstimateUSD: cost,
			CostValid:       cv,
			TotalModelCalls: 6,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			StartedAt:       baseTime.Add(time.Duration(i) * time.Minute),
			CompletedAt:     baseTime.Add(time.Duration(i)*time.Minute + 30*time.Second),
			CreatedAt:       baseTime.Add(time.Duration(i) * time.Minute),
			Switches: []decisions.TaperSwitchEvent{{
				CachePreserved:  &busted,
				At:              baseTime.Add(time.Duration(i)*time.Minute + 5*time.Second),
				Action:          "taper_start",
				FromModel:       uc.from,
				ToModel:         uc.to,
				CacheColdBefore: true,
			}},
		}
		if err := st.RecordTaperTrial(ctx, tr); err != nil {
			t.Fatalf("RecordTaperTrial up %d: %v", i, err)
		}
	}

	// 2. 6 trials with 2 switches each = 12 switches (down + escalate).
	for i := range 6 {
		cost := 1.25 + float64(i)*0.10
		wantCost += cost
		ts := baseTime.Add(time.Duration(25+i) * time.Minute)
		tr := decisions.TaperTrial{
			TrialID:         fmt.Sprintf("multi-sw-%02d", i),
			ExperimentID:    "exp-59",
			Category:        decisions.CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             "treatment",
			SwarmID:         "swm-59",
			TaskName:        fmt.Sprintf("t-multi-%02d", i),
			InitialModel:    "pro-max",
			FinalModel:      "pro-max",
			OutcomeStatus:   "accepted",
			CostEstimateUSD: cost,
			CostValid:       boolPtr(true),
			TotalModelCalls: 10,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			StartedAt:       ts,
			CompletedAt:     ts.Add(45 * time.Second),
			CreatedAt:       ts,
			Switches: []decisions.TaperSwitchEvent{
				{
					CachePreserved: &preserved,
					At:             ts.Add(10 * time.Second),
					Action:         "step",
					FromModel:      "pro-max",
					ToModel:        "flash",
					ModelCalls:     3,
				},
				{
					CachePreserved: &busted,
					At:             ts.Add(25 * time.Second),
					Action:         "escalate",
					FromModel:      "flash",
					ToModel:        "pro-max",
					ModelCalls:     7,
				},
			},
		}
		if err := st.RecordTaperTrial(ctx, tr); err != nil {
			t.Fatalf("RecordTaperTrial multi %d: %v", i, err)
		}
	}

	// 3. 1 trial with 1 unknown-model switch -> 22 + 12 + 1 = 35 switches.
	unkTs := baseTime.Add(35 * time.Minute)
	wantCost += 0.80
	if err := st.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID:         "unk-sw-00",
		ExperimentID:    "exp-59",
		Category:        decisions.CategoryModelTier,
		CheckpointGroup: "next-tier",
		Arm:             "treatment",
		SwarmID:         "swm-59",
		TaskName:        "t-unk-00",
		InitialModel:    "flash",
		FinalModel:      "custom-unranked-b",
		OutcomeStatus:   "accepted",
		CostEstimateUSD: 0.80,
		CostValid:       boolPtr(true),
		TotalModelCalls: 5,
		Generation:      1,
		Accepted:        true,
		Gen1Accepted:    true,
		StartedAt:       unkTs,
		CompletedAt:     unkTs.Add(20 * time.Second),
		CreatedAt:       unkTs,
		Switches: []decisions.TaperSwitchEvent{{
			At:        unkTs.Add(10 * time.Second),
			Action:    "taper_start",
			FromModel: "custom-unranked-a",
			ToModel:   "custom-unranked-b",
		}},
	}); err != nil {
		t.Fatalf("RecordTaperTrial unk: %v", err)
	}

	// 4. 30 trials with 0 switches -> 22 + 6 + 1 + 30 = 59 trials total.
	for i := range 30 {
		cost := 0.40
		wantCost += cost
		ts := baseTime.Add(time.Duration(40+i) * time.Minute)
		if err := st.RecordTaperTrial(ctx, decisions.TaperTrial{
			TrialID:         fmt.Sprintf("keep-%02d", i),
			ExperimentID:    "exp-59",
			Category:        decisions.CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             "control",
			SwarmID:         "swm-59",
			TaskName:        fmt.Sprintf("t-keep-%02d", i),
			InitialModel:    "flash",
			FinalModel:      "flash",
			OutcomeStatus:   "accepted",
			CostEstimateUSD: cost,
			CostValid:       boolPtr(true),
			TotalModelCalls: 8,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			StartedAt:       ts,
			CompletedAt:     ts.Add(20 * time.Second),
			CreatedAt:       ts,
		}); err != nil {
			t.Fatalf("RecordTaperTrial keep %d: %v", i, err)
		}
	}
	return wantCost
}

func writeSwarmDB(t *testing.T, dbPath, swarmID string, members []model.MemberRecord, tasks []model.TaskRecord) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS swarm_meta (swarm_id TEXT PRIMARY KEY, status TEXT NOT NULL, board_seq INTEGER NOT NULL, updated_at TEXT NOT NULL, meta_json BLOB NOT NULL);`,
		`CREATE TABLE IF NOT EXISTS swarm_members (swarm_id TEXT NOT NULL, name TEXT NOT NULL, conv_id TEXT NOT NULL, role TEXT NOT NULL, state TEXT NOT NULL, last_read_seq INTEGER NOT NULL, last_seen_seq INTEGER NOT NULL, member_json BLOB NOT NULL, PRIMARY KEY (swarm_id, name));`,
		`CREATE TABLE IF NOT EXISTS swarm_tasks (swarm_id TEXT NOT NULL, name TEXT NOT NULL, status TEXT NOT NULL, assignee TEXT NOT NULL, generation INTEGER NOT NULL, task_json BLOB NOT NULL, PRIMARY KEY (swarm_id, name));`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO swarm_meta VALUES (?, 'active', 10, ?, '{}')`, swarmID, time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC).Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	for _, m := range members {
		raw, _ := json.Marshal(m)
		if _, err := db.Exec(`INSERT INTO swarm_members VALUES (?, ?, ?, ?, ?, 0, 0, ?)`, swarmID, m.Name, m.ConversationID, m.Role, m.State, raw); err != nil {
			t.Fatal(err)
		}
	}
	for _, tr := range tasks {
		raw, _ := json.Marshal(tr)
		if _, err := db.Exec(`INSERT INTO swarm_tasks VALUES (?, ?, ?, ?, ?, ?)`, swarmID, tr.Name, tr.Status, tr.Assignee, tr.Generation, raw); err != nil {
			t.Fatal(err)
		}
	}
}

func writeQuotaLedgerJSONL(t *testing.T, path string, lines []quotaLedgerLine) {
	t.Helper()
	var buf bytes.Buffer
	for _, ln := range lines {
		raw, err := json.Marshal(ln)
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(raw)
		buf.WriteByte('\n')
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestReplay_EndToEndScorecardAndByteIdenticalDeterminism(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "decisions.sqlite")
	ledgerPath := filepath.Join(tmp, "quota_ledger.jsonl")
	swarmsDir := filepath.Join(tmp, "swarms")
	swarmDBPath := filepath.Join(swarmsDir, "swm-59", "nexum.db")

	baseTime := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	cutoff := baseTime.Add(3 * time.Hour)

	// 1. Seed decisions SQLite store, then close it before read-only replay.
	st, err := decisions.OpenStore(dbPath)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	wantCost := seed59Trial35SwitchFixture(t, ctx, st, baseTime)

	// Confirmed cycle summary from DB.
	_, err = st.RecordQuotaCycleSummaryIdempotent(ctx, decisions.QuotaCycleSummary{
		ScopeKey:             "host-a",
		BucketID:             "bucket-google-flash",
		Family:               "google",
		CycleStartNs:         baseTime.Add(-20 * time.Hour).UnixNano(),
		CycleEndNs:           baseTime.Add(2 * time.Hour).UnixNano(),
		PrevResetAtNs:        baseTime.Add(2 * time.Hour).UnixNano(),
		ObservedRolloverNs:   baseTime.Add(2*time.Hour + 2*time.Minute).UnixNano(),
		EvidenceSource:       "anchor_advance",
		Confidence:           "confirmed",
		Unit:                 "calls",
		Capacity:             20000,
		CoveragePct:          98.5,
		SampleAgeSec:         12,
		EpochKey:             fmt.Sprintf("host-a|bucket-google-flash|%d", baseTime.Add(2*time.Hour).UnixNano()),
		ExpiredUnusedPct:     35.0,
		ResetToPct:           100.0,
		MinutesAtOrBelowSoft: 4.5,
		Peak5mBurnPct:        3.2,
		Peak1hBurnPct:        14.0,
		SampleCount:          24,
		CreatedAtNs:          baseTime.Add(2*time.Hour + 3*time.Minute).UnixNano(),
	})
	if err != nil {
		t.Fatalf("RecordQuotaCycleSummaryIdempotent: %v", err)
	}

	// Native-unit usage segments (calls + WTU + 1 invalid).
	segs := []decisions.UsageSegment{
		{
			SegmentID: "seg-flash-1", SchemaVersion: 1, ScopeKey: "host-a", SwarmID: "swm-59", TaskName: "t-up-00",
			MemberName: "w1", RoleGroup: "worker", ConvID: "c1", UsageEpoch: 1, AttemptGen: 1,
			ModelEnum: "MODEL_SYNTH_FLASH_NEXT", BucketID: "bucket-google-flash", Unit: "calls",
			StartedAtNs: baseTime.Add(10 * time.Minute).UnixNano(), EndedAtNs: baseTime.Add(15 * time.Minute).UnixNano(),
			CloseReason: "report", InputTokens: 5000, OutputTokens: 1200, ModelCalls: 14, CallsValid: true,
			CreatedAtNs: baseTime.Add(15 * time.Minute).UnixNano(),
		},
		{
			SegmentID: "seg-flash-invalid", SchemaVersion: 1, ScopeKey: "host-a", SwarmID: "swm-59", TaskName: "t-up-01",
			MemberName: "w2", RoleGroup: "worker", ConvID: "c2", UsageEpoch: 1, AttemptGen: 1,
			ModelEnum: "MODEL_SYNTH_FLASH_NEXT", BucketID: "bucket-google-flash", Unit: "calls",
			StartedAtNs: baseTime.Add(20 * time.Minute).UnixNano(), EndedAtNs: baseTime.Add(25 * time.Minute).UnixNano(),
			CloseReason: "report", ModelCalls: 99, CallsValid: false, InvalidityReason: "unknown_counter",
			CreatedAtNs: baseTime.Add(25 * time.Minute).UnixNano(),
		},
		{
			SegmentID: "seg-3p-1", SchemaVersion: 1, ScopeKey: "host-a", SwarmID: "swm-59", TaskName: "t-up-02",
			MemberName: "v1", RoleGroup: "verifier", ConvID: "c3", UsageEpoch: 1, AttemptGen: 1,
			ModelEnum: "MODEL_SYNTH_3P", BucketID: "bucket-3p-wtu", Unit: "WTU",
			StartedAtNs: baseTime.Add(30 * time.Minute).UnixNano(), EndedAtNs: baseTime.Add(35 * time.Minute).UnixNano(),
			CloseReason: "review", InputTokens: 8000, OutputTokens: 2000, WTUWeight: 0.002, WTUEst: 20.0, WTUValid: true,
			CreatedAtNs: baseTime.Add(35 * time.Minute).UnixNano(),
		},
	}
	for _, seg := range segs {
		if err := st.RecordUsageSegment(ctx, seg); err != nil {
			t.Fatalf("RecordUsageSegment %s: %v", seg.SegmentID, err)
		}
	}

	// Native-unit burn ticks.
	if err := st.RecordQuotaBurnTick(ctx, decisions.QuotaBurnTick{
		BucketID: "bucket-google-flash", TsNs: baseTime.Add(40 * time.Minute).UnixNano(),
		RemainingPct: 80, Unit: "calls", KnownLocalDelta: 14, SignedResidual: 2, CoveragePct: 100,
		CreatedAtNs: baseTime.Add(40 * time.Minute).UnixNano(),
	}); err != nil {
		t.Fatalf("RecordQuotaBurnTick calls: %v", err)
	}
	if err := st.RecordQuotaBurnTick(ctx, decisions.QuotaBurnTick{
		BucketID: "bucket-3p-wtu", TsNs: baseTime.Add(40 * time.Minute).UnixNano(),
		RemainingPct: 70, Unit: "WTU", KnownLocalDelta: 20, SignedResidual: -1.5, CoveragePct: 95,
		CreatedAtNs: baseTime.Add(40 * time.Minute).UnixNano(),
	}); err != nil {
		t.Fatalf("RecordQuotaBurnTick wtu: %v", err)
	}

	// Route traces: 1 complete shadow-OFF, 1 complete shadow-ON (differs -> expiring bucket-google-pro), 1 incomplete.
	traceTs1 := baseTime.Add(50 * time.Minute)
	eOff, rOff, bOff, fOff, _ := makeCompleteTraceJSONs(t, traceTs1, false)
	if err := st.RecordRouteTrace(ctx, decisions.RouteTrace{
		DecisionID: "rt-complete-off", SwarmID: "swm-59", TaskName: "t-up-00", MemberName: "w1",
		EntryPoint: "explicit_claim", Role: "worker", DeclaredCostTier: "standard", EffectiveCostTier: "standard",
		BaselineModel: "MODEL_SYNTH_FLASH_NEXT", BaselineBucket: "bucket-google-flash", BaselineOperator: "explicit_claim",
		EligibleCandidatesJSON: eOff, RejectedCandidatesJSON: rOff, BucketsJSON: bOff, ResolvedFlagsJSON: fOff,
		QueueReady: 2, ExperimentID: "exp-59", AssignedArm: "control", FlagActuallyRead: true,
		CreatedAtNs: traceTs1.UnixNano(),
	}); err != nil {
		t.Fatalf("RecordRouteTrace off: %v", err)
	}

	traceTs2 := baseTime.Add(55 * time.Minute)
	eOn, rOn, bOn, fOn, shadowDec := makeCompleteTraceJSONs(t, traceTs2, true)
	if !shadowDec.Differs || shadowDec.RecommendedBucket != "bucket-google-pro" {
		t.Fatalf("expected shadow fixture to recommend expiring bucket-google-pro, got %+v", shadowDec)
	}
	if err := st.RecordRouteTrace(ctx, decisions.RouteTrace{
		DecisionID: "rt-complete-on", SwarmID: "swm-59", TaskName: "t-up-01", MemberName: "w1",
		EntryPoint: "prepared_start", Role: "worker", DeclaredCostTier: "standard", EffectiveCostTier: "standard",
		BaselineModel: "MODEL_SYNTH_FLASH_NEXT", BaselineBucket: "bucket-google-flash", BaselineOperator: "prepared_start_keep",
		ShadowModel: shadowDec.RecommendedModel, ShadowBucket: shadowDec.RecommendedBucket, ShadowReason: shadowDec.Reason, ShadowDiffers: shadowDec.Differs,
		EligibleCandidatesJSON: eOn, RejectedCandidatesJSON: rOn, BucketsJSON: bOn, ResolvedFlagsJSON: fOn,
		QueueReady: 2, ExperimentID: "exp-59", AssignedArm: "treatment", FlagActuallyRead: true,
		CreatedAtNs: traceTs2.UnixNano(),
	}); err != nil {
		t.Fatalf("RecordRouteTrace on: %v", err)
	}

	if err := st.RecordRouteTrace(ctx, decisions.RouteTrace{
		DecisionID: "rt-incomplete-legacy", SwarmID: "swm-59", TaskName: "t-up-02", MemberName: "w2",
		EntryPoint: "spawn", Provisional: true, Role: "worker",
		BaselineModel: "MODEL_SYNTH_FLASH_NEXT", BaselineBucket: "bucket-google-flash",
		CreatedAtNs: baseTime.Add(58 * time.Minute).UnixNano(),
	}); err != nil {
		t.Fatalf("RecordRouteTrace incomplete: %v", err)
	}

	// 429, overshoot, routing event.
	_ = st.RecordQuota429Event(ctx, decisions.Quota429Event{
		BucketID: "bucket-google-flash", Family: "google", BucketPct: 12, SwarmID: "swm-59", CreatedAtNs: baseTime.Add(45 * time.Minute).UnixNano(),
	})
	_ = st.RecordQuotaOvershoot(ctx, decisions.QuotaOvershoot{
		BucketID: "bucket-google-flash", Family: "google", BucketPct: 4, FreezeFloorPct: 5, Origin: "dispatch", CreatedAtNs: baseTime.Add(46 * time.Minute).UnixNano(),
	})
	_ = st.RecordRoutingEvent(ctx, decisions.RoutingEvent{
		SwarmID: "swm-59", BucketID: "bucket-google-flash", Reason: "pace_shed", CreatedAtNs: baseTime.Add(47 * time.Minute).UnixNano(),
	})
	if err := st.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	// 2. Write quota_ledger.jsonl with a confirmed rollover on bucket-google-pro + open window.
	reset1 := baseTime.Add(1 * time.Hour)
	reset2 := baseTime.Add(25 * time.Hour)
	writeQuotaLedgerJSONL(t, ledgerPath, []quotaLedgerLine{
		{
			TsUTC: baseTime.Add(30 * time.Minute).Format(time.RFC3339), Host: "host-a", Status: "ok", Source: "poller",
			Buckets: map[string]quotaLedgerBucket{
				"bucket-google-pro": {Unit: "calls", Period: "24h", Capacity: 10000, RemainingPct: 42, RemainingUnits: 4200, ResetTime: reset1.Format(time.RFC3339), LiveModelCount: 1},
				"bucket-3p-wtu":     {Unit: "WTU", Period: "24h", Capacity: 1000, RemainingPct: 75, RemainingUnits: 750, ResetTime: reset2.Format(time.RFC3339), LiveModelCount: 1},
			},
		},
		{
			TsUTC: baseTime.Add(65 * time.Minute).Format(time.RFC3339), Host: "host-a", Status: "ok", Source: "poller",
			Buckets: map[string]quotaLedgerBucket{
				"bucket-google-pro": {Unit: "calls", Period: "24h", Capacity: 10000, RemainingPct: 100, RemainingUnits: 10000, ResetTime: reset2.Format(time.RFC3339), LiveModelCount: 1, EpochRolled: true},
				"bucket-3p-wtu":     {Unit: "WTU", Period: "24h", Capacity: 1000, RemainingPct: 70, RemainingUnits: 700, ResetTime: reset2.Format(time.RFC3339), LiveModelCount: 1},
			},
		},
	})

	// 3. Write swarm SQLite DB.
	repAt := baseTime.Add(50 * time.Minute)
	writeSwarmDB(t, swarmDBPath, "swm-59",
		[]model.MemberRecord{{Name: "w1", ConversationID: "c1", Role: "worker", State: "waiting", CreatedAt: baseTime}},
		[]model.TaskRecord{
			{Name: "t-up-00", Status: "accepted", Assignee: "w1", Generation: 1, CostTier: "standard", CreatedAt: baseTime.Add(5 * time.Minute), ReportedAt: &repAt, UpdatedAt: repAt},
			{Name: "t-rej-01", Status: "rejected", Assignee: "w1", Generation: 1, CostTier: "standard", CreatedAt: baseTime.Add(10 * time.Minute), ReportedAt: &repAt, UpdatedAt: repAt},
		},
	)

	// Enforce OS-level read-only permissions on all input files before replay.
	for _, roPath := range []string{dbPath, ledgerPath, swarmDBPath} {
		if err := os.Chmod(roPath, 0o444); err != nil {
			t.Fatalf("chmod 0444 %s: %v", roPath, err)
		}
		p := roPath
		t.Cleanup(func() { _ = os.Chmod(p, 0o644) })
	}

	// Record input digests before replay to verify strict read-only non-mutation.
	dbBefore := fileSHA256(t, dbPath)
	ledgerBefore := fileSHA256(t, ledgerPath)
	swarmBefore := fileSHA256(t, swarmDBPath)

	cfg := Config{
		Cutoff:          cutoff,
		DecisionsDBPath: dbPath,
		QuotaLedgerPath: ledgerPath,
		SwarmsDir:       swarmsDir,
		ScopeKey:        "host-a",
	}

	rep1, err := Run(ctx, cfg)
	if err != nil {
		t.Fatalf("Run 1: %v", err)
	}
	rep2, err := Run(ctx, cfg)
	if err != nil {
		t.Fatalf("Run 2: %v", err)
	}

	// Verify zero mutation of inputs.
	if fileSHA256(t, dbPath) != dbBefore || fileSHA256(t, ledgerPath) != ledgerBefore || fileSHA256(t, swarmDBPath) != swarmBefore {
		t.Fatal("read-only replay mutated an input file")
	}

	// Verify byte-identical determinism across two runs (JSON + Markdown + digest).
	j1, err := RenderJSON(rep1)
	if err != nil {
		t.Fatal(err)
	}
	j2, err := RenderJSON(rep2)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(j1, j2) {
		t.Fatalf("non-deterministic JSON across two runs")
	}
	md1 := RenderMarkdown(rep1)
	md2 := RenderMarkdown(rep2)
	if md1 != md2 {
		t.Fatalf("non-deterministic Markdown across two runs")
	}
	if rep1.ReportDigest == "" || len(rep1.ReportDigest) != 64 || rep1.ReportDigest != rep2.ReportDigest {
		t.Fatalf("unexpected report digest: %q vs %q", rep1.ReportDigest, rep2.ReportDigest)
	}

	// Assert PolicyOpt 59-trial / 35-switch audit.
	p := rep1.PolicyOpt
	if p.TotalTaperTrials != 59 || p.EligibleCompletedTrials != 59 || p.TaskOutcomeObservations != 59 || p.ReplayedTaskTrials != 59 {
		t.Fatalf("59-trial counts mismatch: %+v", p)
	}
	if p.SwitchObservations != 35 || p.UpwardStartSwitches != 22 || p.MislabeledUpwardStarts != 0 {
		t.Fatalf("35-switch / 22-upward-start mismatch: %+v", p)
	}
	if math.Abs(p.RawValidTrialCostUSD-wantCost) > 1e-6 || math.Abs(p.ReplayedTaskCostUSD-wantCost) > 1e-6 || p.CostDeltaUSD > 1e-6 {
		t.Fatalf("cost duplication mismatch: raw=%.6f replayed=%.6f want=%.6f", p.RawValidTrialCostUSD, p.ReplayedTaskCostUSD, wantCost)
	}
	if p.ReplayedSavingsValidN != 0 || !p.ParamAudit21OK || p.ParamAuditTotalKeys != 21 || !p.AllChecksPassed {
		t.Fatalf("policyopt audit failed: %+v", p)
	}

	// Assert A/A parity on complete traces + unknown mask on incomplete trace.
	aa := rep1.AAParity
	if aa.TotalTraces != 3 || aa.CompleteTraces != 2 || aa.IncompleteTraces != 1 {
		t.Fatalf("unexpected trace counts: %+v", aa)
	}
	if aa.BaselineParityMatches != 2 || aa.BaselineMismatches != 0 || aa.ShadowRecordedTraces != 1 || aa.ShadowReplayMatches != 1 || aa.ShadowReplayMismatches != 0 || !aa.ParityPassed {
		t.Fatalf("unexpected A/A parity result: %+v", aa)
	}
	if aa.ShadowRecommendedDiffs < 1 {
		t.Fatalf("expected >=1 shadow diff on expiring bucket trace, got %+v", aa)
	}

	// Assert native-unit separation (calls vs WTU).
	foundCalls, foundWTU := false, false
	for _, u := range rep1.NativeUsage {
		if u.BucketID == "bucket-google-flash" && u.Unit == "calls" {
			foundCalls = true
			if u.ValidSegments != 1 || u.InvalidSegments != 1 || u.TotalModelCalls != 14 || u.SumKnownLocalDelta != 14 || u.SumSignedResidual != 2 {
				t.Fatalf("unexpected calls native usage: %+v", u)
			}
		}
		if u.BucketID == "bucket-3p-wtu" && u.Unit == "WTU" {
			foundWTU = true
			if u.ValidSegments != 1 || u.TotalWTUEst != 20.0 || u.TotalModelCalls != 0 {
				t.Fatalf("unexpected WTU native usage: %+v", u)
			}
		}
	}
	if !foundCalls || !foundWTU {
		t.Fatalf("expected separate calls and WTU summaries, got %+v", rep1.NativeUsage)
	}

	// Assert windows include both decisions DB confirmed cycle and ledger confirmed rollover.
	foundDBWin, foundLedgerConfirmed := false, false
	for _, w := range rep1.Windows {
		if w.Source == "decisions_db" && w.BucketID == "bucket-google-flash" && w.Confidence == "confirmed" {
			foundDBWin = true
			if w.Event429Count != 1 || w.OvershootCount != 1 || w.PaceShedCount != 1 {
				t.Fatalf("unexpected funnel counts on DB window: %+v", w)
			}
		}
		if w.Source == "quota_ledger" && w.BucketID == "bucket-google-pro" && w.Confidence == "confirmed" && w.ExpiredUnusedPct == 42 {
			foundLedgerConfirmed = true
		}
	}
	if !foundDBWin || !foundLedgerConfirmed {
		t.Fatalf("missing expected windows: db=%t ledger=%t windows=%+v", foundDBWin, foundLedgerConfirmed, rep1.Windows)
	}

	// Assert uncertainty bands monotonic for calls and masked for WTU.
	foundBandCalls, foundBandWTUMasked := false, false
	for _, b := range rep1.Uncertainty {
		if b.Unit == "calls" {
			foundBandCalls = true
			if b.ForecastMasked || b.ShortfallLow > b.ShortfallMid || b.ShortfallMid > b.ShortfallHigh || b.StrandedLow > b.StrandedMid || b.StrandedMid > b.StrandedHigh {
				t.Fatalf("invalid calls uncertainty band: %+v", b)
			}
		}
		if b.BucketID == "bucket-3p-wtu" {
			foundBandWTUMasked = b.ForecastMasked
		}
	}
	if !foundBandCalls || !foundBandWTUMasked {
		t.Fatalf("unexpected uncertainty bands: %+v", rep1.Uncertainty)
	}

	// Assert Phase 1 Scorecard verdict == GO!
	if rep1.Scorecard.Verdict != VerdictGo || rep1.Scorecard.FailCount != 0 || rep1.Scorecard.InsufficientCount != 0 {
		t.Fatalf("expected VerdictGo, got %+v", rep1.Scorecard)
	}
	for _, section := range []string{"## Go/No-Go Gates", "## Per-Window Funnel", "## Native-Unit Usage", "## PolicyOpt", "## Route Trace A/A Parity", "## Demand-Shortfall Uncertainty Bands", "## Unknown Mask"} {
		if !strings.Contains(md1, section) {
			t.Fatalf("markdown missing section %q", section)
		}
	}
}

func TestReplay_StrictCutoffIsolationZeroFutureLeakage(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "decisions.sqlite")
	ledgerPath := filepath.Join(tmp, "quota_ledger.jsonl")
	swarmDBPath := filepath.Join(tmp, "swm-cut", "nexum.db")

	baseTime := time.Date(2026, 12, 20, 14, 0, 0, 0, time.UTC)
	cutoff := baseTime.Add(1 * time.Hour)
	afterCutoff := cutoff.Add(30 * time.Minute)
	boolPtr := func(v bool) *bool { return &v }

	// Snapshot S1: only pre-cutoff data (including 1 in-flight pending trial and 1 active task).
	st, err := decisions.OpenStore(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID: "tr-done-pre", ExperimentID: "exp-cut", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
		Arm: "control", SwarmID: "swm-cut", TaskName: "t-done", InitialModel: "flash", FinalModel: "flash",
		OutcomeStatus: "accepted", CostEstimateUSD: 1.50, CostValid: boolPtr(true), TotalModelCalls: 8,
		Generation: 1, Accepted: true, Gen1Accepted: true, StartedAt: baseTime.Add(5 * time.Minute), CompletedAt: baseTime.Add(20 * time.Minute), CreatedAt: baseTime.Add(5 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID: "tr-inflight", ExperimentID: "exp-cut", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
		Arm: "treatment", SwarmID: "swm-cut", TaskName: "t-inflight", InitialModel: "flash", FinalModel: "flash",
		OutcomeStatus: "pending", CostEstimateUSD: 0, TotalModelCalls: 0,
		Generation: 1, StartedAt: baseTime.Add(50 * time.Minute), CreatedAt: baseTime.Add(50 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	eOff, rOff, bOff, fOff, _ := makeCompleteTraceJSONs(t, baseTime.Add(50*time.Minute), false)
	if err := st.RecordRouteTrace(ctx, decisions.RouteTrace{
		DecisionID: "rt-pre-inflight", SwarmID: "swm-cut", TaskName: "t-inflight", MemberName: "w1",
		EntryPoint: "explicit_claim", Role: "worker", BaselineModel: "MODEL_SYNTH_FLASH_NEXT", BaselineBucket: "bucket-google-flash",
		EligibleCandidatesJSON: eOff, RejectedCandidatesJSON: rOff, BucketsJSON: bOff, ResolvedFlagsJSON: fOff,
		QueueReady: 1, CreatedAtNs: baseTime.Add(50 * time.Minute).UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordUsageSegment(ctx, decisions.UsageSegment{
		SegmentID: "seg-pre", SchemaVersion: 1, SwarmID: "swm-cut", TaskName: "t-done", RoleGroup: "worker",
		BucketID: "bucket-google-flash", Unit: "calls", StartedAtNs: baseTime.Add(5 * time.Minute).UnixNano(),
		EndedAtNs: baseTime.Add(20 * time.Minute).UnixNano(), CloseReason: "report", ModelCalls: 10, CallsValid: true,
		CreatedAtNs: baseTime.Add(20 * time.Minute).UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	writeQuotaLedgerJSONL(t, ledgerPath, []quotaLedgerLine{{
		TsUTC: baseTime.Add(30 * time.Minute).Format(time.RFC3339), Host: "host-cut", Status: "ok", Source: "poller",
		Buckets: map[string]quotaLedgerBucket{
			"bucket-google-flash": {Unit: "calls", Period: "24h", Capacity: 20000, RemainingPct: 80, RemainingUnits: 16000, ResetTime: baseTime.Add(20 * time.Hour).Format(time.RFC3339), LiveModelCount: 1},
		},
	}})
	writeSwarmDB(t, swarmDBPath, "swm-cut",
		[]model.MemberRecord{{Name: "w1", ConversationID: "c1", Role: "worker", State: "working", CreatedAt: baseTime}},
		[]model.TaskRecord{{Name: "t-inflight", Status: "active", Assignee: "w1", Generation: 1, CreatedAt: baseTime.Add(50 * time.Minute), UpdatedAt: baseTime.Add(55 * time.Minute)}},
	)

	cfg := Config{
		Cutoff:          cutoff,
		DecisionsDBPath: dbPath,
		QuotaLedgerPath: ledgerPath,
		SwarmDBPaths:    []string{swarmDBPath},
		ScopeKey:        "host-cut",
	}
	repBefore, err := Run(ctx, cfg)
	if err != nil {
		t.Fatalf("Run S1: %v", err)
	}

	// Mutate to S2: add post-cutoff rows AND retroactively complete the in-flight trial/task/trace AFTER cutoff!
	st2, err := decisions.OpenStore(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	// Retroactively complete tr-inflight at afterCutoff with $99.00 cost + future switch!
	if err := st2.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID: "tr-inflight", ExperimentID: "exp-cut", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
		Arm: "treatment", SwarmID: "swm-cut", TaskName: "t-inflight", InitialModel: "flash", FinalModel: "pro-next",
		OutcomeStatus: "accepted", CostEstimateUSD: 99.00, CostValid: boolPtr(true), TotalModelCalls: 40,
		Generation: 1, Accepted: true, Gen1Accepted: true, StartedAt: baseTime.Add(50 * time.Minute), CompletedAt: afterCutoff, CreatedAt: baseTime.Add(50 * time.Minute),
		Switches: []decisions.TaperSwitchEvent{{At: afterCutoff.Add(-5 * time.Minute), Action: "escalate", FromModel: "flash", ToModel: "pro-next"}},
	}); err != nil {
		t.Fatal(err)
	}
	// Add a brand-new post-cutoff trial, segment, 429, and trace.
	_ = st2.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID: "tr-future-only", ExperimentID: "exp-cut", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
		Arm: "control", SwarmID: "swm-cut", TaskName: "t-future", InitialModel: "flash", FinalModel: "flash",
		OutcomeStatus: "accepted", CostEstimateUSD: 50.00, CostValid: boolPtr(true), TotalModelCalls: 15,
		Generation: 1, Accepted: true, Gen1Accepted: true, StartedAt: afterCutoff, CompletedAt: afterCutoff.Add(5 * time.Minute), CreatedAt: afterCutoff,
	})
	_ = st2.RecordUsageSegment(ctx, decisions.UsageSegment{
		SegmentID: "seg-future", SchemaVersion: 1, SwarmID: "swm-cut", TaskName: "t-inflight", RoleGroup: "worker",
		BucketID: "bucket-google-flash", Unit: "calls", StartedAtNs: baseTime.Add(50 * time.Minute).UnixNano(),
		EndedAtNs: afterCutoff.UnixNano(), CloseReason: "report", ModelCalls: 999, CallsValid: true, CreatedAtNs: afterCutoff.UnixNano(),
	})
	_ = st2.UpdateRouteTraceOutcome(ctx, "rt-pre-inflight", "MODEL_SYNTH_PRO_NEXT", "bucket-google-pro", "accepted")
	_ = st2.RecordRouteTrace(ctx, decisions.RouteTrace{
		DecisionID: "rt-future", SwarmID: "swm-cut", TaskName: "t-future", MemberName: "w1",
		EntryPoint: "explicit_claim", Role: "worker", BaselineModel: "MODEL_SYNTH_FLASH_NEXT", BaselineBucket: "bucket-google-flash",
		EligibleCandidatesJSON: eOff, RejectedCandidatesJSON: rOff, BucketsJSON: bOff, ResolvedFlagsJSON: fOff,
		CreatedAtNs: afterCutoff.UnixNano(),
	})
	_ = st2.RecordQuota429Event(ctx, decisions.Quota429Event{BucketID: "bucket-google-flash", CreatedAtNs: afterCutoff.UnixNano()})
	if err := st2.Close(); err != nil {
		t.Fatal(err)
	}

	writeQuotaLedgerJSONL(t, ledgerPath, []quotaLedgerLine{
		{
			TsUTC: baseTime.Add(30 * time.Minute).Format(time.RFC3339), Host: "host-cut", Status: "ok", Source: "poller",
			Buckets: map[string]quotaLedgerBucket{
				"bucket-google-flash": {Unit: "calls", Period: "24h", Capacity: 20000, RemainingPct: 80, RemainingUnits: 16000, ResetTime: baseTime.Add(20 * time.Hour).Format(time.RFC3339), LiveModelCount: 1},
			},
		},
		{
			TsUTC: afterCutoff.Format(time.RFC3339), Host: "host-cut", Status: "ok", Source: "poller",
			Buckets: map[string]quotaLedgerBucket{
				"bucket-google-flash": {Unit: "calls", Period: "24h", Capacity: 20000, RemainingPct: 10, RemainingUnits: 2000, ResetTime: baseTime.Add(20 * time.Hour).Format(time.RFC3339), LiveModelCount: 1},
			},
		},
	})
	if err := os.Remove(swarmDBPath); err != nil {
		t.Fatal(err)
	}
	writeSwarmDB(t, swarmDBPath, "swm-cut",
		[]model.MemberRecord{
			{Name: "w1", ConversationID: "c1", Role: "worker", State: "waiting", CreatedAt: baseTime},
			{Name: "w-future", ConversationID: "c2", Role: "worker", State: "waiting", CreatedAt: afterCutoff},
		},
		[]model.TaskRecord{
			{Name: "t-inflight", Status: "accepted", Assignee: "w1", Generation: 1, CreatedAt: baseTime.Add(50 * time.Minute), ReportedAt: &afterCutoff, UpdatedAt: afterCutoff},
			{Name: "t-future", Status: "accepted", Assignee: "w-future", Generation: 1, CreatedAt: afterCutoff, ReportedAt: &afterCutoff, UpdatedAt: afterCutoff},
		},
	)

	repAfter, err := Run(ctx, cfg)
	if err != nil {
		t.Fatalf("Run S2: %v", err)
	}

	// Verify exclusions were recorded.
	for _, key := range []string{"quota_ledger", "jev_taper_trials", "jev_quota_usage_segments", "jev_quota_route_traces", "jev_quota_429_events", "swarm_tasks", "swarm_members"} {
		if repAfter.Inputs.ExcludedAfterCutoff[key] <= 0 {
			t.Fatalf("expected >0 post-cutoff exclusions for %s, got %+v", key, repAfter.Inputs.ExcludedAfterCutoff)
		}
	}

	// Verify ZERO future leakage into analytical metrics!
	if !reflect.DeepEqual(repBefore.Windows, repAfter.Windows) {
		t.Fatalf("future leakage into Windows:\nbefore=%+v\nafter=%+v", repBefore.Windows, repAfter.Windows)
	}
	if !reflect.DeepEqual(repBefore.NativeUsage, repAfter.NativeUsage) {
		t.Fatalf("future leakage into NativeUsage:\nbefore=%+v\nafter=%+v", repBefore.NativeUsage, repAfter.NativeUsage)
	}
	if !reflect.DeepEqual(repBefore.AAParity, repAfter.AAParity) {
		t.Fatalf("future leakage into AAParity:\nbefore=%+v\nafter=%+v", repBefore.AAParity, repAfter.AAParity)
	}
	if !reflect.DeepEqual(repBefore.Uncertainty, repAfter.Uncertainty) {
		t.Fatalf("future leakage into Uncertainty:\nbefore=%+v\nafter=%+v", repBefore.Uncertainty, repAfter.Uncertainty)
	}
	if repBefore.PolicyOpt.EligibleCompletedTrials != repAfter.PolicyOpt.EligibleCompletedTrials ||
		repBefore.PolicyOpt.TaskOutcomeObservations != repAfter.PolicyOpt.TaskOutcomeObservations ||
		repBefore.PolicyOpt.SwitchObservations != repAfter.PolicyOpt.SwitchObservations ||
		math.Abs(repBefore.PolicyOpt.RawValidTrialCostUSD-repAfter.PolicyOpt.RawValidTrialCostUSD) > 1e-9 ||
		repAfter.PolicyOpt.CutoffMaskedTrials != 1 {
		t.Fatalf("future leakage into PolicyOpt:\nbefore=%+v\nafter=%+v", repBefore.PolicyOpt, repAfter.PolicyOpt)
	}
}

func TestReplay_UnknownMaskLegacyPartialSchemaAndNoGoGates(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	// 1. Legacy minimal DB missing Phase 1 tables and columns -> CONDITIONAL_GO + explicit UnknownMask.
	legacyDB := filepath.Join(tmp, "legacy.sqlite")
	db, err := sql.Open("sqlite", legacyDB)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		CREATE TABLE jev_quota_cycle_summaries (
			id INTEGER PRIMARY KEY AUTOINCREMENT, bucket_id TEXT, family TEXT,
			cycle_start_ns INTEGER, cycle_end_ns INTEGER, expired_unused_pct REAL, reset_to_pct REAL,
			minutes_at_or_below_soft REAL, minutes_frozen REAL, peak_5m_burn_pct REAL, peak_1h_burn_pct REAL,
			time_to_first_floor_hr REAL, pace_area_error REAL, sample_count INTEGER, created_at_ns INTEGER
		);
		INSERT INTO jev_quota_cycle_summaries VALUES (1, 'bucket-legacy', 'google', 1000, 2000, 25.0, 100.0, 0, 0, 1, 2, 0, 0, 5, 2500);
	`)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	legRep, err := Run(ctx, Config{DecisionsDBPath: legacyDB})
	if err != nil {
		t.Fatalf("Run legacy: %v", err)
	}
	if !legRep.UnknownMask.AnyMasked || len(legRep.UnknownMask.MissingTables) < 5 || len(legRep.UnknownMask.MissingInputs) != 2 {
		t.Fatalf("expected explicit unknown mask for legacy DB, got %+v", legRep.UnknownMask)
	}
	if legRep.Scorecard.Verdict != VerdictConditionalGo {
		t.Fatalf("expected CONDITIONAL_GO for partial legacy DB, got %+v", legRep.Scorecard)
	}

	// 2. Broken DB with A/A violation + mixed native units -> NO_GO.
	badDB := filepath.Join(tmp, "bad.sqlite")
	st, err := decisions.OpenStore(badDB)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 20, 16, 0, 0, 0, time.UTC)
	eOff, rOff, bOff, fOff, _ := makeCompleteTraceJSONs(t, now, false)
	// Shadow flag is OFF in fOff, yet shadow_differs=true and shadow_model is non-empty -> A/A mismatch!
	if err := st.RecordRouteTrace(ctx, decisions.RouteTrace{
		DecisionID: "rt-bad-aa", SwarmID: "swm-bad", TaskName: "t1", MemberName: "w1",
		EntryPoint: "explicit_claim", Role: "worker",
		BaselineModel: "MODEL_SYNTH_FLASH_NEXT", BaselineBucket: "bucket-google-flash",
		ShadowModel: "MODEL_SYNTH_PRO_NEXT", ShadowBucket: "bucket-google-pro", ShadowDiffers: true,
		EligibleCandidatesJSON: eOff, RejectedCandidatesJSON: rOff, BucketsJSON: bOff, ResolvedFlagsJSON: fOff,
		CreatedAtNs: now.UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	// Mix WTU and calls under the SAME bucket_id -> unit mismatch!
	_ = st.RecordUsageSegment(ctx, decisions.UsageSegment{
		SegmentID: "s-mix-1", SchemaVersion: 1, BucketID: "bucket-mixed", Unit: "calls",
		StartedAtNs: now.UnixNano(), EndedAtNs: now.UnixNano(), ModelCalls: 5, CallsValid: true, CreatedAtNs: now.UnixNano(),
	})
	_ = st.RecordUsageSegment(ctx, decisions.UsageSegment{
		SegmentID: "s-mix-2", SchemaVersion: 1, BucketID: "bucket-mixed", Unit: "WTU",
		StartedAtNs: now.UnixNano(), EndedAtNs: now.UnixNano(), WTUEst: 10, WTUValid: true, CreatedAtNs: now.UnixNano(),
	})
	_ = st.Close()

	badRep, err := Run(ctx, Config{DecisionsDBPath: badDB, Cutoff: now.Add(time.Minute)})
	if err != nil {
		t.Fatalf("Run bad: %v", err)
	}
	if badRep.AAParity.ParityPassed || badRep.AAParity.BaselineMismatches != 1 {
		t.Fatalf("expected A/A mismatch failure, got %+v", badRep.AAParity)
	}
	if badRep.Scorecard.UnitMismatchCount != 1 || badRep.Scorecard.Verdict != VerdictNoGo || badRep.Scorecard.FailCount < 2 {
		t.Fatalf("expected NO_GO with >=2 failures, got %+v", badRep.Scorecard)
	}
}

func TestReplay_ParseCutoffStrictWholeString(t *testing.T) {
	invalid := []string{
		"1700000000junk",
		"1700000000 123",
		"1700000000.5",
		"+1700000000",
		"-1700000000",
		"0",
		"not-a-timestamp",
	}
	for _, raw := range invalid {
		if got, err := ParseCutoff(raw); err == nil {
			t.Fatalf("ParseCutoff(%q) unexpectedly succeeded: %v", raw, got)
		}
	}
	valid := []struct {
		raw  string
		want time.Time
	}{
		{"", time.Time{}},
		{"1700000000", time.Unix(1700000000, 0).UTC()},
		{"2026-12-20T10:00:00Z", time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)},
		{"2026-12-20T10:00:00.123456789Z", time.Date(2026, 12, 20, 10, 0, 0, 123456789, time.UTC)},
	}
	for _, tc := range valid {
		got, err := ParseCutoff(tc.raw)
		if err != nil {
			t.Fatalf("ParseCutoff(%q): unexpected err: %v", tc.raw, err)
		}
		if !got.Equal(tc.want) {
			t.Fatalf("ParseCutoff(%q) = %v, want %v", tc.raw, got, tc.want)
		}
	}
}

func TestReplay_OutputPreflightBlocksInputOverwriteAndAliases(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "decisions.sqlite")
	ledgerPath := filepath.Join(tmp, "quota_ledger.jsonl")
	swarmsDir := filepath.Join(tmp, "swarms")
	swarmDBPath := filepath.Join(swarmsDir, "swm-safe", "nexum.db")

	baseTime := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	st, err := decisions.OpenStore(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_ = st.RecordQuota429Event(ctx, decisions.Quota429Event{BucketID: "bucket-google-flash", CreatedAtNs: baseTime.UnixNano()})
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	writeQuotaLedgerJSONL(t, ledgerPath, []quotaLedgerLine{{
		TsUTC: baseTime.Format(time.RFC3339), Host: "h1", Status: "ok", Source: "poller",
		Buckets: map[string]quotaLedgerBucket{"bucket-google-flash": {Unit: "calls", Period: "24h", Capacity: 20000, RemainingPct: 80, RemainingUnits: 16000, LiveModelCount: 1}},
	}})
	writeSwarmDB(t, swarmDBPath, "swm-safe", nil, nil)

	dbBytesBefore, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	ledgerBytesBefore, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	swarmBytesBefore, err := os.ReadFile(swarmDBPath)
	if err != nil {
		t.Fatal(err)
	}

	// Create symlink and hardlink aliases to input files.
	symDB := filepath.Join(tmp, "alias-decisions.json")
	if err := os.Symlink(dbPath, symDB); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	hardSwarm := filepath.Join(tmp, "hardlink-swarm.json")
	if err := os.Link(swarmDBPath, hardSwarm); err != nil {
		t.Fatalf("Link: %v", err)
	}
	outDirWithSym := filepath.Join(tmp, "out-sym")
	if err := os.MkdirAll(outDirWithSym, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(ledgerPath, filepath.Join(outDirWithSym, "scorecard.json")); err != nil {
		t.Fatalf("Symlink scorecard.json: %v", err)
	}

	cfg := Config{
		Cutoff:          baseTime.Add(time.Hour),
		DecisionsDBPath: dbPath,
		QuotaLedgerPath: ledgerPath,
		SwarmsDir:       swarmsDir,
	}
	rep, err := Run(ctx, cfg)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	untouchedJSON := filepath.Join(tmp, "should-not-be-created.json")
	cases := []struct {
		name     string
		format   string
		outDir   string
		jsonPath string
		mdPath   string
	}{
		{"direct_decisions_db", "json", "", dbPath, ""},
		{"symlink_decisions_db", "json", "", symDB, ""},
		{"hardlink_discovered_swarm_db", "json", "", hardSwarm, ""},
		{"safe_json_colliding_md_ledger", "both", "", untouchedJSON, ledgerPath},
		{"outdir_symlink_to_ledger", "both", outDirWithSym, "", ""},
		{"json_and_md_same_target", "both", "", filepath.Join(tmp, "same.out"), filepath.Join(tmp, "same.out")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := PreflightOutputs(cfg, tc.format, tc.outDir, tc.jsonPath, tc.mdPath); err == nil {
				t.Fatalf("PreflightOutputs(%s) unexpectedly succeeded", tc.name)
			}
			if err := WriteOutputs(rep, tc.format, tc.outDir, tc.jsonPath, tc.mdPath, nil); err == nil {
				t.Fatalf("WriteOutputs(%s) unexpectedly succeeded", tc.name)
			}
		})
	}

	if _, err := os.Stat(untouchedJSON); !os.IsNotExist(err) {
		t.Fatalf("expected non-colliding sibling output %s not to be written when other output collides", untouchedJSON)
	}
	dbAfter, _ := os.ReadFile(dbPath)
	ledgerAfter, _ := os.ReadFile(ledgerPath)
	swarmAfter, _ := os.ReadFile(swarmDBPath)
	if !bytes.Equal(dbBytesBefore, dbAfter) {
		t.Fatal("decisions DB bytes changed after blocked overwrite")
	}
	if !bytes.Equal(ledgerBytesBefore, ledgerAfter) {
		t.Fatal("quota ledger bytes changed after blocked overwrite")
	}
	if !bytes.Equal(swarmBytesBefore, swarmAfter) {
		t.Fatal("swarm DB bytes changed after blocked overwrite")
	}
}

func TestReplay_SymlinkedDBProtectsCanonicalAndSuppliedSidecars(t *testing.T) {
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

	// Create real.db in WAL mode with an open writer and uncheckpointed WAL frames
	// so real.db-wal genuinely holds committed input data on disk alongside real.db-shm.
	realDB := filepath.Join(realDir, "real.db")
	baseTime := time.Date(2026, 12, 20, 11, 0, 0, 0, time.UTC)
	st, err := decisions.OpenStore(realDB)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.RecordQuota429Event(ctx, decisions.Quota429Event{BucketID: "bucket-google-flash", CreatedAtNs: baseTime.UnixNano()}); err != nil {
		t.Fatal(err)
	}

	// Also open a second SQLite DB with PERSIST journal mode to keep a real valid 0-byte -journal file on disk.
	realSwarmDB := filepath.Join(realDir, "swarm_real.db")
	sdb, err := sql.Open("sqlite", realSwarmDB)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`PRAGMA journal_mode=PERSIST`,
		`CREATE TABLE swarm_meta (swarm_id TEXT PRIMARY KEY, status TEXT NOT NULL, board_seq INTEGER NOT NULL, updated_at TEXT NOT NULL, meta_json BLOB NOT NULL)`,
		`CREATE TABLE swarm_tasks (swarm_id TEXT NOT NULL, name TEXT NOT NULL, status TEXT NOT NULL, assignee TEXT NOT NULL, generation INTEGER NOT NULL, task_json BLOB NOT NULL, PRIMARY KEY (swarm_id, name))`,
		`INSERT INTO swarm_meta VALUES ('swm-sym', 'active', 1, '2026-12-20T11:00:00Z', '{}')`,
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
		t.Fatalf("symlink alias.db: %v", err)
	}
	aliasSwarmDB := filepath.Join(aliasDir, "swarm_alias.db")
	if err := os.Symlink(realSwarmDB, aliasSwarmDB); err != nil {
		t.Fatal(err)
	}

	realWAL := realDB + "-wal"
	realSHM := realDB + "-shm"
	realJournal := realDB + "-journal"
	swarmJournal := realSwarmDB + "-journal"
	swarmWAL := realSwarmDB + "-wal"
	swarmSHM := realSwarmDB + "-shm"

	// Ensure real.db-wal is non-empty committed SQLite WAL data and swarm_real.db-journal exists.
	walBytesBefore, err := os.ReadFile(realWAL)
	if err != nil || len(walBytesBefore) == 0 {
		t.Fatalf("expected non-empty live %s, err=%v len=%d", realWAL, err, len(walBytesBefore))
	}
	shmBytesBefore, err := os.ReadFile(realSHM)
	if err != nil || len(shmBytesBefore) == 0 {
		t.Fatalf("expected non-empty live %s, err=%v len=%d", realSHM, err, len(shmBytesBefore))
	}
	swarmJournalBefore, err := os.ReadFile(swarmJournal)
	if err != nil {
		t.Fatalf("expected PERSIST journal %s: %v", swarmJournal, err)
	}
	realDBBefore, err := os.ReadFile(realDB)
	if err != nil {
		t.Fatal(err)
	}
	swarmDBBefore, err := os.ReadFile(realSwarmDB)
	if err != nil {
		t.Fatal(err)
	}

	// Create symlink outputs pointing to realDB-wal and aliasDB-wal.
	symToRealWAL := filepath.Join(tmp, "out-link-to-wal.json")
	if err := os.Symlink(realWAL, symToRealWAL); err != nil {
		t.Fatal(err)
	}

	// Pass ONLY the symlinked alias DB paths to Config (never the canonical paths).
	cfg := Config{
		Cutoff:          baseTime.Add(time.Hour),
		DecisionsDBPath: aliasDB,
		SwarmDBPaths:    []string{aliasSwarmDB},
	}
	rep, err := Run(ctx, cfg)
	if err != nil {
		t.Fatalf("Run with symlinked DB inputs: %v", err)
	}
	if rep.Inputs.RowCounts["jev_quota_429_events"] != 1 {
		t.Fatalf("expected symlinked WAL DB replay to read committed WAL row, got %+v", rep.Inputs.RowCounts)
	}
	shmBeforeWrites, err := os.ReadFile(realSHM)
	if err != nil || len(shmBeforeWrites) == 0 {
		t.Fatalf("read %s before blocked write checks: err=%v len=%d", realSHM, err, len(shmBeforeWrites))
	}

	untouchedJSON := filepath.Join(tmp, "should-not-be-written.json")
	protectedTargets := []struct {
		name     string
		jsonPath string
		mdPath   string
	}{
		{"canonical_decisions_db", realDB, ""},
		{"canonical_decisions_wal", realWAL, ""},
		{"canonical_decisions_shm", realSHM, ""},
		{"canonical_decisions_journal", "", realJournal},
		{"symlink_to_canonical_wal", symToRealWAL, ""},
		{"supplied_alias_wal", aliasDB + "-wal", ""},
		{"supplied_alias_shm", aliasDB + "-shm", ""},
		{"supplied_alias_journal", "", aliasDB + "-journal"},
		{"canonical_swarm_wal", swarmWAL, ""},
		{"canonical_swarm_shm", swarmSHM, ""},
		{"canonical_swarm_journal", "", swarmJournal},
		{"supplied_swarm_alias_wal", aliasSwarmDB + "-wal", ""},
		{"supplied_swarm_alias_shm", aliasSwarmDB + "-shm", ""},
		{"supplied_swarm_alias_journal", "", aliasSwarmDB + "-journal"},
		{"safe_json_colliding_canonical_wal", untouchedJSON, realWAL},
	}
	for _, tc := range protectedTargets {
		t.Run(tc.name, func(t *testing.T) {
			format := "json"
			if tc.mdPath != "" && tc.jsonPath == "" {
				format = "markdown"
			} else if tc.mdPath != "" && tc.jsonPath != "" {
				format = "both"
			}
			if _, err := PreflightOutputs(cfg, format, "", tc.jsonPath, tc.mdPath); err == nil {
				t.Fatalf("PreflightOutputs(%s) unexpectedly allowed sidecar/target overwrite", tc.name)
			}
			if err := WriteOutputs(rep, format, "", tc.jsonPath, tc.mdPath, nil); err == nil {
				t.Fatalf("WriteOutputs(%s) unexpectedly allowed sidecar/target overwrite", tc.name)
			}
		})
	}

	if _, err := os.Stat(untouchedJSON); !os.IsNotExist(err) {
		t.Fatalf("expected non-colliding sibling %s not to be written when sidecar collides", untouchedJSON)
	}
	for _, p := range []string{realJournal, aliasDB + "-wal", aliasDB + "-shm", aliasDB + "-journal", swarmWAL, swarmSHM} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("unexpected sidecar output file created at %s", p)
		}
	}

	realDBAfter, _ := os.ReadFile(realDB)
	walBytesAfter, _ := os.ReadFile(realWAL)
	shmBytesAfter, _ := os.ReadFile(realSHM)
	swarmDBAfter, _ := os.ReadFile(realSwarmDB)
	swarmJournalAfter, _ := os.ReadFile(swarmJournal)
	if !bytes.Equal(realDBBefore, realDBAfter) {
		t.Fatal("real.db bytes changed during symlinked replay / blocked writes")
	}
	if !bytes.Equal(walBytesBefore, walBytesAfter) {
		t.Fatal("real.db-wal bytes changed despite symlinked input")
	}
	if !bytes.Equal(shmBeforeWrites, shmBytesAfter) {
		t.Fatal("real.db-shm bytes changed across blocked write attempts")
	}
	if !bytes.Equal(swarmDBBefore, swarmDBAfter) {
		t.Fatal("swarm_real.db bytes changed")
	}
	if !bytes.Equal(swarmJournalBefore, swarmJournalAfter) {
		t.Fatal("swarm_real.db-journal bytes changed")
	}
}

func TestReplay_PolicyOptAuditRejectedAndIncompleteTrials(t *testing.T) {
	// 1. Direct unit parity with policyopt.normalizeTrialOutcome.
	normCases := []struct {
		name     string
		trial    decisions.TaperTrial
		wantComp bool
		wantOut  string
		wantAcc  bool
	}{
		{"accept", decisions.TaperTrial{OutcomeStatus: "accept"}, true, "accept", true},
		{"accepted", decisions.TaperTrial{OutcomeStatus: "accepted"}, true, "accept", true},
		{"reject", decisions.TaperTrial{OutcomeStatus: "reject"}, true, "reject", false},
		{"rejected", decisions.TaperTrial{OutcomeStatus: "rejected"}, true, "reject", false},
		{"failed_completed", decisions.TaperTrial{OutcomeStatus: "failed"}, true, "reject", false},
		{"empty_gen1_accepted", decisions.TaperTrial{Gen1Accepted: true}, true, "accept", true},
		{"empty_rejected", decisions.TaperTrial{Accepted: false, Gen1Accepted: false}, true, "reject", false},
		{"incomplete", decisions.TaperTrial{OutcomeStatus: "incomplete", Accepted: true}, false, "incomplete", false},
		{"skip", decisions.TaperTrial{OutcomeStatus: "skip"}, false, "incomplete", false},
		{"skipped", decisions.TaperTrial{OutcomeStatus: "skipped"}, false, "incomplete", false},
		{"cancel", decisions.TaperTrial{OutcomeStatus: "cancel"}, false, "incomplete", false},
		{"cancelled", decisions.TaperTrial{OutcomeStatus: "cancelled"}, false, "incomplete", false},
		{"supersede", decisions.TaperTrial{OutcomeStatus: "supersede"}, false, "incomplete", false},
		{"superseded", decisions.TaperTrial{OutcomeStatus: "superseded"}, false, "incomplete", false},
	}
	for _, tc := range normCases {
		comp, out, acc := normalizeReplayTrialOutcome(tc.trial)
		if comp != tc.wantComp || out != tc.wantOut || acc != tc.wantAcc {
			t.Fatalf("%s: normalizeReplayTrialOutcome = (%t, %q, %t), want (%t, %q, %t)",
				tc.name, comp, out, acc, tc.wantComp, tc.wantOut, tc.wantAcc)
		}
	}

	// 2. End-to-end DB replay with accepted, rejected, failed, pending, cancelled, incomplete, skipped, and superseded trials.
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "mixed_outcomes.sqlite")
	ledgerPath := filepath.Join(tmp, "ledger.jsonl")
	swarmDBPath := filepath.Join(tmp, "swm-mix", "nexum.db")
	baseTime := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	boolTrue := true

	st, err := decisions.OpenStore(dbPath)
	if err != nil {
		t.Fatal(err)
	}

	trials := []decisions.TaperTrial{
		{
			TrialID: "tr-acc-1", ExperimentID: "exp-mix", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
			Arm: "treatment", SwarmID: "swm-mix", TaskName: "t-acc-1", InitialModel: "flash-next", FinalModel: "flash-next",
			OutcomeStatus: "accepted", CostEstimateUSD: 0.75, CostValid: &boolTrue, TotalModelCalls: 5,
			Generation: 1, Accepted: true, Gen1Accepted: true, StartedAt: baseTime, CompletedAt: baseTime.Add(time.Minute), CreatedAt: baseTime,
		},
		{
			TrialID: "tr-acc-gen1", ExperimentID: "exp-mix", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
			Arm: "control", SwarmID: "swm-mix", TaskName: "t-acc-gen1", InitialModel: "flash-next", FinalModel: "flash-next",
			OutcomeStatus: "", CostEstimateUSD: 0.50, CostValid: &boolTrue, TotalModelCalls: 4,
			Generation: 1, Accepted: false, Gen1Accepted: true, StartedAt: baseTime.Add(time.Minute), CompletedAt: baseTime.Add(2 * time.Minute), CreatedAt: baseTime.Add(time.Minute),
		},
		{
			TrialID: "tr-rej-1", ExperimentID: "exp-mix", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
			Arm: "treatment", SwarmID: "swm-mix", TaskName: "t-rej-1", InitialModel: "flash-next", FinalModel: "pro-next",
			OutcomeStatus: "rejected", CostEstimateUSD: 1.25, CostValid: &boolTrue, TotalModelCalls: 8,
			Generation: 1, Accepted: false, Gen1Accepted: false, StartedAt: baseTime.Add(2 * time.Minute), CompletedAt: baseTime.Add(3 * time.Minute), CreatedAt: baseTime.Add(2 * time.Minute),
			Switches: []decisions.TaperSwitchEvent{{
				At: baseTime.Add(2*time.Minute + 5*time.Second), Action: "taper_start", FromModel: "flash-next", ToModel: "pro-next", CacheColdBefore: true,
			}},
		},
		{
			TrialID: "tr-fail-1", ExperimentID: "exp-mix", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
			Arm: "control", SwarmID: "swm-mix", TaskName: "t-fail-1", InitialModel: "flash-next", FinalModel: "flash-next",
			OutcomeStatus: "failed", CostEstimateUSD: 0.90, CostValid: &boolTrue, TotalModelCalls: 6,
			Generation: 1, Accepted: false, Gen1Accepted: false, StartedAt: baseTime.Add(3 * time.Minute), CompletedAt: baseTime.Add(4 * time.Minute), CreatedAt: baseTime.Add(3 * time.Minute),
		},
		// Incomplete non-pending trials must be skipped cleanly before EligibleCompletedTrials++ and RawValidTrialCostUSD.
		{
			TrialID: "tr-cancel", ExperimentID: "exp-mix", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
			Arm: "treatment", SwarmID: "swm-mix", TaskName: "t-cancel", InitialModel: "flash-next", FinalModel: "pro-next",
			OutcomeStatus: "cancelled", CostEstimateUSD: 9.99, CostValid: &boolTrue, TotalModelCalls: 20,
			Generation: 1, StartedAt: baseTime.Add(4 * time.Minute), CreatedAt: baseTime.Add(4 * time.Minute),
			Switches: []decisions.TaperSwitchEvent{{At: baseTime.Add(4*time.Minute + time.Second), Action: "step", FromModel: "pro-next", ToModel: "flash-next"}},
		},
		{
			TrialID: "tr-incomp", ExperimentID: "exp-mix", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
			Arm: "treatment", SwarmID: "swm-mix", TaskName: "t-incomp", InitialModel: "flash-next", FinalModel: "flash-next",
			OutcomeStatus: "incomplete", CostEstimateUSD: 4.50, CostValid: &boolTrue, TotalModelCalls: 12,
			Generation: 1, StartedAt: baseTime.Add(5 * time.Minute), CreatedAt: baseTime.Add(5 * time.Minute),
		},
		{
			TrialID: "tr-skip", ExperimentID: "exp-mix", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
			Arm: "control", SwarmID: "swm-mix", TaskName: "t-skip", InitialModel: "flash-next", FinalModel: "flash-next",
			OutcomeStatus: "skipped", CostEstimateUSD: 2.00, CostValid: &boolTrue, TotalModelCalls: 3,
			Generation: 1, StartedAt: baseTime.Add(6 * time.Minute), CreatedAt: baseTime.Add(6 * time.Minute),
		},
		{
			TrialID: "tr-super", ExperimentID: "exp-mix", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
			Arm: "treatment", SwarmID: "swm-mix", TaskName: "t-super", InitialModel: "flash-next", FinalModel: "flash-next",
			OutcomeStatus: "superseded", CostEstimateUSD: 3.00, CostValid: &boolTrue, TotalModelCalls: 4,
			Generation: 1, StartedAt: baseTime.Add(7 * time.Minute), CreatedAt: baseTime.Add(7 * time.Minute),
		},
		{
			TrialID: "tr-pending", ExperimentID: "exp-mix", Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier",
			Arm: "treatment", SwarmID: "swm-mix", TaskName: "t-pending", InitialModel: "flash-next", FinalModel: "flash-next",
			OutcomeStatus: "pending", StartedAt: baseTime.Add(8 * time.Minute), CreatedAt: baseTime.Add(8 * time.Minute),
		},
	}
	for _, tr := range trials {
		if err := st.RecordTaperTrial(ctx, tr); err != nil {
			t.Fatalf("RecordTaperTrial %s: %v", tr.TrialID, err)
		}
	}

	// Add confirmed window, valid usage segment, and complete route trace so Scorecard reaches VerdictGo.
	_, err = st.RecordQuotaCycleSummaryIdempotent(ctx, decisions.QuotaCycleSummary{
		ScopeKey: "host-mix", BucketID: "bucket-google-flash", Family: "google",
		CycleStartNs: baseTime.Add(-10 * time.Hour).UnixNano(), CycleEndNs: baseTime.Add(5 * time.Minute).UnixNano(),
		PrevResetAtNs: baseTime.Add(5 * time.Minute).UnixNano(), ObservedRolloverNs: baseTime.Add(6 * time.Minute).UnixNano(),
		EvidenceSource: "anchor_advance", Confidence: "confirmed", Unit: "calls", Capacity: 20000,
		CoveragePct: 100, EpochKey: "host-mix|bucket-google-flash|1", ExpiredUnusedPct: 25, ResetToPct: 100,
		SampleCount: 10, CreatedAtNs: baseTime.Add(6 * time.Minute).UnixNano(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.RecordUsageSegment(ctx, decisions.UsageSegment{
		SegmentID: "mix-seg-1", SchemaVersion: 1, ScopeKey: "host-mix", SwarmID: "swm-mix", TaskName: "t-acc-1",
		RoleGroup: "worker", BucketID: "bucket-google-flash", Unit: "calls",
		StartedAtNs: baseTime.UnixNano(), EndedAtNs: baseTime.Add(time.Minute).UnixNano(),
		CloseReason: "report", ModelCalls: 5, CallsValid: true, CreatedAtNs: baseTime.Add(time.Minute).UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	eOff, rOff, bOff, fOff, _ := makeCompleteTraceJSONs(t, baseTime.Add(time.Minute), false)
	if err := st.RecordRouteTrace(ctx, decisions.RouteTrace{
		DecisionID: "mix-rt-1", SwarmID: "swm-mix", TaskName: "t-acc-1", MemberName: "w1",
		EntryPoint: "explicit_claim", Role: "worker",
		BaselineModel: "MODEL_SYNTH_FLASH_NEXT", BaselineBucket: "bucket-google-flash", BaselineOperator: "explicit_claim",
		EligibleCandidatesJSON: eOff, RejectedCandidatesJSON: rOff, BucketsJSON: bOff, ResolvedFlagsJSON: fOff,
		QueueReady: 1, CreatedAtNs: baseTime.Add(time.Minute).UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	writeQuotaLedgerJSONL(t, ledgerPath, []quotaLedgerLine{{
		TsUTC: baseTime.Add(2 * time.Minute).Format(time.RFC3339), Host: "host-mix", Status: "ok", Source: "poller",
		Buckets: map[string]quotaLedgerBucket{
			"bucket-google-flash": {Unit: "calls", Period: "24h", Capacity: 20000, RemainingPct: 80, RemainingUnits: 16000, ResetTime: baseTime.Add(18 * time.Hour).Format(time.RFC3339), LiveModelCount: 1},
		},
	}})
	writeSwarmDB(t, swarmDBPath, "swm-mix", nil, nil)

	rep, err := Run(ctx, Config{
		Cutoff:          baseTime.Add(30 * time.Minute),
		DecisionsDBPath: dbPath,
		QuotaLedgerPath: ledgerPath,
		SwarmDBPaths:    []string{swarmDBPath},
		ScopeKey:        "host-mix",
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	p := rep.PolicyOpt
	wantCost := 0.75 + 0.50 + 1.25 + 0.90
	if p.TotalTaperTrials != 9 || p.PendingTaperTrials != 1 || p.IncompleteTaperTrials != 4 || p.EligibleCompletedTrials != 4 {
		t.Fatalf("unexpected trial breakdown: %+v", p)
	}
	if p.TaskOutcomeObservations != 4 || p.ReplayedTaskTrials != 4 || p.SwitchObservations != 1 || p.UpwardStartSwitches != 1 {
		t.Fatalf("unexpected observation/replay breakdown: %+v", p)
	}
	if math.Abs(p.RawValidTrialCostUSD-wantCost) > 1e-6 || math.Abs(p.ReplayedTaskCostUSD-wantCost) > 1e-6 || p.CostDeltaUSD > 1e-6 {
		t.Fatalf("incomplete trials polluted cost: raw=%.4f replayed=%.4f want=%.4f delta=%.6f",
			p.RawValidTrialCostUSD, p.ReplayedTaskCostUSD, wantCost, p.CostDeltaUSD)
	}
	if !p.TaskSwitchSeparationOK || !p.ZeroCostDuplicationOK || !p.UpwardStartLabelingOK || !p.AllChecksPassed {
		t.Fatalf("expected PolicyOpt audit checks to pass with rejected+incomplete trials, got %+v", p)
	}
	if rep.Scorecard.Verdict != VerdictGo {
		t.Fatalf("expected VerdictGo, got %+v", rep.Scorecard)
	}
}

func TestReplay_LegacyCycleEpochFallbackAndDuplicates(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	// Part (a): Distinct pre-Phase-1 legacy DB rows (missing epoch_key/prev_reset_at_ns/scope_key
	// columns, or EpochKey == "" && PrevResetAtNs == 0) with distinct CycleStartNs/CycleEndNs
	// must NOT collapse onto "|0": dupEpochs == 0 and all windows are retained.
	legacyDB := filepath.Join(tmp, "legacy_distinct.sqlite")
	db, err := sql.Open("sqlite", legacyDB)
	if err != nil {
		t.Fatal(err)
	}
	const legacyDDL = `
		CREATE TABLE jev_quota_cycle_summaries (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			bucket_id TEXT NOT NULL DEFAULT '',
			family TEXT NOT NULL DEFAULT '',
			cycle_start_ns INTEGER NOT NULL DEFAULT 0,
			cycle_end_ns INTEGER NOT NULL DEFAULT 0,
			expired_unused_pct REAL NOT NULL DEFAULT 0,
			reset_to_pct REAL NOT NULL DEFAULT 0,
			minutes_at_or_below_soft REAL NOT NULL DEFAULT 0,
			minutes_frozen REAL NOT NULL DEFAULT 0,
			peak_5m_burn_pct REAL NOT NULL DEFAULT 0,
			peak_1h_burn_pct REAL NOT NULL DEFAULT 0,
			time_to_first_floor_hr REAL NOT NULL DEFAULT 0,
			pace_area_error REAL NOT NULL DEFAULT 0,
			sample_count INTEGER NOT NULL DEFAULT 0,
			created_at_ns INTEGER NOT NULL
		);`
	if _, err := db.Exec(legacyDDL); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC)
	legacyRows := []struct {
		bucket string
		start  int64
		end    int64
		creat  int64
		unused float64
	}{
		{"bucket-google-flash", base.UnixNano(), base.Add(time.Hour).UnixNano(), base.Add(time.Hour + time.Minute).UnixNano(), 12.5},
		{"bucket-google-flash", base.Add(time.Hour).UnixNano(), base.Add(2 * time.Hour).UnixNano(), base.Add(2*time.Hour + time.Minute).UnixNano(), 22.0},
		{"bucket-google-flash", 0, base.Add(3 * time.Hour).UnixNano(), base.Add(3*time.Hour + time.Minute).UnixNano(), 5.0},
		{"bucket-google-flash", base.Add(4 * time.Hour).UnixNano(), 0, base.Add(4*time.Hour + time.Minute).UnixNano(), 8.0},
	}
	for _, r := range legacyRows {
		if _, err := db.Exec(
			`INSERT INTO jev_quota_cycle_summaries (bucket_id, family, cycle_start_ns, cycle_end_ns, expired_unused_pct, reset_to_pct, sample_count, created_at_ns) VALUES (?, 'google', ?, ?, ?, 100.0, 5, ?)`,
			r.bucket, r.start, r.end, r.unused, r.creat,
		); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	repDistinct, err := Run(ctx, Config{
		Cutoff:          base.Add(6 * time.Hour),
		DecisionsDBPath: legacyDB,
		ScopeKey:        "host-legacy",
	})
	if err != nil {
		t.Fatalf("Run legacy distinct: %v", err)
	}
	if repDistinct.Scorecard.DuplicateEpochKeys != 0 {
		t.Fatalf("expected 0 duplicate epoch keys for distinct legacy cycles, got %d", repDistinct.Scorecard.DuplicateEpochKeys)
	}
	if len(repDistinct.Windows) != len(legacyRows) {
		t.Fatalf("expected all %d distinct legacy windows retained, got %d (%+v)", len(legacyRows), len(repDistinct.Windows), repDistinct.Windows)
	}
	for _, g := range repDistinct.Scorecard.Gates {
		if g.Name == "window_reset_classification" && g.Status != GatePass {
			t.Fatalf("expected window_reset_classification PASS, got %+v", g)
		}
	}
	for _, r := range legacyRows {
		wantEK := fmt.Sprintf("host-legacy|%s|%d:%d", r.bucket, r.start, r.end)
		found := false
		for _, w := range repDistinct.Windows {
			if w.EpochKey == wantEK {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing canonical fallback epoch key %q in %+v", wantEK, repDistinct.Windows)
		}
	}

	// Part (b1): Genuine duplicate legacy rows (identical scope, bucket, start, end with PrevResetAtNs==0)
	// must still increment dupEpochs and fail window_reset_classification -> VerdictNoGo.
	dupLegacyDB := filepath.Join(tmp, "legacy_dup.sqlite")
	db2, err := sql.Open("sqlite", dupLegacyDB)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db2.Exec(legacyDDL); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := db2.Exec(
			`INSERT INTO jev_quota_cycle_summaries (bucket_id, family, cycle_start_ns, cycle_end_ns, expired_unused_pct, reset_to_pct, sample_count, created_at_ns) VALUES ('bucket-google-flash', 'google', ?, ?, 10.0, 100.0, 4, ?)`,
			base.UnixNano(), base.Add(time.Hour).UnixNano(), base.Add(time.Hour+time.Minute).UnixNano(),
		); err != nil {
			t.Fatal(err)
		}
	}
	_ = db2.Close()

	repDupLegacy, err := Run(ctx, Config{
		Cutoff:          base.Add(6 * time.Hour),
		DecisionsDBPath: dupLegacyDB,
		ScopeKey:        "host-legacy",
	})
	if err != nil {
		t.Fatalf("Run legacy dup: %v", err)
	}
	if repDupLegacy.Scorecard.DuplicateEpochKeys != 1 || repDupLegacy.Scorecard.Verdict != VerdictNoGo {
		t.Fatalf("expected DuplicateEpochKeys=1 and VerdictNoGo on duplicate legacy cycles, got %+v", repDupLegacy.Scorecard)
	}

	// Part (b2): Duplicate anchored / explicit EpochKey rows also increment dupEpochs -> VerdictNoGo.
	dupAnchoredDB := filepath.Join(tmp, "anchored_dup.sqlite")
	st, err := decisions.OpenStore(dupAnchoredDB)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		// Bypass cursor dedup with RecordQuotaCycleSummary directly to simulate corrupt duplicate rows.
		if err := st.RecordQuotaCycleSummary(ctx, decisions.QuotaCycleSummary{
			ScopeKey:           "host-mix",
			BucketID:           "bucket-3p-wtu",
			Family:             "anthropic",
			CycleStartNs:       base.UnixNano(),
			CycleEndNs:         base.Add(time.Duration(i+1) * time.Minute).UnixNano(),
			PrevResetAtNs:      base.Add(time.Hour).UnixNano(),
			ObservedRolloverNs: base.Add(time.Hour + time.Minute).UnixNano(),
			EvidenceSource:     "anchor_advance",
			Confidence:         "confirmed",
			EpochKey:           "host-mix|bucket-3p-wtu|same-anchor",
			CreatedAtNs:        base.Add(time.Duration(i+2) * time.Minute).UnixNano(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	_ = st.Close()

	repDupAnchored, err := Run(ctx, Config{
		Cutoff:          base.Add(6 * time.Hour),
		DecisionsDBPath: dupAnchoredDB,
	})
	if err != nil {
		t.Fatalf("Run anchored dup: %v", err)
	}
	if repDupAnchored.Scorecard.DuplicateEpochKeys != 1 || repDupAnchored.Scorecard.Verdict != VerdictNoGo {
		t.Fatalf("expected DuplicateEpochKeys=1 and VerdictNoGo on duplicate anchored rows, got %+v", repDupAnchored.Scorecard)
	}
}

func TestReplay_LedgerFamilyFloorDefaultsAndEnvImmunity(t *testing.T) {
	// Set hostile ambient env overrides to confirm offline replay is completely immune to env vars.
	t.Setenv("NECTERE_SOFT_QUOTA_FLOOR_PCT", "15")
	t.Setenv("NECTERE_3P_HARD_FLOOR_PCT", "5")
	t.Setenv("NECTERE_GEMINI_HARD_FLOOR_PCT", "5")
	t.Setenv("NECTERE_NON3P_HARD_FLOOR_PCT", "5")
	t.Setenv("NECTERE_MODEL_PROFILE_FILE", filepath.Join(t.TempDir(), "nonexistent.json"))

	floorCases := []struct {
		bucket   string
		family   string
		label    string
		wantSoft float64
		wantFrz  float64
	}{
		{"3p-wtu-daily", "", "Anthropic 3P", 4.0, 2.0},
		{"anthropic-3p", "", "", 4.0, 2.0},
		{"openai-codex", "", "", 4.0, 2.0},
		{"google-flash-next", "", "Google Flash Next", 0.0, 0.0},
		{"gemini-next-v2", "", "Google Pro Next", 0.0, 0.0},
		{"google-wtu-pool", "", "Google WTU Pool", 0.0, 0.0},
		{"custom-bucket", "anthropic", "", 4.0, 2.0},
		{"custom-bucket", "google", "", 0.0, 0.0},
		{"unclassified-bucket", "", "", 0.0, 0.0},
	}
	for _, tc := range floorCases {
		_, gotSoft, gotFrz := ledgerFloorDefaults(tc.bucket, tc.family, tc.label)
		if gotSoft != tc.wantSoft || gotFrz != tc.wantFrz {
			t.Fatalf("ledgerFloorDefaults(%q, %q, %q) = (soft=%.1f, frz=%.1f), want (%.1f, %.1f)",
				tc.bucket, tc.family, tc.label, gotSoft, gotFrz, tc.wantSoft, tc.wantFrz)
		}
	}

	// Step remaining_pct through 6.0% -> 3.5% -> 1.5% -> 0.0% -> 0.0% at 10-minute intervals:
	//   - [0m..10m] at 6.0%: above all Phase 1A floors (3P +0/0, non-3P +0/0)
	//   - [10m..20m] at 3.5%: <= 3P soft 4.0% only (3P +10 soft / +0 freeze, non-3P +0/0)
	//   - [20m..30m] at 1.5%: <= 3P soft 4.0% & freeze 2.0% only (3P +10/+10, non-3P +0/0)
	//   - [30m..40m] at 0.0%: <= all floors (3P +10/+10, non-3P +10/+10)
	// Expected totals:
	//   - 3P ("3p-wtu-daily"):       MinutesAtOrBelowSoft=30.0, MinutesFrozen=20.0
	//   - non-3P ("google-flash"):   MinutesAtOrBelowSoft=10.0, MinutesFrozen=10.0
	//   - non-3P ("google-wtu-dev"): MinutesAtOrBelowSoft=10.0, MinutesFrozen=10.0 (WTU unit alone never triggers 3P!)
	ctx := context.Background()
	tmp := t.TempDir()
	ledgerPath := filepath.Join(tmp, "floors_ledger.jsonl")
	base := time.Date(2026, 12, 20, 15, 0, 0, 0, time.UTC)
	resetAt := base.Add(4 * time.Hour).Format(time.RFC3339)

	pcts := []float64{6.0, 3.5, 1.5, 0.0, 0.0}
	var lines []quotaLedgerLine
	for i, pct := range pcts {
		ts := base.Add(time.Duration(i*10) * time.Minute).Format(time.RFC3339)
		lines = append(lines, quotaLedgerLine{
			TsUTC: ts, Host: "host-floor", Status: "ok", Source: "poller",
			Buckets: map[string]quotaLedgerBucket{
				"3p-wtu-daily":   {Label: "Anthropic 3P", Unit: "WTU", Period: "24h", Capacity: 1000, RemainingPct: pct, UsedPct: 100 - pct, ResetTime: resetAt, LiveModelCount: 1},
				"google-flash":   {Label: "Google Flash", Unit: "calls", Period: "24h", Capacity: 20000, RemainingPct: pct, UsedPct: 100 - pct, ResetTime: resetAt, LiveModelCount: 1},
				"google-wtu-dev": {Label: "Google WTU", Unit: "WTU", Period: "24h", Capacity: 5000, RemainingPct: pct, UsedPct: 100 - pct, ResetTime: resetAt, LiveModelCount: 1},
			},
		})
	}
	writeQuotaLedgerJSONL(t, ledgerPath, lines)

	rep, err := Run(ctx, Config{
		Cutoff:          base.Add(time.Hour),
		QuotaLedgerPath: ledgerPath,
		ScopeKey:        "host-floor",
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	gotByBucket := make(map[string]WindowFunnel, len(rep.Windows))
	for _, w := range rep.Windows {
		gotByBucket[w.BucketID] = w
	}
	wantWindows := []struct {
		bucket  string
		softMin float64
		frzMin  float64
	}{
		{"3p-wtu-daily", 30.0, 20.0},
		{"google-flash", 10.0, 10.0},
		{"google-wtu-dev", 10.0, 10.0},
	}
	for _, want := range wantWindows {
		w, ok := gotByBucket[want.bucket]
		if !ok {
			t.Fatalf("missing window for bucket %s in %+v", want.bucket, rep.Windows)
		}
		if math.Abs(w.MinutesAtOrBelowSoft-want.softMin) > 1e-6 || math.Abs(w.MinutesFrozen-want.frzMin) > 1e-6 {
			t.Fatalf("bucket %s floor durations = (soft=%.2f, freeze=%.2f), want (%.2f, %.2f)",
				want.bucket, w.MinutesAtOrBelowSoft, w.MinutesFrozen, want.softMin, want.frzMin)
		}
	}
}

func makePhase2CandidateTraceJSON(t *testing.T, proRem, flashRem float64, flashRankFloorBlocked, strictBlocked bool, now time.Time) (eligJSON, rejJSON, bucketsJSON string) {
	t.Helper()
	proBucket := "bucket-google-pro"
	flashBucket := "bucket-google-flash"
	el := []replayRouteCandidate{
		{
			ModelEnum:       "MODEL_SYNTH_PRO_NEXT",
			ModelLabel:      "Synthetic Pro Next",
			Alias:           "pro-next",
			BucketID:        proBucket,
			Family:          "google",
			Rank:            3,
			QualityEligible: true,
			SameWindow:      false,
			QuotaPct:        proRem,
		},
	}
	var rej []replayRouteCandidate
	flashCand := replayRouteCandidate{
		ModelEnum:           "MODEL_SYNTH_FLASH_NEXT",
		ModelLabel:          "Synthetic Flash Next",
		Alias:               "flash-next",
		BucketID:            flashBucket,
		Family:              "google",
		Rank:                2,
		QualityEligible:     true,
		SameWindow:          true,
		QuotaPct:            flashRem,
		RankFloorBlocked:    flashRankFloorBlocked,
		StrictFamilyBlocked: strictBlocked,
	}
	if flashRankFloorBlocked || strictBlocked {
		rej = append(rej, flashCand)
	} else {
		el = append(el, flashCand)
	}
	elSame := replayRouteCandidate{
		ModelEnum:       "MODEL_SYNTH_PRO_ALT",
		ModelLabel:      "Synthetic Pro Alt",
		Alias:           "pro-alt",
		BucketID:        proBucket,
		Family:          "google",
		Rank:            3,
		QualityEligible: true,
		SameWindow:      true,
		QuotaPct:        proRem,
	}
	el = append(el, elSame)
	buckets := []replayRouteBucket{
		{
			ResetAt:        now.Add(10 * time.Hour),
			BucketID:       proBucket,
			Family:         "google",
			Unit:           "calls",
			Capacity:       1000,
			RemainingUnits: proRem * 10,
			QuotaPct:       proRem,
			WindowHours:    10,
			QuotaKnown:     true,
			Fresh:          true,
			KnownDeadline:  true,
		},
		{
			ResetAt:        now.Add(2 * time.Hour),
			BucketID:       flashBucket,
			Family:         "google",
			Unit:           "calls",
			Capacity:       20000,
			RemainingUnits: flashRem * 200,
			QuotaPct:       flashRem,
			WindowHours:    2,
			QuotaKnown:     true,
			Fresh:          true,
			KnownDeadline:  true,
		},
	}
	eb, err := json.Marshal(el)
	if err != nil {
		t.Fatal(err)
	}
	rb, err := json.Marshal(rej)
	if err != nil {
		t.Fatal(err)
	}
	bb, err := json.Marshal(buckets)
	if err != nil {
		t.Fatal(err)
	}
	return string(eb), string(rb), string(bb)
}

func makePhase2FlagsJSON(t *testing.T, mode, expID, arm string, canaryPct int, shadowOn, e1Granted, strictCF bool) string {
	t.Helper()
	b, err := json.Marshal(replayRouteFlags{
		TaperMode:             "active",
		AnnealingMode:         "balanced",
		Phase2WindowMode:      mode,
		Phase2ExperimentID:    expID,
		Phase2AssignedArm:     arm,
		Phase2CanaryPct:       canaryPct,
		ShadowWindowPolicy:    shadowOn,
		StrictCrossFamily:     strictCF,
		StartRoutingEnabled:   true,
		Phase2E1ReliefGranted: e1Granted,
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestReplay_Phase2E0ExposureMatrixAndChurnClassification(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "e0_matrix.sqlite")
	st, err := decisions.OpenStore(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	// Scenario 1: All 7 canonical entry points covered with flag_actually_read=true in E0 "aa" mode,
	// plus 2 historical pre-p2c_t1 intra-bucket churn traces (same-bucket shadow diffs) that current
	// placement.EvaluateShadowWindowPolicy suppresses with reason="same_bucket_as_baseline".
	eps := []string{
		RouteEntrySpawn, RouteEntryPreparedStart, RouteEntryExplicitClaim,
		RouteEntryNextReady, RouteEntryAutoDispatch, RouteEntryRecovery, RouteEntryDAGNode,
	}
	for i, ep := range eps {
		eligJ, rejJ, bktJ := makePhase2CandidateTraceJSON(t, 80.0, 95.0, false, false, now)
		// Compute exact expected current replayed recommendation for matching traces.
		var cands []placement.ShadowCandidate
		var rCands []replayRouteCandidate
		_ = json.Unmarshal([]byte(eligJ), &rCands)
		for _, c := range rCands {
			cands = append(cands, placement.ShadowCandidate{
				ModelEnum: c.ModelEnum, ModelLabel: c.ModelLabel, Alias: c.Alias,
				BucketID: c.BucketID, Family: c.Family, Rank: c.Rank,
				QualityEligible: c.QualityEligible, SameWindow: c.SameWindow,
			})
		}
		var rBkts []replayRouteBucket
		_ = json.Unmarshal([]byte(bktJ), &rBkts)
		sBkts := make(map[string]placement.ShadowBucketState, len(rBkts))
		fBkts := make(map[string]placement.DemandForecast, len(rBkts))
		for _, b := range rBkts {
			sBkts[b.BucketID] = placement.ShadowBucketState{
				ResetAt: b.ResetAt, BucketID: b.BucketID, Unit: b.Unit, Capacity: b.Capacity,
				RemainingUnits: b.RemainingUnits, WindowHours: b.WindowHours, Fresh: b.Fresh, KnownDeadline: b.KnownDeadline,
			}
			fBkts[b.BucketID] = placement.EstimateDemandForecast(b.ResetAt.Sub(now).Hours(), 1, nil, defaultEstCallsPerTask, defaultEstCallsPerTask*2.0)
		}
		replayed := placement.EvaluateShadowWindowPolicy(placement.ShadowWindowInput{
			Now: now, BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
			Buckets: sBkts, Candidates: cands, ForecastByBucket: fBkts,
		})

		arm := placement.Phase2WindowArmControl
		if i%2 == 1 {
			arm = placement.Phase2WindowArmTreatment
		}
		flagsJ := makePhase2FlagsJSON(t, placement.Phase2WindowModeAA, "exp-phase2-window-exposure-v1", arm, 50, true, false, false)

		shModel, shBucket, shDiff, shReason := replayed.RecommendedModel, replayed.RecommendedBucket, replayed.Differs, replayed.Reason
		// Inject pre-p2c_t1 historical intra-bucket churn on spawn and recovery traces:
		// live binary had switched MODEL_SYNTH_PRO_NEXT -> MODEL_SYNTH_PRO_ALT inside bucket-google-pro,
		// whereas updated EvaluateShadowWindowPolicy returns Differs=false.
		if ep == RouteEntrySpawn || ep == RouteEntryRecovery {
			// Put Flash Next below forecasted demand (0.05% of 20000 = 10 calls < 24) so updated
			// EvaluateShadowWindowPolicy suppresses intra-bucket churn with reason="same_bucket_as_baseline".
			eligJ, rejJ, bktJ = makePhase2CandidateTraceJSON(t, 80.0, 0.05, false, false, now)
			shModel = "MODEL_SYNTH_PRO_ALT"
			shBucket = "bucket-google-pro"
			shDiff = true
			shReason = "stranded_surplus"
		}

		if err := st.RecordRouteTrace(ctx, decisions.RouteTrace{
			DecisionID: fmt.Sprintf("e0-%02d-%s", i, ep),
			SwarmID:    "swm-e0", TaskName: fmt.Sprintf("t-%d", i), MemberName: "w1",
			EntryPoint: ep, Role: "worker", DeclaredCostTier: "standard", EffectiveCostTier: "standard",
			BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
			ShadowModel: shModel, ShadowBucket: shBucket, ShadowDiffers: shDiff, ShadowReason: shReason,
			EligibleCandidatesJSON: eligJ, RejectedCandidatesJSON: rejJ, BucketsJSON: bktJ,
			QueueReady: 1, ExperimentID: "exp-phase2-window-exposure-v1", AssignedArm: arm,
			FlagActuallyRead: true, ResolvedFlagsJSON: flagsJ, CreatedAtNs: now.Add(time.Duration(i) * time.Second).UnixNano(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	_ = st.Close()

	rep, err := Run(ctx, Config{DecisionsDBPath: dbPath, Cutoff: now.Add(time.Minute)})
	if err != nil {
		t.Fatalf("Run E0: %v", err)
	}
	e0 := rep.E0Matrix
	if !e0.AllCanonicalCovered || e0.CanonicalEntryPointsCovered != 7 || e0.CanonicalEntryPointsRead100 != 7 {
		t.Fatalf("expected all 7 canonical entry points covered at 100%% flag_actually_read, got %+v", e0)
	}
	if e0.ShadowRecordedTraces != 7 || e0.ShadowReplayMatches != 5 || e0.ShadowReplayMismatches != 2 {
		t.Fatalf("expected 5 raw matches / 2 raw mismatches across 7 shadow traces, got %+v", e0)
	}
	if e0.HistoricalIntraBucketChurn != 2 || e0.GenuineShadowMismatches != 0 {
		t.Fatalf("expected 2 historical pre-p2c_t1 churn mismatches and 0 genuine mismatches, got %+v", e0)
	}
	if math.Abs(e0.AdjustedShadowReplayParityPct-100.0) > 1e-6 {
		t.Fatalf("expected 100.0%% adjusted parity when all mismatches are pre-p2c_t1 churn, got %.2f%%", e0.AdjustedShadowReplayParityPct)
	}
	if e0.Status != GateWarn || !rep.AAParity.AdjustedParityPassed || rep.AAParity.ParityPassed {
		t.Fatalf("expected E0 WARN with AdjustedParityPassed=true and raw ParityPassed=false, got e0=%+v aa=%+v", e0, rep.AAParity)
	}
	if len(e0.MismatchBreakdown) != 1 || e0.MismatchBreakdown[0].Classification != MismatchClassHistoricalP2cT1 || e0.MismatchBreakdown[0].Count != 2 {
		t.Fatalf("unexpected mismatch breakdown: %+v", e0.MismatchBreakdown)
	}
	for _, g := range rep.Scorecard.Gates {
		if g.Name == "route_trace_aa_parity" && g.Status != GateWarn {
			t.Fatalf("expected route_trace_aa_parity WARN on pure historical p2c_t1 churn, got %+v", g)
		}
	}

	// Verify genuine parity mismatch (cross-bucket wrong decision) is cleanly separated and triggers FAIL/NO_GO.
	dbGen := filepath.Join(tmp, "e0_genuine.sqlite")
	st2, err := decisions.OpenStore(dbGen)
	if err != nil {
		t.Fatal(err)
	}
	eligG, rejG, bktG := makePhase2CandidateTraceJSON(t, 80.0, 95.0, false, false, now)
	flagsG := makePhase2FlagsJSON(t, placement.Phase2WindowModeAA, "exp-phase2-window-exposure-v1", "treatment", 50, true, false, false)
	if err := st2.RecordRouteTrace(ctx, decisions.RouteTrace{
		DecisionID: "e0-genuine-mismatch", SwarmID: "swm-g", TaskName: "tg", MemberName: "w1",
		EntryPoint: RouteEntryPreparedStart, Role: "worker", DeclaredCostTier: "standard",
		BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
		ShadowModel: "MODEL_SYNTH_PRO_NEXT", ShadowBucket: "bucket-google-pro", ShadowDiffers: false, // live failed to recommend cross-bucket switch
		EligibleCandidatesJSON: eligG, RejectedCandidatesJSON: rejG, BucketsJSON: bktG,
		QueueReady: 1, ExperimentID: "exp-phase2-window-exposure-v1", AssignedArm: "treatment",
		FlagActuallyRead: true, ResolvedFlagsJSON: flagsG, CreatedAtNs: now.UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	_ = st2.Close()

	repGen, err := Run(ctx, Config{DecisionsDBPath: dbGen, Cutoff: now.Add(time.Minute)})
	if err != nil {
		t.Fatalf("Run E0 genuine: %v", err)
	}
	if repGen.E0Matrix.GenuineShadowMismatches != 1 || repGen.E0Matrix.HistoricalIntraBucketChurn != 0 || repGen.E0Matrix.Status != GateFail {
		t.Fatalf("expected 1 genuine mismatch / GateFail, got %+v", repGen.E0Matrix)
	}
	if repGen.AAParity.AdjustedParityPassed || repGen.Scorecard.Verdict != VerdictNoGo {
		t.Fatalf("expected VerdictNoGo on genuine mismatch, got aa=%+v sc=%+v", repGen.AAParity, repGen.Scorecard)
	}
}

func TestReplay_Phase2E1CohortStratificationPassStopAndCutoffSafety(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	now := time.Date(2026, 12, 22, 13, 0, 0, 0, time.UTC)

	seedE1DB := func(name string, treatAcceptedN, treatReworkN int, treatWTU float64, treatFirstCallFlashN int, leakProtected bool, addFuture bool) string {
		p := filepath.Join(tmp, name+".sqlite")
		st, err := decisions.OpenStore(p)
		if err != nil {
			t.Fatal(err)
		}
		eligJ, rejJ, bktJ := makePhase2CandidateTraceJSON(t, 80.0, 95.0, false, false, now)

		// 5 control + 5 treatment E1-eligible canary tasks.
		for _, arm := range []string{placement.Phase2WindowArmControl, placement.Phase2WindowArmTreatment} {
			for i := range 5 {
				tName := fmt.Sprintf("%s-task-%d", arm, i)
				ts := now.Add(time.Duration(i) * time.Minute)
				granted := arm == placement.Phase2WindowArmTreatment
				rfReason := "start_v2_fast_standard"
				fcModel := "MODEL_SYNTH_PRO_NEXT"
				fcBucket := "bucket-google-pro"
				accepted := true
				reworkCnt := 0
				wtu := 1.0

				if arm == placement.Phase2WindowArmTreatment {
					rfReason = placement.Phase2E1RankFloorReason
					if i < treatFirstCallFlashN {
						fcModel = "MODEL_SYNTH_FLASH_NEXT"
						fcBucket = "bucket-google-flash"
					}
					accepted = i < treatAcceptedN
					if i < treatReworkN {
						reworkCnt = 1
					}
					wtu = treatWTU
				}

				flagsJ := makePhase2FlagsJSON(t, placement.Phase2WindowModeCanary, placement.DefaultPhase2FlashNextLiftExperimentID, arm, 50, true, granted, false)
				if err := st.RecordRouteTrace(ctx, decisions.RouteTrace{
					DecisionID: fmt.Sprintf("%s-%s-%d", name, arm, i),
					SwarmID:    "swm-e1", TaskName: tName, MemberName: "w1",
					EntryPoint: RouteEntryPreparedStart, Role: "worker",
					DeclaredCostTier: "standard", EffectiveCostTier: "standard",
					OwnedPathsCount: 2, DistinctPkgs: 1, Generation: 1,
					PreArbiterProfile: "fast_standard", RankFloorReason: rfReason,
					BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
					ShadowModel: "MODEL_SYNTH_FLASH_NEXT", ShadowBucket: "bucket-google-flash", ShadowDiffers: true,
					EligibleCandidatesJSON: eligJ, RejectedCandidatesJSON: rejJ, BucketsJSON: bktJ,
					QueueReady: 1, ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID, AssignedArm: arm,
					FlagActuallyRead: true, ResolvedFlagsJSON: flagsJ,
					FirstCallModel: fcModel, FirstCallBucket: fcBucket, OutcomeStatus: "accepted",
					CreatedAtNs: ts.UnixNano(),
				}); err != nil {
					t.Fatal(err)
				}

				// For task 4 in treatment when addFuture=true, mark completion strictly AFTER cutoff to test cutoff masking.
				compAt := ts.Add(30 * time.Second)
				trStatus := "accepted"
				if !accepted {
					trStatus = "rejected"
				}
				if addFuture && arm == placement.Phase2WindowArmTreatment && i == 4 {
					compAt = now.Add(2 * time.Hour)
				}
				if err := st.RecordTaperTrial(ctx, decisions.TaperTrial{
					TrialID: fmt.Sprintf("tr-%s-%d", arm, i), ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID,
					Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier", Arm: arm, SwarmID: "swm-e1", TaskName: tName,
					Mode: "active", Strategy: "balanced", StartProfile: "fast_standard",
					InitialModel: fcModel, FinalModel: fcModel, OutcomeStatus: trStatus,
					Generation: 1, Accepted: accepted, Gen1Accepted: accepted && reworkCnt == 0,
					ReworkCount: reworkCnt, TotalModelCalls: 3, CostEstimateUSD: 0.05,
					StartedAt: ts, CompletedAt: compAt, CreatedAt: ts,
				}); err != nil {
					t.Fatal(err)
				}

				segEnd := ts.Add(20 * time.Second)
				if err := st.RecordUsageSegment(ctx, decisions.UsageSegment{
					SegmentID: fmt.Sprintf("seg-%s-%d", arm, i), SchemaVersion: 1, ScopeKey: "host-e1",
					SwarmID: "swm-e1", TaskName: tName, MemberName: "w1", RoleGroup: "worker",
					ModelEnum: fcModel, BucketID: fcBucket, Unit: "WTU",
					StartedAtNs: ts.UnixNano(), EndedAtNs: segEnd.UnixNano(), CloseReason: "task_report",
					ModelCalls: 3, CallsValid: true, WTUWeight: wtu, WTUEst: wtu, WTUValid: true, CreatedAtNs: segEnd.UnixNano(),
				}); err != nil {
					t.Fatal(err)
				}
				if addFuture && arm == placement.Phase2WindowArmTreatment && i == 4 {
					fEnd := now.Add(2 * time.Hour)
					if err := st.RecordUsageSegment(ctx, decisions.UsageSegment{
						SegmentID: "seg-future-leak", SchemaVersion: 1, ScopeKey: "host-e1",
						SwarmID: "swm-e1", TaskName: tName, MemberName: "w1", RoleGroup: "worker",
						ModelEnum: fcModel, BucketID: fcBucket, Unit: "WTU",
						StartedAtNs: fEnd.Add(-time.Minute).UnixNano(), EndedAtNs: fEnd.UnixNano(), CloseReason: "task_report",
						ModelCalls: 99, CallsValid: true, WTUWeight: 50.0, WTUEst: 50.0, WTUValid: true, CreatedAtNs: fEnd.UnixNano(),
					}); err != nil {
						t.Fatal(err)
					}
				}
			}
		}

		// Protected traces: critical task and wide owned_paths task.
		protFlags := makePhase2FlagsJSON(t, placement.Phase2WindowModeCanary, placement.DefaultPhase2FlashNextLiftExperimentID, "treatment", 50, true, leakProtected, false)
		protRF := "critical_tier_protected"
		if leakProtected {
			protRF = placement.Phase2E1RankFloorReason
		}
		if err := st.RecordRouteTrace(ctx, decisions.RouteTrace{
			DecisionID: name + "-prot-crit", SwarmID: "swm-e1", TaskName: "prot-crit", MemberName: "w1",
			EntryPoint: RouteEntryPreparedStart, Role: "worker",
			DeclaredCostTier: "critical", EffectiveCostTier: "critical", Generation: 1,
			RankFloorReason: protRF, BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
			EligibleCandidatesJSON: eligJ, RejectedCandidatesJSON: rejJ, BucketsJSON: bktJ,
			QueueReady: 1, ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID, AssignedArm: "treatment",
			FlagActuallyRead: true, ResolvedFlagsJSON: protFlags, FirstCallModel: "MODEL_SYNTH_PRO_NEXT",
			CreatedAtNs: now.UnixNano(),
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.RecordRouteTrace(ctx, decisions.RouteTrace{
			DecisionID: name + "-prot-wide", SwarmID: "swm-e1", TaskName: "prot-wide", MemberName: "w1",
			EntryPoint: RouteEntryPreparedStart, Role: "worker",
			DeclaredCostTier: "standard", EffectiveCostTier: "standard", OwnedPathsCount: 8, DistinctPkgs: 2, Generation: 1,
			BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
			EligibleCandidatesJSON: eligJ, RejectedCandidatesJSON: rejJ, BucketsJSON: bktJ,
			QueueReady: 1, ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID, AssignedArm: "treatment",
			FlagActuallyRead: true, ResolvedFlagsJSON: makePhase2FlagsJSON(t, placement.Phase2WindowModeCanary, placement.DefaultPhase2FlashNextLiftExperimentID, "treatment", 50, true, false, false),
			FirstCallModel: "MODEL_SYNTH_PRO_NEXT", CreatedAtNs: now.Add(time.Second).UnixNano(),
		}); err != nil {
			t.Fatal(err)
		}
		_ = st.Close()
		return p
	}

	cutoff := now.Add(30 * time.Minute)

	// 1. E1 PASS scenario: 5/5 treatment accepted, 0 rework, 0.25 WTU (vs 1.0 control), +100pp Flash Next first-call share, 0 protected leaks.
	passDB := seedE1DB("e1_pass", 5, 0, 0.25, 5, false, false)
	repPass, err := Run(ctx, Config{DecisionsDBPath: passDB, Cutoff: cutoff})
	if err != nil {
		t.Fatalf("Run E1 PASS: %v", err)
	}
	e1 := repPass.E1Readout
	if e1.GateStatus != E1GatePass {
		t.Fatalf("expected E1 PASS, got %+v", e1)
	}
	if e1.Eligible.Traces != 10 || e1.Protected.Traces != 2 || e1.ProtectedE1Leaks != 0 || e1.ControlE1Leaks != 0 {
		t.Fatalf("unexpected stratification counts: %+v", e1)
	}
	if math.Abs(e1.Control.FirstCallFlashNextSharePct-0.0) > 1e-6 || math.Abs(e1.Treatment.FirstCallFlashNextSharePct-100.0) > 1e-6 {
		t.Fatalf("unexpected arm first-call Flash Next shares: control=%.2f%% treatment=%.2f%%",
			e1.Control.FirstCallFlashNextSharePct, e1.Treatment.FirstCallFlashNextSharePct)
	}
	if math.Abs(e1.Deltas.FlashNextFirstCallShareDeltaPct-100.0) > 1e-6 ||
		math.Abs(e1.Deltas.AcceptanceRateDeltaPct-0.0) > 1e-6 ||
		math.Abs(e1.Deltas.ReworkRateDeltaPct-0.0) > 1e-6 ||
		math.Abs(e1.Deltas.MeanWTUPerTaskDelta-(-0.75)) > 1e-6 {
		t.Fatalf("unexpected E1 control-vs-treatment deltas: %+v", e1.Deltas)
	}

	// 2. E1 STOP scenario (quality regression + rework spike + WTU spike + protected leak).
	stopDB := seedE1DB("e1_stop", 3, 2, 1.50, 4, true, false)
	repStop, err := Run(ctx, Config{DecisionsDBPath: stopDB, Cutoff: cutoff})
	if err != nil {
		t.Fatalf("Run E1 STOP: %v", err)
	}
	if repStop.E1Readout.GateStatus != E1GateStop || repStop.E1Readout.ProtectedE1Leaks != 1 {
		t.Fatalf("expected E1 STOP with ProtectedE1Leaks=1, got %+v", repStop.E1Readout)
	}
	if repStop.E1Readout.Deltas.AcceptanceRateDeltaPct >= -5.0 || repStop.E1Readout.Deltas.ReworkRateDeltaPct <= 5.0 || repStop.E1Readout.Deltas.MeanWTUPerTaskDeltaPct <= 10.0 {
		t.Fatalf("expected STOP deltas (accept drop, rework spike, WTU spike), got %+v", repStop.E1Readout.Deltas)
	}

	// 3. Cutoff isolation check: adding post-cutoff trial completion + future WTU segment MUST NOT leak into E1 treatment outcome/WTU/first-call!
	futureDB := seedE1DB("e1_future_masked", 5, 0, 0.25, 5, false, true)
	repFuture, err := Run(ctx, Config{DecisionsDBPath: futureDB, Cutoff: cutoff})
	if err != nil {
		t.Fatalf("Run E1 future: %v", err)
	}
	// Task 4 completed after cutoff -> FirstCallModel masked on that trace (4/4 remaining = 100% first-call Flash, 4 resolved + 1 pending),
	// and future 50.0 WTU segment excluded completely (Treatment MeanWTUPerTask must still equal 0.25, NOT polluted by 50.0!).
	if math.Abs(repFuture.E1Readout.Treatment.MeanWTUPerTask-0.25) > 1e-6 {
		t.Fatalf("future WTU segment leaked past cutoff: got %.4f, want 0.2500", repFuture.E1Readout.Treatment.MeanWTUPerTask)
	}
	if repFuture.E1Readout.Treatment.PendingOrMaskedOutcomes != 1 || repFuture.E1Readout.Treatment.ResolvedOutcomes != 4 {
		t.Fatalf("expected 4 resolved and 1 cutoff-masked outcome, got %+v", repFuture.E1Readout.Treatment)
	}
	if repFuture.E1Readout.GateStatus != E1GateInsufficientData {
		t.Fatalf("expected INSUFFICIENT_DATA when cutoff masking drops resolved outcomes below 5/arm, got %+v", repFuture.E1Readout)
	}
}

func TestReplay_Phase2WitnessDefectRegressions(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	now := time.Date(2026, 12, 22, 15, 0, 0, 0, time.UTC)

	// Defect 3: Flash Lite (rank 1) and Flash Next (rank 2) sharing the same bucket.
	sharedEligBoth := func(flashFirst bool) []replayRouteCandidate {
		lite := replayRouteCandidate{ModelEnum: "MODEL_SYNTH_FLASH_LITE", ModelLabel: "Synth Lite", Alias: "flash-lite", BucketID: "bucket-google-flash", Family: "google", Rank: 1, QualityEligible: true}
		next := replayRouteCandidate{ModelEnum: "MODEL_SYNTH_FLASH_NEXT", ModelLabel: "Synth Flash Next", Alias: "flash-next", BucketID: "bucket-google-flash", Family: "google", Rank: 2, QualityEligible: true}
		if flashFirst {
			return []replayRouteCandidate{next, lite}
		}
		return []replayRouteCandidate{lite, next}
	}
	for _, flashFirst := range []bool{false, true} {
		elig := sharedEligBoth(flashFirst)
		if isFlashNextRouteChoice("MODEL_SYNTH_FLASH_LITE", "bucket-google-flash", elig, nil) {
			t.Fatalf("flashFirst=%t: Flash Lite falsely classified as Flash Next via shared bucket", flashFirst)
		}
		if !isFlashNextRouteChoice("MODEL_SYNTH_FLASH_NEXT", "bucket-google-flash", elig, nil) {
			t.Fatalf("flashFirst=%t: Flash Next missed via shared bucket order", flashFirst)
		}
	}
	if !isFlashNextRouteChoice("", "bucket-google-flash", sharedEligBoth(true), nil) {
		t.Fatal("expected empty model to fall back to bucket match")
	}

	// Defect 2: E0 pre-p2c_t1 churn classifier (false-positive safety bug vs false-negative cross-bucket override).
	e0DB := filepath.Join(tmp, "e0_defects.sqlite")
	stE0, err := decisions.OpenStore(e0DB)
	if err != nil {
		t.Fatal(err)
	}
	// Case 2a: False-positive guard check — hard_pinned same-bucket diff MUST remain genuine FAIL, not downgraded to WARN!
	elPin, rejPin, bktPin := makePhase2CandidateTraceJSON(t, 80.0, 0.05, false, false, now)
	flAA := makePhase2FlagsJSON(t, placement.Phase2WindowModeAA, "exp-phase2-window-exposure-v1", "control", 50, true, false, false)
	if err := stE0.RecordRouteTrace(ctx, decisions.RouteTrace{
		DecisionID: "d2a-hard-pinned", SwarmID: "swm-d2", TaskName: "t-pin", MemberName: "w1",
		EntryPoint: RouteEntryExplicitClaim, Role: "worker", DeclaredCostTier: "standard", RankFloorReason: "hard_pinned",
		BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
		ShadowModel: "MODEL_SYNTH_PRO_ALT", ShadowBucket: "bucket-google-pro", ShadowDiffers: true,
		EligibleCandidatesJSON: elPin, RejectedCandidatesJSON: rejPin, BucketsJSON: bktPin,
		QueueReady: 1, ExperimentID: "exp-phase2-window-exposure-v1", AssignedArm: "control", FlagActuallyRead: true, ResolvedFlagsJSON: flAA,
		CreatedAtNs: now.UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	_ = stE0.Close()
	repD2a, err := Run(ctx, Config{DecisionsDBPath: e0DB, Cutoff: now.Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if repD2a.E0Matrix.GenuineShadowMismatches != 1 || repD2a.E0Matrix.HistoricalIntraBucketChurn != 0 || repD2a.E0Matrix.Status != GateFail {
		t.Fatalf("hard_pinned same-bucket bug must stay genuine FAIL, got %+v", repD2a.E0Matrix)
	}

	// Case 2b: False-negative guard check — pre-p2c_t1 chose higher-stranded same-bucket PRO_ALT (95%) over lower-stranded cross-bucket FLASH_NEXT (50%);
	// post-p2c_t1 grants cross-bucket FLASH_NEXT (replayed.Differs=true!), yet BaselineBucket:"" reproduces (PRO_ALT, bucket-google-pro, true) -> historical_p2c_t1_fixed WARN!
	e0NegDB := filepath.Join(tmp, "e0_neg.sqlite")
	stE0Neg, err := decisions.OpenStore(e0NegDB)
	if err != nil {
		t.Fatal(err)
	}
	elHi, rejHi, bktHi := makePhase2CandidateTraceJSON(t, 95.0, 2.0, false, false, now) // pro=950rem (capacity 1000), flash=400rem (capacity 20000) -> Wait: make flash 100rem < pro 950rem!
	_ = elHi
	_ = rejHi
	_ = bktHi
	elHi, rejHi, bktHi = makePhase2CandidateTraceJSON(t, 95.0, 0.5, false, false, now) // pro=950rem vs flash=100rem (>24 high, so both eligible, PRO_ALT wins without same-bucket check, FLASH_NEXT wins WITH it!)
	if err := stE0Neg.RecordRouteTrace(ctx, decisions.RouteTrace{
		DecisionID: "d2b-cross-override", SwarmID: "swm-d2", TaskName: "t-cross", MemberName: "w1",
		EntryPoint: RouteEntryPreparedStart, Role: "worker", DeclaredCostTier: "standard",
		BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
		ShadowModel: "MODEL_SYNTH_PRO_ALT", ShadowBucket: "bucket-google-pro", ShadowDiffers: true,
		EligibleCandidatesJSON: elHi, RejectedCandidatesJSON: rejHi, BucketsJSON: bktHi,
		QueueReady: 1, ExperimentID: "exp-phase2-window-exposure-v1", AssignedArm: "treatment", FlagActuallyRead: true, ResolvedFlagsJSON: flAA,
		CreatedAtNs: now.UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	_ = stE0Neg.Close()
	repD2b, err := Run(ctx, Config{DecisionsDBPath: e0NegDB, Cutoff: now.Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if repD2b.E0Matrix.HistoricalIntraBucketChurn != 1 || repD2b.E0Matrix.GenuineShadowMismatches != 0 || repD2b.E0Matrix.Status != GateWarn {
		t.Fatalf("expected historical_p2c_t1_fixed WARN when replayed.Differs=true cross-bucket supersedes same-bucket PRO_ALT, got %+v", repD2b.E0Matrix)
	}

	// Defect 1 + Defect 4:
	// - spawn & recovery with PreArbiterProfile="standard" and valid E1 grant -> eligible, 0 leaks.
	// - StrictCrossFamily=true on Google worker (CurModel="MODEL_SYNTH_PRO_NEXT", Flash not StrictFamilyBlocked) -> eligible, 0 leaks.
	// - complexity_signals & multi_file_concurrency -> protected!
	// - Post-cutoff Attempt 2 retry MUST NOT erase Attempt 1 pre-cutoff RouteTrace/TaperTrial outcome.
	// - RouteTrace OutcomeStatus="" with FirstCallModel set still gets masked if pre-cutoff Attempt 2 completes after cutoff.
	// - Gen=2 rework in <=cutoff RouteTrace / non-in-flight SwarmTask updates maxGenByTask -> rework=true, gen1Accepted=false!
	// - Control WTU==0 vs Treatment WTU>0 triggers STOP; MeanCallsPerTaskDelta works without WTU.
	d14DB := filepath.Join(tmp, "d14.sqlite")
	swarmP := filepath.Join(tmp, "swm-d14", "nexum.db")
	st14, err := decisions.OpenStore(d14DB)
	if err != nil {
		t.Fatal(err)
	}
	cutoff := now.Add(30 * time.Minute)
	elStd, rejStd, bktStd := makePhase2CandidateTraceJSON(t, 80.0, 95.0, false, false, now)

	// 5 control + 5 treatment tasks:
	// - treatment uses EntryPoint="spawn" & "recovery" with PreArbiterProfile="standard", StrictCrossFamily=true (Google worker!).
	// - task-0 has completed Attempt 1 <= cutoff AND a post-cutoff Attempt 2 retry (CreatedAt > cutoff) -> Attempt 1 MUST NOT be masked!
	// - task-1 has spawn (OutcomeStatus="") followed by prepared_start (OutcomeStatus="accepted"), resolved purely from RouteTrace!
	// - task-2 has Gen=1 E1-eligible trace PLUS <= cutoff Gen=2 rework trace & non-in-flight SwarmTask Gen=2 -> counts rework=true, gen1Accepted=false!
	for _, arm := range []string{placement.Phase2WindowArmControl, placement.Phase2WindowArmTreatment} {
		for i := range 5 {
			tName := fmt.Sprintf("task-%d", i)
			if arm == placement.Phase2WindowArmControl {
				tName = "ctrl-" + tName
			} else {
				tName = "trt-" + tName
			}
			ts := now.Add(time.Duration(i) * time.Minute)
			granted := arm == placement.Phase2WindowArmTreatment
			ep := RouteEntrySpawn
			if i%2 == 1 {
				ep = RouteEntryRecovery
			}
			rfReason := "cost_tier:standard"
			fcModel, fcBkt := "MODEL_SYNTH_PRO_NEXT", "bucket-google-pro"
			if granted {
				rfReason = placement.Phase2E1RankFloorReason
				fcModel, fcBkt = "MODEL_SYNTH_FLASH_NEXT", "bucket-google-flash"
			}
			fl := makePhase2FlagsJSON(t, placement.Phase2WindowModeCanary, placement.DefaultPhase2FlashNextLiftExperimentID, arm, 50, true, granted, true)

			if i == 1 && granted {
				// First trace without OutcomeStatus, second trace with OutcomeStatus="accepted" (tests trace merge).
				_ = st14.RecordRouteTrace(ctx, decisions.RouteTrace{
					DecisionID: arm + "-1-a", SwarmID: "swm-d14", TaskName: tName, MemberName: "w1",
					EntryPoint: RouteEntrySpawn, Role: "worker", DeclaredCostTier: "standard", Generation: 1,
					PreArbiterProfile: "standard", RankFloorReason: rfReason,
					CurrentModel: "MODEL_SYNTH_PRO_NEXT", BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
					EligibleCandidatesJSON: elStd, RejectedCandidatesJSON: rejStd, BucketsJSON: bktStd,
					QueueReady: 1, ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID, AssignedArm: arm,
					FlagActuallyRead: true, ResolvedFlagsJSON: fl, FirstCallModel: fcModel, FirstCallBucket: fcBkt,
					CreatedAtNs: ts.UnixNano(),
				})
				_ = st14.RecordRouteTrace(ctx, decisions.RouteTrace{
					DecisionID: arm + "-1-b", SwarmID: "swm-d14", TaskName: tName, MemberName: "w1",
					EntryPoint: RouteEntryPreparedStart, Role: "worker", DeclaredCostTier: "standard", Generation: 1,
					PreArbiterProfile: "standard", RankFloorReason: rfReason,
					CurrentModel: "MODEL_SYNTH_PRO_NEXT", BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
					EligibleCandidatesJSON: elStd, RejectedCandidatesJSON: rejStd, BucketsJSON: bktStd,
					QueueReady: 1, ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID, AssignedArm: arm,
					FlagActuallyRead: true, ResolvedFlagsJSON: fl, OutcomeStatus: "accepted",
					CreatedAtNs: ts.Add(10 * time.Second).UnixNano(),
				})
			} else {
				_ = st14.RecordRouteTrace(ctx, decisions.RouteTrace{
					DecisionID: fmt.Sprintf("%s-%d", arm, i), SwarmID: "swm-d14", TaskName: tName, MemberName: "w1",
					EntryPoint: ep, Role: "worker", DeclaredCostTier: "standard", Generation: 1,
					PreArbiterProfile: "standard", RankFloorReason: rfReason,
					CurrentModel: "MODEL_SYNTH_PRO_NEXT", BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
					EligibleCandidatesJSON: elStd, RejectedCandidatesJSON: rejStd, BucketsJSON: bktStd,
					QueueReady: 1, ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID, AssignedArm: arm,
					FlagActuallyRead: true, ResolvedFlagsJSON: fl,
					FirstCallModel: fcModel, FirstCallBucket: fcBkt, OutcomeStatus: "accepted",
					CreatedAtNs: ts.UnixNano(),
				})
			}
			// Rework trace <= cutoff for trt task-2
			if granted && i == 2 {
				_ = st14.RecordRouteTrace(ctx, decisions.RouteTrace{
					DecisionID: "trt-2-rework", SwarmID: "swm-d14", TaskName: tName, MemberName: "w1",
					EntryPoint: RouteEntryRecovery, Role: "worker", DeclaredCostTier: "standard", Generation: 2,
					PreArbiterProfile: "standard", RankFloorReason: "rework_no_stepdown",
					BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
					EligibleCandidatesJSON: elStd, RejectedCandidatesJSON: rejStd, BucketsJSON: bktStd,
					QueueReady: 1, ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID, AssignedArm: arm,
					FlagActuallyRead: true, ResolvedFlagsJSON: makePhase2FlagsJSON(t, placement.Phase2WindowModeCanary, placement.DefaultPhase2FlashNextLiftExperimentID, arm, 50, true, false, true),
					OutcomeStatus: "accepted", CreatedAtNs: ts.Add(20 * time.Second).UnixNano(),
				})
			}
			// For trt-task-0: record completed Attempt 1 <= cutoff AND a post-cutoff Attempt 2 retry!
			if i != 1 {
				_ = st14.RecordTaperTrial(ctx, decisions.TaperTrial{
					TrialID: fmt.Sprintf("tr1-%s-%d", arm, i), ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID,
					Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier", Arm: arm,
					SwarmID: "swm-d14", TaskName: tName, Mode: "active", Strategy: "balanced", StartProfile: "standard",
					InitialModel: fcModel, FinalModel: fcModel, OutcomeStatus: "accepted",
					Generation: 1, Accepted: true, Gen1Accepted: true, TotalModelCalls: 3, CostEstimateUSD: 0.03,
					StartedAt: ts, CompletedAt: ts.Add(15 * time.Second), CreatedAt: ts,
				})
			}
			if granted && i == 0 {
				// Post-cutoff Attempt 2 retry MUST NOT erase Attempt 1!
				_ = st14.RecordTaperTrial(ctx, decisions.TaperTrial{
					TrialID: "tr2-future-retry", ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID,
					Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier", Arm: arm,
					SwarmID: "swm-d14", TaskName: tName, Mode: "active", Strategy: "balanced", StartProfile: "standard",
					InitialModel: fcModel, FinalModel: fcModel, OutcomeStatus: "accepted",
					Generation: 2, Accepted: true, TotalModelCalls: 5, CostEstimateUSD: 0.05,
					StartedAt: cutoff.Add(5 * time.Minute), CompletedAt: cutoff.Add(10 * time.Minute), CreatedAt: cutoff.Add(5 * time.Minute),
				})
			}
			// WTU: Control = 0.0 WTU (known 0!), Treatment = 0.25 WTU -> must trigger WTU STOP, and Calls delta must work!
			segWTU := 0.0
			if granted {
				segWTU = 0.25
			}
			_ = st14.RecordUsageSegment(ctx, decisions.UsageSegment{
				SegmentID: fmt.Sprintf("seg-%s-%d", arm, i), SchemaVersion: 1, ScopeKey: "host-d14",
				SwarmID: "swm-d14", TaskName: tName, MemberName: "w1", RoleGroup: "worker",
				ModelEnum: fcModel, BucketID: fcBkt, Unit: "WTU",
				StartedAtNs: ts.UnixNano(), EndedAtNs: ts.Add(12 * time.Second).UnixNano(), CloseReason: "task_report",
				ModelCalls: 4, CallsValid: true, WTUWeight: segWTU, WTUEst: segWTU, WTUValid: true, CreatedAtNs: ts.Add(12 * time.Second).UnixNano(),
			})
		}
	}

	// Protected traces: complexity_signals and multi_file_concurrency (neither leaked E1).
	for _, prot := range []struct{ id, rf string }{
		{"prot-comp", "complexity_signals"},
		{"prot-mfc", "multi_file_concurrency"},
	} {
		_ = st14.RecordRouteTrace(ctx, decisions.RouteTrace{
			DecisionID: prot.id, SwarmID: "swm-d14", TaskName: prot.id, MemberName: "w1",
			EntryPoint: RouteEntryPreparedStart, Role: "worker", DeclaredCostTier: "standard", Generation: 1,
			PreArbiterProfile: "standard", RankFloorReason: prot.rf,
			BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
			EligibleCandidatesJSON: elStd, RejectedCandidatesJSON: rejStd, BucketsJSON: bktStd,
			QueueReady: 1, ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID, AssignedArm: "treatment",
			FlagActuallyRead: true, ResolvedFlagsJSON: makePhase2FlagsJSON(t, placement.Phase2WindowModeCanary, placement.DefaultPhase2FlashNextLiftExperimentID, "treatment", 50, true, false, false),
			FirstCallModel: "MODEL_SYNTH_PRO_NEXT", CreatedAtNs: now.UnixNano(),
		})
	}

	// Also add an in-flight pre-cutoff trace with OutcomeStatus="" yet FirstCallModel populated whose trial completes > cutoff -> FirstCallModel MUST be masked!
	_ = st14.RecordRouteTrace(ctx, decisions.RouteTrace{
		DecisionID: "mask-empty-status", SwarmID: "swm-d14", TaskName: "inflight-empty", MemberName: "w1",
		EntryPoint: RouteEntryExplicitClaim, Role: "worker", DeclaredCostTier: "standard", Generation: 1,
		PreArbiterProfile: "standard", BaselineModel: "MODEL_SYNTH_PRO_NEXT", BaselineBucket: "bucket-google-pro",
		EligibleCandidatesJSON: elStd, RejectedCandidatesJSON: rejStd, BucketsJSON: bktStd,
		QueueReady: 1, FirstCallModel: "MODEL_SYNTH_FLASH_NEXT", FirstCallBucket: "bucket-google-flash",
		OutcomeStatus: "", CreatedAtNs: now.UnixNano(),
	})
	_ = st14.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID: "tr-inflight-empty", ExperimentID: placement.DefaultPhase2FlashNextLiftExperimentID,
		Category: decisions.CategoryModelTier, CheckpointGroup: "next-tier", Arm: "treatment",
		SwarmID: "swm-d14", TaskName: "inflight-empty", Mode: "active", Strategy: "balanced", StartProfile: "fast_standard",
		OutcomeStatus: "accepted", Generation: 1, Accepted: true,
		StartedAt: now, CompletedAt: cutoff.Add(time.Minute), CreatedAt: now,
	})
	_ = st14.Close()

	// Seed SwarmTask with Generation: 2 <= cutoff for trt-task-2.
	writeSwarmDB(t, swarmP, "swm-d14",
		[]model.MemberRecord{{Name: "w1", ConversationID: "c1", Role: "worker", State: "waiting", CreatedAt: now}},
		[]model.TaskRecord{{Name: "trt-task-2", Status: "accepted", Assignee: "w1", Generation: 2, CreatedAt: now, UpdatedAt: now.Add(time.Minute)}},
	)

	rep14, err := Run(ctx, Config{DecisionsDBPath: d14DB, SwarmDBPaths: []string{swarmP}, Cutoff: cutoff})
	if err != nil {
		t.Fatalf("Run d14: %v", err)
	}
	e1 := rep14.E1Readout
	if e1.ProtectedE1Leaks != 0 || e1.ControlE1Leaks != 0 || e1.NonCanaryE1Leaks != 0 {
		t.Fatalf("expected 0 E1 leaks for spawn/recovery PreArbiterProfile=standard + StrictCrossFamily Google worker, got prot=%d ctrl=%d nonCan=%d (%+v)",
			e1.ProtectedE1Leaks, e1.ControlE1Leaks, e1.NonCanaryE1Leaks, e1.ProtectionBreakdown)
	}
	// Protected should have 3: prot-comp (complexity_signals), prot-mfc (multi_file_concurrency), trt-2-rework (gen=2).
	if e1.Protected.Traces != 3 {
		t.Fatalf("expected 3 protected traces (complexity_signals, multi_file_concurrency, gen2 rework), got %d (%+v)", e1.Protected.Traces, e1.ProtectionBreakdown)
	}
	if e1.Treatment.ResolvedOutcomes != 5 || e1.Treatment.AcceptedTasks != 5 {
		t.Fatalf("expected all 5 treatment outcomes resolved (including Attempt 1 with post-cutoff retry and merged trt-task-1 RouteTrace), got %+v", e1.Treatment)
	}
	if e1.Treatment.ReworkTasks != 1 || e1.Treatment.Gen1AcceptedTasks != 4 {
		t.Fatalf("expected Gen2 rework detected on trt-task-2 (ReworkTasks=1, Gen1Accepted=4), got %+v", e1.Treatment)
	}
	if len(rep14.UnknownMask.MaskedFields) == 0 {
		t.Fatalf("expected FirstCallModel with empty OutcomeStatus on post-cutoff-completed task to be masked")
	}
	// Gate 4 MUST STOP because Control MeanWTU==0 and Treatment MeanWTU==0.25 > 0.
	foundWTUStop := false
	for _, g := range e1.Gates {
		if g.Name == "wtu_non_regression_guard" && g.Status == E1GateStop {
			foundWTUStop = true
		}
	}
	if !foundWTUStop || e1.GateStatus != E1GateStop {
		t.Fatalf("expected WTU Gate 4 STOP on control 0 vs treatment 0.25, got %+v", e1.Gates)
	}

	// Verify NonCanaryE1Leaks triggers Gate 1 STOP even in "aa" mode!
	ncDB := filepath.Join(tmp, "non_canary_leak.sqlite")
	stNC, err := decisions.OpenStore(ncDB)
	if err != nil {
		t.Fatal(err)
	}
	_ = stNC.RecordRouteTrace(ctx, decisions.RouteTrace{
		DecisionID: "nc-leak", SwarmID: "swm-nc", TaskName: "t-nc", MemberName: "w1",
		EntryPoint: RouteEntryPreparedStart, Role: "worker", DeclaredCostTier: "standard", Generation: 1,
		BaselineModel: "MODEL_SYNTH_FLASH_NEXT", BaselineBucket: "bucket-google-flash",
		RankFloorReason: placement.Phase2E1RankFloorReason,
		EligibleCandidatesJSON: elStd, RejectedCandidatesJSON: rejStd, BucketsJSON: bktStd,
		QueueReady: 1, ExperimentID: "exp-phase2-window-exposure-v1", AssignedArm: "treatment",
		FlagActuallyRead: true, ResolvedFlagsJSON: makePhase2FlagsJSON(t, placement.Phase2WindowModeAA, "exp-phase2-window-exposure-v1", "treatment", 50, true, true, false),
		CreatedAtNs: now.UnixNano(),
	})
	_ = stNC.Close()
	repNC, err := Run(ctx, Config{DecisionsDBPath: ncDB, Cutoff: cutoff})
	if err != nil {
		t.Fatal(err)
	}
	if repNC.E1Readout.NonCanaryE1Leaks != 1 || repNC.E1Readout.GateStatus != E1GateStop {
		t.Fatalf("expected NonCanaryE1Leaks=1 -> E1 GateStatus STOP, got %+v", repNC.E1Readout)
	}
}

func TestReplay_Phase2E1ComplexitySignalsControlTreatmentSymmetry(t *testing.T) {
	// Control traces elevated solely by bounded owned_paths<=6 / multi_pkg<=4 MUST
	// remain in the E1 eligible cohort (matching treatment's phase2_e1_flash_surplus_retained),
	// while tech signals, ddp, downstream, oversize bounds, or bare complexity_signals fail closed.
	cases := []struct {
		name     string
		rfReason string
		owned    int
		pkgs     int
		want     string
	}{
		{"control_bounded_owned_and_pkg", "complexity_signals:owned_paths:5,multi_pkg:4", 5, 4, "eligible"},
		{"control_bounded_pkg_only", "complexity_signals:multi_pkg:2", 2, 2, "eligible"},
		{"control_bounded_owned_only", "complexity_signals:owned_paths:6", 6, 1, "eligible"},
		{"treatment_e1_retained", placement.Phase2E1RankFloorReason, 5, 4, "eligible"},
		{"protected_tech_signal", "complexity_signals:owned_paths:4,signal:sqlite", 4, 2, "protected"},
		{"protected_ddp", "complexity_signals:owned_paths:4,ddp:+1", 4, 2, "protected"},
		{"protected_downstream", "complexity_signals:owned_paths:4,downstream:3", 4, 2, "protected"},
		{"protected_oversize_paths", "complexity_signals:owned_paths:7,multi_pkg:2", 7, 2, "protected"},
		{"protected_oversize_pkgs", "complexity_signals:owned_paths:5,multi_pkg:5", 5, 5, "protected"},
		{"protected_bare_legacy", "complexity_signals", 4, 2, "protected"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr := decisions.RouteTrace{
				Role:              "worker",
				DeclaredCostTier:  "standard",
				Generation:        1,
				OwnedPathsCount:   tc.owned,
				DistinctPkgs:      tc.pkgs,
				PreArbiterProfile: "fast_standard",
				RankFloorReason:   tc.rfReason,
			}
			got, reason := classifyE1TraceCohort(tr, replayRouteFlags{}, nil, false, nil, nil, nil)
			if got != tc.want {
				t.Fatalf("classifyE1TraceCohort(%q) = (%q, %q), want %q", tc.rfReason, got, reason, tc.want)
			}
		})
	}
}
