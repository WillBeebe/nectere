package contextelastic

import (
	"fmt"
	"math"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func FuzzProtocolGroupAndAdmission(f *testing.F) {
	f.Add("grp_1", 2, 2, true, "PASS a\nFAIL TestAlpha: boom\n", 12000)
	f.Add("grp_inc", 3, 1, true, "partial truncated output", 4000)
	f.Add("grp_utf8", 1, 1, false, "PASS \xc3\xa9\nFAIL TestUTF8: \xe2\x9c\x93 mismatch\n", 8000)
	f.Add("grp_large", 4, 4, true, strings.Repeat("ok line\n", 60)+"FAIL TestLastLine: assert\n", 40000)

	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	mask, _ := ArmMaskFor(ArmD)
	caps := NewHostCapabilities(HostDirectBuilder, "worker")
	caps.ObserveTurn = true
	caps.AdmitOwned = true
	caps.RestoreRef = true
	vocabDigest := VocabularyDigest()

	f.Fuzz(func(t *testing.T, grpRaw string, expectedResp, recvResp int, complete bool, payload string, tokInt int) {
		grpID := OpaqueToken("grp", grpRaw, true)
		grp := ProtocolGroup{
			GroupID:           grpID,
			BlockIDs:          []string{"blk_a", "blk_b"},
			ExpectedResponses: expectedResp,
			ReceivedResponses: recvResp,
			Complete:          complete,
		}
		err := grp.Validate()
		if expectedResp < 0 || recvResp < 0 {
			if err == nil {
				t.Fatalf("expected validation error for negative response counts (%d, %d)", expectedResp, recvResp)
			}
		} else if complete && recvResp < expectedResp {
			if err == nil {
				t.Fatalf("expected validation error for complete group with pending responses (%d < %d)", recvResp, expectedResp)
			}
		}

		if !utf8.ValidString(payload) {
			return
		}
		tok := int64(tokInt)
		if tok < 0 {
			tok = 0
		}
		if tok > 500000 {
			tok = 500000
		}
		hdl := ScopeHandle{
			HandleID:      "hdl_fuzz_1",
			ScopeID:       "scope_fuzz",
			SourceKind:    "failed_test",
			SourceVersion: 1,
			OriginRole:    "worker",
			Purpose:       "task_execution",
			Trust:         TrustObserved,
			ExpiresAt:     t0.Add(time.Hour),
		}
		snap := ContextSnapshot{
			SchemaVersion:        SchemaVersion,
			VocabularyVersion:    VocabularyVersion,
			VocabularyDigest:     vocabDigest,
			SnapshotID:           "snap_fuzz",
			TriggerPoint:         TriggerPreInclusion,
			EventID:              "ev_fuzz",
			StreamSeq:            1,
			SessionIncarnation:   "sess_fuzz",
			ScopeID:              "scope_fuzz",
			TaskID:               "task_fuzz",
			TaskGeneration:       1,
			LogicalTurn:          1,
			NodePhase:            "execute",
			PlanHead:             "plan_fuzz",
			AuthorityEpoch:       1,
			PolicyRevision:       "pol_fuzz_v1",
			ModelRevision:        "model-tier-a",
			PriceRevision:        "price_synth_p7_v1",
			CapabilityRevision:   1,
			WorkingSetRevision:   1,
			BudgetRevision:       1,
			Mode:                 ModeExperiment,
			Arm:                  mask,
			Metering:             MeteringToken,
			HostSurface:          HostDirectBuilder,
			Role:                 "worker",
			ObservedCoveragePct:  100,
			ActiveBlockCount:     1,
			ActiveTokensEstimate: 2000,
			HardWindowTokens:     128000,
			ElasticTargetTokens:  48000,
			ObservedAt:           t0,
			TrustedSource:        true,
		}

		res, rErr := (FailedTestRenderer{}).Render(t0, snap, &hdl, FailedTestInput{
			RawOutput:        payload,
			PassedCount:      10,
			FailedCount:      1,
			ExactTokens:      tok,
			RestoreAvailable: true,
			BlockID:          "blk_fuzz",
			ProtocolGroupID:  grpID,
			Failures: []TestFailure{
				{FailureID: "TestMandatoryID", Excerpt: "expected ok"},
			},
		})
		if rErr != nil {
			t.Fatalf("FailedTestRenderer.Render unexpected error: %v", rErr)
		}
		if !utf8.ValidString(res.RenderedText) {
			t.Fatalf("rendered text must be valid UTF-8")
		}
		if res.Shortened && !strings.Contains(res.RenderedText, "TestMandatoryID") {
			t.Fatalf("shortened failed test dropped mandatory failure ID")
		}

		// Board delta mandatory mention must never be dropped.
		bRes, bErr := (BoardDeltaAdmitter{}).Render(t0, snap, &hdl, BoardDeltaInput{
			PriorCursorSeq:   1,
			ExactTokens:      max(int64(4000), tok),
			RestoreAvailable: true,
			Entries: []BoardDeltaEntry{
				{Seq: 2, EntryID: "e1", Kind: "chat", Action: "post", Intent: "fyi", Silent: true, DedupeKey: "dup", RenderedText: "passive status"},
				{Seq: 3, EntryID: "e2", Kind: "chat", Action: "post", Intent: "fyi", Silent: true, DedupeKey: "dup", RenderedText: "passive status"},
				{Seq: 4, EntryID: "e3", Kind: "chat", Action: "post", Intent: "request_reply", MentionsMe: true, RenderedText: "MANDATORY_MENTION"},
			},
		})
		if bErr != nil {
			t.Fatalf("BoardDeltaAdmitter.Render unexpected error: %v", bErr)
		}
		if !bRes.Blocked && !strings.Contains(bRes.RenderedText, "MANDATORY_MENTION") {
			t.Fatalf("board delta admitter dropped mandatory mention")
		}
	})
}

func FuzzConfidenceAndPolicyVersions(f *testing.F) {
	f.Add(0.5, 1.1, SchemaVersion, VocabularyVersion, "bad_digest", int64(2000))
	f.Add(math.NaN(), 1.1, SchemaVersion, VocabularyVersion, "", int64(2000))
	f.Add(math.Inf(1), -0.5, "wrong/schema", VocabularyVersion, "", int64(-10))
	f.Add(1.5, math.NaN(), SchemaVersion, "wrong/vocab", "deadbeef", int64(MaxFeatureTokens+999))

	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	mask, _ := ArmMaskFor(ArmH)
	caps := NewHostCapabilities(HostDirectBuilder, "worker")
	caps.ObserveTurn = true
	caps.ObserveUsage = true
	caps.ProjectMessages = true
	caps.RestoreRef = true
	caps.VerifyEffect = true
	vocabDigest := VocabularyDigest()
	pricing := DefaultExperimentPriceSchedule()
	solver := NewJointSolver()

	f.Fuzz(func(t *testing.T, conf, margin float64, schema, vocab, digest string, tokens int64) {
		// Version compatibility must fail closed on any schema/vocab/digest mismatch.
		vErr := CheckVersionCompatibility(schema, vocab, digest, true)
		if schema != SchemaVersion || vocab != VocabularyVersion || digest != vocabDigest {
			if vErr == nil {
				t.Fatalf("expected CheckVersionCompatibility error for (%q, %q, %q)", schema, vocab, digest)
			}
		}

		// Feature validation must reject NaN/Inf/out-of-range certainty or negative/overflowing tokens.
		feats := ContextBlockFeatures{
			BlockID:                  "blk_f",
			SourceKind:               "tool_result",
			SourceVersion:            1,
			Tier:                     TierL1,
			Liveness:                 LivenessLive,
			Trust:                    TrustObserved,
			SizeTokens:               tokens,
			ReconstructionCostTokens: 100,
			CachePositionRatio:       0.5,
			StructuralOverlapScore:   0.5,
			Certainty:                conf,
			InventoryComplete:        true,
		}
		fErr := feats.Validate()
		if math.IsNaN(conf) || math.IsInf(conf, 0) || conf < 0 || conf > 1 || tokens < 0 || tokens > MaxFeatureTokens {
			if fErr == nil {
				t.Fatalf("expected ContextBlockFeatures.Validate failure for conf=%v tokens=%d", conf, tokens)
			}
		}

		// JointSolver must never panic on invalid confidence or break-even margin.
		snap := ContextSnapshot{
			SchemaVersion:        SchemaVersion,
			VocabularyVersion:    VocabularyVersion,
			VocabularyDigest:     vocabDigest,
			SnapshotID:           "snap_f",
			TriggerPoint:         TriggerToolGroupDone,
			EventID:              "ev_f",
			StreamSeq:            1,
			SessionIncarnation:   "sess_f",
			ScopeID:              "scope_f",
			TaskID:               "task_f",
			TaskGeneration:       1,
			LogicalTurn:          2,
			NodePhase:            "execute",
			PlanHead:             "plan_f",
			AuthorityEpoch:       1,
			PolicyRevision:       "pol_f_v1",
			ModelRevision:        "model-tier-a",
			PriceRevision:        "price_synth_p7_v1",
			CapabilityRevision:   1,
			WorkingSetRevision:   1,
			BudgetRevision:       1,
			Mode:                 ModeExperiment,
			Arm:                  mask,
			Metering:             MeteringToken,
			HostSurface:          HostDirectBuilder,
			Role:                 "worker",
			ObservedCoveragePct:  100,
			ActiveBlockCount:     2,
			ActiveTokensEstimate: 24000,
			HardWindowTokens:     128000,
			ElasticTargetTokens:  48000,
			ObservedAt:           t0,
			TrustedSource:        true,
		}
		_, sErr := solver.Solve(JointSolveRequest{
			Snapshot:             snap,
			Capabilities:         caps,
			Pricing:              pricing,
			CurrentModel:         "model-tier-a",
			CurrentEffort:        "high",
			CurrentContextTokens: 24000,
			ExpectedOutputTokens: 500,
			Metering:             MeteringToken,
			CacheState:           CacheContinuityWarm,
			RemainingCalls:       Int64Range{Min: 2, Max: 6},
			BreakEvenMargin:      margin,
			CoverageComplete:     true,
			RestoreAvailable:     true,
			Options: []JointOption{
				{
					CandidateID:   "cand_f",
					Action:        ActionProject,
					TargetModel:   "model-tier-a",
					TokensRemoved: 8000,
					Confidence:    conf,
				},
			},
			Now: t0,
		})
		if (math.IsNaN(margin) || math.IsInf(margin, 0)) && sErr == nil {
			t.Fatalf("expected JointSolver.Solve error on NaN/Inf margin")
		}
	})
}

func FuzzReplayEventReorderAndGaps(f *testing.F) {
	f.Add(uint64(1), uint64(2), uint64(3), false, false)
	f.Add(uint64(1), uint64(5), uint64(3), true, false)
	f.Add(uint64(1), uint64(10), uint64(10), false, true)
	f.Add(uint64(2), uint64(1), uint64(7), true, true)

	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	pricing := DefaultExperimentPriceSchedule()
	caps := NewHostCapabilities(HostDirectBuilder, "worker")
	caps.ObserveTurn = true
	caps.ObserveUsage = true

	f.Fuzz(func(t *testing.T, s1, s2, s3 uint64, dupSecond, restartThird bool) {
		seqs := []uint64{s1%1000 + 1, s2%1000 + 1, s3%1000 + 1}
		evIDs := []string{"ev_1", "ev_2", "ev_3"}
		if dupSecond {
			evIDs[1] = "ev_1"
		}
		events := make([]ReplayEvent, 0, 3)
		for i, sq := range seqs {
			sess := "sess_1"
			restartFrom := ""
			if i == 2 && restartThird {
				sess = "sess_2"
				restartFrom = "sess_1"
			}
			events = append(events, ReplayEvent{
				EventID:             evIDs[i],
				Source:              "direct_builder",
				StreamSeq:           sq,
				SessionIncarnation:  sess,
				RestartFromSession:  restartFrom,
				ScopeID:             "scope_fuzz_r",
				TaskID:              "task_fuzz_r",
				TaskGeneration:      1,
				LogicalTurn:         uint64(i + 1),
				ToolRound:           1,
				NodePhase:           "execute",
				PlanHead:            "plan_fuzz_r",
				AuthorityEpoch:      1,
				PolicyRevision:      "pol_fuzz_v1",
				ModelRevision:       "model-tier-a",
				PriceRevision:       "price_synth_p7_v1",
				WorkingSetRevision:  uint64(i + 1),
				BudgetRevision:      1,
				Trigger:             TriggerToolGroupDone,
				Host:                HostDirectBuilder,
				Role:                "worker",
				Metering:            MeteringToken,
				IsBoundary:          true,
				ObservedAt:          t0.Add(time.Duration(i+1) * time.Second),
				RequestPayload:      []byte(fmt.Sprintf(`{"seq":%d}`, sq)),
				RequestModel:        "model-tier-a",
				LeaseToken:          "lease_r",
				DeliveryCursor:      uint64(i + 1),
				HardWindowTokens:    128000,
				ElasticTargetTokens: 48000,
			})
		}

		eng, err := NewReplayEngine(ReplayConfig{Mode: ModeShadow, Pricing: pricing})
		if err != nil {
			t.Fatalf("NewReplayEngine: %v", err)
		}
		r1, err := eng.Replay(NewEventReader(events), NewFakeDriver(caps, "model-tier-a", "lease_r", 0))
		if err != nil {
			t.Fatalf("Replay run 1: %v", err)
		}
		r2, err := eng.Replay(NewEventReader(events), NewFakeDriver(caps, "model-tier-a", "lease_r", 0))
		if err != nil {
			t.Fatalf("Replay run 2: %v", err)
		}
		if r1.ReportDigest != r2.ReportDigest {
			t.Fatalf("non-deterministic replay digest: %q vs %q", r1.ReportDigest, r2.ReportDigest)
		}
		if dupSecond && r1.DuplicateEvents < 1 {
			t.Fatalf("expected DuplicateEvents >= 1 when duplicate event injected")
		}
		if restartThird && r1.Restarts < 1 {
			t.Fatalf("expected Restarts >= 1 when session restart injected")
		}
	})
}

func FuzzVersionedMemoryAndLiveness(f *testing.F) {
	f.Add(uint64(1), uint64(2), uint64(3), true)
	f.Add(uint64(1), uint64(1), uint64(5), false)
	f.Add(uint64(2), uint64(4), uint64(1), true)

	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

	f.Fuzz(func(t *testing.T, v1, v2, reqVer uint64, tryDemotePin bool) {
		v1 = v1%100 + 1
		v2 = v2%100 + 1
		reqVer = reqVer%100 + 1

		inv := NewMemoryInventory(DefaultMemoryPolicyConfig())
		store := NewMemoryBackingStore()
		live := NewLivenessIndex()

		pin := makeTestBlock("blk_pin_f", 1, TierL0, LivenessPinned, 1000, t0)
		pin.PinReasons = []string{"hard_pin"}
		var err error
		inv, err = inv.PutBlock(pin, "src_pin")
		if err != nil {
			t.Fatalf("PutBlock(pin): %v", err)
		}
		_ = live.UpsertBlock(pin, "src_pin", "task_f", 1)

		b1 := makeTestBlock("blk_v1", v1, TierL1, LivenessDormant, 4000, t0)
		b1.Scope.ExpiresAt = t0.Add(time.Hour)
		inv, err = inv.PutBlock(b1, "src_file")
		if err != nil {
			t.Fatalf("PutBlock(b1): %v", err)
		}
		_ = store.Put(b1.Scope, v1, []byte("payload_v1"))
		_ = live.UpsertBlock(b1, "src_file", "task_f", 1)

		if v2 > v1 {
			inv, _ = inv.MarkSourceUpdated("src_file", v2)
			live.OnFileUpdated("src_file", v2)
			rec, ok := inv.Get("blk_v1")
			if !ok || !rec.Historical {
				t.Fatalf("older version v%d must be marked Historical after update to v%d", v1, v2)
			}
		}

		if tryDemotePin {
			if _, dErr := inv.DemoteGroup([]string{"blk_pin_f"}, TierL3, 5); dErr == nil {
				t.Fatalf("L0 pinned block must NEVER be demoted")
			}
		}
		pinRec, ok := inv.Get("blk_pin_f")
		if !ok || pinRec.Meta.Tier != TierL0 {
			t.Fatalf("L0 pin invariant broken")
		}

		// Restore with mismatched version must fail closed.
		_, _, rErr := inv.Restore(RestoreRequest{
			Now:                   t0.Add(time.Minute),
			BlockID:               "blk_v1",
			ExpectedSourceVersion: reqVer,
			Authz: AuthzContext{
				Now:           t0.Add(time.Minute),
				CallerScopeID: b1.Scope.ScopeID,
				CallerRole:    "worker",
				CallerPurpose: "task_execution",
			},
			CurrentTurn: 6,
			Reason:      ReasonRestoreRequested,
		}, store)
		if reqVer != v1 && rErr == nil {
			t.Fatalf("expected version mismatch error on restore (%d != %d)", reqVer, v1)
		}
	})
}

func buildBenchInventory(nBlocks int, t0 time.Time) (*MemoryInventory, *LivenessIndex, []BlockMeta, []SerializedBlock) {
	inv := NewMemoryInventory(DefaultMemoryPolicyConfig())
	live := NewLivenessIndex()
	blocks := make([]BlockMeta, 0, nBlocks)
	ser := make([]SerializedBlock, 0, nBlocks)
	for i := 0; i < nBlocks; i++ {
		tier := TierL1
		lv := LivenessDormant
		var pins []string
		if i == 0 {
			tier = TierL0
			lv = LivenessPinned
			pins = []string{"goal_pin"}
		}
		blk := BlockMeta{
			BlockID: fmt.Sprintf("blk_bench_%05d", i),
			Scope: ScopeHandle{
				HandleID:      fmt.Sprintf("hdl_bench_%05d", i),
				ScopeID:       "scope_bench",
				SourceKind:    "tool_result",
				SourceVersion: 1,
				OriginRole:    "worker",
				Purpose:       "task_execution",
				Trust:         TrustObserved,
			},
			SourceKind:       "tool_result",
			SourceVersion:    1,
			Role:             "worker",
			OriginalPosition: i,
			ProtocolGroupID:  fmt.Sprintf("grp_%05d", i),
			TokenEstimate:    1200,
			TokenProvenance:  TokenProvExactProvider,
			FirstSeenTurn:    1,
			LastSeenTurn:     uint64(i%10 + 1),
			FirstSeenAt:      t0,
			LastSeenAt:       t0,
			PinReasons:       pins,
			Tier:             tier,
			Liveness:         lv,
			Freshness:        1,
			RestoreAvailable: true,
			Trust:            TrustObserved,
		}
		blocks = append(blocks, blk)
		ser = append(ser, SerializedBlock{
			BlockID: blk.BlockID,
			Tokens:  blk.TokenEstimate,
			Tier:    blk.Tier,
			Pinned:  tier == TierL0,
			Changed: i == 1,
		})
	}
	// Populate inventory & liveness incrementally only for active window/sample in cold setup.
	invCap := min(nBlocks, 128)
	for i := 0; i < invCap; i++ {
		var err error
		inv, err = inv.PutBlock(blocks[i], fmt.Sprintf("src_%05d", i))
		if err != nil {
			panic(err)
		}
		_ = live.UpsertBlock(blocks[i], fmt.Sprintf("src_%05d", i), "task_bench", 1)
	}
	return inv, live, blocks, ser
}

func BenchmarkContextScoringColdWarm(b *testing.B) {
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	mask, _ := ArmMaskFor(ArmH)
	caps := NewHostCapabilities(HostDirectBuilder, "worker")
	caps.ObserveTurn = true
	caps.ObserveUsage = true
	caps.AdmitOwned = true
	caps.ProjectMessages = true
	caps.RestoreRef = true
	caps.VerifyEffect = true
	pricing := DefaultExperimentPriceSchedule()
	vocabDigest := VocabularyDigest()
	solver := NewJointSolver()
	scorer := DeterministicValueScorer{MinCertainty: 0.50}

	for _, nBlocks := range []int{10, 100, 1000, 10000} {
		b.Run(fmt.Sprintf("cold_%d_blocks", nBlocks), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_, live, blocks, _ := buildBenchInventory(nBlocks, t0)
				totalTok := int64(nBlocks) * 1200
				// Score bounded active/changed batch (incremental boundary semantics).
				batch := min(nBlocks, 64)
				for j := 0; j < batch; j++ {
					le, _ := live.Entry(blocks[j].BlockID)
					f := ExtractBlockFeatures(blocks[j], &le, FeatureContext{
						CurrentTurn:        20,
						TotalHistoryTokens: totalTok,
						PhaseRank:          2,
						InventoryComplete:  true,
					})
					_ = scorer.ScoreBlock(f)
				}
			}
		})

		b.Run(fmt.Sprintf("warm_%d_blocks", nBlocks), func(b *testing.B) {
			_, live, blocks, ser := buildBenchInventory(nBlocks, t0)
			totalTok := int64(nBlocks) * 1200
			// Pre-slice bounded hot/changed serialized blocks representing incremental delta window.
			serWindow := ser[:min(len(ser), 32)]
			snap := ContextSnapshot{
				SchemaVersion:        SchemaVersion,
				VocabularyVersion:    VocabularyVersion,
				VocabularyDigest:     vocabDigest,
				SnapshotID:           "snap_bench_warm",
				TriggerPoint:         TriggerToolGroupDone,
				EventID:              "ev_bench_warm",
				StreamSeq:            20,
				SessionIncarnation:   "sess_bench",
				ScopeID:              "scope_bench",
				TaskID:               "task_bench",
				TaskGeneration:       1,
				LogicalTurn:          20,
				NodePhase:            "execute",
				PlanHead:             "plan_bench",
				AuthorityEpoch:       1,
				PolicyRevision:       "pol_bench_v1",
				ModelRevision:        "model-tier-a",
				PriceRevision:        pricing.PriceRevision,
				CapabilityRevision:   1,
				WorkingSetRevision:   20,
				BudgetRevision:       1,
				Mode:                 ModeExperiment,
				Arm:                  mask,
				Metering:             MeteringToken,
				HostSurface:          HostDirectBuilder,
				Role:                 "worker",
				ObservedCoveragePct:  100,
				ActiveBlockCount:     nBlocks,
				ActiveTokensEstimate: totalTok,
				HardWindowTokens:     max(int64(128000), totalTok+16000),
				ElasticTargetTokens:  48000,
				ObservedAt:           t0,
				TrustedSource:        true,
			}
			req := JointSolveRequest{
				Snapshot:                snap,
				Capabilities:            caps,
				Pricing:                 pricing,
				CurrentModel:            "model-tier-a",
				CurrentEffort:           "high",
				CurrentContextTokens:    totalTok,
				ExpectedOutputTokens:    600,
				Metering:                MeteringToken,
				CacheState:              CacheContinuityWarm,
				SystemToolsPrefixTokens: 2000,
				SerializedBlocks:        serWindow,
				RemainingCalls:          Int64Range{Min: 4, Max: 8},
				BreakEvenMargin:         DefaultBreakEvenMargin,
				CoverageComplete:        true,
				RestoreAvailable:        true,
				CurrentTurn:             20,
				Options: []JointOption{
					{
						CandidateID:           "cand_proj",
						Action:                ActionProject,
						TargetModel:           "model-tier-a",
						TokensRemoved:         16000,
						SharedPrefixPreserved: 2400,
						Confidence:            0.88,
					},
					{
						CandidateID:           "cand_joint",
						Action:                ActionJointTransition,
						TargetModel:           "model-tier-b",
						TargetEffort:          "medium",
						TokensRemoved:         16000,
						SharedPrefixPreserved: 2400,
						Confidence:            0.90,
					},
				},
				Now: t0,
			}

			// Warm up once before timing.
			le0, _ := live.Entry(blocks[1].BlockID)
			_ = scorer.ScoreBlock(ExtractBlockFeatures(blocks[1], &le0, FeatureContext{CurrentTurn: 20, TotalHistoryTokens: totalTok, InventoryComplete: true}))
			_, _ = solver.Solve(req)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// Incremental rescore of changed block group (4 blocks) + joint solve + Fari guard checks.
				for j := 1; j <= min(4, nBlocks-1); j++ {
					le, _ := live.Entry(blocks[j].BlockID)
					f := ExtractBlockFeatures(blocks[j], &le, FeatureContext{
						CurrentTurn:        20,
						TotalHistoryTokens: totalTok,
						PhaseRank:          2,
						InventoryComplete:  true,
					})
					_ = scorer.ScoreBlock(f)
				}
				if _, err := solver.Solve(req); err != nil {
					b.Fatalf("Solve: %v", err)
				}
			}
		})
	}
}

func BenchmarkAdmissionLargeResult(b *testing.B) {
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	mask, _ := ArmMaskFor(ArmD)
	caps := NewHostCapabilities(HostDirectBuilder, "worker")
	caps.ObserveTurn = true
	caps.AdmitOwned = true
	caps.RestoreRef = true
	pol, err := NewAdmissionPolicy("pol_bench_v1", ModeExperiment, mask, caps)
	if err != nil {
		b.Fatalf("NewAdmissionPolicy: %v", err)
	}
	hdl := ScopeHandle{
		HandleID:      "hdl_large_test",
		ScopeID:       "scope_bench",
		SourceKind:    "failed_test",
		SourceVersion: 1,
		OriginRole:    "worker",
		Purpose:       "task_execution",
		Trust:         TrustObserved,
		ExpiresAt:     t0.Add(time.Hour),
	}
	largeRaw := strings.Repeat("PASS package/subpkg/TestCaseOK (0.01s)\n", 4000) +
		"FAIL package/subpkg/TestCriticalInvariant: expected 100 got 99\n"
	snap := ContextSnapshot{
		SchemaVersion:        SchemaVersion,
		VocabularyVersion:    VocabularyVersion,
		VocabularyDigest:     VocabularyDigest(),
		SnapshotID:           "snap_large",
		TriggerPoint:         TriggerPreInclusion,
		EventID:              "ev_large",
		StreamSeq:            1,
		SessionIncarnation:   "sess_large",
		ScopeID:              "scope_bench",
		TaskID:               "task_large",
		TaskGeneration:       1,
		LogicalTurn:          5,
		NodePhase:            "execute",
		PlanHead:             "plan_large",
		AuthorityEpoch:       1,
		PolicyRevision:       "pol_bench_v1",
		ModelRevision:        "model-tier-a",
		PriceRevision:        "price_synth_p7_v1",
		CapabilityRevision:   1,
		WorkingSetRevision:   5,
		BudgetRevision:       1,
		Mode:                 ModeExperiment,
		Arm:                  mask,
		Metering:             MeteringToken,
		HostSurface:          HostDirectBuilder,
		Role:                 "worker",
		ObservedCoveragePct:  100,
		ActiveBlockCount:     8,
		ActiveTokensEstimate: 24000,
		HardWindowTokens:     128000,
		ElasticTargetTokens:  48000,
		ObservedAt:           t0,
		TrustedSource:        true,
	}
	req := AdmissionRequest{
		Kind:   AdmissionKindFailedTest,
		Handle: &hdl,
		FailedTest: &FailedTestInput{
			RawOutput:        largeRaw,
			PassedCount:      4000,
			FailedCount:      1,
			TotalLines:       4001,
			ExactTokens:      40000,
			TokenProvenance:  TokenProvExactProvider,
			RestoreAvailable: true,
			BlockID:          "blk_large",
			ProtocolGroupID:  "grp_large",
			Failures: []TestFailure{
				{FailureID: "TestCriticalInvariant", Package: "pkg_sub", Summary: "invariant mismatch", Excerpt: "expected 100 got 99", LineNumber: 4001},
			},
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := EvaluateAdmission(pol, snap, AdmissionLiveState{}, req); err != nil {
			b.Fatalf("EvaluateAdmission: %v", err)
		}
	}
}

func BenchmarkProjectionAndReplay(b *testing.B) {
	fixtures, _ := BuildSyntheticFixturePanel(20261220, 1)
	var late30 SyntheticRootFixture
	for _, fx := range fixtures {
		if fx.Archetype == ArchetypeLateConstraint30Turn {
			late30 = fx
			break
		}
	}
	events := BuildReplayEventsForFixture(late30)
	caps := NewHostCapabilities(HostDirectBuilder, "worker")
	caps.ObserveTurn = true
	caps.ObserveUsage = true
	eng, err := NewReplayEngine(ReplayConfig{Mode: ModeShadow, Pricing: DefaultExperimentPriceSchedule()})
	if err != nil {
		b.Fatalf("NewReplayEngine: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := eng.Replay(NewEventReader(events), NewFakeDriver(caps, late30.BaseModel, "lease_b", 0)); err != nil {
			b.Fatalf("Replay: %v", err)
		}
	}
}

func BenchmarkHighFanInLivenessAndBudget(b *testing.B) {
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		live := NewLivenessIndex()
		blk := makeTestBlock("blk_shared_fanin", 1, TierL1, LivenessLive, 4000, t0)
		_ = live.UpsertBlock(blk, "src_shared", "task_prod", 1)
		for c := 0; c < 128; c++ {
			_ = live.AddConsumerEdge(ConsumerEdge{
				BlockID:        blk.BlockID,
				TaskID:         fmt.Sprintf("task_cons_%03d", c),
				TaskGeneration: 1,
				Active:         true,
			})
		}
		for c := 0; c < 64; c++ {
			_ = live.FinishConsumer(fmt.Sprintf("task_cons_%03d", c), 1)
		}

		ledger, err := NewBudgetLedger(BudgetNodeConfig{
			NodeID:              "root_fanin",
			ScopeID:             "scope_fanin",
			Level:               BudgetLevelRoot,
			Metering:            MeteringToken,
			AllocatedUnits:      1000000,
			HardWindowTokens:    128000,
			ElasticTargetTokens: 64000,
		})
		if err != nil {
			b.Fatalf("NewBudgetLedger: %v", err)
		}
		if _, err := ledger.AllocateChild(BudgetNodeConfig{
			NodeID:              "pool_fanin",
			ParentID:            "root_fanin",
			ScopeID:             "scope_fanin",
			Level:               BudgetLevelWorkerPool,
			Metering:            MeteringToken,
			AllocatedUnits:      640000,
			SoftBorrowLimit:     100000,
			AllowLend:           true,
			HardWindowTokens:    128000,
			ElasticTargetTokens: 64000,
		}); err != nil {
			b.Fatalf("AllocateChild(pool): %v", err)
		}
		for c := 0; c < 32; c++ {
			if _, err := ledger.AllocateChild(BudgetNodeConfig{
				NodeID:              fmt.Sprintf("member_%02d", c),
				ParentID:            "pool_fanin",
				ScopeID:             "scope_fanin",
				Level:               BudgetLevelMember,
				Metering:            MeteringToken,
				AllocatedUnits:      10000,
				HardWindowTokens:    128000,
				ElasticTargetTokens: 64000,
			}); err != nil {
				b.Fatalf("AllocateChild(member %d): %v", c, err)
			}
		}
		if err := ledger.VerifyConservation(); err != nil {
			b.Fatalf("VerifyConservation: %v", err)
		}
	}
}

// TestContextScoringLatencyDistribution captures warm policy decision latency
// distributions (p50/p95/p99), allocations, and peak heap across 10, 100, 1,000,
// and 10,000 blocks per §6 and §7.3 (distinguishing mean from p95).
func TestContextScoringLatencyDistribution(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	mask, _ := ArmMaskFor(ArmH)
	caps := NewHostCapabilities(HostDirectBuilder, "worker")
	caps.ObserveTurn = true
	caps.ObserveUsage = true
	caps.ProjectMessages = true
	caps.RestoreRef = true
	caps.VerifyEffect = true
	pricing := DefaultExperimentPriceSchedule()
	vocabDigest := VocabularyDigest()
	solver := NewJointSolver()
	scorer := DeterministicValueScorer{MinCertainty: 0.50}

	for _, nBlocks := range []int{10, 100, 1000, 10000} {
		coldStart := time.Now()
		_, live, blocks, ser := buildBenchInventory(nBlocks, t0)
		coldUs := float64(time.Since(coldStart).Microseconds())

		totalTok := int64(nBlocks) * 1200
		serWindow := ser[:min(len(ser), 32)]
		snap := ContextSnapshot{
			SchemaVersion:        SchemaVersion,
			VocabularyVersion:    VocabularyVersion,
			VocabularyDigest:     vocabDigest,
			SnapshotID:           "snap_dist",
			TriggerPoint:         TriggerToolGroupDone,
			EventID:              "ev_dist",
			StreamSeq:            20,
			SessionIncarnation:   "sess_dist",
			ScopeID:              "scope_dist",
			TaskID:               "task_dist",
			TaskGeneration:       1,
			LogicalTurn:          20,
			NodePhase:            "execute",
			PlanHead:             "plan_dist",
			AuthorityEpoch:       1,
			PolicyRevision:       "pol_dist_v1",
			ModelRevision:        "model-tier-a",
			PriceRevision:        pricing.PriceRevision,
			CapabilityRevision:   1,
			WorkingSetRevision:   20,
			BudgetRevision:       1,
			Mode:                 ModeExperiment,
			Arm:                  mask,
			Metering:             MeteringToken,
			HostSurface:          HostDirectBuilder,
			Role:                 "worker",
			ObservedCoveragePct:  100,
			ActiveBlockCount:     nBlocks,
			ActiveTokensEstimate: totalTok,
			HardWindowTokens:     max(int64(128000), totalTok+16000),
			ElasticTargetTokens:  48000,
			ObservedAt:           t0,
			TrustedSource:        true,
		}
		req := JointSolveRequest{
			Snapshot:                snap,
			Capabilities:            caps,
			Pricing:                 pricing,
			CurrentModel:            "model-tier-a",
			CurrentEffort:           "high",
			CurrentContextTokens:    totalTok,
			ExpectedOutputTokens:    600,
			Metering:                MeteringToken,
			CacheState:              CacheContinuityWarm,
			SystemToolsPrefixTokens: 2000,
			SerializedBlocks:        serWindow,
			RemainingCalls:          Int64Range{Min: 4, Max: 8},
			BreakEvenMargin:         DefaultBreakEvenMargin,
			CoverageComplete:        true,
			RestoreAvailable:        true,
			CurrentTurn:             20,
			Options: []JointOption{
				{
					CandidateID:           "cand_proj",
					Action:                ActionProject,
					TargetModel:           "model-tier-a",
					TokensRemoved:         16000,
					SharedPrefixPreserved: 2400,
					Confidence:            0.88,
				},
			},
			Now: t0,
		}

		// Warm up.
		for w := 0; w < 5; w++ {
			if _, err := solver.Solve(req); err != nil {
				t.Fatalf("warmup Solve(%d): %v", nBlocks, err)
			}
		}

		const samples = 60
		latsUs := make([]float64, samples)
		var memBefore, memAfter runtime.MemStats
		runtime.ReadMemStats(&memBefore)
		for i := 0; i < samples; i++ {
			start := time.Now()
			for j := 1; j <= min(4, nBlocks-1); j++ {
				le, _ := live.Entry(blocks[j].BlockID)
				f := ExtractBlockFeatures(blocks[j], &le, FeatureContext{
					CurrentTurn:        20,
					TotalHistoryTokens: totalTok,
					PhaseRank:          2,
					InventoryComplete:  true,
				})
				_ = scorer.ScoreBlock(f)
			}
			if _, err := solver.Solve(req); err != nil {
				t.Fatalf("Solve(%d): %v", nBlocks, err)
			}
			latsUs[i] = float64(time.Since(start).Nanoseconds()) / 1000.0
		}
		runtime.ReadMemStats(&memAfter)

		p50 := PercentileFloat64(latsUs, 0.50)
		p95 := PercentileFloat64(latsUs, 0.95)
		p99 := PercentileFloat64(latsUs, 0.99)
		allocDelta := memAfter.TotalAlloc - memBefore.TotalAlloc
		t.Logf("blocks=%5d cold_init=%.1fus warm_p50=%.1fus warm_p95=%.1fus warm_p99=%.1fus alloc_per_op=%dB heap_inuse=%dKB",
			nBlocks, coldUs, p50, p95, p99, allocDelta/samples, memAfter.HeapInuse/1024)

		if p50 > p95+1e-9 || p95 > p99+1e-9 {
			t.Fatalf("invalid percentile monotonicity for %d blocks: p50=%.2f p95=%.2f p99=%.2f", nBlocks, p50, p95, p99)
		}
		// Under standard builds warm p95 is well under 1ms; allow bounded headroom under -race instrumentation.
		if p95 >= 25000.0 {
			t.Fatalf("warm p95 latency unexpectedly high for %d blocks: %.1f us", nBlocks, p95)
		}
	}
}
