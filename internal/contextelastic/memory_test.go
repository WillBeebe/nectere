package contextelastic

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

func makeMemBlock(id, sourceKey string, ver uint64, role string, pos int, tier Tier, liveness Liveness, tokens int64, now time.Time) BlockMeta {
	return BlockMeta{
		BlockID: id,
		Scope: ScopeHandle{
			HandleID:      "hdl_" + id,
			ScopeID:       "scope_main",
			SourceKind:    "tool_result",
			SourceVersion: ver,
			OriginRole:    "worker",
			Purpose:       "implementation",
			Trust:         TrustObserved,
			ExpiresAt:     now.Add(2 * time.Hour),
		},
		SourceKind:       "tool_result",
		SourceVersion:    ver,
		Role:             role,
		OriginalPosition: pos,
		TokenEstimate:    tokens,
		TokenProvenance:  TokenProvExactProvider,
		FirstSeenTurn:    1,
		LastSeenTurn:     2,
		LastExplicitUse:  2,
		FirstSeenAt:      now.Add(-time.Minute),
		LastSeenAt:       now,
		Tier:             tier,
		Liveness:         liveness,
		Freshness:        ver,
		ExpiresAt:        now.Add(2 * time.Hour),
		RestoreAvailable: true,
		Trust:            TrustObserved,
	}
}

func TestMemoryInventoryCopyOnWriteAndAtomicProtocolGroups(t *testing.T) {
	now := time.Date(2026, 12, 20, 11, 0, 0, 0, time.UTC)
	inv := NewMemoryInventory(DefaultMemoryPolicyConfig())

	// Parallel tool calls: 1 assistant call + 2 tool results (1 ok, 1 error).
	asst := makeMemBlock("blk_asst", "grp_src", 1, "assistant", 0, TierL1, LivenessLive, 300, now)
	resOK := makeMemBlock("blk_tool_ok", "grp_src", 1, "tool", 1, TierL1, LivenessLive, 900, now)
	resErr := makeMemBlock("blk_tool_err", "grp_src", 1, "tool", 2, TierL1, LivenessLive, 600, now)

	var err error
	inv, err = inv.PutBlock(asst, "grp_src")
	if err != nil {
		t.Fatalf("PutBlock asst: %v", err)
	}
	inv, err = inv.PutBlock(resOK, "grp_src")
	if err != nil {
		t.Fatalf("PutBlock resOK: %v", err)
	}
	inv, err = inv.PutBlock(resErr, "grp_src")
	if err != nil {
		t.Fatalf("PutBlock resErr: %v", err)
	}

	// Pending/incomplete exchange must never be demoted or split.
	pendingGrp := ProtocolGroup{
		GroupID:           "grp_parallel_1",
		BlockIDs:          []string{"blk_asst", "blk_tool_ok", "blk_tool_err"},
		ExpectedResponses: 3,
		ReceivedResponses: 2,
		HasErrorResponse:  true,
		Complete:          false,
	}
	invPending, err := inv.RegisterGroup(pendingGrp)
	if err != nil {
		t.Fatalf("RegisterGroup pending: %v", err)
	}
	if _, err := invPending.DemoteGroup([]string{"blk_asst", "blk_tool_ok", "blk_tool_err"}, TierL2, 3); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("incomplete protocol group demote must fail, got %v", err)
	}

	// Complete group: partial subset must fail, whole group succeeds copy-on-write.
	completeGrp := pendingGrp
	completeGrp.ExpectedResponses = 2
	completeGrp.Complete = true
	invComplete, err := inv.RegisterGroup(completeGrp)
	if err != nil {
		t.Fatalf("RegisterGroup complete: %v", err)
	}
	if _, err := invComplete.DemoteGroup([]string{"blk_asst", "blk_tool_ok"}, TierL2, 3); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("splitting complete group must fail, got %v", err)
	}
	snapBefore := invComplete
	invDemoted, err := invComplete.DemoteGroup([]string{"blk_asst", "blk_tool_ok", "blk_tool_err"}, TierL2, 3)
	if err != nil {
		t.Fatalf("atomic group demote failed: %v", err)
	}
	// Copy-on-write check: snapBefore stays L1 while invDemoted is L2.
	bOld, _ := snapBefore.Get("blk_tool_err")
	bNew, _ := invDemoted.Get("blk_tool_err")
	if bOld.Meta.Tier != TierL1 || bNew.Meta.Tier != TierL2 {
		t.Fatalf("copy-on-write violated: old=%s new=%s", bOld.Meta.Tier, bNew.Meta.Tier)
	}

	// L0 pin cannot be demoted, and can only be cleared via SupersedePin.
	pin := makeMemBlock("blk_pin", "pin_src", 1, "system", 0, TierL0, LivenessPinned, 250, now)
	pin.PinReasons = []string{"goal_constraint"}
	pin.Trust = TrustAuthoritative
	invPin, err := invDemoted.PutBlock(pin, "pin_src")
	if err != nil {
		t.Fatalf("PutBlock pin: %v", err)
	}
	if _, err := invPin.DemoteGroup([]string{"blk_pin"}, TierL2, 4); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("demoting L0 pin must fail, got %v", err)
	}
	repPin := makeMemBlock("blk_pin_v2", "pin_src", 2, "system", 0, TierL0, LivenessPinned, 260, now)
	repPin.PinReasons = []string{"goal_constraint"}
	repPin.SupersedesID = "blk_pin"
	repPin.Trust = TrustAuthoritative
	invSup, err := invPin.SupersedePin("blk_pin", repPin, "pin_src")
	if err != nil {
		t.Fatalf("SupersedePin: %v", err)
	}
	oldPinRec, _ := invSup.Get("blk_pin")
	if oldPinRec.Meta.Liveness != LivenessSuperseded || !oldPinRec.Historical {
		t.Fatalf("superseded pin not marked historical: %+v", oldPinRec)
	}
}

func TestMemoryExactRecoveryAuthzZDRCooldownAndRepeatedMiss(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	store := NewMemoryBackingStore()
	inv := NewMemoryInventory(MemoryPolicyConfig{
		RestoreCooldown:       30 * time.Second,
		MaxRestoreRetries:     3,
		RepeatedMissThreshold: 2,
		PostRestoreProtect:    4,
	})

	// §3 example trace: 40k-token failing test shortened to 2k, later superseded by passing run,
	// then reviewer restores exact failed v1 version marked historical.
	failV1 := makeMemBlock("blk_test_v1", "test_suite_a", 1, "tool", 4, TierL2, LivenessDormant, 2000, now)
	failV1.Shortened = true
	failV1.OriginalTokens = 40000
	failV1.Trust = TrustObserved
	failPayload := []byte("FAIL: expected 42 got 41")
	if err := store.Put(failV1.Scope, 1, failPayload); err != nil {
		t.Fatalf("store.Put v1: %v", err)
	}
	passV2 := makeMemBlock("blk_test_v2", "test_suite_a", 2, "tool", 8, TierL1, LivenessLive, 400, now.Add(time.Minute))
	passV2.Scope.HandleID = failV1.Scope.HandleID
	if err := store.Put(passV2.Scope, 2, []byte("PASS")); err != nil {
		t.Fatalf("store.Put v2: %v", err)
	}

	var err error
	inv, err = inv.PutBlock(failV1, "test_suite_a")
	if err != nil {
		t.Fatalf("PutBlock v1: %v", err)
	}
	inv, err = inv.PutBlock(passV2, "test_suite_a")
	if err != nil {
		t.Fatalf("PutBlock v2: %v", err)
	}
	inv, superseded := inv.MarkSourceUpdated("test_suite_a", 2)
	if len(superseded) != 1 || superseded[0] != "blk_test_v1" {
		t.Fatalf("expected blk_test_v1 superseded, got %v", superseded)
	}

	// Cross-scope, bad purpose, and wrong version fail closed without leaking payload.
	badScope := AuthzContext{Now: now.Add(2 * time.Minute), CallerScopeID: "scope_other", CallerRole: "worker", CallerPurpose: "implementation"}
	if _, _, err := inv.Restore(RestoreRequest{Now: badScope.Now, BlockID: "blk_test_v1", ExpectedSourceVersion: 1, Authz: badScope}, store); !errors.Is(err, ErrAuthorityDenied) {
		t.Fatalf("cross-scope restore must fail ErrAuthorityDenied, got %v", err)
	}
	if _, _, err := inv.Restore(RestoreRequest{
		Now:                   now.Add(2 * time.Minute),
		BlockID:               "blk_test_v2",
		ExpectedSourceVersion: 1,
		Authz:                 AuthzContext{Now: now.Add(2 * time.Minute), CallerScopeID: "scope_main", CallerRole: "verifier"},
	}, store); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("mismatched version on v2 block must fail, got %v", err)
	}

	// Verifier restores exact failed v1 version cleanly.
	inv, res, err := inv.Restore(RestoreRequest{
		Now:                   now.Add(2 * time.Minute),
		BlockID:               "blk_test_v1",
		ExpectedSourceVersion: 1,
		Authz:                 AuthzContext{Now: now.Add(2 * time.Minute), CallerScopeID: "scope_main", CallerRole: "verifier"},
		CurrentTurn:           6,
		Reason:                ReasonRestoreRequested,
	}, store)
	if err != nil {
		t.Fatalf("authorized historical restore failed: %v", err)
	}
	if !res.ExactVersionMatched || !res.Historical || !bytes.Equal(res.Payload, failPayload) || res.Trust != TrustObserved {
		t.Fatalf("unexpected historical restore result: %+v", res)
	}
	if res.Block.Tier != TierL1 || res.Block.TokenEstimate != 40000 || res.Block.Shortened {
		t.Fatalf("restored block should promote to L1 with full tokens: %+v", res.Block)
	}

	// Post-restore protection window blocks immediate re-demotion.
	if _, err := inv.DemoteGroup([]string{"blk_test_v1"}, TierL2, 8); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("post-restore protection must block demote at turn 8, got %v", err)
	}

	// Restore within cooldown fails with ErrPolicyDenied and CooldownActive=true.
	inv, coolRes, err := inv.Restore(RestoreRequest{
		Now:                   now.Add(2*time.Minute + 5*time.Second),
		BlockID:               "blk_test_v1",
		ExpectedSourceVersion: 1,
		Authz:                 AuthzContext{Now: now.Add(2*time.Minute + 5*time.Second), CallerScopeID: "scope_main", CallerRole: "verifier"},
		CurrentTurn:           7,
	}, store)
	if !errors.Is(err, ErrPolicyDenied) || !coolRes.CooldownActive {
		t.Fatalf("expected cooldown ErrPolicyDenied, got err=%v res=%+v", err, coolRes)
	}

	// Second miss disables future eviction for source test_suite_a.
	if !inv.EvictionDisabled("test_suite_a") {
		t.Fatal("expected repeated miss to disable eviction for test_suite_a")
	}
	if _, err := inv.DemoteGroup([]string{"blk_test_v2"}, TierL2, 20); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("demoting eviction-disabled source must fail, got %v", err)
	}

	// ZDR / NoStore forbids backing store persistence and refuses retention extension.
	zdrHandle := failV1.Scope
	zdrHandle.HandleID = "hdl_zdr"
	zdrHandle.ZeroRetention = true
	if err := store.Put(zdrHandle, 1, []byte("secret")); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("ZDR handle put must fail, got %v", err)
	}
	if err := (AuthzChecker{}).CheckPersist(failV1.Scope, AuthzContext{HostZDR: true}); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("HostZDR CheckPersist must fail, got %v", err)
	}
	if err := (AuthzChecker{}).CheckMaterialize(failV1.Scope, AuthzContext{
		Now: now.Add(2 * time.Minute), CallerScopeID: "scope_main", CallerRole: "worker",
		CallerPurpose: "implementation", AllowRetentionExtend: true,
	}); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("AllowRetentionExtend must fail, got %v", err)
	}

	// Expiry marks handle/block non-restorable without fabricating content.
	invExp, expiredIDs := inv.PruneExpired(now.Add(3 * time.Hour))
	if len(expiredIDs) != 2 {
		t.Fatalf("expected 2 expired blocks, got %v", expiredIDs)
	}
	if _, _, err := invExp.Restore(RestoreRequest{
		Now:                   now.Add(3 * time.Hour),
		BlockID:               "blk_test_v1",
		ExpectedSourceVersion: 1,
		Authz:                 AuthzContext{Now: now.Add(3 * time.Hour), CallerScopeID: "scope_main", CallerRole: "verifier"},
	}, store); !errors.Is(err, ErrAuthorityDenied) {
		t.Fatalf("expired block restore must fail ErrAuthorityDenied, got %v", err)
	}
}

func TestMemoryL4ApprovalGate(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	inv := NewMemoryInventory(DefaultMemoryPolicyConfig())

	baseReq := L4ApprovalRequest{
		BlockID:         "blk_1",
		LessonID:        "les_1",
		ScopeID:         "scope_main",
		Trust:           TrustVerified,
		Approved:        true,
		VerifiedOutcome: true,
		NotHeldOutEval:  true,
		Now:             now,
		ExpiresAt:       now.Add(24 * time.Hour),
		Summary:         "verified build flag avoids flaky rebuild",
	}

	unapproved := baseReq
	unapproved.Approved = false
	if _, _, err := inv.PromoteToL4(unapproved); !errors.Is(err, ErrAuthorityDenied) {
		t.Fatalf("unapproved L4 promotion must fail, got %v", err)
	}
	heldOut := baseReq
	heldOut.NotHeldOutEval = false
	if _, _, err := inv.PromoteToL4(heldOut); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("held-out L4 promotion must fail, got %v", err)
	}
	zdr := baseReq
	zdr.ZeroRetention = true
	if _, _, err := inv.PromoteToL4(zdr); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("ZDR L4 promotion must fail, got %v", err)
	}
	noExpiry := baseReq
	noExpiry.ExpiresAt = time.Time{}
	if _, _, err := inv.PromoteToL4(noExpiry); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("non-expiring L4 lesson must fail, got %v", err)
	}

	invNext, lesson, err := inv.PromoteToL4(baseReq)
	if err != nil {
		t.Fatalf("valid L4 promotion failed: %v", err)
	}
	if lesson.LessonID != "les_1" || len(invNext.ActiveL4Lessons(now)) != 1 {
		t.Fatalf("expected 1 active L4 lesson, got %+v", invNext.ActiveL4Lessons(now))
	}
	if len(invNext.ActiveL4Lessons(now.Add(25*time.Hour))) != 0 {
		t.Fatal("expired L4 lesson should not remain active")
	}
}
