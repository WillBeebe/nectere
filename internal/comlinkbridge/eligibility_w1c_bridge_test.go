package comlinkbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestEligibilityW1CBridge_StructLayouts(t *testing.T) {
	for _, typ := range []reflect.Type{
		reflect.TypeOf(RemoteChildRecord{}),
		reflect.TypeOf(RemoteChildDispatchPayload{}),
		reflect.TypeOf(RemoteTaskProgress{}),
		reflect.TypeOf(MidTaskTaperRequest{}),
		reflect.TypeOf(MidTaskTaperAck{}),
		reflect.TypeOf(swarm.RemoteTaskProgressSnapshot{}),
		reflect.TypeOf(swarm.RemoteMidTaskTaperRequest{}),
		reflect.TypeOf(swarm.RemoteMidTaskTaperResult{}),
	} {
		assertPointerBeforeScalarLayout(t, typ)
	}
}

func TestEligibilityW1CBridge_ChildGrantEnvelopeFailClosedAndPersist(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	wantSHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	check(t, wantSHA != "", "expected non-empty EligibilityPolicySHA")

	parentID, parentPub := mustID(t)
	parentNum := testPeerNum("w1cpar01", "a")
	childNum := testPeerNum("w1cchd01", "b")

	dir, mgr := newDaemonMgr(t, "w1c-child")
	fed := newTestFedBridge(t, nil, mgr, FederationOptions{
		DataDir:           dir,
		SelfNumber:        childNum,
		AllowedParentsRaw: fmt.Sprintf("%s=%s", parentNum, parentPub.ID()),
	})
	handler, err := NewInboundDaemonHandler(mgr, fed, InboundDaemonOptions{
		DataDir:                dir,
		PermissionPolicy:       schema.PermissionPolicyStrict,
		CompletionPollInterval: -1,
	})
	must(t, err)
	t.Cleanup(handler.Close)

	now := time.Now().UTC()
	newMeta := func() InboundMessageContext {
		return InboundMessageContext{
			PeerNumber:   parentNum,
			PeerPub:      &parentPub,
			PeerPubID:    parentPub.ID(),
			ProtoVersion: ComlinkProtoV2,
			MsgID:        newMsgID(),
		}
	}

	const parentSwarm = "swm-parent-w1c"
	const parentGoal = "goal-w1c"
	delegatePubID := fed.DaemonPublic().ID()

	// 1. Valid remoteChildGrantEnvelope JSON shape (grant + protected_scope + matching policy_sha256).
	validGrant := makeSignedGrant(parentID, parentSwarm, parentGoal, "task-ml", "swm-child-valid-env", delegatePubID, 1, 4, []string{"models/train.go"}, now.Add(time.Hour))
	validEnvRaw, err := json.Marshal(map[string]any{
		"grant": validGrant,
		"protected_scope": modelguide.ProtectedScope{
			Domains:    []string{modelguide.DomainML, modelguide.DomainCode, modelguide.DomainML},
			TouchesML:  true,
			Classified: true,
			ReadOnly:   true,
			Risk:       modelguide.RiskHigh,
		},
		"policy_sha256": wantSHA,
	})
	must(t, err)
	must(t, handler.HandleChildSwarmDispatch(ctx, newMeta(), parentSwarm, "train_step", validGrant.ChildSwarmID, validEnvRaw, nil, nil))

	rec, ok := fed.GetRemoteChild(validGrant.ChildSwarmID)
	check(t, ok, "expected RemoteChildRecord persisted for %s", validGrant.ChildSwarmID)
	check(t, rec.PolicySHA == wantSHA, "PolicySHA mismatch: got %q want %q", rec.PolicySHA, wantSHA)
	check(t, rec.ProtectedScope != nil, "expected non-nil ProtectedScope")
	check(t, rec.ProtectedScope.Classified && rec.ProtectedScope.TouchesML && rec.ProtectedScope.ReadOnly && rec.ProtectedScope.Risk == modelguide.RiskHigh,
		"unexpected ProtectedScope flags: %+v", rec.ProtectedScope)
	check(t, slices.Equal(rec.ProtectedScope.Domains, []string{modelguide.DomainCode, modelguide.DomainML}),
		"expected sorted/compacted Domains [code ml], got %v", rec.ProtectedScope.Domains)

	// Deep-clone check: mutating returned record slice must not alter stored record.
	rec.ProtectedScope.Domains[0] = "tampered"
	recAgain, ok := fed.GetRemoteChild(validGrant.ChildSwarmID)
	check(t, ok && slices.Equal(recAgain.ProtectedScope.Domains, []string{modelguide.DomainCode, modelguide.DomainML}),
		"stored ProtectedScope was mutated through returned record: %+v", recAgain.ProtectedScope)

	// Status upsert omitting ProtectedScope/PolicySHA must preserve prior values.
	fed.UpsertRemoteChild(RemoteChildRecord{
		ChildSwarmID:  validGrant.ChildSwarmID,
		ParentSwarmID: parentSwarm,
		Direction:     "inbound",
		Status:        "completed",
	})
	recUpdated, ok := fed.GetRemoteChild(validGrant.ChildSwarmID)
	check(t, ok && recUpdated.Status == "completed" && recUpdated.PolicySHA == wantSHA &&
		recUpdated.ProtectedScope != nil && recUpdated.ProtectedScope.TouchesML,
		"UpsertRemoteChild dropped ProtectedScope/PolicySHA: %+v", recUpdated)

	// SQLite persistence round-trip preserves ProtectedScope & PolicySHA across reload.
	fedDBPath := filepath.Join(dir, FederationDBFilename)
	waitUntil(t, 2*time.Second, "sql store persists ProtectedScope and PolicySHA", func() bool {
		reader, openErr := newSQLFederationStore(fedDBPath, "")
		if openErr != nil {
			return false
		}
		defer func() { _ = reader.Close() }()
		loaded, found, loadErr := reader.GetChild(validGrant.ChildSwarmID)
		return loadErr == nil && found && loaded != nil &&
			loaded.PolicySHA == wantSHA &&
			loaded.ProtectedScope != nil &&
			loaded.ProtectedScope.TouchesML &&
			slices.Equal(loaded.ProtectedScope.Domains, []string{modelguide.DomainCode, modelguide.DomainML})
	})

	// 2. Fail-closed invalid envelopes (must not create child, record, or consume grant nonce).
	reusableGrant := makeSignedGrant(parentID, parentSwarm, parentGoal, "task-rej", "swm-child-reusable", delegatePubID, 1, 2, []string{"pkg/app.go"}, now.Add(time.Hour))
	grantJSON, err := json.Marshal(reusableGrant)
	must(t, err)
	validScopeJSON := `{"domains":["code"],"classified":true,"read_only":false,"risk":"low"}`
	dupPathGrantJSON := strings.Replace(string(grantJSON), `"path_envelope"`, `"path_envelope":["models/lora.pt"],"path_envelope"`, 1)
	foldedPathGrantJSON := strings.Replace(string(grantJSON), `"path_envelope"`, `"Path_Envelope"`, 1)
	check(t, dupPathGrantJSON != string(grantJSON) && foldedPathGrantJSON != string(grantJSON), "expected path_envelope key in serialized DelegationGrant")

	badCases := []struct {
		name string
		raw  string
	}{
		{"mismatched_policy_sha", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_sha256":%q}`, grantJSON, validScopeJSON, strings.Repeat("0", 64))},
		{"padded_policy_sha", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_sha256":%q}`, grantJSON, validScopeJSON, " "+wantSHA)},
		{"empty_policy_sha", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_sha256":""}`, grantJSON, validScopeJSON)},
		{"whitespace_policy_sha", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_sha256":"   "}`, grantJSON, validScopeJSON)},
		{"null_policy_sha", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_sha256":null}`, grantJSON, validScopeJSON)},
		{"wrong_type_policy_sha", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_sha256":123}`, grantJSON, validScopeJSON)},
		{"missing_protected_scope", fmt.Sprintf(`{"grant":%s,"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"null_protected_scope", fmt.Sprintf(`{"grant":%s,"protected_scope":null,"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"wrong_type_protected_scope", fmt.Sprintf(`{"grant":%s,"protected_scope":"bad","policy_sha256":%q}`, grantJSON, wantSHA)},
		{"unclassified_scope", fmt.Sprintf(`{"grant":%s,"protected_scope":{},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"ml_unknown_scope", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"ml_unknown":true},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"invalid_domain_whitespace", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"domains":["ml "]},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"invalid_domain_unknown", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"domains":["unknown"]},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"invalid_domain_empty", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"domains":[""]},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"invalid_risk", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"domains":["code"],"risk":"extreme"},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"protected_scope_missing_sha", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"touches_ml":true,"domains":["ml"]}}`, grantJSON)},
		{"non_protected_scope_missing_sha", fmt.Sprintf(`{"grant":%s,"protected_scope":%s}`, grantJSON, validScopeJSON)},
		{"case_variant_protected_scope_only", fmt.Sprintf(`{"grant":%s,"Protected_Scope":{"classified":false}}`, grantJSON)},
		{"case_variant_protected_scope_with_sha", fmt.Sprintf(`{"grant":%s,"PROTECTED_SCOPE":%s,"policy_sha256":%q}`, grantJSON, validScopeJSON, wantSHA)},
		{"case_variant_policy_sha_only", fmt.Sprintf(`{"grant":%s,"Policy_SHA256":"bad"}`, grantJSON)},
		{"case_variant_policy_sha_with_scope", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"POLICY_SHA256":%q}`, grantJSON, validScopeJSON, wantSHA)},
		{"unicode_fold_protected_scope", fmt.Sprintf(`{"grant":%s,"protected_\u017fcope":%s,"policy_sha256":%q}`, grantJSON, validScopeJSON, wantSHA)},
		{"unicode_fold_policy_sha", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_\u017fha256":%q}`, grantJSON, validScopeJSON, wantSHA)},
		{"alias_protected_scope_camel", fmt.Sprintf(`{"grant":%s,"ProtectedScope":%s,"policy_sha256":%q}`, grantJSON, validScopeJSON, wantSHA)},
		{"alias_policy_sha_short", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_sha":%q}`, grantJSON, validScopeJSON, wantSHA)},
		{"alias_policy_sha256_camel", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policySHA256":%q}`, grantJSON, validScopeJSON, wantSHA)},
		{"dup_protected_scope_bad_then_good", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"ml_unknown":true},"protected_scope":%s,"policy_sha256":%q}`, grantJSON, validScopeJSON, wantSHA)},
		{"dup_protected_scope_good_then_good", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"protected_scope":%s,"policy_sha256":%q}`, grantJSON, validScopeJSON, validScopeJSON, wantSHA)},
		{"dup_policy_sha_bad_then_good", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_sha256":%q,"policy_sha256":%q}`, grantJSON, validScopeJSON, strings.Repeat("0", 64), wantSHA)},
		{"dup_policy_sha_good_then_good", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_sha256":%q,"policy_sha256":%q}`, grantJSON, validScopeJSON, wantSHA, wantSHA)},
		{"dup_grant_key", fmt.Sprintf(`{"grant":%s,"grant":%s,"protected_scope":%s,"policy_sha256":%q}`, grantJSON, grantJSON, validScopeJSON, wantSHA)},
		{"case_variant_grant_key", fmt.Sprintf(`{"Grant":%s,"protected_scope":%s,"policy_sha256":%q}`, grantJSON, validScopeJSON, wantSHA)},
		{"null_grant_key", fmt.Sprintf(`{"grant":null,"protected_scope":%s,"policy_sha256":%q}`, validScopeJSON, wantSHA)},
		{"wrapped_grant_wrong_sibling_type", fmt.Sprintf(`{"grant":%s,"auto_settle":"yes","protected_scope":%s,"policy_sha256":%q}`, grantJSON, validScopeJSON, wantSHA)},
		{"dup_title_case_conflict", fmt.Sprintf(`{"grant":%s,"title":"train ml","TITLE":"docs","protected_scope":%s,"policy_sha256":%q}`, grantJSON, validScopeJSON, wantSHA)},
		{"nested_grant_dup_path_envelope", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_sha256":%q}`, dupPathGrantJSON, validScopeJSON, wantSHA)},
		{"nested_grant_case_variant_path_envelope", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_sha256":%q}`, foldedPathGrantJSON, validScopeJSON, wantSHA)},
		{"scope_dup_ml_unknown_true_then_false", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"domains":["code"],"ml_unknown":true,"ml_unknown":false},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"scope_case_variant_ml_unknown", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"domains":["code"],"ML_Unknown":true},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"scope_null_ml_unknown", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"domains":["code"],"ml_unknown":null},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"scope_case_variant_classified", fmt.Sprintf(`{"grant":%s,"protected_scope":{"Classified":true,"domains":["code"]},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"scope_case_variant_touches_ml", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"Touches_ML":true,"domains":["code"]},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"scope_unicode_fold_risk", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"domains":["code"],"ri\u017fk":"low"},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"scope_dup_classified", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":false,"classified":true,"domains":["code"]},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"scope_unknown_camel_key", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"domains":["code"],"mlUnknown":true},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"scope_unknown_extra_key", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"domains":["code"],"extra":1},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"scope_null_touches_ml", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"domains":["code"],"touches_ml":null},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"scope_null_domains", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"domains":null},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"scope_null_risk", fmt.Sprintf(`{"grant":%s,"protected_scope":{"classified":true,"domains":["code"],"risk":null},"policy_sha256":%q}`, grantJSON, wantSHA)},
		{"trailing_json_object", fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_sha256":%q}{}`, grantJSON, validScopeJSON, wantSHA)},
		{"json_null", `null`},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			err := handler.HandleChildSwarmDispatch(ctx, newMeta(), parentSwarm, "task_rej", reusableGrant.ChildSwarmID, json.RawMessage(tc.raw), nil, nil)
			check(t, err != nil, "expected rejection for %s", tc.name)
			_, existsSwarm := mgr.GetSwarm(reusableGrant.ChildSwarmID)
			_, existsRec := fed.GetRemoteChild(reusableGrant.ChildSwarmID)
			check(t, !existsSwarm && !existsRec, "rejected %s left state behind: swarm=%v rec=%v", tc.name, existsSwarm, existsRec)
		})
	}

	// Stripped ML-hinted grant (no protected_scope or policy_sha256) must fail closed.
	mlStrippedGrant := makeSignedGrant(parentID, parentSwarm, parentGoal, "task-ml-strip", "swm-child-ml-strip", delegatePubID, 1, 2, []string{"models/lora.pt"}, now.Add(time.Hour))
	must(t, func() error {
		raw, mErr := json.Marshal(mlStrippedGrant)
		if mErr != nil {
			return mErr
		}
		if dErr := handler.HandleChildSwarmDispatch(ctx, newMeta(), parentSwarm, "train_lora", mlStrippedGrant.ChildSwarmID, raw, nil, nil); dErr == nil {
			return fmt.Errorf("expected ML-hinted stripped grant rejected")
		}
		return nil
	}())

	// Same reusableGrant succeeds once wrapped with valid scope + matching policy_sha256 (nonce not burned).
	reuseOKRaw := fmt.Sprintf(`{"grant":%s,"protected_scope":%s,"policy_sha256":%q}`, grantJSON, validScopeJSON, wantSHA)
	must(t, handler.HandleChildSwarmDispatch(ctx, newMeta(), parentSwarm, "task_rej", reusableGrant.ChildSwarmID, json.RawMessage(reuseOKRaw), nil, nil))
	reuseRec, ok := fed.GetRemoteChild(reusableGrant.ChildSwarmID)
	check(t, ok && reuseRec.PolicySHA == wantSHA && reuseRec.ProtectedScope != nil && reuseRec.ProtectedScope.Classified && !reuseRec.ProtectedScope.TouchesML,
		"unexpected reused grant record: %+v", reuseRec)

	// 3. Monotonic ML tightening when envelope omits touches_ml but path hints ML.
	tightenGrant := makeSignedGrant(parentID, parentSwarm, parentGoal, "task-tighten", "swm-child-tighten", delegatePubID, 1, 2, []string{"models/lora.pt"}, now.Add(time.Hour))
	tightenRaw, _ := json.Marshal(RemoteChildDispatchPayload{
		Grant:            &tightenGrant,
		ProtectedScope:   &modelguide.ProtectedScope{Domains: []string{modelguide.DomainCode}, Classified: true, Risk: modelguide.RiskLow},
		PolicySHA:        wantSHA,
		GoalPurpose:      "Update training weights",
		RootAuthorityPub: &parentPub,
	})
	must(t, handler.HandleChildSwarmDispatch(ctx, newMeta(), parentSwarm, "task_tighten", tightenGrant.ChildSwarmID, tightenRaw, nil, nil))
	tightRec, ok := fed.GetRemoteChild(tightenGrant.ChildSwarmID)
	check(t, ok && tightRec.ProtectedScope != nil && tightRec.ProtectedScope.TouchesML && slices.Contains(tightRec.ProtectedScope.Domains, modelguide.DomainML),
		"expected monotonic ML tightening, got %+v", tightRec.ProtectedScope)

	// 4. Legacy non-protected payload without protected_scope or policy_sha256 stays accepted.
	legacyGrant := makeSignedGrant(parentID, parentSwarm, parentGoal, "task-legacy", "swm-child-legacy", delegatePubID, 1, 2, []string{"docs/readme.md"}, now.Add(time.Hour))
	legacyRaw := marshalGrantPayload(legacyGrant, &parentPub, "legacy non-protected docs task")
	must(t, handler.HandleChildSwarmDispatch(ctx, newMeta(), parentSwarm, "task_legacy", legacyGrant.ChildSwarmID, legacyRaw, nil, nil))
	legacyRec, ok := fed.GetRemoteChild(legacyGrant.ChildSwarmID)
	check(t, ok && legacyRec.ProtectedScope == nil && legacyRec.PolicySHA == "",
		"expected empty scope/policySHA on legacy record, got %+v", legacyRec)

	// 5. Outbound recordOutboundChildForDispatch records ProtectedScope & PolicySHA, and
	// DispatchRemoteChildSwarm rejects invalid eligibility envelope fields fail-closed.
	outGrant := makeSignedGrant(parentID, parentSwarm, parentGoal, "task-out", "swm-child-out", delegatePubID, 1, 2, []string{"pkg/"}, now.Add(time.Hour))
	outRaw, _ := json.Marshal(map[string]any{
		"grant":           outGrant,
		"protected_scope": modelguide.ProtectedScope{Domains: []string{modelguide.DomainSecurity}, Classified: true, Risk: modelguide.RiskHigh},
		"policy_sha256":   wantSHA,
	})
	created, err := fed.recordOutboundChildForDispatch(parentNum, parentSwarm, "task_out", outGrant.ChildSwarmID, outRaw, nil)
	must(t, err)
	check(t, created, "expected outbound record created")
	outRec, ok := fed.GetRemoteChild(outGrant.ChildSwarmID)
	check(t, ok && outRec.PolicySHA == wantSHA && outRec.ProtectedScope != nil && outRec.ProtectedScope.Risk == modelguide.RiskHigh,
		"outbound record missing ProtectedScope/PolicySHA: %+v", outRec)

	err = handler.DispatchRemoteChildSwarm(ctx, parentNum, parentSwarm, "task_out", "swm-child-bad-out", RemoteChildDispatchPayload{
		Grant:     &outGrant,
		PolicySHA: "   ",
	}, nil)
	check(t, err != nil, "expected DispatchRemoteChildSwarm to reject whitespace PolicySHA")

	// 6. Local-only handler (fed == nil) also preserves and clones ProtectedScope & PolicySHA.
	localHandler, err := NewInboundDaemonHandler(mgr, nil, InboundDaemonOptions{CompletionPollInterval: -1})
	must(t, err)
	t.Cleanup(localHandler.Close)
	localHandler.upsertChildRecord(RemoteChildRecord{
		ChildSwarmID:   "swm-local-1",
		ParentSwarmID:  parentSwarm,
		Direction:      "outbound",
		Status:         "active",
		PolicySHA:      wantSHA,
		ProtectedScope: &modelguide.ProtectedScope{Domains: []string{modelguide.DomainCode}, Classified: true},
	})
	localHandler.upsertChildRecord(RemoteChildRecord{
		ChildSwarmID:  "swm-local-1",
		ParentSwarmID: parentSwarm,
		Direction:     "outbound",
		Status:        "completed",
	})
	locRec, ok := localHandler.getChildRecord("swm-local-1")
	check(t, ok && locRec.PolicySHA == wantSHA && locRec.ProtectedScope != nil && slices.Equal(locRec.ProtectedScope.Domains, []string{modelguide.DomainCode}),
		"local handler failed to preserve ProtectedScope/PolicySHA: %+v", locRec)
	locRec.ProtectedScope.Domains[0] = "mutated"
	locList := localHandler.listChildRecords()
	check(t, len(locList) == 1 && slices.Equal(locList[0].ProtectedScope.Domains, []string{modelguide.DomainCode}),
		"local handler leaked ProtectedScope slice: %+v", locList)
}

func TestEligibilityW1CBridge_MidTaskTaperAdditiveFieldsAndPolicySHA(t *testing.T) {
	wantSHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	check(t, wantSHA != "", "expected non-empty EligibilityPolicySHA")

	t.Run("wire_and_clone_round_trip", func(t *testing.T) {
		origReq := MidTaskTaperRequest{
			RequestID:        "req-w1c-1",
			SwarmID:          "swm-w1c",
			MemberName:       "rem-w",
			TaskName:         "t1",
			TargetModelEnum:  "gpt-6-1-terra:medium",
			PolicySHA:        wantSHA,
			ModelAttestation: "openai/gpt-6-3-astra:high",
			IneligibleReason: "none_pending",
			ActualEffort:     "high",
			Generation:       1,
			MixedChain:       true,
			EligibilityStale: true,
		}
		rawReq, err := json.Marshal(origReq)
		must(t, err)
		var decReq MidTaskTaperRequest
		must(t, json.Unmarshal(rawReq, &decReq))
		check(t, reflect.DeepEqual(decReq, origReq), "MidTaskTaperRequest JSON mismatch:\ngot:  %+v\nwant: %+v", decReq, origReq)

		origAck := MidTaskTaperAck{
			RequestID:         "req-w1c-1",
			SwarmID:           "swm-w1c",
			MemberName:        "rem-w",
			TaskName:          "t1",
			PreviousModelEnum: "gpt-6-3-astra:high",
			AppliedModelEnum:  "gpt-6-1-terra:medium",
			AppliedModelLabel: "GPT-6.1 Terra (Medium)",
			ActualEffort:      "medium",
			PolicySHA:         wantSHA,
			ModelAttestation:  "openai/gpt-6-1-terra:medium",
			IneligibleReason:  "policy_sha_mismatch",
			Usage:             &lsclient.TokenUsage{InputTokens: 500, OutputTokens: 120},
			Generation:        1,
			Switched:          false,
			Skipped:           true,
			MixedChain:        true,
			EligibilityStale:  true,
		}
		clonedAck := cloneMidTaskTaperAck(origAck)
		check(t, reflect.DeepEqual(clonedAck, origAck), "cloneMidTaskTaperAck mismatch:\ngot:  %+v\nwant: %+v", clonedAck, origAck)
		clonedAck.Usage.InputTokens = 9999
		check(t, origAck.Usage.InputTokens == 500, "cloneMidTaskTaperAck aliased Usage")

		rawAck, err := json.Marshal(origAck)
		must(t, err)
		var decAck MidTaskTaperAck
		must(t, json.Unmarshal(rawAck, &decAck))
		check(t, reflect.DeepEqual(decAck, origAck), "MidTaskTaperAck JSON mismatch:\ngot:  %+v\nwant: %+v", decAck, origAck)

		origProg := RemoteTaskProgress{
			SwarmID:          "swm-w1c",
			MemberName:       "rem-w",
			TaskName:         "t1",
			CurrentModel:     "MODEL_GEMINI_FLASH_NEXT",
			PolicySHA:        wantSHA,
			ModelAttestation: "google/MODEL_GEMINI_FLASH_NEXT",
			IneligibleReason: "hold:unattested",
			MixedChain:       true,
			EligibilityStale: true,
		}
		clonedProg := cloneRemoteTaskProgress(origProg)
		check(t, reflect.DeepEqual(clonedProg, origProg), "cloneRemoteTaskProgress mismatch: %+v", clonedProg)
		snap := remoteTaskProgressToSwarmSnapshot("peer-1", clonedProg)
		check(t, snap.PolicySHA == wantSHA &&
			snap.ModelAttestation == "google/MODEL_GEMINI_FLASH_NEXT" &&
			snap.IneligibleReason == "hold:unattested" &&
			snap.MixedChain &&
			snap.EligibilityStale,
			"remoteTaskProgressToSwarmSnapshot dropped eligibility fields: %+v", snap)
	})

	t.Run("e2e_request_ack_and_policy_sha_fail_closed", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		rig := setupTwoPeerMidTaskRig(t, 25*time.Millisecond)
		taperFn := NewRemoteMidTaskTaperFunc(rig.parentBridge.Federation)
		check(t, taperFn != nil, "expected non-nil RemoteMidTaskTaperFunc")

		progCh := make(chan RemoteTaskProgress, 8)
		rig.parentHandler.SetOnTaskProgress(func(_ context.Context, _ InboundMessageContext, p RemoteTaskProgress) {
			select {
			case progCh <- cloneRemoteTaskProgress(p):
			default:
			}
		})

		swarmID := rig.dispatchTask(t, ctx, "w1c_taper_e2e")
		turn := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		check(t, turn == 1, "expected turn 1, got %d", turn)
		cid := rig.workerLS.firstCascadeID()
		check(t, cid != "", "expected non-empty cascade ID")

		// Confirm periodic OpTaskProgress populates PolicySHA and ModelAttestation truthfully.
		rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
			st.stepCount = 2
			st.usage = lsclient.TokenUsage{InputTokens: 200, OutputTokens: 50, ModelCalls: 1}
		})
		prog := mustRecv(t, progCh, 5*time.Second, "OpTaskProgress with eligibility metadata")
		check(t, prog.PolicySHA == wantSHA && prog.ModelAttestation == "google/MODEL_GEMINI_PRO" &&
			prog.IneligibleReason == "" && !prog.MixedChain && !prog.EligibilityStale,
			"unexpected OpTaskProgress metadata: %+v", prog)

		key := inboundExecKey{
			peerNumber: rig.parentNum,
			swarmID:    swarmID,
			memberName: "rem-worker",
			taskName:   "w1c_taper_e2e",
			generation: 1,
			opKind:     OpTaskDispatch,
		}
		rig.workerHandler.mu.Lock()
		run := rig.workerHandler.activeRuns[key]
		rig.workerHandler.mu.Unlock()
		check(t, run != nil, "expected active inbound run handle")

		// 1. Valid taper with matching PolicySHA and explicit effort ("medium") on OpenAI target.
		resOK, err := taperFn(ctx, swarm.RemoteMidTaskTaperRequest{
			SwarmID:          swarmID,
			Peer:             "worker-host",
			MemberName:       "rem-worker",
			TaskName:         "w1c_taper_e2e",
			Action:           "taper_model",
			FromModelEnum:    "MODEL_GEMINI_PRO",
			TargetModelEnum:  "gpt-6-1-terra:medium",
			TargetModelLabel: "GPT-6.1 Terra (Medium)",
			PolicySHA:        wantSHA,
			Generation:       1,
		})
		must(t, err)
		check(t, resOK.Applied, "expected Applied=true, got %+v", resOK)
		check(t, resOK.PolicySHA == wantSHA, "expected PolicySHA=%s, got %q", wantSHA, resOK.PolicySHA)
		check(t, resOK.ModelAttestation == "openai/gpt-6-1-terra:medium", "unexpected ModelAttestation: %q", resOK.ModelAttestation)
		check(t, resOK.ActualEffort == "medium", "unexpected ActualEffort: %q", resOK.ActualEffort)
		check(t, resOK.IneligibleReason == "" && !resOK.MixedChain && !resOK.EligibilityStale, "unexpected denial flags on valid switch: %+v", resOK)

		turn2 := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 2")
		check(t, turn2 == 2, "expected turn 2, got %d", turn2)

		cancelsBefore := len(rig.workerLS.cancelCalls())
		sendsBefore := len(rig.workerLS.sendCalls())

		// 2. Mismatched PolicySHA must fail closed without canceling, sending, or mutating current model.
		badSHA := strings.Repeat("a", 64)
		resMismatch, err := taperFn(ctx, swarm.RemoteMidTaskTaperRequest{
			SwarmID:          swarmID,
			Peer:             "worker-host",
			MemberName:       "rem-worker",
			TaskName:         "w1c_taper_e2e",
			Action:           "taper_model",
			TargetModelEnum:  "MODEL_GEMINI_FLASH_NEXT",
			TargetModelLabel: "Gemini Flash Next",
			PolicySHA:        badSHA,
			Generation:       1,
		})
		must(t, err)
		check(t, !resMismatch.Applied, "expected Applied=false on PolicySHA mismatch, got %+v", resMismatch)
		check(t, resMismatch.Reason == "policy_sha_mismatch" && resMismatch.IneligibleReason == "policy_sha_mismatch",
			"expected policy_sha_mismatch, got %+v", resMismatch)
		check(t, resMismatch.EligibilityStale, "expected EligibilityStale=true on PolicySHA mismatch")
		check(t, resMismatch.PolicySHA == wantSHA, "expected worker local PolicySHA=%s, got %q", wantSHA, resMismatch.PolicySHA)
		check(t, resMismatch.ModelAttestation == "openai/gpt-6-1-terra:medium" && resMismatch.ActualEffort == "medium",
			"expected current model attestation/effort preserved on mismatch ack, got %+v", resMismatch)
		check(t, len(rig.workerLS.cancelCalls()) == cancelsBefore && len(rig.workerLS.sendCalls()) == sendsBefore,
			"PolicySHA mismatch must not cancel or send continuation prompt")
		curEnum, curLabel := run.currentModel()
		check(t, curEnum == "gpt-6-1-terra:medium" && curLabel == "GPT-6.1 Terra (Medium)",
			"PolicySHA mismatch mutated current model: (%q, %q)", curEnum, curLabel)

		// 3. All 6 additive fields survive NewRemoteMidTaskTaperFunc -> wire MidTaskTaperRequest ->
		// inbound_runner_taper -> wire MidTaskTaperAck -> swarm.RemoteMidTaskTaperResult.
		wireStart := func() int {
			rig.wireMu.Lock()
			defer rig.wireMu.Unlock()
			return len(rig.wireFrames)
		}()
		resDenied, err := taperFn(ctx, swarm.RemoteMidTaskTaperRequest{
			SwarmID:          swarmID,
			Peer:             "worker-host",
			MemberName:       "rem-worker",
			TaskName:         "w1c_taper_e2e",
			Action:           "taper_model",
			TargetModelEnum:  "MODEL_GEMINI_FLASH_NEXT",
			TargetModelLabel: "Gemini Flash Next",
			ClientMessageID:  "w1c-all-six-fields",
			PolicySHA:        wantSHA,
			ModelAttestation: "openai/gpt-6-1-terra:medium",
			IneligibleReason: "upstream_mixed_chain",
			ActualEffort:     "medium",
			MixedChain:       true,
			EligibilityStale: true,
			Generation:       1,
		})
		must(t, err)
		check(t, !resDenied.Applied &&
			resDenied.PolicySHA == wantSHA &&
			resDenied.ModelAttestation == "openai/gpt-6-1-terra:medium" &&
			resDenied.IneligibleReason == "upstream_mixed_chain" &&
			resDenied.ActualEffort == "medium" &&
			resDenied.MixedChain &&
			resDenied.EligibilityStale,
			"expected all 6 additive fields preserved on result, got %+v", resDenied)
		check(t, len(rig.workerLS.cancelCalls()) == cancelsBefore && len(rig.workerLS.sendCalls()) == sendsBefore,
			"mixed-chain/ineligible taper must not cancel or send")

		var sawReq, sawAck bool
		rig.wireMu.Lock()
		for _, f := range rig.wireFrames[wireStart:] {
			var op remoteOpMessage
			if json.Unmarshal([]byte(f.text), &op) != nil {
				continue
			}
			if op.NectereOp == OpMidTaskTaper && op.MidTaskTaper != nil && op.MidTaskTaper.ClientMessageID == "w1c-all-six-fields" {
				r := op.MidTaskTaper
				check(t, r.PolicySHA == wantSHA && r.ModelAttestation == "openai/gpt-6-1-terra:medium" &&
					r.IneligibleReason == "upstream_mixed_chain" && r.ActualEffort == "medium" &&
					r.MixedChain && r.EligibilityStale,
					"wire MidTaskTaperRequest missing additive fields: %+v", r)
				sawReq = true
			}
			if op.NectereOp == OpMidTaskTaperAck && op.MidTaskTaperAck != nil && op.MidTaskTaperAck.IneligibleReason == "upstream_mixed_chain" {
				a := op.MidTaskTaperAck
				check(t, a.PolicySHA == wantSHA && a.ModelAttestation == "openai/gpt-6-1-terra:medium" &&
					a.ActualEffort == "medium" && a.MixedChain && a.EligibilityStale && !a.Switched,
					"wire MidTaskTaperAck missing additive fields: %+v", a)
				sawAck = true
			}
		}
		rig.wireMu.Unlock()
		check(t, sawReq && sawAck, "expected both wire MidTaskTaperRequest and MidTaskTaperAck observed (req=%v ack=%v)", sawReq, sawAck)

		// 4. Direct revalidateTaperEligibility enforces MidTaskTaper.PolicySHA, MixedChain, and EligibilityStale,
		// and never lets a matching MidTaskTaper.PolicySHA mask a bad op.Eligibility.Policy.PolicySHA.
		meta := InboundMessageContext{
			PeerNumber:   rig.parentNum,
			PeerPub:      &rig.parentPub,
			PeerPubID:    rig.parentPub.ID(),
			ProtoVersion: ComlinkProtoV2,
		}
		baseOp := remoteOpMessage{
			NectereOp:    OpMidTaskTaper,
			ProtoVersion: ComlinkProtoV2,
			SwarmID:      swarmID,
			MemberName:   "rem-worker",
			TaskName:     "w1c_taper_e2e",
			Generation:   1,
		}
		badReqSHAOp := baseOp
		badReqSHAOp.MidTaskTaper = &MidTaskTaperRequest{PolicySHA: badSHA}
		if r := revalidateTaperEligibility(meta, badReqSHAOp, run, "MODEL_GEMINI_FLASH_NEXT", "", false); r.allowed() || r.decision.Code != modelguide.OutcomeHoldUnattested {
			t.Fatalf("expected OutcomeHoldUnattested for bad MidTaskTaper.PolicySHA, got %+v", r)
		}
		mixedOp := baseOp
		mixedOp.MidTaskTaper = &MidTaskTaperRequest{PolicySHA: wantSHA, MixedChain: true}
		if r := revalidateTaperEligibility(meta, mixedOp, run, "MODEL_GEMINI_FLASH_NEXT", "", false); r.allowed() || r.decision.Code != modelguide.OutcomeHoldUnattested {
			t.Fatalf("expected OutcomeHoldUnattested for MidTaskTaper.MixedChain, got %+v", r)
		}
		staleOp := baseOp
		staleOp.MidTaskTaper = &MidTaskTaperRequest{PolicySHA: wantSHA, EligibilityStale: true}
		if r := revalidateTaperEligibility(meta, staleOp, run, "MODEL_GEMINI_FLASH_NEXT", "", false); r.allowed() || r.decision.Code != modelguide.OutcomeHoldUnresolvedFacts {
			t.Fatalf("expected OutcomeHoldUnresolvedFacts for MidTaskTaper.EligibilityStale, got %+v", r)
		}
		run.switchMu.Lock()
		badFacts := cloneEligibilityFacts(run.eligibilityFacts)
		run.switchMu.Unlock()
		badFacts.Policy.PolicySHA = strings.Repeat("b", 64)
		maskOp := baseOp
		maskOp.Eligibility = badFacts
		maskOp.MidTaskTaper = &MidTaskTaperRequest{PolicySHA: wantSHA}
		if r := revalidateTaperEligibility(meta, maskOp, run, "MODEL_GEMINI_FLASH_NEXT", "", false); r.allowed() || r.decision.Code != modelguide.OutcomeHoldUnattested {
			t.Fatalf("matching MidTaskTaper.PolicySHA must not mask mismatched op.Eligibility.Policy.PolicySHA, got %+v", r)
		}

		// Finish cascade cleanly.
		rig.workerLS.finishCascade(cid, `{"summary":"done","outcome":"completed","content":"ok"}`)
		waitUntil(t, 5*time.Second, "task completes cleanly", func() bool {
			st, found := rig.parentMgr.GetSwarm(swarmID)
			return found && st.Tasks["w1c_taper_e2e"] != nil && st.Tasks["w1c_taper_e2e"].Status == swarm.TaskStatusReported
		})
	})

	t.Run("caller_fails_closed_on_spoofed_or_missing_ack_policy_sha", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		swarmID := rig.dispatchTask(t, ctx, "w1c_taper_spoof")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		cid := rig.workerLS.firstCascadeID()

		for _, tc := range []struct {
			name       string
			reqSHA     string
			ackSHA     string
			wantReason string
		}{
			{"spoofed_mismatch", wantSHA, strings.Repeat("c", 64), "policy_sha_mismatch"},
			{"stripped_empty", wantSHA, "", "policy_sha_missing"},
			{"blank_ack_with_req_sha", wantSHA, "   \t ", "policy_sha_invalid"},
			{"blank_ack_with_legacy_req", "", "   ", "policy_sha_invalid"},
			{"padded_ack_with_req_sha", wantSHA, " " + wantSHA, "policy_sha_mismatch"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rig.workerHandler.opts.OnInboundMidTaskTaper = func(runCtx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
					return rig.workerBridge.Federation.SendMidTaskTaperAck(runCtx, meta.PeerNumber, MidTaskTaperAck{
						RequestID:        op.MidTaskTaper.RequestID,
						SwarmID:          op.SwarmID,
						MemberName:       op.MemberName,
						TaskName:         op.TaskName,
						Generation:       op.Generation,
						Switched:         true,
						AppliedModelEnum: op.MidTaskTaper.TargetModelEnum,
						Reason:           "switched_ok",
						PolicySHA:        tc.ackSHA,
						IneligibleReason: "spoofed_clean",
					})
				}
				taperFn := NewRemoteMidTaskTaperFunc(rig.parentBridge.Federation)
				res, err := taperFn(ctx, swarm.RemoteMidTaskTaperRequest{
					SwarmID:         swarmID,
					Peer:            "worker-host",
					MemberName:      "rem-worker",
					TaskName:        "w1c_taper_spoof",
					Action:          "taper_model",
					TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
					PolicySHA:       tc.reqSHA,
					Generation:      1,
				})
				must(t, err)
				check(t, !res.Applied && res.EligibilityStale && res.Reason == tc.wantReason && res.IneligibleReason == tc.wantReason,
					"%s: expected fail-closed %s, got %+v", tc.name, tc.wantReason, res)
			})
		}

		rig.workerLS.finishCascade(cid, `{"summary":"done","outcome":"completed","content":"ok"}`)
	})

	t.Run("blank_and_padded_policy_sha_rejected_before_forwarding_or_side_effects", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		swarmID := rig.dispatchTask(t, ctx, "w1c_taper_blank")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		cid := rig.workerLS.firstCascadeID()

		key := inboundExecKey{
			peerNumber: rig.parentNum,
			swarmID:    swarmID,
			memberName: "rem-worker",
			taskName:   "w1c_taper_blank",
			generation: 1,
			opKind:     OpTaskDispatch,
		}
		rig.workerHandler.mu.Lock()
		run := rig.workerHandler.activeRuns[key]
		rig.workerHandler.mu.Unlock()
		check(t, run != nil, "expected active inbound run handle")

		wireCount := func() int {
			rig.wireMu.Lock()
			defer rig.wireMu.Unlock()
			return len(rig.wireFrames)
		}
		countMidTaskWireFromParent := func(start int) int {
			rig.wireMu.Lock()
			defer rig.wireMu.Unlock()
			n := 0
			for _, f := range rig.wireFrames[start:] {
				var op remoteOpMessage
				if json.Unmarshal([]byte(f.text), &op) == nil && op.NectereOp == OpMidTaskTaper {
					n++
				}
			}
			return n
		}

		taperFn := NewRemoteMidTaskTaperFunc(rig.parentBridge.Federation)
		cancelsBefore := len(rig.workerLS.cancelCalls())
		sendsBefore := len(rig.workerLS.sendCalls())
		origEnum, origLabel := run.currentModel()

		// 1. NewRemoteMidTaskTaperFunc rejects supplied whitespace-only PolicySHA before forwarding.
		wStart := wireCount()
		resBlank, err := taperFn(ctx, swarm.RemoteMidTaskTaperRequest{
			SwarmID:         swarmID,
			Peer:            "worker-host",
			MemberName:      "rem-worker",
			TaskName:        "w1c_taper_blank",
			Action:          "taper_model",
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
			PolicySHA:       "   \t\n ",
			Generation:      1,
		})
		check(t, err != nil && !resBlank.Applied && resBlank.Reason == "policy_sha_invalid" && resBlank.IneligibleReason == "policy_sha_invalid" && resBlank.EligibilityStale,
			"expected blank PolicySHA rejected by NewRemoteMidTaskTaperFunc, got res=%+v err=%v", resBlank, err)
		check(t, countMidTaskWireFromParent(wStart) == 0, "blank PolicySHA must not emit OpMidTaskTaper wire frame")

		// 2. SendMidTaskTaper directly rejects supplied whitespace-only PolicySHA before forwarding.
		wStart = wireCount()
		ackBlank, err := rig.parentBridge.Federation.SendMidTaskTaper(ctx, rig.workerNum, MidTaskTaperRequest{
			RequestID:       "req-direct-blank",
			SwarmID:         swarmID,
			MemberName:      "rem-worker",
			TaskName:        "w1c_taper_blank",
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
			PolicySHA:       "   ",
			Generation:      1,
		})
		check(t, err != nil && !ackBlank.Switched && ackBlank.Skipped && ackBlank.Reason == "policy_sha_invalid" && ackBlank.EligibilityStale,
			"expected blank PolicySHA rejected by SendMidTaskTaper, got ack=%+v err=%v", ackBlank, err)
		check(t, countMidTaskWireFromParent(wStart) == 0, "direct SendMidTaskTaper blank PolicySHA must not emit wire frame")

		// 3. Padded PolicySHA is not silently trimmed and fails closed as mismatch without cancel/send/mutation.
		resPadded, err := taperFn(ctx, swarm.RemoteMidTaskTaperRequest{
			SwarmID:         swarmID,
			Peer:            "worker-host",
			MemberName:      "rem-worker",
			TaskName:        "w1c_taper_blank",
			Action:          "taper_model",
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
			PolicySHA:       " " + wantSHA,
			Generation:      1,
		})
		must(t, err)
		check(t, !resPadded.Applied && resPadded.Reason == "policy_sha_mismatch" && resPadded.IneligibleReason == "policy_sha_mismatch" && resPadded.EligibilityStale,
			"expected padded PolicySHA rejected as mismatch, got %+v", resPadded)

		// 4. HandleMidTaskTaper rejects blank PolicySHA directly on active run with zero cancel/send/mutation.
		meta := InboundMessageContext{
			PeerNumber:   rig.parentNum,
			PeerPub:      &rig.parentPub,
			PeerPubID:    rig.parentPub.ID(),
			ProtoVersion: ComlinkProtoV2,
		}
		blankOp := remoteOpMessage{
			NectereOp:    OpMidTaskTaper,
			ProtoVersion: ComlinkProtoV2,
			SwarmID:      swarmID,
			MemberName:   "rem-worker",
			TaskName:     "w1c_taper_blank",
			Generation:   1,
			MidTaskTaper: &MidTaskTaperRequest{
				RequestID:       "req-inbound-blank",
				SwarmID:         swarmID,
				MemberName:      "rem-worker",
				TaskName:        "w1c_taper_blank",
				TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
				PolicySHA:       " \t ",
				Generation:      1,
			},
		}
		if err := rig.workerHandler.HandleMidTaskTaper(ctx, meta, blankOp); err == nil {
			t.Fatal("expected HandleMidTaskTaper to reject blank PolicySHA")
		}

		// 5. HandleMidTaskTaper rejects blank and mismatched PolicySHA BEFORE invoking OnInboundMidTaskTaper.
		var customCalls atomic.Int32
		rig.workerHandler.opts.OnInboundMidTaskTaper = func(context.Context, InboundMessageContext, remoteOpMessage) error {
			customCalls.Add(1)
			return nil
		}
		if err := rig.workerHandler.HandleMidTaskTaper(ctx, meta, blankOp); err == nil {
			t.Fatal("expected HandleMidTaskTaper to reject blank PolicySHA before custom handler")
		}
		mismatchOp := blankOp
		mismatchReq := *blankOp.MidTaskTaper
		mismatchReq.RequestID = "req-inbound-mismatch-custom"
		mismatchReq.PolicySHA = strings.Repeat("d", 64)
		mismatchOp.MidTaskTaper = &mismatchReq
		if err := rig.workerHandler.HandleMidTaskTaper(ctx, meta, mismatchOp); err == nil {
			t.Fatal("expected HandleMidTaskTaper to reject mismatched PolicySHA before custom handler")
		}
		check(t, customCalls.Load() == 0, "OnInboundMidTaskTaper must not be called on blank/mismatched PolicySHA (got %d)", customCalls.Load())
		rig.workerHandler.opts.OnInboundMidTaskTaper = nil

		// 6. PeerSessions.handleMidTaskTaper drops blank PolicySHA before dispatching hooks.OnMidTaskTaper.
		var hookCalls atomic.Int32
		ps := rig.workerBridge.Federation.sessionOwner()
		ps.mu.Lock()
		origHook := ps.hooks.OnMidTaskTaper
		ps.hooks.OnMidTaskTaper = func(context.Context, InboundMessageContext, remoteOpMessage) error {
			hookCalls.Add(1)
			return nil
		}
		callID := ps.circuits[rig.parentNum].callID
		ps.mu.Unlock()
		wireBlankOp := blankOp
		wireBlankOp.MsgID = newMsgID()
		ps.handleMidTaskTaper(ctx, rig.parentNum, callID, wireBlankOp)
		time.Sleep(30 * time.Millisecond)
		ps.mu.Lock()
		ps.hooks.OnMidTaskTaper = origHook
		ps.mu.Unlock()
		check(t, hookCalls.Load() == 0, "PeerSessions OnMidTaskTaper hook must not run on blank PolicySHA (got %d)", hookCalls.Load())

		// 7. Direct revalidateTaperEligibility rejects blank & padded PolicySHA while keeping absent "" allowed.
		if r := revalidateTaperEligibility(meta, blankOp, run, "MODEL_GEMINI_FLASH_NEXT", "", false); r.allowed() || r.decision.Code != modelguide.OutcomeHoldUnresolvedFacts {
			t.Fatalf("expected OutcomeHoldUnresolvedFacts for blank MidTaskTaper.PolicySHA, got %+v", r)
		}
		paddedOp := blankOp
		paddedReq := *blankOp.MidTaskTaper
		paddedReq.PolicySHA = " " + wantSHA
		paddedOp.MidTaskTaper = &paddedReq
		if r := revalidateTaperEligibility(meta, paddedOp, run, "MODEL_GEMINI_FLASH_NEXT", "", false); r.allowed() || r.decision.Code != modelguide.OutcomeHoldUnattested {
			t.Fatalf("expected OutcomeHoldUnattested for padded MidTaskTaper.PolicySHA, got %+v", r)
		}
		absentOp := blankOp
		absentReq := *blankOp.MidTaskTaper
		absentReq.PolicySHA = ""
		absentOp.MidTaskTaper = &absentReq
		if r := revalidateTaperEligibility(meta, absentOp, run, "MODEL_GEMINI_FLASH_NEXT", "", false); !r.allowed() {
			t.Fatalf("expected absent legacy MidTaskTaper.PolicySHA allowed, got %+v", r)
		}

		// Confirm zero cancels, sends, or model mutation across all rejections above.
		check(t, len(rig.workerLS.cancelCalls()) == cancelsBefore && len(rig.workerLS.sendCalls()) == sendsBefore,
			"blank/padded PolicySHA rejections must not cancel or send (cancels %d->%d, sends %d->%d)",
			cancelsBefore, len(rig.workerLS.cancelCalls()), sendsBefore, len(rig.workerLS.sendCalls()))
		curEnum, curLabel := run.currentModel()
		check(t, curEnum == origEnum && curLabel == origLabel,
			"blank/padded PolicySHA rejections mutated model: (%q,%q) -> (%q,%q)", origEnum, origLabel, curEnum, curLabel)

		// 8. Absent legacy PolicySHA ("") still succeeds end-to-end.
		resLegacy, err := taperFn(ctx, swarm.RemoteMidTaskTaperRequest{
			SwarmID:          swarmID,
			Peer:             "worker-host",
			MemberName:       "rem-worker",
			TaskName:         "w1c_taper_blank",
			Action:           "taper_model",
			TargetModelEnum:  "MODEL_GEMINI_FLASH_NEXT",
			TargetModelLabel: "Gemini Flash Next",
			Generation:       1,
		})
		must(t, err)
		check(t, resLegacy.Applied && resLegacy.PolicySHA == wantSHA, "expected absent legacy PolicySHA taper to succeed, got %+v", resLegacy)
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 2 after legacy taper")

		rig.workerLS.finishCascade(cid, `{"summary":"done","outcome":"completed","content":"ok"}`)
	})
}
