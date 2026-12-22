package server

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func loadAuthorityIdentitiesFromVault(t *testing.T, dataDir, swarmID string, members []string) (map[string]nex.Identity, map[string]nex.Public, map[string]nex.Identity) {
	t.Helper()
	key, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dataDir, "vault.key"))
	if err != nil {
		t.Fatalf("LoadOrCreateVaultKey: %v", err)
	}
	vault, err := swarm.OpenKeyVault(filepath.Join(dataDir, "swarms", swarmID, "vault.enc"), swarmID, key)
	if err != nil {
		t.Fatalf("OpenKeyVault(%s): %v", swarmID, err)
	}
	byName := make(map[string]nex.Identity, len(members))
	pubs := make(map[string]nex.Public, len(members))
	byID := make(map[string]nex.Identity, len(members))
	for _, m := range members {
		id, pub, ok, err := vault.Identity(m)
		if err != nil || !ok {
			t.Fatalf("vault.Identity(%s) ok=%v err=%v", m, ok, err)
		}
		byName[m] = id
		pubs[m] = pub
		byID[pub.ID()] = id
	}
	return byName, pubs, byID
}

func execHeaders(tok string) map[string]string {
	return map[string]string{
		"Authorization":          "Bearer " + tok,
		execauth.HeaderExecToken: tok,
	}
}

func doExecJSON(t *testing.T, h http.Handler, method, path, tok string, body, dst any) int {
	t.Helper()
	code, raw := doReqWithHeaders(t, h, method, path, body, execHeaders(tok))
	if dst != nil && len(raw) > 0 {
		_ = json.Unmarshal(raw, dst)
	}
	return code
}

func setupBFTTestSwarm(t *testing.T, hmacKey string) (*serverTestHarness, *execauth.Issuer, string, map[string]string, map[string]nex.Identity, map[string]nex.Identity) {
	t.Helper()
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("execauth.NewIssuer: %v", err)
	}
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-bft-authority-routes"
		c.HMACKey = hmacKey
		c.LS = &tkStubLS{idle: true}
	})
	h.Swarms.SetExecAuthIssuer(iss)

	coordConv := "conv-bft-coord"
	authMembers := []string{swarm.RoleCoordinator, "auth1", "auth2", "auth3"}
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "BFT Authority RPC Swarm",
		GoalPurpose:       "Verify member-scoped fail-closed BFT/Raft authority HTTP endpoints",
		CoordinatorConvID: coordConv,
		ProtocolVersion:   swarm.ProtocolVersionV3,
		ConsensusMode:     "bft",
		AuthorityMembers:  authMembers,
	})
	tryV(h.Swarms.SpawnMembersMixed(context.Background(), swarm.SpawnMembersMixedRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Members: []swarm.SpawnMemberRequest{
			{Name: "auth1", Role: swarm.RoleOperator, Model: "flash-next", Brief: "Authority 1", StartParked: true},
			{Name: "auth2", Role: swarm.RoleOperator, Model: "flash-next", Brief: "Authority 2", StartParked: true},
			{Name: "auth3", Role: swarm.RoleOperator, Model: "flash-next", Brief: "Authority 3", StartParked: true},
			{Name: "w1", Role: swarm.RoleWorker, Model: "flash-next", Brief: "Worker 1", StartParked: true},
			{Name: "v1", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "Verifier 1", StartParked: true},
			{Name: "v2", Role: swarm.RoleVerifier, Model: "flash-next", Brief: "Verifier 2", StartParked: true},
		},
	}))(t, "SpawnMembersMixed")

	curSnap, ok := h.Swarms.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatalf("GetSwarm(%s) failed", snap.SwarmID)
	}
	tokens := make(map[string]string, len(curSnap.Members))
	for name := range curSnap.Members {
		tokens[name] = mintExecTokenForTestMember(t, iss, curSnap, name)
	}
	byName, _, byID := loadAuthorityIdentitiesFromVault(t, h.DataDir, snap.SwarmID, authMembers)
	return h, iss, snap.SwarmID, tokens, byName, byID
}

func makeAuthoritySignersMap(t *testing.T, h *serverTestHarness, sid string, idsByName map[string]nex.Identity, quorumMembers []string) (nex.AuthorityClusterConfig, map[string]*nex.AuthoritySigner) {
	t.Helper()
	st, err := h.Swarms.SwarmAuthorityClusterStatus(sid, false)
	if err != nil {
		t.Fatalf("SwarmAuthorityClusterStatus: %v", err)
	}
	cfg := nex.AuthorityClusterConfig{
		ClusterID:   st.ClusterID,
		Mode:        st.Mode,
		Authorities: st.Authorities.Clone(),
		InitialView: st.View,
	}
	out := make(map[string]*nex.AuthoritySigner, len(quorumMembers))
	for _, mn := range quorumMembers {
		id := idsByName[mn]
		s, err := h.Swarms.V3AuthorityLogs().NewAuthoritySigner(st.ClusterID, id)
		if err != nil {
			t.Fatalf("NewAuthoritySigner(%s): %v", mn, err)
		}
		out[mn] = s
	}
	return cfg, out
}

func TestAuthorityRoutes_IsExecAllowedHTTPRequest(t *testing.T) {
	t.Parallel()
	const sid = "swm-bound-1"
	const other = "swm-other-2"

	cases := []struct {
		method, path, bound string
		want                bool
	}{
		{http.MethodGet, "/api/health", sid, true},
		{http.MethodPost, "/api/health", sid, false},
		{http.MethodGet, "/api/swarms/" + sid, sid, true},
		{http.MethodPost, "/api/swarms/" + sid, sid, false},
		{http.MethodGet, "/api/swarms/" + sid + "/authority/status", sid, true},
		{http.MethodPost, "/api/swarms/" + sid + "/authority/proposal", sid, true},
		{http.MethodPost, "/api/swarms/" + sid + "/authority/vote", sid, true},
		{http.MethodPost, "/api/swarms/" + sid + "/authority/view-change", sid, true},
		{http.MethodPost, "/api/swarms/" + sid + "/authority/checkpoint", sid, true},
		{http.MethodPost, "/api/swarms/" + sid + "/authority/status", sid, false},
		{http.MethodGet, "/api/swarms/" + sid + "/authority/proposal", sid, false},
		{http.MethodGet, "/api/swarms/" + sid + "/authority/vote", sid, false},
		{http.MethodGet, "/api/swarms/" + sid + "/authority/view-change", sid, false},
		{http.MethodGet, "/api/swarms/" + sid + "/authority/checkpoint", sid, false},
		{http.MethodDelete, "/api/swarms/" + sid + "/authority/status", sid, false},
		{http.MethodPost, "/api/swarms/" + sid + "/authority/unknown", sid, false},
		{http.MethodGet, "/api/swarms/" + sid + "/authority/", sid, false},
		{http.MethodGet, "/api/swarms/" + other + "/authority/status", sid, false},
		{http.MethodPost, "/api/swarms/" + other + "/authority/proposal", sid, false},
		{http.MethodPost, "/api/swarms/" + other + "/authority/vote", sid, false},
		{http.MethodPost, "/api/swarms/" + other + "/authority/view-change", sid, false},
		{http.MethodPost, "/api/swarms/" + other + "/authority/checkpoint", sid, false},
		{http.MethodPost, "/api/swarms/" + sid + "/verify", sid, false},
		{http.MethodPost, "/api/swarms/" + sid + "/finish", sid, false},
		{http.MethodGet, "/api/swarms/" + sid + "/authority/status", "", false},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		if got := isExecAllowedHTTPRequest(req, tc.bound); got != tc.want {
			t.Errorf("isExecAllowedHTTPRequest(%s %s, %q) = %v, want %v", tc.method, tc.path, tc.bound, got, tc.want)
		}
	}
	if isExecAllowedHTTPRequest(nil, sid) {
		t.Fatal("expected nil request to be rejected")
	}
}

func TestAuthorityRoutes_AuthAndForbiddenMatrix(t *testing.T) {
	t.Parallel()
	hmacKey := "test-hmac-key-authority-matrix-32b!"
	h, iss, sidA, tokensA, _, _ := setupBFTTestSwarm(t, hmacKey)

	// Create a second BFT swarm (swarm B) and a ConsensusModeSingle swarm (swarm C).
	snapB := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Swarm B",
		GoalPurpose:       "Cross-swarm isolation target",
		CoordinatorConvID: "conv-bft-coord-b",
		ProtocolVersion:   swarm.ProtocolVersionV3,
		ConsensusMode:     "bft",
		AuthorityMembers:  []string{swarm.RoleCoordinator, "b_auth1", "b_auth2", "b_auth3"},
	})
	tryV(h.Swarms.SpawnMembersMixed(context.Background(), swarm.SpawnMembersMixedRequest{
		SwarmID:      snapB.SwarmID,
		CallerConvID: "conv-bft-coord-b",
		Members: []swarm.SpawnMemberRequest{
			{Name: "b_auth1", Role: swarm.RoleOperator, Brief: "B1", StartParked: true},
			{Name: "b_auth2", Role: swarm.RoleOperator, Brief: "B2", StartParked: true},
			{Name: "b_auth3", Role: swarm.RoleOperator, Brief: "B3", StartParked: true},
		},
	}))(t, "SpawnMembersMixed(B)")
	curB, _ := h.Swarms.GetSwarm(snapB.SwarmID)
	tokBAuth1 := mintExecTokenForTestMember(t, iss, curB, "b_auth1")

	snapSingle := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Single Swarm C",
		GoalPurpose:       "No authority cluster",
		CoordinatorConvID: "conv-single-coord-c",
	})
	mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: snapSingle.SwarmID, CallerConvID: "conv-single-coord-c", Name: "c_w1", Role: swarm.RoleWorker, Brief: "W1", StartParked: true,
	})
	curSingle, _ := h.Swarms.GetSwarm(snapSingle.SwarmID)
	tokSingleW1 := mintExecTokenForTestMember(t, iss, curSingle, "c_w1")

	routes := []struct {
		method, suffix string
		body           any
	}{
		{http.MethodGet, "/authority/status", nil},
		{http.MethodPost, "/authority/proposal", map[string]any{"action": "next_locked"}},
		{http.MethodPost, "/authority/vote", map[string]any{"action": "vote"}},
		{http.MethodPost, "/authority/view-change", map[string]any{"advance": true}},
		{http.MethodPost, "/authority/checkpoint", map[string]any{"kind": "certified"}},
	}

	// 1. Unauthenticated -> 401 on all 5 routes.
	for _, rt := range routes {
		if code, _ := doReqWithHeaders(t, h.Handler, rt.method, "/api/swarms/"+sidA+rt.suffix, rt.body, nil); code != http.StatusUnauthorized {
			t.Fatalf("unauthenticated %s %s = %d, want 401", rt.method, rt.suffix, code)
		}
	}

	// 2. Non-authority members (worker w1, verifier v1) in swarm A -> 403 on all 5 routes.
	for _, nonAuth := range []string{"w1", "v1"} {
		for _, rt := range routes {
			if code := doExecJSON(t, h.Handler, rt.method, "/api/swarms/"+sidA+rt.suffix, tokensA[nonAuth], rt.body, nil); code != http.StatusForbidden {
				t.Fatalf("non-authority %s %s %s = %d, want 403", nonAuth, rt.method, rt.suffix, code)
			}
		}
	}

	// 3. Cross-swarm authority token (b_auth1 from swarm B) -> 403 on all 5 routes of swarm A.
	for _, rt := range routes {
		if code := doExecJSON(t, h.Handler, rt.method, "/api/swarms/"+sidA+rt.suffix, tokBAuth1, rt.body, nil); code != http.StatusForbidden {
			t.Fatalf("cross-swarm b_auth1 %s %s = %d, want 403", rt.method, rt.suffix, code)
		}
	}

	// 4. Authority member auth1 calling wrong-method or unregistered routes is rejected (405 / 404 / 403),
	// and non-authority routes (/verify, /finish, /tasks/*/skip) return 403 Forbidden.
	for _, wm := range []struct{ method, path string }{
		{http.MethodPost, "/api/swarms/" + sidA + "/authority/status"},
		{http.MethodGet, "/api/swarms/" + sidA + "/authority/proposal"},
		{http.MethodPost, "/api/swarms/" + sidA + "/authority/other"},
	} {
		if code := doExecJSON(t, h.Handler, wm.method, wm.path, tokensA["auth1"], map[string]any{}, nil); code != http.StatusMethodNotAllowed && code != http.StatusNotFound && code != http.StatusForbidden {
			t.Fatalf("auth1 disallowed %s %s = %d, want 405, 404, or 403", wm.method, wm.path, code)
		}
	}
	for _, d := range []struct{ method, path string }{
		{http.MethodPost, "/api/swarms/" + sidA + "/verify"},
		{http.MethodPost, "/api/swarms/" + sidA + "/finish"},
		{http.MethodPost, "/api/swarms/" + sidA + "/tasks/t1/skip"},
	} {
		if code := doExecJSON(t, h.Handler, d.method, d.path, tokensA["auth1"], map[string]any{}, nil); code != http.StatusForbidden {
			t.Fatalf("auth1 disallowed %s %s = %d, want 403", d.method, d.path, code)
		}
	}

	// 5. ConsensusModeSingle swarm exec caller -> 403 fail-closed.
	if code := doExecJSON(t, h.Handler, http.MethodGet, "/api/swarms/"+snapSingle.SwarmID+"/authority/status", tokSingleW1, nil, nil); code != http.StatusForbidden {
		t.Fatalf("single-mode swarm exec /authority/status = %d, want 403", code)
	}

	// 6. Conflicting X-Sidecar-Token + X-Nectere-Exec-Token -> 403.
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodGet, "/api/swarms/"+sidA+"/authority/status", nil, map[string]string{
		"X-Sidecar-Token":        h.Token,
		execauth.HeaderExecToken: tokensA["w1"],
	}); code != http.StatusForbidden {
		t.Fatalf("mixed sidecar+exec header = %d, want 403", code)
	}

	// 7. Killed authority member -> 401 unauthorized.
	tryV(h.Swarms.KillMember(context.Background(), sidA, "conv-bft-coord", "auth3", true))(t, "KillMember(auth3)")
	if code := doExecJSON(t, h.Handler, http.MethodGet, "/api/swarms/"+sidA+"/authority/status", tokensA["auth3"], nil, nil); code != http.StatusUnauthorized {
		t.Fatalf("killed authority auth3 /authority/status = %d, want 401", code)
	}

	// 8. Nil Swarms manager -> 503.
	hNil := newServerTestHarness(t, false, func(c *Config) { c.Token = "tok-nil-swarms"; c.LS = nil })
	if code := hNil.recJSON(t, http.MethodGet, "/api/swarms/any/authority/status", nil, nil); code != http.StatusServiceUnavailable {
		t.Fatalf("nil Swarms = %d, want 503", code)
	}
}

func TestAuthorityRoutes_AuthorizedBFTFlow_ProposalVoteViewChangeEquivocation(t *testing.T) {
	t.Parallel()
	hmacKey := "test-hmac-key-authority-flow-32b!!"
	h, _, sid, tokens, idsByName, idsByPub := setupBFTTestSwarm(t, hmacKey)
	allAuthNames := []string{swarm.RoleCoordinator, "auth1", "auth2", "auth3"}
	_, signers := makeAuthoritySignersMap(t, h, sid, idsByName, allAuthNames)

	signerForPub := func(pubID string) *nex.AuthoritySigner {
		for _, s := range signers {
			if s.AuthorityID() == pubID {
				return s
			}
		}
		t.Fatalf("no signer for pubID %q", pubID)
		return nil
	}

	// 1. Authorized GET /authority/status via auth1 exec token.
	var st0 authorityStatusResp
	if code := doExecJSON(t, h.Handler, http.MethodGet, "/api/swarms/"+sid+"/authority/status", tokens["auth1"], nil, &st0); code != http.StatusOK {
		t.Fatalf("GET /authority/status = %d, want 200", code)
	}
	if st0.SwarmID != sid || st0.ConsensusMode != swarm.ConsensusModeBFT || st0.QuorumSize != 3 ||
		len(st0.AuthorityMembers) != 4 || st0.EpochHeight != 0 || st0.CurrentView != 0 || st0.Leader == nil {
		t.Fatalf("unexpected initial authority status: %+v", st0)
	}

	// 2. Request unsigned proposal template (action="next") with a CheckpointPayload.
	cpPayload := nex.CheckpointPayload{
		Domain: nex.CheckpointGoal,
		Entries: []nex.StateRootEntry{{
			Domain:   nex.CheckpointGoal,
			ObjectID: nex.AnchorObjectID(nex.CheckpointGoal, "goal-bft-1"),
			Head:     nex.Hash("head-bft-1"),
		}},
		SummaryHash: nex.Hash("sum-bft-1"),
	}
	var propNextResp authorityProposalResp
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/proposal", tokens["auth1"], map[string]any{
		"action":     "next",
		"checkpoint": cpPayload,
		"view":       0,
	}, &propNextResp); code != http.StatusOK || !propNextResp.OK || propNextResp.Proposal == nil {
		t.Fatalf("POST /proposal(next) code=%d resp=%+v", code, propNextResp)
	}

	// Leader signs proposal locally and submits (action="submit").
	signedProp0, err := signerForPub(propNextResp.Proposal.ProposerID).SignProposal(*propNextResp.Proposal)
	if err != nil {
		t.Fatalf("SignProposal(view 0): %v", err)
	}
	var propSubResp authorityProposalResp
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/proposal", tokens["auth1"], map[string]any{
		"action":   "submit",
		"proposal": signedProp0,
	}, &propSubResp); code != http.StatusOK || !propSubResp.OK {
		t.Fatalf("POST /proposal(submit) code=%d resp=%+v", code, propSubResp)
	}

	var stPending authorityStatusResp
	if code := doExecJSON(t, h.Handler, http.MethodGet, "/api/swarms/"+sid+"/authority/status", tokens["auth2"], nil, &stPending); code != http.StatusOK || stPending.PendingProposal == nil {
		t.Fatalf("expected pending_proposal in /status: code=%d st=%+v", code, stPending)
	}

	// 3. Submit 3 PhasePrepare votes -> PrepareQC formed and locked!
	voters := []string{swarm.RoleCoordinator, "auth1", "auth2"}
	var prepQC *nex.QuorumCertificate
	for idx, vn := range voters {
		pv, err := signers[vn].VotePrepare(signedProp0)
		if err != nil {
			t.Fatalf("VotePrepare(%s): %v", vn, err)
		}
		tok := tokens[vn]
		if tok == "" || vn == swarm.RoleCoordinator {
			tok = tokens["auth1"]
		}
		var vResp authorityVoteResp
		if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/vote", tok, map[string]any{
			"action": "vote",
			"vote":   pv,
		}, &vResp); code != http.StatusOK || !vResp.OK || vResp.Committed {
			t.Fatalf("POST /vote prepare[%d] code=%d resp=%+v", idx, code, vResp)
		}
		if idx < 2 && vResp.QC != nil {
			t.Fatalf("unexpected PrepareQC before quorum at idx=%d", idx)
		}
		if idx == 2 {
			if vResp.QC == nil || vResp.QC.Phase != nex.PhasePrepare {
				t.Fatalf("expected PrepareQC on 3rd vote, got %+v", vResp.QC)
			}
			prepQC = vResp.QC
		}
	}

	var stPrep authorityStatusResp
	if code := doExecJSON(t, h.Handler, http.MethodGet, "/api/swarms/"+sid+"/authority/status", tokens["auth1"], nil, &stPrep); code != http.StatusOK ||
		stPrep.PendingPrepareQC == nil || stPrep.LockedQC == nil {
		t.Fatalf("expected pending_prepare_qc and locked_qc in /status: code=%d st=%+v", code, stPrep)
	}

	// 4. Test incremental quorum view-change (view 0 -> view 1) carrying LockedQC.
	for idx, vn := range voters {
		vc, err := signers[vn].SignViewChange(1)
		if err != nil {
			t.Fatalf("SignViewChange(%s): %v", vn, err)
		}
		tok := tokens[vn]
		if vn == swarm.RoleCoordinator {
			tok = tokens["auth1"]
		}
		var vcResp authorityViewChangeResp
		if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/view-change", tok, map[string]any{
			"vote":    vc,
			"advance": true,
		}, &vcResp); code != http.StatusOK || !vcResp.OK {
			t.Fatalf("POST /view-change[%d] code=%d resp=%+v", idx, code, vcResp)
		}
		if idx < 2 && vcResp.Advanced {
			t.Fatalf("expected advanced=false before quorum at idx=%d", idx)
		}
		if idx == 2 {
			if !vcResp.Advanced || vcResp.NewView != 1 || vcResp.LockedQC == nil {
				t.Fatalf("expected advanced=true new_view=1 with locked_qc on quorum, got %+v", vcResp)
			}
		}
	}

	// Conflicting proposal in view 1 must be rejected (409 ErrSafetyLockViolation).
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/proposal", tokens["auth1"], map[string]any{
		"action":       "next",
		"state_root":   nex.Hash("conflicting-state"),
		"payload_hash": nex.Hash("conflicting-payload"),
		"view":         1,
	}, nil); code != http.StatusConflict {
		t.Fatalf("conflicting locked proposal = %d, want 409 Conflict", code)
	}

	// Re-propose locked value via action="next_locked" in view 1.
	var lockedResp authorityProposalResp
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/proposal", tokens["auth1"], map[string]any{
		"action": "next_locked",
		"view":   1,
	}, &lockedResp); code != http.StatusOK || !lockedResp.OK || lockedResp.Proposal == nil || lockedResp.Proposal.JustifyQC == nil {
		t.Fatalf("POST /proposal(next_locked) code=%d resp=%+v", code, lockedResp)
	}
	lockedProp1, err := signerForPub(lockedResp.Proposal.ProposerID).SignProposal(*lockedResp.Proposal)
	if err != nil {
		t.Fatalf("SignProposal(locked view 1): %v", err)
	}
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/proposal", tokens["auth2"], map[string]any{
		"action":   "submit",
		"proposal": lockedProp1,
	}, nil); code != http.StatusOK {
		t.Fatalf("POST /proposal(submit locked) = %d, want 200", code)
	}

	// 5. Equivocation attempt in view 1 -> 409 Conflict and recorded in equivocations.
	badTmpl := *lockedResp.Proposal
	badTmpl.JustifyQC = nil
	badTmpl.StateRoot = nex.Hash("equivocating-state")
	badTmpl.PayloadHash = nex.Hash("equivocating-payload")
	badProp, err := nex.SignConsensusProposal(idsByPub[badTmpl.ProposerID].Signing, badTmpl)
	if err != nil {
		t.Fatalf("SignConsensusProposal(equivocating): %v", err)
	}
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/proposal", tokens["auth1"], map[string]any{
		"action":   "submit",
		"proposal": badProp,
	}, nil); code != http.StatusConflict {
		t.Fatalf("equivocating proposal = %d, want 409 Conflict", code)
	}
	var stEq authorityStatusResp
	if code := doExecJSON(t, h.Handler, http.MethodGet, "/api/swarms/"+sid+"/authority/status", tokens["auth3"], nil, &stEq); code != http.StatusOK || len(stEq.Equivocations) == 0 {
		t.Fatalf("expected equivocation evidence recorded in /status: code=%d eqs=%d", code, len(stEq.Equivocations))
	}

	// 6. Complete view-1 PhasePrepare + PhaseCommit votes to finalize EpochCommit height=1.
	var prepQC1 *nex.QuorumCertificate
	for idx, vn := range voters {
		pv, err := signers[vn].VotePrepare(lockedProp1)
		if err != nil {
			t.Fatalf("VotePrepare(view 1, %s): %v", vn, err)
		}
		var vResp authorityVoteResp
		if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/vote", tokens["auth1"], map[string]any{
			"action": "vote",
			"vote":   pv,
		}, &vResp); code != http.StatusOK || !vResp.OK {
			t.Fatalf("POST /vote view-1 prepare[%d] code=%d resp=%+v", idx, code, vResp)
		}
		if idx == 2 {
			prepQC1 = vResp.QC
		}
	}
	if prepQC1 == nil || prepQC1.View != 1 || prepQC.View != 0 {
		t.Fatalf("unexpected PrepareQC views: v0=%+v v1=%+v", prepQC, prepQC1)
	}

	var committedResp authorityVoteResp
	for idx, vn := range voters {
		cv, err := signers[vn].VoteCommit(*prepQC1)
		if err != nil {
			t.Fatalf("VoteCommit(view 1, %s): %v", vn, err)
		}
		var vResp authorityVoteResp
		if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/vote", tokens["auth2"], map[string]any{
			"action": "vote",
			"vote":   cv,
		}, &vResp); code != http.StatusOK || !vResp.OK {
			t.Fatalf("POST /vote view-1 commit[%d] code=%d resp=%+v", idx, code, vResp)
		}
		committedResp = vResp
	}
	if !committedResp.Committed || committedResp.EpochCommit == nil || committedResp.EpochCommit.Height != 1 {
		t.Fatalf("expected EpochCommit height=1, got %+v", committedResp)
	}

	var stFinal authorityStatusResp
	if code := doExecJSON(t, h.Handler, http.MethodGet, "/api/swarms/"+sid+"/authority/status", tokens["auth1"], nil, &stFinal); code != http.StatusOK ||
		stFinal.EpochHeight != 1 || stFinal.EpochHead != committedResp.EpochCommit.CommitHash ||
		stFinal.LockedQC != nil || stFinal.PendingProposal != nil || stFinal.PendingPrepareQC != nil {
		t.Fatalf("unexpected final authority status: code=%d st=%+v", code, stFinal)
	}
}

func buildTestCertifiedCheckpoint(
	t *testing.T,
	st *swarm.V3AuthorityClusterStatus,
	prevCheckpoints []nex.CertifiedCheckpoint,
	signers map[string]ed25519.PrivateKey,
	payload nex.CheckpointPayload,
	ts time.Time,
) nex.CertifiedCheckpoint {
	t.Helper()
	cluster, err := nex.NewAuthorityCluster(nex.AuthorityClusterConfig{
		ClusterID:   st.ClusterID,
		Mode:        st.Mode,
		Authorities: st.Authorities.Clone(),
	})
	if err != nil {
		t.Fatalf("NewAuthorityCluster: %v", err)
	}
	authLog, err := nex.NewReplicatedAuthorityLog(cluster)
	if err != nil {
		t.Fatalf("NewReplicatedAuthorityLog: %v", err)
	}
	for _, prev := range prevCheckpoints {
		if err := authLog.ApplyCertifiedCheckpoint(prev); err != nil {
			t.Fatalf("ApplyCertifiedCheckpoint(prev h=%d): %v", prev.Commit.Height, err)
		}
	}
	cp, err := authLog.CommitCheckpoint(payload, signers, ts)
	if err != nil {
		t.Fatalf("CommitCheckpoint: %v", err)
	}
	return cp
}

func TestAuthorityRoutes_CertifiedAndStreamingCheckpoints(t *testing.T) {
	t.Parallel()
	hmacKey := "test-hmac-key-checkpoint-routes-32!"
	h, _, sid, tokens, idsByName, _ := setupBFTTestSwarm(t, hmacKey)
	allAuthNames := []string{swarm.RoleCoordinator, "auth1", "auth2", "auth3"}
	authStatus, err := h.Swarms.SwarmAuthorityClusterStatus(sid, false)
	if err != nil {
		t.Fatalf("SwarmAuthorityClusterStatus: %v", err)
	}

	// Key by Public.ID() (which matches AuthorityMember.ID).
	byPubID := make(map[string]ed25519.PrivateKey, len(allAuthNames))
	for _, mn := range allAuthNames {
		pub, err := idsByName[mn].Public()
		if err != nil {
			t.Fatalf("Public(%s): %v", mn, err)
		}
		byPubID[pub.ID()] = idsByName[mn].Signing
	}

	baseTS := time.Date(2026, 12, 11, 23, 0, 0, 0, time.UTC)

	// 1. Certified checkpoint (height 1) via POST /authority/checkpoint kind="certified".
	cp1 := buildTestCertifiedCheckpoint(t, authStatus, nil, byPubID, nex.CheckpointPayload{
		Domain: nex.CheckpointGoal,
		Entries: []nex.StateRootEntry{{
			Domain:   nex.CheckpointGoal,
			ObjectID: nex.AnchorObjectID(nex.CheckpointGoal, "goal-cert-1"),
			Head:     nex.Hash("cert-head-1"),
		}},
		SummaryHash: nex.Hash("cert-sum-1"),
	}, baseTS)
	var cpResp1 authorityCheckpointResp
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/checkpoint", tokens["auth1"], map[string]any{
		"kind":       "certified",
		"checkpoint": cp1,
	}, &cpResp1); code != http.StatusOK || !cpResp1.OK || cpResp1.EpochHeight != 1 || cpResp1.StateRoot == "" {
		t.Fatalf("POST /checkpoint(certified) code=%d resp=%+v", code, cpResp1)
	}

	// Tampered checkpoint must be rejected (409 Conflict).
	badCP := cp1
	badCP.Payload.SummaryHash = nex.Hash("tampered")
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/checkpoint", tokens["auth1"], map[string]any{
		"kind":       "certified",
		"checkpoint": badCP,
	}, nil); code != http.StatusConflict {
		t.Fatalf("tampered /checkpoint = %d, want 409 Conflict", code)
	}

	// 2. Streaming task checkpoint (height 2) via POST /authority/checkpoint kind="streaming".
	curSnap, _ := h.Swarms.GetSwarm(sid)
	coordConv := curSnap.CoordinatorConvID
	w1Conv := curSnap.Members["w1"].ConversationID
	v1Conv := curSnap.Members["v1"].ConversationID

	tryV(h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_stream", Purpose: "Streaming checkpoint task", Witnesses: []string{"v1"}, DissentPolicy: "block",
	}))(t, "CreateTask(t_stream)")
	tryV(h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_stream", Assignee: "w1", Witnesses: []string{"v1"},
	}))(t, "ClaimTask(t_stream)")
	reported, err := h.Swarms.ReportWork(swarm.ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1Conv, TaskName: "t_stream", Content: "streaming deliverable", ProtocolVersion: swarm.ProtocolVersionV3, StreamingSealSigned: true,
	})
	if err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	tryV(h.Swarms.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1Conv, TaskName: "t_stream", Dissent: false, Assessment: "LGTM",
		ProtocolVersion: swarm.ProtocolVersionV3, ReviewSeverity: nex.SeverityAdvisory, ReviewScore: 0.95,
	}))(t, "WitnessReview")
	tryV(h.Swarms.ResolveTask(swarm.ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_stream", Outcome: "accept", Reason: "Accepted",
	}))(t, "ResolveTask")

	cp2 := buildTestCertifiedCheckpoint(t, authStatus, []nex.CertifiedCheckpoint{cp1}, byPubID, nex.CheckpointPayload{
		Domain: nex.CheckpointGoal,
		Entries: []nex.StateRootEntry{{
			Domain:   nex.CheckpointGoal,
			ObjectID: nex.AnchorObjectID(nex.CheckpointGoal, reported.TaskID),
			Head:     reported.StreamingRootDigest,
		}},
	}, baseTS.Add(time.Second))

	var cpResp2 authorityCheckpointResp
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/checkpoint", tokens["auth2"], map[string]any{
		"kind":         "streaming",
		"task_name":    "t_stream",
		"epoch_commit": cp2.Commit,
	}, &cpResp2); code != http.StatusOK || !cpResp2.OK || cpResp2.EpochHeight != 2 || cpResp2.StateRoot == "" {
		t.Fatalf("POST /checkpoint(streaming) code=%d resp=%+v", code, cpResp2)
	}

	// 3. Re-verifying an already-committed height (height 1 <= 2) succeeds idempotently when subchain matches.
	var cpReverify authorityCheckpointResp
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/checkpoint", tokens["auth3"], map[string]any{
		"kind":       "certified",
		"checkpoint": cp1,
	}, &cpReverify); code != http.StatusOK || !cpReverify.OK || cpReverify.EpochHeight != 2 {
		t.Fatalf("POST /checkpoint(certified re-verify) code=%d resp=%+v", code, cpReverify)
	}

	// 4. Fail-closed validation checks for threshold_accord, protocol_v3, and unsupported kinds.
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/checkpoint", tokens["auth1"], map[string]any{
		"kind": "threshold_accord",
	}, nil); code != http.StatusBadRequest {
		t.Fatalf("threshold_accord missing gate_id = %d, want 400", code)
	}
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/checkpoint", tokens["auth1"], map[string]any{
		"kind":    "threshold_accord",
		"gate_id": "g_missing",
	}, nil); code != http.StatusNotFound {
		t.Fatalf("threshold_accord unknown gate_id = %d, want 404", code)
	}
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/checkpoint", tokens["auth1"], map[string]any{
		"kind": "protocol_v3",
	}, nil); code != http.StatusBadRequest {
		t.Fatalf("protocol_v3 missing task_name = %d, want 400", code)
	}
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/checkpoint", tokens["auth1"], map[string]any{
		"kind":      "protocol_v3",
		"task_name": "t_missing",
	}, nil); code != http.StatusNotFound {
		t.Fatalf("protocol_v3 unknown task_name = %d, want 404", code)
	}

	// 5. Verify full offline v3 verification passes after HTTP checkpoint anchoring!
	var verifyRep swarm.SwarmProofReport
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+sid+"/verify", map[string]any{"raw": false}, &verifyRep); code != http.StatusOK ||
		!verifyRep.AllVerified || !verifyRep.EpochChainVerified || verifyRep.EpochHeight != 2 {
		t.Fatalf("POST /verify after authority checkpoints code=%d rep=%+v", code, verifyRep)
	}
}

func TestAuthorityRoutes_ThresholdAccordCheckpoint(t *testing.T) {
	t.Parallel()
	hmacKey := "test-hmac-key-threshold-route-32b!"
	h, _, sid, tokens, idsByName, _ := setupBFTTestSwarm(t, hmacKey)
	allAuthNames := []string{swarm.RoleCoordinator, "auth1", "auth2", "auth3"}
	authStatus, err := h.Swarms.SwarmAuthorityClusterStatus(sid, false)
	if err != nil {
		t.Fatalf("SwarmAuthorityClusterStatus: %v", err)
	}
	byPubID := make(map[string]ed25519.PrivateKey, len(allAuthNames))
	for _, mn := range allAuthNames {
		pub, err := idsByName[mn].Public()
		if err != nil {
			t.Fatalf("Public(%s): %v", mn, err)
		}
		byPubID[pub.ID()] = idsByName[mn].Signing
	}

	curSnap, _ := h.Swarms.GetSwarm(sid)
	coordConv := curSnap.CoordinatorConvID
	v1Conv := curSnap.Members["v1"].ConversationID
	v2Conv := curSnap.Members["v2"].ConversationID
	auth1Conv := curSnap.Members["auth1"].ConversationID
	auth2Conv := curSnap.Members["auth2"].ConversationID

	// Generate a single 3072-bit ThresholdKeyDistribution directly (avoiding background pool refills).
	threshMembers := []string{"auth1", "auth2", "auth3"}
	threshPubs := make([]nex.Public, 0, len(threshMembers))
	for _, mn := range threshMembers {
		pub, err := idsByName[mn].Public()
		if err != nil {
			t.Fatalf("Public(%s): %v", mn, err)
		}
		threshPubs = append(threshPubs, pub)
	}
	threshDist, err := nex.NewThresholdKeyDistribution(3072, 2, threshPubs)
	if err != nil {
		t.Fatalf("NewThresholdKeyDistribution(3072,2): %v", err)
	}
	defer threshDist.WipeShares()
	pkRaw, err := json.Marshal(threshDist.PublicKey)
	if err != nil {
		t.Fatalf("marshal threshold pubkey: %v", err)
	}
	pubBundle := &swarm.ThresholdPublicBundle{
		Threshold:   2,
		Total:       3,
		PublicKey:   pkRaw,
		Authorities: threshDist.Authorities,
	}
	tryV(h.Swarms.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:               sid,
		CallerConvID:          coordConv,
		GateID:                "g_ship",
		Purpose:               "Authorize release via (2,3) Threshold Paillier",
		Privacy:               swarm.BallotPrivacyThresholdPaillier,
		ThresholdEnabled:      true,
		Threshold:             2,
		ThresholdAuthorities:  threshMembers,
		ThresholdPublicBundle: pubBundle,
		ThresholdBits:         3072,
		Voters:                []string{"v1", "v2", "auth1"},
		Options:               []swarm.AccordOptionSpec{{ID: "ship", Title: "Ship"}, {ID: "hold", Title: "Hold"}},
	}))(t, "OpenAccord(g_ship)")
	for _, vote := range []string{v1Conv, v2Conv, auth1Conv} {
		tryV(h.Swarms.CastAccordBallot(swarm.CastBallotRequest{
			SwarmID: sid, CallerConvID: vote, GateID: "g_ship", OptionID: "ship", Rationale: "approved",
		}))(t, "CastAccordBallot")
	}
	thSnap, err := h.Swarms.V3Accords().PrepareThresholdSnapshot(sid, "g_ship")
	if err != nil {
		t.Fatalf("PrepareThresholdSnapshot: %v", err)
	}
	for idx, authSpec := range []struct {
		name, conv string
	}{{"auth1", auth1Conv}, {"auth2", auth2Conv}} {
		authID := idsByName[authSpec.name]
		authPub, _ := authID.Public()
		ts, err := h.Swarms.V3Accords().NextPartialTimestamp(sid, "g_ship")
		if err != nil {
			t.Fatalf("NextPartialTimestamp(%d): %v", idx, err)
		}
		partial, err := nex.ComputeTwoPhaseThresholdPartial(threshDist.PublicKey, threshDist.Authorities, thSnap, authID, threshDist.Shares[authPub.ID()], ts)
		if err != nil {
			t.Fatalf("ComputeTwoPhaseThresholdPartial(%s): %v", authSpec.name, err)
		}
		tryV(h.Swarms.SubmitAccordThresholdPartial(swarm.SubmitThresholdPartialRequest{
			SwarmID: sid, CallerConvID: authSpec.conv, GateID: "g_ship", Partial: partial,
		}))(t, "SubmitAccordThresholdPartial("+authSpec.name+")")
	}
	expBundle, err := h.Swarms.ExportSwarmProofsWithV3(swarm.V3ExportProofsRequest{
		ExportProofsRequest:     swarm.ExportProofsRequest{SwarmID: sid},
		IncludeThresholdAccords: true,
	})
	if err != nil || len(expBundle.TwoPhaseThresholdAccords) != 1 {
		t.Fatalf("ExportSwarmProofsWithV3 threshold bundle len=%d err=%v", len(expBundle.TwoPhaseThresholdAccords), err)
	}
	tb := expBundle.TwoPhaseThresholdAccords[0]
	cp1 := buildTestCertifiedCheckpoint(t, authStatus, nil, byPubID, nex.CheckpointPayload{
		Domain: nex.CheckpointAccord,
		Entries: []nex.StateRootEntry{{
			Domain:   nex.CheckpointAccord,
			ObjectID: nex.AnchorObjectID(nex.CheckpointAccord, tb.Accord.Spec.AccordID),
			Head:     tb.ThresholdTally.TallyDigest,
		}},
		SummaryHash: tb.Accord.Freeze.CommitmentDigest,
	}, time.Date(2026, 12, 11, 23, 5, 0, 0, time.UTC))

	var cpResp authorityCheckpointResp
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/checkpoint", tokens["auth3"], map[string]any{
		"kind":         "threshold_accord",
		"gate_id":      "g_ship",
		"epoch_commit": cp1.Commit,
	}, &cpResp); code != http.StatusOK || !cpResp.OK || cpResp.EpochHeight != 1 || cpResp.StateRoot == "" {
		t.Fatalf("POST /checkpoint(threshold_accord) code=%d resp=%+v", code, cpResp)
	}

	// Verify full offline v3 verification passes after threshold accord HTTP checkpoint anchoring!
	var verifyRep swarm.SwarmProofReport
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+sid+"/verify", map[string]any{"raw": false}, &verifyRep); code != http.StatusOK ||
		!verifyRep.AllVerified || !verifyRep.EpochChainVerified || verifyRep.EpochHeight != 1 {
		t.Fatalf("POST /verify after threshold accord checkpoint code=%d rep=%+v", code, verifyRep)
	}
}

func TestAuthorityRoutes_ConcurrentRace(t *testing.T) {
	t.Parallel()
	hmacKey := "test-hmac-key-authority-race-32b!"
	h, _, sid, tokens, idsByName, _ := setupBFTTestSwarm(t, hmacKey)
	_, signers := makeAuthoritySignersMap(t, h, sid, idsByName, []string{swarm.RoleCoordinator, "auth1", "auth2", "auth3"})

	// Submit a proposal so concurrent status + vote/view-change probes exercise shared state under -race.
	var nextResp authorityProposalResp
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/proposal", tokens["auth1"], map[string]any{
		"action":       "next",
		"state_root":   nex.Hash("race-state"),
		"payload_hash": nex.Hash("race-payload"),
	}, &nextResp); code != http.StatusOK || nextResp.Proposal == nil {
		t.Fatalf("POST /proposal(next) code=%d resp=%+v", code, nextResp)
	}
	var leaderSigner *nex.AuthoritySigner
	for _, s := range signers {
		if s.AuthorityID() == nextResp.Proposal.ProposerID {
			leaderSigner = s
			break
		}
	}
	signed, err := leaderSigner.SignProposal(*nextResp.Proposal)
	if err != nil {
		t.Fatalf("SignProposal: %v", err)
	}
	if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/proposal", tokens["auth1"], map[string]any{
		"action":   "submit",
		"proposal": signed,
	}, nil); code != http.StatusOK {
		t.Fatalf("POST /proposal(submit) = %d, want 200", code)
	}

	var wg sync.WaitGroup
	errCh := make(chan string, 32)
	for g := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			tok := tokens[[]string{"auth1", "auth2", "auth3"}[idx%3]]
			for range 5 {
				var st authorityStatusResp
				if code := doExecJSON(t, h.Handler, http.MethodGet, "/api/swarms/"+sid+"/authority/status", tok, nil, &st); code != http.StatusOK {
					errCh <- "GET /status unexpected code"
					return
				}
				if code := doExecJSON(t, h.Handler, http.MethodGet, "/api/swarms/"+sid+"/authority/status", tokens["w1"], nil, nil); code != http.StatusForbidden {
					errCh <- "non-authority worker was not 403"
					return
				}
			}
		}(g)
	}
	for _, vn := range []string{swarm.RoleCoordinator, "auth1", "auth2"} {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			pv, err := signers[name].VotePrepare(signed)
			if err != nil {
				errCh <- err.Error()
				return
			}
			if code := doExecJSON(t, h.Handler, http.MethodPost, "/api/swarms/"+sid+"/authority/vote", tokens["auth1"], map[string]any{
				"action": "vote",
				"vote":   pv,
			}, nil); code != http.StatusOK {
				errCh <- "POST /vote failed"
			}
		}(vn)
	}
	wg.Wait()
	close(errCh)
	for msg := range errCh {
		t.Fatal(msg)
	}
}

func TestAuthorityClusterTracker_CapTTLPruneAndNilSafeAccessor(t *testing.T) {
	t.Parallel()

	// Nil-safe authorityTracker() across nil server, nil field, and custom hook.
	var nilSrv *Server
	if nilSrv.authorityTracker() != nil {
		t.Fatal("expected nil Server.authorityTracker() == nil")
	}
	if (&Server{}).authorityTracker() != nil {
		t.Fatal("expected zero Server.authorityTracker() == nil")
	}
	if (&Server{authorityState: &mockAuthorityStateHook{count: 1}}).authorityTracker() != nil {
		t.Fatal("expected non-tracker authorityState hook to return nil authorityTracker()")
	}
	var nilTr *authorityClusterTracker
	if nilTr.clusterCount() != 0 {
		t.Fatalf("nil tracker clusterCount=%d, want 0", nilTr.clusterCount())
	}

	h := newServerTestHarness(t, true, func(c *Config) { c.Token = "tok-auth-prune" })
	tr := h.Srv.authorityTracker()
	if tr == nil {
		t.Fatal("expected Server.New to initialize authorityClusterTracker")
	}

	sActive := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Active Auth", GoalPurpose: "Keep active cluster", CoordinatorConvID: "conv-auth-act",
	})
	sDone := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Done Auth", GoalPurpose: "Prune completed cluster", CoordinatorConvID: "conv-auth-done",
	})

	tr.recordProposal("cl-active", nex.ConsensusProposal{ClusterID: "cl-active", Height: 1, View: 1})
	tr.bindSwarm("cl-active", sActive.SwarmID)
	tr.recordProposal("cl-done", nex.ConsensusProposal{ClusterID: "cl-done", Height: 1, View: 1})
	tr.bindSwarm("cl-done", sDone.SwarmID)
	tr.recordProposal("cl-stale-unbound", nex.ConsensusProposal{ClusterID: "cl-stale-unbound", Height: 1, View: 1})
	tr.mu.Lock()
	tr.clusters["cl-stale-unbound"].lastAccess = time.Now().Add(-(authorityTrackerIdleTTL + time.Minute))
	tr.mu.Unlock()

	if _, err := h.Swarms.FinishSwarm(sDone.SwarmID, "conv-auth-done", swarm.SwarmStatusCompleted); err != nil {
		t.Fatal(err)
	}
	tr.pruneTerminal(h.Swarms)

	tr.mu.Lock()
	_, activeKept := tr.clusters["cl-active"]
	_, donePruned := tr.clusters["cl-done"]
	_, stalePruned := tr.clusters["cl-stale-unbound"]
	tr.mu.Unlock()
	if !activeKept || donePruned || stalePruned {
		t.Fatalf("unexpected prune state: activeKept=%v donePruned=%v stalePruned=%v", activeKept, donePruned, stalePruned)
	}

	// Enforce 128-cluster cap by evicting oldest entries.
	base := time.Now().Add(-5 * time.Minute)
	for i := 0; i < maxTrackedAuthorityClusters+12; i++ {
		cid := fmt.Sprintf("cl-cap-%03d", i)
		tr.recordProposal(cid, nex.ConsensusProposal{ClusterID: cid, Height: 1, View: 1})
		tr.mu.Lock()
		tr.clusters[cid].lastAccess = base.Add(time.Duration(i) * time.Second)
		tr.mu.Unlock()
	}
	tr.pruneTerminal(nil)
	if got := tr.clusterCount(); got != maxTrackedAuthorityClusters {
		t.Fatalf("clusterCount after cap prune = %d, want %d", got, maxTrackedAuthorityClusters)
	}
}

// Compile-time check that strings is used when asserting error messages if needed.
var _ = strings.Contains
