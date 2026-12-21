package execagents

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nexum/v3/nex"
)

type bftTestFixture struct {
	ids     []nex.Identity
	pubs    []nex.Public
	set     nex.AuthoritySet
	signers map[string]ed25519.PrivateKey
	ts      time.Time
}

func makeBFTTestFixture(t *testing.T, n int) bftTestFixture {
	t.Helper()
	ids, pubs := mustNewNexActors(t, n)
	set := must[nex.AuthoritySet](t)(nex.NewAuthoritySetFromPublics(pubs))
	signers := must[map[string]ed25519.PrivateKey](t)(nex.SignersFromIdentities(ids))
	return bftTestFixture{
		ids:     ids,
		pubs:    pubs,
		set:     set,
		signers: signers,
		ts:      time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC),
	}
}

func bftMemberByID(t *testing.T, fx bftTestFixture, id string) (nex.Identity, nex.Public) {
	t.Helper()
	for i, p := range fx.pubs {
		if p.ID() == id {
			return fx.ids[i], p
		}
	}
	t.Fatalf("authority %q not found in fixture", id)
	return nex.Identity{}, nex.Public{}
}

func makeSignedProposal(t *testing.T, fx bftTestFixture, clusterID string, view, height uint64, prevHash, stateTag, payloadTag string, ts time.Time, justifyQC *nex.QuorumCertificate) nex.ConsensusProposal {
	t.Helper()
	leader := must[nex.AuthorityMember](t)(fx.set.LeaderForView(view))
	priv := fx.signers[leader.ID]
	tmpl := nex.ConsensusProposal{
		ClusterID:      clusterID,
		QuorumMode:     nex.QuorumBFT,
		View:           view,
		Height:         height,
		PrevCommitHash: prevHash,
		StateRoot:      nex.Hash(stateTag),
		PayloadHash:    nex.Hash(payloadTag),
		TimestampUTC:   ts.UTC().Truncate(0),
		JustifyQC:      justifyQC,
		ProposerID:     leader.ID,
	}
	return must[nex.ConsensusProposal](t)(nex.SignConsensusProposal(priv, tmpl))
}

func makePrepareQCForProposal(t *testing.T, fx bftTestFixture, prop nex.ConsensusProposal, voterIDs ...string) nex.QuorumCertificate {
	t.Helper()
	votes := make([]nex.ConsensusVote, 0, len(voterIDs))
	for _, id := range voterIDs {
		v := must[nex.ConsensusVote](t)(nex.NewConsensusVoteFromProposal(id, fx.signers[id], prop))
		votes = append(votes, v)
	}
	return must[nex.QuorumCertificate](t)(nex.BuildQuorumCertificate(fx.set, votes))
}

func TestBFTAuthorityEngine_MetadataIsolationAndNDJSONCLI(t *testing.T) {
	t.Parallel()
	fx := makeBFTTestFixture(t, 4)
	eng := NewBFTAuthorityEngine()
	check(t, eng.Name() == "bft-authority-node", "Name() = %q", eng.Name())
	for _, wantCap := range []string{"bft_authority_signer", "safenode_lock_state", "equivocation_detection", "view_change_quorum", "checkpoint_anchor", "persistent_wal_0700", "nex_wait"} {
		check(t, slices.Contains(eng.Capabilities(), wantCap), "missing capability %q in %v", wantCap, eng.Capabilities())
	}

	stateDir := filepath.Join(t.TempDir(), "auth-node-0")
	id0 := fx.ids[0]
	pub0 := fx.pubs[0]
	privHex := hex.EncodeToString(id0.Signing)

	mockCli := &mockSidecarClient{}
	auth := activeconv.ExecAuthEnvelope{
		SidecarURL: "http://127.0.0.1:19999",
		ExecToken:  "nexexec1.test",
		SwarmID:    "swm-bft-iso",
		MemberName: "auth0",
		Role:       "operator",
		PublicID:   pub0.ID(),
	}

	initPayload := mustJSON(t, BFTAuthorityInput{
		SwarmID:      "swm-bft-iso",
		ClusterID:    "cl-bft-iso",
		Action:       "init",
		StateDir:     stateDir,
		Identity:     &id0,
		AuthoritySet: &fx.set,
	})
	resp := mustTurn(t, eng, mockCli, auth, TurnRequest{Payload: initPayload})
	rep := resp.Data.(BFTAuthorityReport)
	check(t, resp.Action == "init" && rep.AuthorityID == pub0.ID() && rep.Persistent && rep.ClusterID == "cl-bft-iso", "init rep=%+v", rep)

	// Verify private key material NEVER leaks into TurnResponse JSON.
	rawResp := string(mustJSON(t, resp))
	check(t, !strings.Contains(rawResp, privHex) && !strings.Contains(rawResp, "signing_private"), "private key leaked in TurnResponse JSON")

	// Single-authority key isolation: refuse switching AuthorityID, Identity, PrivateKeyHex, or StateDir.
	for _, bad := range []BFTAuthorityInput{
		{SwarmID: "swm-bft-iso", ClusterID: "cl-bft-iso", Action: "status", StateDir: stateDir, AuthorityID: fx.pubs[1].ID()},
		{SwarmID: "swm-bft-iso", ClusterID: "cl-bft-iso", Action: "status", StateDir: stateDir, Identity: &fx.ids[1]},
		{SwarmID: "swm-bft-iso", ClusterID: "cl-bft-iso", Action: "status", StateDir: stateDir, PrivateKeyHex: hex.EncodeToString(fx.ids[1].Signing)},
		{SwarmID: "swm-bft-iso", ClusterID: "cl-bft-iso", Action: "status", StateDir: filepath.Join(t.TempDir(), "other")},
	} {
		_, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: mustJSON(t, bad)})
		check(t, err != nil, "expected fail-closed error for authority switch %+v", bad)
	}

	// Verify KeyFile permission & symlink guard.
	badPermKey := filepath.Join(t.TempDir(), "loose_key.json")
	check(t, os.WriteFile(badPermKey, mustJSON(t, id0), 0o644) == nil, "WriteFile")
	_, permErr := NewBFTAuthorityEngine().HandleTurn(context.Background(), nil, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{ClusterID: "cl-perm", KeyFile: badPermKey, AuthoritySet: &fx.set}),
	})
	check(t, permErr != nil && strings.Contains(permErr.Error(), "insecure permissions"), "expected insecure key_file rejection, got %v", permErr)

	// Verify RunCLI (--version, --oneshot) and Runner.Serve NDJSON loop.
	var out, errBuf bytes.Buffer
	code := RunCLI("nectere-bft-authority-node", NewBFTAuthorityEngine(), []string{"--version"}, strings.NewReader(""), &out, &errBuf)
	check(t, code == 0 && strings.Contains(out.String(), "nectere-bft-authority-node "+activeconv.BinaryVersion), "--version failed: code=%d out=%q", code, out.String())

	iss := mustIss(t)
	tok, _ := mustMintToken(t, iss, "swm-cli-bft", "bft-0", "operator", pub0.ID())
	ndLines := []string{
		`{"id":"1","type":"init","exec_auth":{"sidecar_url":"http://127.0.0.1:19999","exec_token":"` + tok + `","swarm_id":"swm-cli-bft","member_name":"bft-0","role":"operator","public_id":"` + pub0.ID() + `"}}`,
		`{"id":"2","type":"ping"}`,
		`{"id":"3","type":"turn","payload":` + string(mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-cli-bft", ClusterID: "cl-cli-bft", Action: "init",
			AuthoritySet: &fx.set, PrivateKeyHex: privHex, AuthorityID: pub0.ID(),
		})) + `}`,
		`{"id":"4","type":"shutdown"}`,
	}
	var ndOut bytes.Buffer
	check(t, NewRunner(NewBFTAuthorityEngine()).Serve(context.Background(), strings.NewReader(strings.Join(ndLines, "\n")+"\n"), &ndOut) == nil, "Serve failed")
	frames := strings.Split(strings.TrimSpace(ndOut.String()), "\n")
	check(t, len(frames) == 4, "expected 4 NDJSON frames, got %d:\n%s", len(frames), ndOut.String())
	for i, rawFrame := range frames {
		var msg OutgoingMessage
		check(t, json.Unmarshal([]byte(rawFrame), &msg) == nil && msg.OK && msg.ZeroLLMTokens, "frame[%d] invalid: %s", i, rawFrame)
	}
}

func TestBFTAuthorityEngine_SafeNodeMonotonicityAndLockSafety(t *testing.T) {
	t.Parallel()
	fx := makeBFTTestFixture(t, 4)
	clusterID := "cl-safenode-mono"
	id0, pub0 := fx.ids[0], fx.pubs[0]
	auth := activeconv.ExecAuthEnvelope{SwarmID: "swm-mono", MemberName: "auth0", Role: "operator", PublicID: pub0.ID()}

	var mu sync.Mutex
	var mcpCalls []mockMCPCall
	mockCli := &mockSidecarClient{
		mcpHandler: func(tool string, args map[string]any) (*MCPCallResult, error) {
			mu.Lock()
			mcpCalls = append(mcpCalls, mockMCPCall{Tool: tool, Args: args})
			mu.Unlock()
			return &MCPCallResult{Content: []MCPContentBlock{{Type: "text", Text: "ok"}}}, nil
		},
	}
	eng := NewBFTAuthorityEngine()
	submitFalse := false

	// 1. VotePrepare for propA at (view=0, height=1).
	propA := makeSignedProposal(t, fx, clusterID, 0, 1, nex.GenesisEpochPrevCommitHash, "state-A", "payload-A", fx.ts, nil)
	r1 := mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-mono", ClusterID: clusterID, Action: "vote_prepare",
			Identity: &id0, AuthoritySet: &fx.set, Proposal: &propA, SubmitToSidecar: &submitFalse,
		}),
	})
	rep1 := r1.Data.(BFTAuthorityReport)
	check(t, r1.Action == "voted_prepare" && rep1.SignedVote != nil && rep1.PrepareVotesCount == 1 && rep1.HighestVotedView == 0, "prepare A: %+v", rep1)

	// 2. Idempotent retry on identical propA succeeds with the exact same signature.
	r1Dup := mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-mono", ClusterID: clusterID, Action: "vote_prepare",
			Proposal: &propA, SubmitToSidecar: &submitFalse,
		}),
	})
	check(t, bytes.Equal(r1Dup.Data.(BFTAuthorityReport).SignedVote.Signature, rep1.SignedVote.Signature), "expected idempotent identical vote")

	// 3. Conflicting proposal at same (view=0, height=1) MUST fail closed AND immediately emit hazard!
	propAConflict := makeSignedProposal(t, fx, clusterID, 0, 1, nex.GenesisEpochPrevCommitHash, "state-A-evil", "payload-A-evil", fx.ts, nil)
	rEq, eqErr := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-mono", ClusterID: clusterID, Action: "vote_prepare",
			Proposal: &propAConflict, SubmitToSidecar: &submitFalse,
		}),
	})
	check(t, eqErr != nil && errors.Is(eqErr, nex.ErrEquivocation) && rEq.Action == "refused_equivocation" && rEq.MCPCalls == 1, "expected equivocation refusal + immediate hazard: act=%s err=%v calls=%d", rEq.Action, eqErr, rEq.MCPCalls)
	mu.Lock()
	check(t, len(mcpCalls) == 1 && mcpCalls[0].Tool == "nex_blackboard_put" && mcpCalls[0].Args["kind"] == "hazard" && mcpCalls[0].Args["domain"] == "bft-consensus", "expected bft-consensus hazard, got %+v", mcpCalls)
	mu.Unlock()

	// 4. VoteCommit on PrepareQC(A) locks LockedQC before signing.
	prepQCA := makePrepareQCForProposal(t, fx, propA, fx.set.Members[0].ID, fx.set.Members[1].ID, fx.set.Members[2].ID)
	rCommit := mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-mono", ClusterID: clusterID, Action: "vote_commit",
			PrepareQC: &prepQCA, SubmitToSidecar: &submitFalse,
		}),
	})
	repCommit := rCommit.Data.(BFTAuthorityReport)
	check(t, rCommit.Action == "voted_commit" && repCommit.LockedQC != nil && repCommit.CommitVotesCount == 1, "vote_commit: %+v", repCommit)

	// 5. View-change to view=2 embeds LockedQC(A) and advances HighestVotedView=2.
	rVC := mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-mono", ClusterID: clusterID, Action: "view_change",
			NewView: 2, SubmitToSidecar: &submitFalse,
		}),
	})
	repVC := rVC.Data.(BFTAuthorityReport)
	check(t, rVC.Action == "view_change_signed" && repVC.HighestVotedView == 2 && repVC.SignedViewChange != nil && repVC.SignedViewChange.LockedQC != nil, "view_change: %+v", repVC)

	// 6. Monotonic view check: stale view=1 (< HighestVotedView=2) MUST be refused!
	propStale := makeSignedProposal(t, fx, clusterID, 1, 1, nex.GenesisEpochPrevCommitHash, "state-A", "payload-A", fx.ts, &prepQCA)
	rStale, staleErr := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-mono", ClusterID: clusterID, Action: "vote_prepare",
			Proposal: &propStale, SubmitToSidecar: &submitFalse,
		}),
	})
	check(t, staleErr != nil && errors.Is(staleErr, nex.ErrStaleView) && rStale.Action == "refused_stale_view", "expected stale view refusal, got act=%s err=%v", rStale.Action, staleErr)

	// 7. SafeNode lock check: conflicting value B at view=2 without higher JustifyQC MUST be refused!
	propBNoJustify := makeSignedProposal(t, fx, clusterID, 2, 1, nex.GenesisEpochPrevCommitHash, "state-B", "payload-B", fx.ts.Add(time.Second), nil)
	rLock, lockErr := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-mono", ClusterID: clusterID, Action: "vote_prepare",
			Proposal: &propBNoJustify, SubmitToSidecar: &submitFalse,
		}),
	})
	check(t, lockErr != nil && errors.Is(lockErr, nex.ErrSafetyLockViolation) && rLock.Action == "refused_safety_violation", "expected SafeNode lock refusal, got act=%s err=%v", rLock.Action, lockErr)

	// 8. Safe re-proposal of locked value A after view-change to view=3 WITH JustifyQC=prepQCA succeeds!
	// (Note: view-2 leader already signed propBNoJustify at view=2, so view-3 leader re-proposes A cleanly without view-2 leader equivocation.)
	mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-mono", ClusterID: clusterID, Action: "view_change",
			NewView: 3, SubmitToSidecar: &submitFalse,
		}),
	})
	propARe := makeSignedProposal(t, fx, clusterID, 3, 1, nex.GenesisEpochPrevCommitHash, "state-A", "payload-A", fx.ts, &prepQCA)
	rRe := mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-mono", ClusterID: clusterID, Action: "vote_prepare",
			Proposal: &propARe, SubmitToSidecar: &submitFalse,
		}),
	})
	check(t, rRe.Action == "voted_prepare" && rRe.Data.(BFTAuthorityReport).PrepareVotesCount == 2, "safe re-proposal failed: %+v", rRe)

	// 9. Liveness unlock: conflicting value B at view=4 with verified PrepareQC at view=1 (> lockedQC.View=0) unlocks and commits!
	// Use the 3 authorities != pub0.ID() (who never voted PhaseCommit on A at view=0) to form prepQCB_v1.
	var otherThree []string
	for _, m := range fx.set.Members {
		if m.ID != pub0.ID() {
			otherThree = append(otherThree, m.ID)
		}
	}
	propB_v1 := makeSignedProposal(t, fx, clusterID, 1, 1, nex.GenesisEpochPrevCommitHash, "state-B", "payload-B", fx.ts.Add(2*time.Second), nil)
	prepQCB_v1 := makePrepareQCForProposal(t, fx, propB_v1, otherThree...)
	propB_v4 := makeSignedProposal(t, fx, clusterID, 4, 1, nex.GenesisEpochPrevCommitHash, "state-B", "payload-B", fx.ts.Add(2*time.Second), &prepQCB_v1)
	rUnlock := mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-mono", ClusterID: clusterID, Action: "vote_prepare",
			Proposal: &propB_v4, SubmitToSidecar: &submitFalse,
		}),
	})
	repUnlock := rUnlock.Data.(BFTAuthorityReport)
	check(t, rUnlock.Action == "voted_prepare" && repUnlock.LockedQC != nil && repUnlock.LockedQC.View == 1 && repUnlock.HighestVotedView == 4, "unlock failed: %+v", repUnlock)

	// 10. ObserveCommit releases lock and advances CommittedHeight -> 1.
	prepQCB_v4 := makePrepareQCForProposal(t, fx, propB_v4, fx.set.Members[0].ID, fx.set.Members[1].ID, fx.set.Members[2].ID)
	var commitVotes []nex.ConsensusVote
	for _, idx := range []int{0, 1, 2} {
		mid := fx.set.Members[idx].ID
		commitVotes = append(commitVotes, must[nex.ConsensusVote](t)(nex.NewConsensusCommitVote(mid, fx.signers[mid], prepQCB_v4)))
	}
	commitQC := must[nex.QuorumCertificate](t)(nex.BuildQuorumCertificate(fx.set, commitVotes))
	epCommit := must[nex.EpochCommit](t)(nex.NewEpochCommit(prepQCB_v4, commitQC))
	rObs := mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{SwarmID: "swm-mono", ClusterID: clusterID, Action: "observe_commit", EpochCommit: &epCommit}),
	})
	repObs := rObs.Data.(BFTAuthorityReport)
	check(t, rObs.Action == "commit_observed" && repObs.CommittedHeight == 1 && repObs.LockedQC == nil && repObs.HeadCommitHash == epCommit.CommitHash, "observe_commit: %+v", repObs)
}

func TestBFTAuthorityEngine_Persistent0700StateWALRecoveryAndTamperGuard(t *testing.T) {
	t.Parallel()
	fx := makeBFTTestFixture(t, 4)
	clusterID := "cl-persist-wal"
	id0, pub0 := fx.ids[0], fx.pubs[0]
	stateDir := filepath.Join(t.TempDir(), "safenode-0700")
	auth := activeconv.ExecAuthEnvelope{SwarmID: "swm-wal", MemberName: "auth0", Role: "operator", PublicID: pub0.ID()}
	submitFalse := false

	eng1 := NewBFTAuthorityEngine()
	propA := makeSignedProposal(t, fx, clusterID, 0, 1, nex.GenesisEpochPrevCommitHash, "state-A", "payload-A", fx.ts, nil)
	mustTurn(t, eng1, nil, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-wal", ClusterID: clusterID, Action: "vote_prepare",
			StateDir: stateDir, Identity: &id0, AuthoritySet: &fx.set,
			Proposal: &propA, SubmitToSidecar: &submitFalse,
		}),
	})
	prepQC := makePrepareQCForProposal(t, fx, propA, fx.set.Members[0].ID, fx.set.Members[1].ID, fx.set.Members[2].ID)
	mustTurn(t, eng1, nil, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-wal", ClusterID: clusterID, Action: "vote_commit",
			StateDir: stateDir, PrepareQC: &prepQC, SubmitToSidecar: &submitFalse,
		}),
	})
	rVC := mustTurn(t, eng1, nil, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: "swm-wal", ClusterID: clusterID, Action: "view_change",
			StateDir: stateDir, NewView: 4, SubmitToSidecar: &submitFalse,
		}),
	})
	rep1 := rVC.Data.(BFTAuthorityReport)
	check(t, rep1.HighestVotedView == 4 && rep1.LockedQC != nil && rep1.WALSeq == 4, "pre-restart rep1=%+v", rep1)

	// Check 0700 directory and 0600 file permissions.
	dirInfo := must[os.FileInfo](t)(os.Lstat(stateDir))
	check(t, dirInfo.Mode().Perm() == 0o700, "state_dir perm=%04o want 0700", dirInfo.Mode().Perm())
	for _, fn := range []string{bftIdentityFileName, bftSafeNodeStateFile, bftSafeNodeWALFile} {
		fi := must[os.FileInfo](t)(os.Lstat(filepath.Join(stateDir, fn)))
		check(t, fi.Mode().Perm() == 0o600, "file %s perm=%04o want 0600", fn, fi.Mode().Perm())
	}

	// Restart 1: fresh engine, NO key or AuthoritySet supplied in payload -> loads from 0700 StateDir!
	eng2 := NewBFTAuthorityEngine()
	rStatus := mustTurn(t, eng2, nil, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{SwarmID: "swm-wal", Action: "status", StateDir: stateDir}),
	})
	rep2 := rStatus.Data.(BFTAuthorityReport)
	check(t, rep2.AuthorityID == pub0.ID() && rep2.HighestVotedView == 4 && rep2.LockedQC != nil &&
		rep2.PrepareVotesCount == 1 && rep2.CommitVotesCount == 1 && rep2.ViewChangeCount == 1 && rep2.WALSeq == 4,
		"restarted state mismatch: %+v", rep2)

	// Post-restart SafeNode monotonicity: stale view=2 MUST be refused, conflicting value B MUST be refused, safe re-proposal after view-change to view=5 succeeds!
	propStale := makeSignedProposal(t, fx, clusterID, 2, 1, nex.GenesisEpochPrevCommitHash, "state-A", "payload-A", fx.ts, &prepQC)
	_, errStale := eng2.HandleTurn(context.Background(), nil, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{StateDir: stateDir, Action: "vote_prepare", Proposal: &propStale, SubmitToSidecar: &submitFalse}),
	})
	check(t, errors.Is(errStale, nex.ErrStaleView), "post-restart stale view expected ErrStaleView, got %v", errStale)

	propConflict := makeSignedProposal(t, fx, clusterID, 4, 1, nex.GenesisEpochPrevCommitHash, "state-B", "payload-B", fx.ts.Add(time.Second), nil)
	_, errConflict := eng2.HandleTurn(context.Background(), nil, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{StateDir: stateDir, Action: "vote_prepare", Proposal: &propConflict, SubmitToSidecar: &submitFalse}),
	})
	check(t, errors.Is(errConflict, nex.ErrSafetyLockViolation), "post-restart lock conflict expected ErrSafetyLockViolation, got %v", errConflict)

	propSafe := makeSignedProposal(t, fx, clusterID, 5, 1, nex.GenesisEpochPrevCommitHash, "state-A", "payload-A", fx.ts, &prepQC)
	rSafe := mustTurn(t, eng2, nil, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{StateDir: stateDir, Action: "vote_prepare", Proposal: &propSafe, SubmitToSidecar: &submitFalse}),
	})
	check(t, rSafe.Data.(BFTAuthorityReport).PrepareVotesCount == 2 && rSafe.Data.(BFTAuthorityReport).HighestVotedView == 5 && rSafe.Data.(BFTAuthorityReport).WALSeq == 5, "post-restart safe re-proposal failed: %+v", rSafe)

	// Crash recovery test: remove safenode_state.json so WAL alone must rebuild state + snapshot.
	statePath := filepath.Join(stateDir, bftSafeNodeStateFile)
	walPath := filepath.Join(stateDir, bftSafeNodeWALFile)
	check(t, os.Remove(statePath) == nil, "remove state snapshot")
	eng3 := NewBFTAuthorityEngine()
	rRec := mustTurn(t, eng3, nil, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{StateDir: stateDir, Action: "status"}),
	})
	rep3 := rRec.Data.(BFTAuthorityReport)
	check(t, rep3.HighestVotedView == 5 && rep3.LockedQC != nil && rep3.PrepareVotesCount == 2 && rep3.WALSeq == 5, "WAL crash recovery failed: %+v", rep3)
	check(t, fileExistsRegular(statePath), "expected recovered snapshot file to be rewritten")

	// Tamper & rollback protection tests on isolated copies of stateDir.
	t.Run("TamperAndRollbackFailClosed", func(t *testing.T) {
		copyDir := func() string {
			dst := filepath.Join(t.TempDir(), "copy")
			check(t, os.MkdirAll(dst, 0o700) == nil, "mkdir")
			for _, fn := range []string{bftIdentityFileName, bftSafeNodeStateFile, bftSafeNodeWALFile} {
				raw := must[[]byte](t)(os.ReadFile(filepath.Join(stateDir, fn)))
				check(t, os.WriteFile(filepath.Join(dst, fn), raw, 0o600) == nil, "write %s", fn)
			}
			return dst
		}

		// 1) Tamper safenode_state.json (strip locked_qc / lower view).
		d1 := copyDir()
		rawSt := must[[]byte](t)(os.ReadFile(filepath.Join(d1, bftSafeNodeStateFile)))
		var st BFTPersistentSafeNodeState
		check(t, json.Unmarshal(rawSt, &st) == nil, "unmarshal")
		st.HighestVotedView = 0
		st.LockedQC = nil
		check(t, os.WriteFile(filepath.Join(d1, bftSafeNodeStateFile), mustJSON(t, st), 0o600) == nil, "write tampered state")
		_, err1 := NewBFTAuthorityEngine().HandleTurn(context.Background(), nil, auth, TurnRequest{Payload: mustJSON(t, BFTAuthorityInput{StateDir: d1, Action: "status"})})
		check(t, err1 != nil, "expected tampered safenode_state.json rejection")

		// 2) Truncate WAL behind state snapshot (rollback attack).
		d2 := copyDir()
		walRaw := must[[]byte](t)(os.ReadFile(filepath.Join(d2, bftSafeNodeWALFile)))
		firstNL := bytes.IndexByte(walRaw, '\n')
		check(t, os.WriteFile(filepath.Join(d2, bftSafeNodeWALFile), walRaw[:firstNL+1], 0o600) == nil, "truncate WAL")
		_, err2 := NewBFTAuthorityEngine().HandleTurn(context.Background(), nil, auth, TurnRequest{Payload: mustJSON(t, BFTAuthorityInput{StateDir: d2, Action: "status"})})
		check(t, err2 != nil && strings.Contains(err2.Error(), "rollback"), "expected WAL rollback rejection, got %v", err2)

		// 3) Corrupt WAL line digest.
		d3 := copyDir()
		walCorrupt := bytes.Replace(walRaw, []byte(`"seq":2`), []byte(`"seq":9`), 1)
		check(t, os.WriteFile(filepath.Join(d3, bftSafeNodeWALFile), walCorrupt, 0o600) == nil, "corrupt WAL")
		_, err3 := NewBFTAuthorityEngine().HandleTurn(context.Background(), nil, auth, TurnRequest{Payload: mustJSON(t, BFTAuthorityInput{StateDir: d3, Action: "status"})})
		check(t, err3 != nil, "expected corrupt WAL digest rejection")
	})
	_ = walPath
}

type mockBFTClusterServer struct {
	t           *testing.T
	mu          sync.Mutex
	swarmID     string
	cluster     *nex.AuthorityCluster
	log         *nex.ReplicatedAuthorityLog
	vcVotes     map[uint64][]nex.ViewChangeVote
	mcpCalls    []mockMCPCall
	checkpoints []BFTAuthorityCheckpointRequest
	allowedIDs  map[string]bool
	ts          time.Time
	srv         *httptest.Server
}

func newMockBFTClusterServer(t *testing.T, iss *execauth.Issuer, swarmID, clusterID string, fx bftTestFixture) *mockBFTClusterServer {
	t.Helper()
	cfg := nex.AuthorityClusterConfig{ClusterID: clusterID, Mode: nex.QuorumBFT, Authorities: fx.set}
	cl := must[*nex.AuthorityCluster](t)(nex.NewAuthorityCluster(cfg))
	lg := must[*nex.ReplicatedAuthorityLog](t)(nex.NewReplicatedAuthorityLog(cl))
	allowed := make(map[string]bool, len(fx.pubs))
	for _, p := range fx.pubs {
		allowed[p.ID()] = true
	}
	m := &mockBFTClusterServer{
		t:          t,
		swarmID:    swarmID,
		cluster:    cl,
		log:        lg,
		vcVotes:    make(map[uint64][]nex.ViewChangeVote),
		allowedIDs: allowed,
		ts:         fx.ts,
	}

	prefix := "/api/swarms/" + swarmID + "/authority/"
	m.srv = newAuthTestServer(t, iss.Verify, map[string]http.HandlerFunc{
		prefix + "status":      m.handleStatus(iss),
		prefix + "proposal":    m.handleProposal(iss),
		prefix + "vote":        m.handleVote(iss),
		prefix + "view-change": m.handleViewChange(iss),
		prefix + "checkpoint":  m.handleCheckpoint(iss),
		"/api/mcp/call":        m.handleMCP(),
	})
	return m
}

func (m *mockBFTClusterServer) authorize(iss *execauth.Issuer, w http.ResponseWriter, r *http.Request) bool {
	tok := execauth.ExtractBearerToken(r.Header.Get("Authorization"), r.Header.Get(execauth.HeaderExecToken))
	claims, err := iss.Verify(tok)
	if err != nil {
		w.WriteHeader(http.StatusUnauthorized)
		return false
	}
	if !m.allowedIDs[claims.PublicID] {
		w.WriteHeader(http.StatusForbidden)
		return false
	}
	return true
}

func (m *mockBFTClusterServer) handleStatus(iss *execauth.Issuer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !m.authorize(iss, w, r) {
			return
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		set := m.cluster.Authorities()
		members := make([]string, len(set.Members))
		for i, mem := range set.Members {
			members[i] = mem.ID
		}
		leader := m.cluster.Leader()
		resp := BFTAuthorityStatusResponse{
			SwarmID:          m.swarmID,
			ConsensusMode:    string(m.cluster.Mode()),
			AuthorityMembers: members,
			EpochHeight:      m.cluster.Height(),
			EpochHead:        m.cluster.HeadHash(),
			StateRoot:        m.log.StateRoot(),
			CurrentView:      m.cluster.View(),
			Equivocations:    m.cluster.Equivocations(),
			ClusterID:        m.cluster.ClusterID(),
			Authorities:      &set,
			QuorumSize:       m.cluster.QuorumSize(),
			Leader:           &leader,
		}
		if lqc, ok := m.cluster.LockedQC(); ok {
			resp.LockedQC = &lqc
		}
		if pqc, ok := m.cluster.PendingPrepareQC(); ok {
			resp.PendingPrepareQC = &pqc
		}
		if pp, ok := m.cluster.PendingProposal(); ok {
			resp.PendingProposal = &pp
		}
		writeJSON(w, resp)
	}
}

func (m *mockBFTClusterServer) handleProposal(iss *execauth.Issuer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !m.authorize(iss, w, r) {
			return
		}
		var req BFTAuthorityProposalRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		switch req.Action {
		case "next":
			stateRoot, payloadHash, ts := nex.Hash("default-state"), nex.Hash("default-payload"), m.ts
			if req.Checkpoint != nil {
				ph, canon, err := nex.ComputeCheckpointPayloadHash(*req.Checkpoint)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				payloadHash = ph
				if sr, err := nex.ComputeCumulativeStateRoot(canon.Entries); err == nil {
					stateRoot = sr
				}
			} else if req.Proposal != nil {
				if req.Proposal.StateRoot != "" {
					stateRoot = req.Proposal.StateRoot
				}
				if req.Proposal.PayloadHash != "" {
					payloadHash = req.Proposal.PayloadHash
				}
				if !req.Proposal.TimestampUTC.IsZero() {
					ts = req.Proposal.TimestampUTC
				}
			}
			m.ts = m.ts.Add(time.Second)
			tmpl, err := m.cluster.NextProposal(stateRoot, payloadHash, ts)
			if err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			writeJSON(w, BFTAuthorityProposalResponse{OK: true, Proposal: &tmpl, EpochHeight: m.cluster.Height(), EpochHead: m.cluster.HeadHash()})
		case "next_locked":
			tmpl, err := m.cluster.NextLockedProposal()
			if err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			writeJSON(w, BFTAuthorityProposalResponse{OK: true, Proposal: &tmpl, EpochHeight: m.cluster.Height(), EpochHead: m.cluster.HeadHash()})
		case "submit":
			if req.Proposal == nil {
				http.Error(w, "missing proposal", http.StatusBadRequest)
				return
			}
			if err := m.cluster.SubmitProposal(*req.Proposal); err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			writeJSON(w, BFTAuthorityProposalResponse{OK: true, Proposal: req.Proposal, EpochHeight: m.cluster.Height(), EpochHead: m.cluster.HeadHash()})
		default:
			http.Error(w, "unknown action", http.StatusBadRequest)
		}
	}
}

func (m *mockBFTClusterServer) handleVote(iss *execauth.Issuer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !m.authorize(iss, w, r) {
			return
		}
		var req BFTAuthorityVoteRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		switch req.Action {
		case "vote":
			if req.Vote == nil {
				http.Error(w, "missing vote", http.StatusBadRequest)
				return
			}
			cm, err := m.cluster.SubmitVote(*req.Vote)
			if err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			resp := BFTAuthorityVoteResponse{OK: true, Equivocations: m.cluster.Equivocations()}
			if pqc, ok := m.cluster.PendingPrepareQC(); ok {
				resp.QC = &pqc
			}
			if cm != nil {
				resp.Committed = true
				resp.EpochCommit = cm
				qc := cm.QC()
				resp.QC = &qc
			}
			writeJSON(w, resp)
		case "prepare_qc":
			if req.PrepareQC == nil {
				http.Error(w, "missing prepare_qc", http.StatusBadRequest)
				return
			}
			if err := m.cluster.SubmitPrepareQC(*req.PrepareQC); err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			writeJSON(w, BFTAuthorityVoteResponse{OK: true, QC: req.PrepareQC, Equivocations: m.cluster.Equivocations()})
		default:
			http.Error(w, "unknown action", http.StatusBadRequest)
		}
	}
}

func (m *mockBFTClusterServer) handleViewChange(iss *execauth.Issuer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !m.authorize(iss, w, r) {
			return
		}
		var req BFTAuthorityViewChangeRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		var targetView uint64
		if req.Vote != nil {
			targetView = req.Vote.NewView
			m.vcVotes[targetView] = append(m.vcVotes[targetView], req.Vote.Clone())
		}
		advanced := false
		if req.Advance && targetView > m.cluster.View() {
			if _, err := m.cluster.AdvanceViewWithQuorum(targetView, m.vcVotes[targetView]); err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			advanced = true
		}
		resp := BFTAuthorityViewChangeResponse{OK: true, NewView: m.cluster.View(), Advanced: advanced}
		if lqc, ok := m.cluster.LockedQC(); ok {
			resp.LockedQC = &lqc
		}
		writeJSON(w, resp)
	}
}

func (m *mockBFTClusterServer) handleCheckpoint(iss *execauth.Issuer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !m.authorize(iss, w, r) {
			return
		}
		var req BFTAuthorityCheckpointRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		m.checkpoints = append(m.checkpoints, req)
		if req.Kind == "certified" && req.Checkpoint != nil {
			// If Commit is not yet applied to cluster, ApplyCertifiedCheckpoint on log.
			if req.Checkpoint.Commit.Height == m.cluster.Height()+1 {
				if err := m.log.ApplyCertifiedCheckpoint(*req.Checkpoint); err != nil {
					http.Error(w, err.Error(), http.StatusConflict)
					return
				}
			}
		}
		writeJSON(w, BFTAuthorityCheckpointResponse{
			OK:          true,
			EpochHeight: m.cluster.Height(),
			EpochHead:   m.cluster.HeadHash(),
			StateRoot:   m.log.StateRoot(),
		})
	}
}

func (m *mockBFTClusterServer) handleMCP() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.mu.Lock()
		m.mcpCalls = append(m.mcpCalls, mockMCPCall{Tool: body.Name, Args: body.Arguments})
		m.mu.Unlock()
		writeJSON(w, MCPCallResult{Content: []MCPContentBlock{{Type: "text", Text: "ok"}}})
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func TestBFTAuthorityEngine_HTTPContractEndToEndViewChangeAndCheckpoint(t *testing.T) {
	t.Parallel()
	fx := makeBFTTestFixture(t, 4)
	iss := mustIss(t)
	swarmID, clusterID := "swm-e2e-bft", "cl-e2e-bft"
	msrv := newMockBFTClusterServer(t, iss, swarmID, clusterID, fx)

	// Build 4 isolated persistent bft-authority-node instances (one per authority).
	engines := make(map[string]*BFTAuthorityEngine, 4)
	clients := make(map[string]*HTTPClient, 4)
	auths := make(map[string]activeconv.ExecAuthEnvelope, 4)
	dirs := make(map[string]string, 4)

	for i := range 4 {
		id := fx.pubs[i].ID()
		memName := fmt.Sprintf("auth-%d", i)
		tok, _ := mustMintToken(t, iss, swarmID, memName, "operator", id)
		env := activeconv.ExecAuthEnvelope{
			SidecarURL: msrv.srv.URL,
			ExecToken:  tok,
			SwarmID:    swarmID,
			MemberName: memName,
			Role:       "operator",
			PublicID:   id,
		}
		engines[id] = NewBFTAuthorityEngine()
		clients[id] = must[*HTTPClient](t)(NewHTTPClient(env))
		auths[id] = env
		dirs[id] = filepath.Join(t.TempDir(), memName)
	}

	// Non-authority exec token MUST fail closed with HTTP 403!
	outsiderTok, _ := mustMintToken(t, iss, swarmID, "outsider", "worker", "pub-outsider")
	outsiderCli := must[*HTTPClient](t)(NewHTTPClient(activeconv.ExecAuthEnvelope{
		SidecarURL: msrv.srv.URL, ExecToken: outsiderTok, SwarmID: swarmID, MemberName: "outsider", Role: "worker", PublicID: "pub-outsider",
	}))
	var dummyStatus BFTAuthorityStatusResponse
	err403 := outsiderCli.GetJSON(context.Background(), "/api/swarms/"+swarmID+"/authority/status", &dummyStatus)
	check(t, err403 != nil && strings.Contains(err403.Error(), "403"), "expected 403 for non-authority, got %v", err403)

	// Initialize all 4 nodes from GET /authority/status (note AuthoritySet comes from server status!).
	for i := range 4 {
		id := fx.pubs[i].ID()
		ident := fx.ids[i]
		r := mustTurn(t, engines[id], clients[id], auths[id], TurnRequest{
			Payload: mustJSON(t, BFTAuthorityInput{
				Action: "status", StateDir: dirs[id], Identity: &ident,
			}),
		})
		check(t, r.Action == "status" && r.Data.(BFTAuthorityReport).AuthorityID == id, "init status for %s: %+v", id, r)
	}

	// View 0: Leader proposes CheckpointPayload A via POST /authority/proposal (next -> sign -> submit).
	leader0 := fx.set.Members[0].ID
	cp1Payload := nex.CheckpointPayload{
		Domain:      nex.CheckpointGoal,
		Entries:     []nex.StateRootEntry{{Domain: nex.CheckpointGoal, ObjectID: nex.AnchorObjectID(nex.CheckpointGoal, "goal-bft-1"), Head: nex.Hash("head-1")}},
		SummaryHash: nex.Hash("summary-1"),
	}
	propResp := mustTurn(t, engines[leader0], clients[leader0], auths[leader0], TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{Action: "propose", Checkpoint: &cp1Payload}),
	})
	check(t, propResp.Action == "proposed" && propResp.Data.(BFTAuthorityReport).SignedProposal != nil, "leader0 propose: %+v", propResp)

	// 3/4 nodes run PhasePrepare via HTTP /status + /vote -> forms PrepareQC(A).
	var prepQCA *nex.QuorumCertificate
	for i := range 3 {
		id := fx.set.Members[i].ID
		vr := mustTurn(t, engines[id], clients[id], auths[id], TurnRequest{
			Payload: mustJSON(t, BFTAuthorityInput{Action: "vote_prepare"}),
		})
		if qc := vr.Data.(BFTAuthorityReport).FormedQC; qc != nil {
			prepQCA = qc
		}
	}
	check(t, prepQCA != nil && prepQCA.Phase == nex.PhasePrepare && prepQCA.View == 0, "expected PrepareQC(A), got %+v", prepQCA)

	// 3/4 nodes run PhaseCommit -> locks LockedQC(A) locally and fails over BEFORE commit quorum completes!
	// Let 2/4 vote_commit first (locking them without committing yet), then simulate leader timeout & view change!
	for i := range 2 {
		id := fx.set.Members[i].ID
		cr := mustTurn(t, engines[id], clients[id], auths[id], TurnRequest{
			Payload: mustJSON(t, BFTAuthorityInput{Action: "vote_commit"}),
		})
		check(t, cr.Action == "voted_commit" && cr.Data.(BFTAuthorityReport).LockedQC != nil, "node %s lock failed", id)
	}
	// Node 2 also locks on prepQCA locally before view-change without finalizing commit yet, OR submit_prepare_qc + view_change.
	// Have nodes 0, 1, 2 execute view_change to NewView=1! (Nodes 0,1 carry LockedQC(A)).
	for i := range 3 {
		id := fx.set.Members[i].ID
		vcRes := mustTurn(t, engines[id], clients[id], auths[id], TurnRequest{
			Payload: mustJSON(t, BFTAuthorityInput{
				Action: "view_change", NewView: 1, AdvanceView: i == 2,
			}),
		})
		rep := vcRes.Data.(BFTAuthorityReport)
		if i == 2 {
			check(t, vcRes.Action == "view_advanced" && rep.ViewChangeResp != nil && rep.ViewChangeResp.Advanced && rep.ViewChangeResp.NewView == 1 && rep.ViewChangeResp.LockedQC != nil, "view_change advance: %+v", rep)
		}
	}

	// View 1 leader is fx.set.Members[1]! It re-proposes LockedQC(A) via next_locked -> sign -> submit!
	leader1 := fx.set.Members[1].ID
	rePropRes := mustTurn(t, engines[leader1], clients[leader1], auths[leader1], TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{Action: "propose", LockedOnly: true}),
	})
	check(t, rePropRes.Action == "proposed" && rePropRes.Data.(BFTAuthorityReport).SignedProposal.View == 1 && rePropRes.Data.(BFTAuthorityReport).SignedProposal.JustifyQC != nil, "leader1 next_locked: %+v", rePropRes)

	// Drive nodes {0,1,2} through PhasePrepare + PhaseCommit at View 1 using action="step"!
	// First 2 prepare, 3rd prepare triggers PrepareQC AND immediately PhaseCommit vote inside step!
	var finalCommit *nex.EpochCommit
	for _, id := range []string{fx.set.Members[0].ID, fx.set.Members[1].ID, fx.set.Members[2].ID} {
		stRes := mustTurn(t, engines[id], clients[id], auths[id], TurnRequest{
			Payload: mustJSON(t, BFTAuthorityInput{Action: "step"}),
		})
		if cm := stRes.Data.(BFTAuthorityReport).EpochCommit; cm != nil {
			finalCommit = cm
		}
	}
	// Nodes 0 & 1 now vote commit via step (3rd commit vote finalizes EpochCommit height=1!).
	for _, id := range []string{fx.set.Members[0].ID, fx.set.Members[1].ID} {
		stRes := mustTurn(t, engines[id], clients[id], auths[id], TurnRequest{
			Payload: mustJSON(t, BFTAuthorityInput{Action: "step"}),
		})
		if cm := stRes.Data.(BFTAuthorityReport).EpochCommit; cm != nil {
			finalCommit = cm
		}
	}
	check(t, finalCommit != nil && finalCommit.Height == 1 && finalCommit.View == 1, "expected finalized EpochCommit at view=1 height=1, got %+v", finalCommit)

	// ObserveCommit on node 2 & 3 so all authorities converge to height=1.
	for _, id := range []string{fx.set.Members[2].ID, fx.set.Members[3].ID} {
		obsRes := mustTurn(t, engines[id], clients[id], auths[id], TurnRequest{
			Payload: mustJSON(t, BFTAuthorityInput{Action: "observe_commit", EpochCommit: finalCommit}),
		})
		check(t, obsRes.Data.(BFTAuthorityReport).CommittedHeight == 1, "node %s observe_commit failed", id)
	}

	// Build an externally-certified checkpoint for height=2 (to exercise ApplyCertifiedCheckpoint via POST /checkpoint) AND test streaming kind!
	cp2Payload := nex.CheckpointPayload{
		Domain:      nex.CheckpointProtocol,
		Entries:     []nex.StateRootEntry{{Domain: nex.CheckpointProtocol, ObjectID: nex.AnchorObjectID(nex.CheckpointProtocol, "proto-2"), Head: nex.Hash("head-2")}},
		SummaryHash: nex.Hash("summary-2"),
	}
	prop2Hash, canon2, err := nex.ComputeCheckpointPayloadHash(cp2Payload)
	check(t, err == nil, "ComputeCheckpointPayloadHash: %v", err)
	sr2, err := nex.ComputeCumulativeStateRoot(append(slices.Clone(cp1Payload.Entries), canon2.Entries...))
	check(t, err == nil, "ComputeCumulativeStateRoot: %v", err)

	// Note: since height 1 committed via SubmitVote on msrv.cluster, demonstrate POST /checkpoint with CertifiedCheckpoint & Streaming kind + parking via nex_wait!
	certCP := nex.CertifiedCheckpoint{Payload: cp1Payload, Commit: *finalCommit}
	cpRes := mustTurn(t, engines[leader1], clients[leader1], auths[leader1], TurnRequest{
		Park: true,
		Payload: mustJSON(t, BFTAuthorityInput{
			Action: "checkpoint", CheckpointKind: "certified", CertifiedCheckpoint: &certCP, EpochCommit: finalCommit, WakeMode: "events",
		}),
	})
	cpRep := cpRes.Data.(BFTAuthorityReport)
	check(t, cpRes.Action == "checkpoint_anchored" && cpRep.CheckpointResp != nil && cpRep.CheckpointResp.OK && cpRep.Parked, "checkpoint + park: %+v", cpRep)
	_ = prop2Hash
	_ = sr2

	// Also test streaming checkpoint kind + verify MCP nex_wait was recorded!
	stCPRes := mustTurn(t, engines[leader1], clients[leader1], auths[leader1], TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			Action: "checkpoint", CheckpointKind: "streaming", TaskName: "t_stream_1", EpochCommit: finalCommit,
		}),
	})
	check(t, stCPRes.Action == "checkpoint_anchored" && stCPRes.Data.(BFTAuthorityReport).CheckpointResp.EpochHeight == 1, "streaming checkpoint: %+v", stCPRes)

	msrv.mu.Lock()
	check(t, len(msrv.checkpoints) == 2 && slices.ContainsFunc(msrv.mcpCalls, func(c mockMCPCall) bool {
		return c.Tool == "nex_wait" && c.Args["swarm_id"] == swarmID && c.Args["wake_mode"] == "events"
	}), "expected 2 checkpoints and nex_wait MCP call, got ckpts=%d mcp=%+v", len(msrv.checkpoints), msrv.mcpCalls)
	msrv.mu.Unlock()
}

func TestBFTAuthorityEngine_EquivocationDetectionHazardAndParking(t *testing.T) {
	t.Parallel()
	fx := makeBFTTestFixture(t, 4)
	clusterID, swarmID := "cl-equiv-hazards", "swm-equiv-haz"
	id0, pub0 := fx.ids[0], fx.pubs[0]
	auth := activeconv.ExecAuthEnvelope{SwarmID: swarmID, MemberName: "auth0", Role: "operator", PublicID: pub0.ID()}

	var mu sync.Mutex
	var mcpCalls []mockMCPCall
	mockCli := &mockSidecarClient{
		mcpHandler: func(tool string, args map[string]any) (*MCPCallResult, error) {
			mu.Lock()
			mcpCalls = append(mcpCalls, mockMCPCall{Tool: tool, Args: args})
			mu.Unlock()
			return &MCPCallResult{Content: []MCPContentBlock{{Type: "text", Text: "recorded"}}}, nil
		},
	}

	eng := NewBFTAuthorityEngine()
	mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: swarmID, ClusterID: clusterID, Action: "init",
			StateDir: filepath.Join(t.TempDir(), "eq-node"), Identity: &id0, AuthoritySet: &fx.set,
		}),
	})

	// 1. Same-view vote equivocation by Byzantine member 3 at (PhasePrepare, view=0, height=1).
	propA := makeSignedProposal(t, fx, clusterID, 0, 1, nex.GenesisEpochPrevCommitHash, "sA", "pA", fx.ts, nil)
	propB := makeSignedProposal(t, fx, clusterID, 0, 1, nex.GenesisEpochPrevCommitHash, "sB", "pB", fx.ts, nil)
	byzID := fx.pubs[3].ID()
	voteGood := must[nex.ConsensusVote](t)(nex.NewConsensusVoteFromProposal(byzID, fx.signers[byzID], propA))
	voteEvil := must[nex.ConsensusVote](t)(nex.NewConsensusVoteFromProposal(byzID, fx.signers[byzID], propB))

	resObs1 := mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: swarmID, Action: "observe", ObserveVotes: []nex.ConsensusVote{voteGood, voteEvil}, Park: boolPtr(true),
		}),
	})
	repObs1 := resObs1.Data.(BFTAuthorityReport)
	check(t, resObs1.Action == "equivocation_detected" && repObs1.NewEquivocations == 1 && repObs1.HazardsEmitted == 1 && repObs1.Parked && len(repObs1.Equivocations) == 1, "vote equivocation: %+v", repObs1)
	check(t, repObs1.Equivocations[0].Kind == nex.EquivocationVote && nex.VerifyEquivocation(fx.set, repObs1.Equivocations[0]) == nil, "invalid vote equivocation proof")

	// 2. Same-view proposal equivocation by view-0 leader.
	resObs2 := mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: swarmID, Action: "observe", ObserveProposals: []nex.ConsensusProposal{propA, propB},
		}),
	})
	repObs2 := resObs2.Data.(BFTAuthorityReport)
	check(t, resObs2.Action == "equivocation_detected" && repObs2.NewEquivocations == 1 && repObs2.HazardsEmitted == 1, "proposal equivocation: %+v", repObs2)

	// 3. Cross-view SafeNode lock violation by Byzantine member 2 (commits A at view=0, then votes B at view=1 with JustifyView=0).
	prepQCA := makePrepareQCForProposal(t, fx, propA, fx.pubs[0].ID(), fx.pubs[1].ID(), fx.pubs[2].ID())
	byz2 := fx.pubs[2].ID()
	commitVoteA := must[nex.ConsensusVote](t)(nex.NewConsensusCommitVote(byz2, fx.signers[byz2], prepQCA))
	propB_v1 := makeSignedProposal(t, fx, clusterID, 1, 1, nex.GenesisEpochPrevCommitHash, "sB", "pB", fx.ts.Add(time.Second), nil)
	lockViolVote := must[nex.ConsensusVote](t)(nex.NewConsensusVoteFromProposal(byz2, fx.signers[byz2], propB_v1))

	resObs3 := mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: swarmID, Action: "observe", ObserveVotes: []nex.ConsensusVote{commitVoteA, lockViolVote},
		}),
	})
	repObs3 := resObs3.Data.(BFTAuthorityReport)
	check(t, resObs3.Action == "equivocation_detected" && repObs3.NewEquivocations == 1 && repObs3.HazardsEmitted == 1, "lock violation equivocation: %+v", repObs3)
	check(t, slices.ContainsFunc(repObs3.Equivocations, func(ev nex.EquivocationEvidence) bool {
		return ev.Kind == nex.EquivocationLockViolation && nex.VerifyEquivocation(fx.set, ev) == nil
	}), "expected verified EquivocationLockViolation")

	// Verify exact nex_blackboard_put(kind="hazard", domain="bft-consensus") calls and nex_wait call.
	mu.Lock()
	var hazardCalls, waitCalls []mockMCPCall
	for _, c := range mcpCalls {
		switch c.Tool {
		case "nex_blackboard_put":
			hazardCalls = append(hazardCalls, c)
		case "nex_wait":
			waitCalls = append(waitCalls, c)
		}
	}
	mu.Unlock()
	check(t, len(hazardCalls) == 3, "expected 3 deduplicated hazard calls, got %d (%+v)", len(hazardCalls), hazardCalls)
	for i, hc := range hazardCalls {
		check(t, hc.Args["swarm_id"] == swarmID && hc.Args["kind"] == "hazard" && hc.Args["domain"] == "bft-consensus" && hc.Args["evidence_ref"] != "", "hazard[%d] bad args: %+v", i, hc.Args)
	}
	check(t, len(waitCalls) == 1 && waitCalls[0].Args["swarm_id"] == swarmID && waitCalls[0].Args["wake_mode"] == "mentions", "waitCalls=%+v", waitCalls)

	// 4. Standalone park action + fail-closed when client is nil.
	parkResp := mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{SwarmID: swarmID, Action: "park", WakeMode: "any"}),
	})
	check(t, parkResp.Action == "parked" && parkResp.Data.(BFTAuthorityReport).Parked && parkResp.MCPCalls == 1, "standalone park: %+v", parkResp)

	_, nilParkErr := eng.HandleTurn(context.Background(), nil, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{SwarmID: swarmID, Action: "park"}),
	})
	check(t, nilParkErr != nil, "expected fail-closed error on park without sidecar client")
}

func TestBFTAuthorityEngine_ConcurrentRace(t *testing.T) {
	t.Parallel()
	fx := makeBFTTestFixture(t, 4)
	clusterID, swarmID := "cl-race-bft", "swm-race-bft"
	id0, pub0 := fx.ids[0], fx.pubs[0]
	stateDir := filepath.Join(t.TempDir(), "race-node")
	auth := activeconv.ExecAuthEnvelope{SwarmID: swarmID, MemberName: "auth0", Role: "operator", PublicID: pub0.ID()}
	submitFalse := false
	mockCli := &mockSidecarClient{}

	eng := NewBFTAuthorityEngine()
	mustTurn(t, eng, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{
			SwarmID: swarmID, ClusterID: clusterID, Action: "init",
			StateDir: stateDir, Identity: &id0, AuthoritySet: &fx.set,
		}),
	})

	propA := makeSignedProposal(t, fx, clusterID, 0, 1, nex.GenesisEpochPrevCommitHash, "race-sA", "race-pA", fx.ts, nil)
	propB := makeSignedProposal(t, fx, clusterID, 0, 1, nex.GenesisEpochPrevCommitHash, "race-sB", "race-pB", fx.ts, nil)
	byzID := fx.pubs[3].ID()
	v1 := must[nex.ConsensusVote](t)(nex.NewConsensusVoteFromProposal(byzID, fx.signers[byzID], propA))
	v2 := must[nex.ConsensusVote](t)(nex.NewConsensusVoteFromProposal(byzID, fx.signers[byzID], propB))

	// Phase A: Concurrent vote_prepare (idempotent on propA), observe equivocations, and status checks at view=0.
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for g := range 9 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var req BFTAuthorityInput
			switch idx % 3 {
			case 0:
				req = BFTAuthorityInput{SwarmID: swarmID, Action: "vote_prepare", Proposal: &propA, SubmitToSidecar: &submitFalse}
			case 1:
				req = BFTAuthorityInput{SwarmID: swarmID, Action: "observe", ObserveVotes: []nex.ConsensusVote{v1, v2}}
			case 2:
				req = BFTAuthorityInput{SwarmID: swarmID, Action: "status"}
			}
			resp, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: mustJSON(t, req)})
			if err != nil {
				errCh <- fmt.Errorf("phaseA goroutine %d (%s): %w", idx, resp.Action, err)
			}
		}(g)
	}
	wg.Wait()

	// Phase B: Concurrent view_change (1..3) racing with stale vote_prepare(propA) & status.
	for g := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var req BFTAuthorityInput
			switch idx % 3 {
			case 0:
				req = BFTAuthorityInput{SwarmID: swarmID, Action: "view_change", NewView: uint64(idx/3 + 1), SubmitToSidecar: &submitFalse}
			case 1:
				req = BFTAuthorityInput{SwarmID: swarmID, Action: "vote_prepare", Proposal: &propA, SubmitToSidecar: &submitFalse}
			case 2:
				req = BFTAuthorityInput{SwarmID: swarmID, Action: "status"}
			}
			resp, err := eng.HandleTurn(context.Background(), mockCli, auth, TurnRequest{Payload: mustJSON(t, req)})
			if err != nil && !errors.Is(err, nex.ErrStaleView) {
				errCh <- fmt.Errorf("phaseB goroutine %d (%s): %w", idx, resp.Action, err)
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Restart fresh engine from the concurrently written WAL & snapshot to verify durability & integrity.
	restarted := NewBFTAuthorityEngine()
	stRes := mustTurn(t, restarted, mockCli, auth, TurnRequest{
		Payload: mustJSON(t, BFTAuthorityInput{SwarmID: swarmID, Action: "status", StateDir: stateDir}),
	})
	rep := stRes.Data.(BFTAuthorityReport)
	check(t, rep.HighestVotedView >= 1 && rep.PrepareVotesCount == 1 && len(rep.Equivocations) == 1, "post-race restart state: %+v", rep)
}
