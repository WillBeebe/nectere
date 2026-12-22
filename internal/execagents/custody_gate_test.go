package execagents

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/release"
	"github.com/WillBeebe/nexum/v3/nex"
)

type custodyGateFixture struct {
	dir        string
	now        time.Time
	namespace  string
	swarmID    string
	brokerID   string
	authorID   nex.Identity
	authorPub  nex.Public
	w1ID       nex.Identity
	w1Pub      nex.Public
	w2ID       nex.Identity
	w2Pub      nex.Public
	brokerPriv ed25519.PrivateKey
	brokerPub  ed25519.PublicKey
	ownerPriv  ed25519.PrivateKey
	ownerPub   ed25519.PublicKey
	custPriv   ed25519.PrivateKey
	custPub    ed25519.PublicKey
	relPriv    ed25519.PrivateKey
	relPub     ed25519.PublicKey
	cfg        CustodyGateConfig
}

func newCustodyGateFixture(t *testing.T, namespace string) *custodyGateFixture {
	t.Helper()
	dir := t.TempDir()
	now := time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC)

	ids, pubs := mustNewNexActors(t, 3)
	brokerPriv, brokerPub, err := buildbroker.GenerateSigningKeyPair()
	check(t, err == nil, "GenerateSigningKeyPair(broker): %v", err)
	ownerPub, ownerPriv, err := release.GenerateKeyPair()
	check(t, err == nil, "GenerateKeyPair(owner): %v", err)
	custPub, custPriv, err := release.GenerateKeyPair()
	check(t, err == nil, "GenerateKeyPair(custodian): %v", err)
	relPub, relPriv, err := release.GenerateKeyPair()
	check(t, err == nil, "GenerateKeyPair(release): %v", err)

	pinned := map[string]nex.PinnedWitness{
		pubs[1].ID(): {Public: pubs[1], OperatorID: "op-alpha"},
		pubs[2].ID(): {Public: pubs[2], OperatorID: "op-beta"},
	}
	policy := nex.DefaultCustodyPolicy(namespace, pinned, 2)
	brokerID := "broker-enclave-1"

	cfg := CustodyGateConfig{
		CustodianPeerID:     "custodian-peer-1",
		Policy:              policy,
		CustodianSignerKey:  custPriv,
		OwnerPublicKeyBytes: ownerPub,
		PinnedBrokerKeys: map[string]string{
			brokerID: hex.EncodeToString(brokerPub),
		},
		StateDBPath:  filepath.Join(dir, "custody_state.sqlite"),
		AuditLogPath: filepath.Join(dir, "custody_audit.jsonl"),
	}
	if namespace == nex.CustodyNamespaceRelease {
		cfg.ReleaseSignerKey = relPriv
	}

	return &custodyGateFixture{
		dir:        dir,
		now:        now,
		namespace:  namespace,
		swarmID:    "swm-custody-gate-1",
		brokerID:   brokerID,
		authorID:   ids[0],
		authorPub:  pubs[0],
		w1ID:       ids[1],
		w1Pub:      pubs[1],
		w2ID:       ids[2],
		w2Pub:      pubs[2],
		brokerPriv: brokerPriv,
		brokerPub:  brokerPub,
		ownerPriv:  ownerPriv,
		ownerPub:   ownerPub,
		custPriv:   custPriv,
		custPub:    custPub,
		relPriv:    relPriv,
		relPub:     relPub,
		cfg:        cfg,
	}
}

func (fx *custodyGateFixture) makeReleaseManifestBytes(t *testing.T, version string) (release.Manifest, []byte) {
	t.Helper()
	m := release.Manifest{
		Schema:  release.ManifestSchemaVersion,
		Version: version,
		Channel: "stable",
		GitSHA:  "dc0f4e9bc9986a13c242d9c17dfe2af02067f3a9",
		BuiltAt: fx.now.Add(-2 * time.Minute),
		Rollout: release.DefaultRolloutPolicy(),
		Platforms: map[string]release.PlatformBundle{
			"linux/amd64": {
				URL:    "https://example.com/releases/nectere-" + version + "-linux-amd64.tar.gz",
				SHA256: sha256HexBytes([]byte("tarball-" + version)),
				Size:   4096,
				Binaries: map[string]string{
					"nectere-exec": sha256HexBytes([]byte("bin-nectere-exec-" + version)),
				},
			},
		},
		KeyID: release.KeyID(fx.relPub),
	}
	raw, err := json.Marshal(m)
	check(t, err == nil, "marshal release manifest: %v", err)
	return m, raw
}

func (fx *custodyGateFixture) makeSignedReceipt(t *testing.T, runnerID string, priv ed25519.PrivateKey, exitCode int, outputSHA string) (buildbroker.ExecutionReceipt, []byte, string) {
	t.Helper()
	rec, err := buildbroker.SignExecutionReceipt(priv, buildbroker.ExecutionReceipt{
		RunnerID:             runnerID,
		WorkspaceKey:         "ws-custody-1",
		BaseCommitSHA:        "dc0f4e9bc9986a13c242d9c17dfe2af02067f3a9",
		TreeSHA256:           sha256HexBytes([]byte("tree-" + outputSHA)),
		InputBundleSHA256:    sha256HexBytes([]byte("input-" + outputSHA)),
		OutputArtifactSHA256: outputSHA,
		CommandArgv:          []string{"go", "test", "./..."},
		ExitCode:             exitCode,
		StdoutSHA256:         sha256HexBytes([]byte("ok\n")),
		StdoutTail:           "ok\n",
		StdoutBytes:          3,
		DurationMs:           42,
		TimestampUTC:         fx.now.Add(-30 * time.Second),
	})
	check(t, err == nil, "SignExecutionReceipt: %v", err)
	raw, err := json.Marshal(rec)
	check(t, err == nil, "marshal receipt: %v", err)
	return rec, raw, sha256HexBytes(raw)
}

func (fx *custodyGateFixture) signActionCardReply(t *testing.T, priv ed25519.PrivateKey, claim nex.BoundaryProofClaim, actionID string, signedAt time.Time, wirePrefixed bool) []byte {
	t.Helper()
	digest, err := CustodyClaimApprovalDigest(claim)
	check(t, err == nil, "CustodyClaimApprovalDigest: %v", err)
	pub := priv.Public().(ed25519.PublicKey)
	reply := custodyActionCardReply{
		Schema:      CustodyGateActionCardReplySchema,
		CardID:      claim.ClaimID,
		ActionID:    actionID,
		Text:        actionID,
		Nonce:       digest,
		SwarmID:     claim.SwarmID,
		TaskName:    "task-" + claim.Namespace,
		GateID:      claim.Namespace,
		OwnerPubKey: bytes.Clone(pub),
		SignedAt:    signedAt.UTC(),
	}
	reply.Signature = ed25519.Sign(priv, reply.signingBytes())
	rawJSON, err := json.Marshal(reply)
	check(t, err == nil, "marshal action card reply: %v", err)
	if wirePrefixed {
		return []byte(CustodyGateActionCardWirePrefix + string(rawJSON))
	}
	return rawJSON
}

func (fx *custodyGateFixture) makeApplyRequest(t *testing.T, reqID, idemKey string, kind nex.PacketKind, payload []byte, attachActionCard bool) CustodyGateApplyRequest {
	t.Helper()
	streamID := "stream-" + idemKey
	builder, err := nex.BuildPacketStream(fx.authorID, streamID, kind, payload, 1024, fx.now.Add(-20*time.Second))
	check(t, err == nil, "BuildPacketStream: %v", err)
	manifest, err := builder.Manifest("custody payload stream")
	check(t, err == nil, "builder.Manifest: %v", err)
	seal, err := builder.Seal("custody payload seal")
	check(t, err == nil, "builder.Seal: %v", err)
	pkts := builder.Packets()
	proofs := make([]nex.PacketMerkleProof, len(pkts))
	for i := range pkts {
		proofs[i], err = builder.ProofAt(uint64(i))
		check(t, err == nil, "ProofAt(%d): %v", i, err)
	}

	payloadSHA := sha256HexBytes(payload)
	_, receiptJSON, receiptDigest := fx.makeSignedReceipt(t, fx.brokerID, fx.brokerPriv, 0, payloadSHA)
	reviewBind := nex.ComputeCustodyReviewBinding(fx.swarmID, fx.namespace, streamID, payloadSHA, receiptDigest)

	rev1, err := nex.SignGradedReview(fx.w1ID, nex.GradedReview{
		ProtocolID:      fx.swarmID,
		StageID:         fx.namespace,
		TargetDigest:    payloadSHA,
		ReviewerID:      fx.w1Pub.ID(),
		ModelFamily:     "model-alpha",
		Severity:        nex.SeverityAdvisory,
		Approve:         true,
		Score:           0.96,
		Assessment:      "verified boundary proof",
		ChallengeDigest: reviewBind,
	})
	check(t, err == nil, "SignGradedReview(w1): %v", err)
	rev2, err := nex.SignGradedReview(fx.w2ID, nex.GradedReview{
		ProtocolID:      fx.swarmID,
		StageID:         fx.namespace,
		TargetDigest:    payloadSHA,
		ReviewerID:      fx.w2Pub.ID(),
		ModelFamily:     "model-beta",
		Severity:        nex.SeverityMinor,
		Approve:         true,
		Score:           0.94,
		Assessment:      "independently verified boundary proof",
		ChallengeDigest: reviewBind,
	})
	check(t, err == nil, "SignGradedReview(w2): %v", err)

	sod := nex.CausalSoDProofBundle{
		Actors: []nex.ActorIdentity{
			{ID: fx.authorPub.ID(), PubKey: bytes.Clone(fx.authorPub.Signing), ModelFamily: "model-gamma", ConvID: "conv-author"},
			{ID: fx.w1Pub.ID(), PubKey: bytes.Clone(fx.w1Pub.Signing), ModelFamily: "model-alpha", ConvID: "conv-w1"},
			{ID: fx.w2Pub.ID(), PubKey: bytes.Clone(fx.w2Pub.Signing), ModelFamily: "model-beta", ConvID: "conv-w2"},
		},
		Stages: []nex.StageArtifactEvent{{
			StageID:           "stage-" + fx.namespace,
			Generation:        1,
			WorkerID:          fx.authorPub.ID(),
			Reviewers:         []string{fx.w1Pub.ID(), fx.w2Pub.ID()},
			ArtifactLineageID: payloadSHA,
		}},
	}

	claim := nex.BoundaryProofClaim{
		Version:                nex.BoundaryClaimVersionV1,
		ClaimID:                "claim-" + idemKey,
		SwarmID:                fx.swarmID,
		Namespace:              fx.namespace,
		IdempotencyKey:         idemKey,
		PayloadKind:            kind,
		PayloadSHA256:          payloadSHA,
		BrokerID:               fx.brokerID,
		AuthorPub:              fx.authorPub,
		Manifest:               manifest,
		Seal:                   seal,
		SelectedPackets:        pkts,
		Proofs:                 proofs,
		ExecutionReceiptDigest: receiptDigest,
		Reviews:                []nex.GradedReview{rev1, rev2},
		SoDBundle:              sod,
		CreatedAtUTC:           fx.now.Add(-15 * time.Second).Format(time.RFC3339Nano),
		ExpiresAtUTC:           fx.now.Add(15 * time.Minute).Format(time.RFC3339Nano),
	}

	var actionRaw []byte
	if attachActionCard {
		actionRaw = fx.signActionCardReply(t, fx.ownerPriv, claim, "approve", fx.now.Add(-5*time.Second), true)
	}

	return CustodyGateApplyRequest{
		RequestID:          reqID,
		IdempotencyKey:     idemKey,
		SourcePeer:         "peer-swarm-parent",
		Namespace:          fx.namespace,
		Claim:              claim,
		ReceiptJSON:        receiptJSON,
		ActionCardReplyRaw: actionRaw,
		TimestampUTC:       fx.now.Format(time.RFC3339Nano),
	}
}

func (fx *custodyGateFixture) newEngine(t *testing.T, opts ...CustodyGateOption) *CustodyGateEngine {
	t.Helper()
	allOpts := append([]CustodyGateOption{WithCustodyClock(func() time.Time { return fx.now })}, opts...)
	eng, err := NewCustodyGateEngineWithConfig(fx.cfg, allOpts...)
	check(t, err == nil, "NewCustodyGateEngineWithConfig: %v", err)
	t.Cleanup(func() { _ = eng.Close() })
	return eng
}

func createRealGitBundle(t *testing.T, workDir, filename, content string) ([]byte, string) {
	t.Helper()
	run := func(dir string, args ...string) string {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = scrubbedGitEnv(workDir)
		out, err := cmd.CombinedOutput()
		check(t, err == nil, "git %v failed: %v\n%s", args, err, string(out))
		return strings.TrimSpace(string(out))
	}
	repoDir := filepath.Join(workDir, "src-repo")
	run(workDir, "init", "-q", repoDir)
	run(repoDir, "config", "user.email", "custody-test@example.com")
	run(repoDir, "config", "user.name", "Custody Test")
	check(t, os.WriteFile(filepath.Join(repoDir, filename), []byte(content), 0o600) == nil, "write repo file")
	run(repoDir, "add", filename)
	run(repoDir, "commit", "-qm", "initial custody commit")
	commitSHA := run(repoDir, "rev-parse", "HEAD")
	bundlePath := filepath.Join(workDir, "commit.bundle")
	run(repoDir, "bundle", "create", bundlePath, "HEAD")
	bundleBytes, err := os.ReadFile(bundlePath)
	check(t, err == nil, "read git bundle: %v", err)
	return bundleBytes, commitSHA
}

// Case 1: Valid release + release.VerifyManifestDetached/JSON + VerifyCustodyAuditLog + wire signature parity.
func TestCustodyGate_ValidReleaseAndAuditLog(t *testing.T) {
	t.Parallel()
	fx := newCustodyGateFixture(t, nex.CustodyNamespaceRelease)
	eng := fx.newEngine(t)

	manifest, manifestBytes := fx.makeReleaseManifestBytes(t, "v1.4.0")
	req := fx.makeApplyRequest(t, "req-rel-1", "idem-rel-1", nex.PacketKindRelease, manifestBytes, true)

	resp, err := eng.Apply(context.Background(), req)
	check(t, err == nil, "Apply release failed: %v", err)
	check(t, resp.Confirmed && resp.ActionCardVerified, "unexpected response flags: %+v", resp)
	check(t, resp.RequestID == req.RequestID && resp.IdempotencyKey == req.IdempotencyKey, "id mismatch: %+v", resp)
	check(t, resp.PolicyHash == fx.cfg.PolicyHash() && isValidCustodySHA256Hex(resp.PolicyHash), "policy_hash=%q want=%q", resp.PolicyHash, fx.cfg.PolicyHash())
	check(t, resp.PayloadSHA256 == sha256HexBytes(manifestBytes), "payload_sha256 mismatch")

	// Verify Ed25519 custodian response signature both via helper and exact comlinkbridge wire bytes.
	check(t, VerifyCustodyGateApplyResponse(resp, fx.custPub) == nil, "VerifyCustodyGateApplyResponse failed")
	rawSigning, err := resp.CanonicalSigningBytes()
	check(t, err == nil, "CanonicalSigningBytes: %v", err)
	check(t, bytes.HasPrefix(rawSigning, []byte("comlink/custody-apply-response/v1\x00")), "missing canonical domain prefix")
	check(t, ed25519.Verify(fx.custPub, rawSigning, resp.Signature), "direct ed25519 verify failed")

	// Verify detached release manifest signature via both release.VerifyManifestDetached and release.VerifyManifestJSON.
	sigHex, ok := resp.Output["signature_hex"].(string)
	check(t, ok && len(sigHex) == 128, "expected 128-char hex signature_hex, got %v", resp.Output["signature_hex"])
	keyID, ok := resp.Output["key_id"].(string)
	check(t, ok && keyID == release.KeyID(fx.relPub), "key_id = %q want %q", keyID, release.KeyID(fx.relPub))

	check(t, release.VerifyManifestDetached(manifest, []byte(sigHex), fx.relPub) == nil, "release.VerifyManifestDetached failed")
	verifiedManifest, err := release.VerifyManifestJSON(manifestBytes, []byte(sigHex), fx.relPub)
	check(t, err == nil && verifiedManifest.Version == "v1.4.0", "release.VerifyManifestJSON: err=%v m=%+v", err, verifiedManifest)

	// Verify strict 0600 modes on DB and audit log and verify hash chain via VerifyCustodyAuditLog.
	for _, p := range []string{fx.cfg.StateDBPath, fx.cfg.AuditLogPath} {
		st, sErr := os.Lstat(p)
		check(t, sErr == nil && st.Mode().IsRegular() && st.Mode().Perm() == 0o600, "path %s mode=%v err=%v", p, st.Mode().Perm(), sErr)
	}
	entries, err := VerifyCustodyAuditLog(fx.cfg.AuditLogPath)
	check(t, err == nil && len(entries) == 1, "VerifyCustodyAuditLog: err=%v len=%d", err, len(entries))
	check(t, entries[0].Seq == 1 && entries[0].Confirmed && entries[0].Action == "apply" && entries[0].ActionCardVerified && entries[0].PrevHash == CustodyAuditLogGenesisHash, "audit[0]=%+v", entries[0])

	// Also verify bare-JSON ActionCard reply attached directly in Claim.ActionReply (no wire prefix).
	manifest2, manifestBytes2 := fx.makeReleaseManifestBytes(t, "v1.4.0-rc.1")
	reqBare := fx.makeApplyRequest(t, "req-rel-bare", "idem-rel-bare", nex.PacketKindRelease, manifestBytes2, false)
	reqBare.Claim.ActionReply = fx.signActionCardReply(t, fx.ownerPriv, reqBare.Claim, "approve", fx.now.Add(-4*time.Second), false)
	respBare, err := eng.Apply(context.Background(), reqBare)
	check(t, err == nil && respBare.Confirmed && respBare.ActionCardVerified, "bare Claim.ActionReply release: err=%v resp=%+v", err, respBare)
	sigHexBare, _ := respBare.Output["signature_hex"].(string)
	check(t, release.VerifyManifestDetached(manifest2, []byte(sigHexBare), fx.relPub) == nil, "bare release detached verify failed")

	// Tampering 1 byte in the audit log must fail VerifyCustodyAuditLog.
	rawLog, err := os.ReadFile(fx.cfg.AuditLogPath)
	check(t, err == nil, "read audit log: %v", err)
	tamperedPath := filepath.Join(fx.dir, "tampered_audit.jsonl")
	tampered := bytes.Replace(rawLog, []byte(`"apply"`), []byte(`"APPLY"`), 1)
	check(t, os.WriteFile(tamperedPath, tampered, 0o600) == nil, "write tampered audit log")
	_, err = VerifyCustodyAuditLog(tamperedPath)
	check(t, errors.Is(err, ErrCustodyGateAuditLog), "expected ErrCustodyGateAuditLog on tampered log, got %v", err)
}

// Case 2: Release missing/forged/expired/wrong-claim ActionCard + RequireActionCard=false config rejection.
func TestCustodyGate_ReleaseActionCardEnforcement(t *testing.T) {
	t.Parallel()
	fx := newCustodyGateFixture(t, nex.CustodyNamespaceRelease)

	// Config rejection: RequireActionCard=false strictly rejected on release.
	badCfg := fx.cfg
	badCfg.Policy.RequireActionCard = false
	check(t, errors.Is(badCfg.Validate(), nex.ErrCustodyActionCardRequired), "expected RequireActionCard=false rejection on release, got %v", badCfg.Validate())
	_, err := NewCustodyGateEngineWithConfig(badCfg)
	check(t, errors.Is(err, nex.ErrCustodyActionCardRequired), "NewCustodyGateEngineWithConfig must reject RequireActionCard=false on release: %v", err)

	eng := fx.newEngine(t)
	_, manifestBytes := fx.makeReleaseManifestBytes(t, "v1.4.1")

	// Missing ActionCard on release.
	missingReq := fx.makeApplyRequest(t, "req-rel-missing", "idem-rel-missing", nex.PacketKindRelease, manifestBytes, false)
	resp, err := eng.Apply(context.Background(), missingReq)
	check(t, errors.Is(err, nex.ErrCustodyActionCardRequired) && !resp.Confirmed, "missing ActionCard: err=%v resp=%+v", err, resp)
	check(t, VerifyCustodyGateApplyResponse(resp, fx.custPub) == nil, "rejected response must be validly signed")

	// Forged ActionCard (signed by rogue key).
	_, roguePriv, err := release.GenerateKeyPair()
	check(t, err == nil, "generate rogue key: %v", err)
	forgedReq := fx.makeApplyRequest(t, "req-rel-forged", "idem-rel-forged", nex.PacketKindRelease, manifestBytes, false)
	forgedReq.ActionCardReplyRaw = fx.signActionCardReply(t, roguePriv, forgedReq.Claim, "approve", fx.now.Add(-2*time.Second), true)
	_, err = eng.Apply(context.Background(), forgedReq)
	check(t, errors.Is(err, ErrCustodyGateActionCard), "forged ActionCard expected ErrCustodyGateActionCard, got %v", err)

	// Non-approve ActionCard ("deny").
	denyReq := fx.makeApplyRequest(t, "req-rel-deny", "idem-rel-deny", nex.PacketKindRelease, manifestBytes, false)
	denyReq.ActionCardReplyRaw = fx.signActionCardReply(t, fx.ownerPriv, denyReq.Claim, "deny", fx.now.Add(-2*time.Second), false)
	_, err = eng.Apply(context.Background(), denyReq)
	check(t, errors.Is(err, ErrCustodyGateActionCard), "deny ActionCard expected ErrCustodyGateActionCard, got %v", err)

	// Expired ActionCard (signed after claim expiration / future signed_at).
	expReq := fx.makeApplyRequest(t, "req-rel-exp", "idem-rel-exp", nex.PacketKindRelease, manifestBytes, false)
	expReq.ActionCardReplyRaw = fx.signActionCardReply(t, fx.ownerPriv, expReq.Claim, "approve", fx.now.Add(20*time.Minute), true)
	_, err = eng.Apply(context.Background(), expReq)
	check(t, errors.Is(err, ErrCustodyGateActionCard), "expired/future ActionCard expected ErrCustodyGateActionCard, got %v", err)

	// Expired approval window (nowUTC after ExpiresAtUTC).
	pastNow := fx.now.Add(30 * time.Minute)
	validReqForExp := fx.makeApplyRequest(t, "req-rel-winexp", "idem-rel-winexp", nex.PacketKindRelease, manifestBytes, true)
	_, err = VerifyCustodyGateActionCardReplyWithExpiry(validReqForExp.Claim, validReqForExp.ActionCardReplyRaw, fx.ownerPub, true, time.Time{}, pastNow)
	check(t, errors.Is(err, ErrCustodyGateActionCard), "expired approval window expected ErrCustodyGateActionCard, got %v", err)

	// Wrong-claim ActionCard (signed for a different claim digest).
	otherReq := fx.makeApplyRequest(t, "req-rel-other", "idem-rel-other", nex.PacketKindRelease, manifestBytes, false)
	wrongClaimReq := fx.makeApplyRequest(t, "req-rel-wrongclaim", "idem-rel-wrongclaim", nex.PacketKindRelease, manifestBytes, false)
	wrongClaimReq.ActionCardReplyRaw = fx.signActionCardReply(t, fx.ownerPriv, otherReq.Claim, "approve", fx.now.Add(-2*time.Second), true)
	_, err = eng.Apply(context.Background(), wrongClaimReq)
	check(t, errors.Is(err, ErrCustodyGateActionCard), "wrong-claim ActionCard expected ErrCustodyGateActionCard, got %v", err)

	// Conflicting action_card_reply_raw vs claim.action_reply.
	conflictReq := fx.makeApplyRequest(t, "req-rel-conflict-card", "idem-rel-conflict-card", nex.PacketKindRelease, manifestBytes, true)
	conflictReq.Claim.ActionReply = fx.signActionCardReply(t, fx.ownerPriv, conflictReq.Claim, "approve", fx.now.Add(-1*time.Second), false)
	_, err = eng.Apply(context.Background(), conflictReq)
	check(t, errors.Is(err, ErrCustodyGateActionCard), "conflicting ActionCard expected ErrCustodyGateActionCard, got %v", err)

	// Verify all 6 rejected attempts were appended to the hash-chained audit log.
	entries, err := VerifyCustodyAuditLog(fx.cfg.AuditLogPath)
	check(t, err == nil && len(entries) == 6, "audit log after rejections: err=%v len=%d", err, len(entries))
	for i, ent := range entries {
		check(t, !ent.Confirmed && ent.Action == "reject" && ent.Error != "", "entry[%d]=%+v", i, ent)
	}
}

// Case 3: Valid autonomous git_push pushing real git bundle to bare temp repo + disallowed remote/branch/flag injection rejection.
func TestCustodyGate_ValidGitPushAndSafetyRejections(t *testing.T) {
	t.Parallel()
	fx := newCustodyGateFixture(t, nex.CustodyNamespaceGitPush)
	check(t, !fx.cfg.Policy.RequireActionCard, "git_push default policy should be autonomous (RequireActionCard=false)")

	// Create real git bundle and bare destination repo.
	bundleWorkDir := t.TempDir()
	bundleBytes, commitSHA := createRealGitBundle(t, bundleWorkDir, "release.txt", "blind-effect-custody-v1.4\n")
	remoteBare := filepath.Join(t.TempDir(), "remote.git")
	initCmd := exec.Command("git", "init", "--bare", "--quiet", remoteBare)
	initCmd.Env = scrubbedGitEnv(bundleWorkDir)
	out, err := initCmd.CombinedOutput()
	check(t, err == nil, "git init bare remote: %v\n%s", err, string(out))

	// Config validation rejects flag injection, traversal, control chars, and force '+' in remotes/branches.
	for _, badRemote := range []string{"-u", "--upload-pack=sh", "/tmp/../escape.git", "+origin", "origin\n--force", "ext::sh -c id", "remote with space"} {
		badCfg := fx.cfg
		badCfg.AllowedPushRemotes = []string{badRemote}
		badCfg.AllowedPushBranches = []string{"main"}
		check(t, errors.Is(badCfg.Validate(), ErrCustodyGateConfig), "expected config rejection for bad remote %q", badRemote)
	}
	for _, badBranch := range []string{"-main", "--all", "+main", "+refs/heads/main", "../main", "a..b", "main\n", "main:other", "refs/notes/foo"} {
		badCfg := fx.cfg
		badCfg.AllowedPushRemotes = []string{remoteBare}
		badCfg.AllowedPushBranches = []string{badBranch}
		check(t, errors.Is(badCfg.Validate(), ErrCustodyGateConfig), "expected config rejection for bad branch %q", badBranch)
	}

	fx.cfg.AllowedPushRemotes = []string{remoteBare}
	fx.cfg.AllowedPushBranches = []string{"main"}
	eng := fx.newEngine(t)

	// Valid autonomous git_push (empty ActionCard reply).
	req := fx.makeApplyRequest(t, "req-git-1", "idem-git-1", nex.PacketKindBundle, bundleBytes, false)
	req.Remote = remoteBare
	req.Branch = "main"

	resp, err := eng.Apply(context.Background(), req)
	check(t, err == nil, "Apply git_push failed: %v", err)
	check(t, resp.Confirmed && !resp.ActionCardVerified, "unexpected git_push resp: %+v", resp)
	check(t, VerifyCustodyGateApplyResponse(resp, fx.custPub) == nil, "VerifyCustodyGateApplyResponse(git_push) failed")
	check(t, resp.Output["commit_sha"] == commitSHA && resp.Output["target_ref"] == "refs/heads/main", "output=%+v", resp.Output)

	// Verify commit actually landed on bare temp remote repo.
	revCmd := exec.Command("git", "--git-dir="+remoteBare, "rev-parse", "refs/heads/main")
	revCmd.Env = scrubbedGitEnv(bundleWorkDir)
	gotSHA, err := revCmd.CombinedOutput()
	check(t, err == nil && strings.TrimSpace(string(gotSHA)) == commitSHA, "remote refs/heads/main = %q (err=%v), want %q", strings.TrimSpace(string(gotSHA)), err, commitSHA)

	// Divergent commit bundle must be rejected (non-force push only, never '+').
	divergentBundle, _ := createRealGitBundle(t, t.TempDir(), "divergent.txt", "unrelated-history\n")
	divReq := fx.makeApplyRequest(t, "req-git-div", "idem-git-div", nex.PacketKindBundle, divergentBundle, false)
	divReq.Remote = remoteBare
	divReq.Branch = "main"
	_, err = eng.Apply(context.Background(), divReq)
	check(t, errors.Is(err, ErrCustodyGateActuation), "divergent non-fast-forward push must fail closed, got %v", err)

	// Disallowed remote, disallowed branch, and runtime flag/force injection must fail closed.
	for i, tc := range []struct {
		name   string
		remote string
		branch string
	}{
		{"disallowed_remote", filepath.Join(t.TempDir(), "other.git"), "main"},
		{"disallowed_branch", remoteBare, "production"},
		{"flag_injection_remote", "--upload-pack=sh", "main"},
		{"traversal_remote", remoteBare + "/../escape.git", "main"},
		{"force_branch", remoteBare, "+main"},
		{"flag_branch", remoteBare, "--delete"},
		{"traversal_branch", remoteBare, "feat/../main"},
		{"control_char_branch", remoteBare, "main\x00"},
	} {
		badReq := fx.makeApplyRequest(t, fmt.Sprintf("req-git-bad-%d", i), fmt.Sprintf("idem-git-bad-%d", i), nex.PacketKindBundle, bundleBytes, false)
		badReq.Remote = tc.remote
		badReq.Branch = tc.branch
		_, err := eng.Apply(context.Background(), badReq)
		check(t, errors.Is(err, ErrCustodyGatePolicy), "%s expected ErrCustodyGatePolicy, got %v", tc.name, err)
	}

	// Non-empty forged ActionCard on autonomous git_push must still be verified and rejected.
	_, roguePriv, err := release.GenerateKeyPair()
	check(t, err == nil, "rogue key: %v", err)
	forgedCardGit := fx.makeApplyRequest(t, "req-git-badcard", "idem-git-badcard", nex.PacketKindBundle, bundleBytes, false)
	forgedCardGit.Remote = remoteBare
	forgedCardGit.Branch = "main"
	forgedCardGit.ActionCardReplyRaw = fx.signActionCardReply(t, roguePriv, forgedCardGit.Claim, "approve", fx.now.Add(-2*time.Second), true)
	_, err = eng.Apply(context.Background(), forgedCardGit)
	check(t, errors.Is(err, ErrCustodyGateActionCard), "forged optional ActionCard on git_push expected ErrCustodyGateActionCard, got %v", err)
}

// Case 4: Unpinned / self-signed witness rejection.
func TestCustodyGate_UnpinnedAndSelfSignedWitness(t *testing.T) {
	t.Parallel()
	fx := newCustodyGateFixture(t, nex.CustodyNamespaceGitPush)
	actCalls := atomic.Int64{}
	eng := fx.newEngine(t, WithCustodyActuatorFunc(func(context.Context, CustodyActuationInput) (CustodyActuationResult, error) {
		actCalls.Add(1)
		return CustodyActuationResult{ExternalReceiptID: "noop"}, nil
	}))

	payload := []byte("witness-check-payload")
	req := fx.makeApplyRequest(t, "req-unpin-1", "idem-unpin-1", nex.PacketKindBundle, payload, false)

	// Replace witness 2 with an unpinned rogue identity.
	rogueIDs, roguePubs := mustNewNexActors(t, 1)
	reviewBind := nex.ComputeCustodyReviewBinding(fx.swarmID, fx.namespace, req.Claim.Manifest.StreamID, req.Claim.PayloadSHA256, req.Claim.ExecutionReceiptDigest)
	rogueRev, err := nex.SignGradedReview(rogueIDs[0], nex.GradedReview{
		ProtocolID:      fx.swarmID,
		StageID:         fx.namespace,
		TargetDigest:    req.Claim.PayloadSHA256,
		ReviewerID:      roguePubs[0].ID(),
		ModelFamily:     "model-rogue",
		Severity:        nex.SeverityAdvisory,
		Approve:         true,
		Score:           1.0,
		Assessment:      "self-minted unpinned approval",
		ChallengeDigest: reviewBind,
	})
	check(t, err == nil, "SignGradedReview(rogue): %v", err)
	req.Claim.Reviews[1] = rogueRev

	_, err = eng.Apply(context.Background(), req)
	check(t, errors.Is(err, nex.ErrCustodyUnpinnedWitness), "unpinned witness expected ErrCustodyUnpinnedWitness, got %v", err)

	// Self-signed by author (unpinned).
	selfReq := fx.makeApplyRequest(t, "req-self-1", "idem-self-1", nex.PacketKindBundle, payload, false)
	selfBind := nex.ComputeCustodyReviewBinding(fx.swarmID, fx.namespace, selfReq.Claim.Manifest.StreamID, selfReq.Claim.PayloadSHA256, selfReq.Claim.ExecutionReceiptDigest)
	selfRev, err := nex.SignGradedReview(fx.authorID, nex.GradedReview{
		ProtocolID:      fx.swarmID,
		StageID:         fx.namespace,
		TargetDigest:    selfReq.Claim.PayloadSHA256,
		ReviewerID:      fx.authorPub.ID(),
		ModelFamily:     "model-gamma",
		Severity:        nex.SeverityAdvisory,
		Approve:         true,
		Score:           1.0,
		Assessment:      "self approval",
		ChallengeDigest: selfBind,
	})
	check(t, err == nil, "SignGradedReview(self): %v", err)
	selfReq.Claim.Reviews[1] = selfRev
	_, err = eng.Apply(context.Background(), selfReq)
	check(t, errors.Is(err, nex.ErrCustodyUnpinnedWitness) || errors.Is(err, nex.ErrCustodySoDViolation), "self-signed witness got %v", err)
	check(t, actCalls.Load() == 0, "actuator must not be called on unpinned witness")
}

// Case 5: Author/witness/broker/same-operator SoD overlap (including RunnerID mismatch/collision).
func TestCustodyGate_SoDOverlapsAndRunnerIDMismatch(t *testing.T) {
	t.Parallel()

	noopAct := WithCustodyActuatorFunc(func(context.Context, CustodyActuationInput) (CustodyActuationResult, error) {
		return CustodyActuationResult{ExternalReceiptID: "noop"}, nil
	})

	// 5a: Author pinned as witness -> SoD violation.
	t.Run("author_as_pinned_witness", func(t *testing.T) {
		t.Parallel()
		fx := newCustodyGateFixture(t, nex.CustodyNamespaceGitPush)
		fx.cfg.Policy.PinnedWitnesses[fx.authorPub.ID()] = nex.PinnedWitness{Public: fx.authorPub, OperatorID: "op-author"}
		eng := fx.newEngine(t, noopAct)

		req := fx.makeApplyRequest(t, "req-sod-aw", "idem-sod-aw", nex.PacketKindBundle, []byte("sod-payload"), false)
		bind := nex.ComputeCustodyReviewBinding(fx.swarmID, fx.namespace, req.Claim.Manifest.StreamID, req.Claim.PayloadSHA256, req.Claim.ExecutionReceiptDigest)
		selfRev, err := nex.SignGradedReview(fx.authorID, nex.GradedReview{
			ProtocolID: fx.swarmID, StageID: fx.namespace, TargetDigest: req.Claim.PayloadSHA256,
			ReviewerID: fx.authorPub.ID(), ModelFamily: "model-gamma", Severity: nex.SeverityAdvisory,
			Approve: true, Score: 1.0, Assessment: "lgtm self", ChallengeDigest: bind,
		})
		check(t, err == nil, "SignGradedReview: %v", err)
		req.Claim.Reviews[1] = selfRev
		_, err = eng.Apply(context.Background(), req)
		check(t, errors.Is(err, nex.ErrCustodySoDViolation), "expected ErrCustodySoDViolation, got %v", err)
	})

	// 5b: Same operator across two approving witnesses -> SoD violation.
	t.Run("same_operator_witnesses", func(t *testing.T) {
		t.Parallel()
		fx := newCustodyGateFixture(t, nex.CustodyNamespaceGitPush)
		_, extraPubs := mustNewNexActors(t, 1)
		fx.cfg.Policy.PinnedWitnesses[fx.w2Pub.ID()] = nex.PinnedWitness{Public: fx.w2Pub, OperatorID: "op-alpha"}
		fx.cfg.Policy.PinnedWitnesses[extraPubs[0].ID()] = nex.PinnedWitness{Public: extraPubs[0], OperatorID: "op-gamma"}
		eng := fx.newEngine(t, noopAct)

		req := fx.makeApplyRequest(t, "req-sod-op", "idem-sod-op", nex.PacketKindBundle, []byte("sod-op-payload"), false)
		_, err := eng.Apply(context.Background(), req)
		check(t, errors.Is(err, nex.ErrCustodySoDViolation), "expected ErrCustodySoDViolation for same operator, got %v", err)
	})

	// 5c: RunnerID != Claim.BrokerID, empty Claim.BrokerID, and Broker colliding with Author/Witness.
	t.Run("broker_runnerid_mismatch_and_collision", func(t *testing.T) {
		t.Parallel()
		fx := newCustodyGateFixture(t, nex.CustodyNamespaceGitPush)
		eng := fx.newEngine(t, noopAct)
		payload := []byte("sod-broker-payload")
		payloadSHA := sha256HexBytes(payload)

		// Empty Claim.BrokerID.
		emptyBrokerReq := fx.makeApplyRequest(t, "req-sod-emptybroker", "idem-sod-emptybroker", nex.PacketKindBundle, payload, false)
		emptyBrokerReq.Claim.BrokerID = ""
		_, err := eng.Apply(context.Background(), emptyBrokerReq)
		check(t, errors.Is(err, nex.ErrCustodySoDViolation), "empty broker_id expected ErrCustodySoDViolation, got %v", err)

		// Receipt RunnerID != Claim.BrokerID (re-sign reviews over new receipt digest so Step 4 passes and Step 5 catches RunnerID mismatch).
		mismatchReq := fx.makeApplyRequest(t, "req-sod-runner", "idem-sod-runner", nex.PacketKindBundle, payload, false)
		_, otherRecJSON, otherRecDigest := fx.makeSignedReceipt(t, "broker-other-runner", fx.brokerPriv, 0, payloadSHA)
		mismatchReq.ReceiptJSON = otherRecJSON
		mismatchReq.Claim.ExecutionReceiptDigest = otherRecDigest
		rebind := nex.ComputeCustodyReviewBinding(fx.swarmID, fx.namespace, mismatchReq.Claim.Manifest.StreamID, payloadSHA, otherRecDigest)
		mismatchReq.Claim.Reviews[0], err = nex.SignGradedReview(fx.w1ID, nex.GradedReview{
			ProtocolID: fx.swarmID, StageID: fx.namespace, TargetDigest: payloadSHA, ReviewerID: fx.w1Pub.ID(),
			ModelFamily: "model-alpha", Severity: nex.SeverityAdvisory, Approve: true, Score: 0.95, Assessment: "ok", ChallengeDigest: rebind,
		})
		check(t, err == nil, "resign w1: %v", err)
		mismatchReq.Claim.Reviews[1], err = nex.SignGradedReview(fx.w2ID, nex.GradedReview{
			ProtocolID: fx.swarmID, StageID: fx.namespace, TargetDigest: payloadSHA, ReviewerID: fx.w2Pub.ID(),
			ModelFamily: "model-beta", Severity: nex.SeverityMinor, Approve: true, Score: 0.95, Assessment: "ok", ChallengeDigest: rebind,
		})
		check(t, err == nil, "resign w2: %v", err)
		_, err = eng.Apply(context.Background(), mismatchReq)
		check(t, errors.Is(err, nex.ErrCustodySoDViolation), "runner_id mismatch expected ErrCustodySoDViolation, got %v", err)

		// Broker == AuthorID.
		authorBrokerReq := fx.makeApplyRequest(t, "req-sod-ba", "idem-sod-ba", nex.PacketKindBundle, payload, false)
		authorBrokerReq.Claim.BrokerID = fx.authorPub.ID()
		_, err = eng.Apply(context.Background(), authorBrokerReq)
		check(t, errors.Is(err, nex.ErrCustodySoDViolation), "broker==author expected ErrCustodySoDViolation, got %v", err)

		// Broker == WitnessID.
		witnessBrokerReq := fx.makeApplyRequest(t, "req-sod-bw", "idem-sod-bw", nex.PacketKindBundle, payload, false)
		witnessBrokerReq.Claim.BrokerID = fx.w1Pub.ID()
		_, err = eng.Apply(context.Background(), witnessBrokerReq)
		check(t, errors.Is(err, nex.ErrCustodySoDViolation), "broker==witness expected ErrCustodySoDViolation, got %v", err)

		// Broker shares Ed25519 signing key with author even under distinct broker_id string.
		keyCollideFx := newCustodyGateFixture(t, nex.CustodyNamespaceGitPush)
		keyCollideFx.brokerPriv = ed25519.PrivateKey(bytes.Clone(keyCollideFx.authorID.Signing))
		keyCollideFx.brokerPub = ed25519.PublicKey(bytes.Clone(keyCollideFx.authorPub.Signing))
		keyCollideFx.cfg.PinnedBrokerKeys[keyCollideFx.brokerID] = hex.EncodeToString(keyCollideFx.brokerPub)
		keyCollideEng := keyCollideFx.newEngine(t, noopAct)
		collideReq := keyCollideFx.makeApplyRequest(t, "req-sod-bkey", "idem-sod-bkey", nex.PacketKindBundle, payload, false)
		_, err = keyCollideEng.Apply(context.Background(), collideReq)
		check(t, errors.Is(err, nex.ErrCustodySoDViolation), "broker key == author key expected ErrCustodySoDViolation, got %v", err)
	})
}

// Case 6: 1-byte post-receipt payload swap.
func TestCustodyGate_OneBytePostReceiptPayloadSwap(t *testing.T) {
	t.Parallel()
	fx := newCustodyGateFixture(t, nex.CustodyNamespaceGitPush)
	actCalls := atomic.Int64{}
	eng := fx.newEngine(t, WithCustodyActuatorFunc(func(context.Context, CustodyActuationInput) (CustodyActuationResult, error) {
		actCalls.Add(1)
		return CustodyActuationResult{ExternalReceiptID: "noop"}, nil
	}))

	origPayload := []byte("verified-artifact-bytes-0001")
	swappedPayload := []byte("verified-artifact-bytes-0002") // 1-byte difference

	// Broker signs receipt for origPayload.
	_, origRecJSON, origRecDigest := fx.makeSignedReceipt(t, fx.brokerID, fx.brokerPriv, 0, sha256HexBytes(origPayload))

	// Attacker builds a claim & reviews over swappedPayload while attaching the broker receipt for origPayload.
	req := fx.makeApplyRequest(t, "req-swap-1", "idem-swap-1", nex.PacketKindBundle, swappedPayload, false)
	req.ReceiptJSON = origRecJSON
	req.Claim.ExecutionReceiptDigest = origRecDigest
	rebind := nex.ComputeCustodyReviewBinding(fx.swarmID, fx.namespace, req.Claim.Manifest.StreamID, req.Claim.PayloadSHA256, origRecDigest)
	var err error
	req.Claim.Reviews[0], err = nex.SignGradedReview(fx.w1ID, nex.GradedReview{
		ProtocolID: fx.swarmID, StageID: fx.namespace, TargetDigest: req.Claim.PayloadSHA256, ReviewerID: fx.w1Pub.ID(),
		ModelFamily: "model-alpha", Severity: nex.SeverityAdvisory, Approve: true, Score: 0.95, Assessment: "ok", ChallengeDigest: rebind,
	})
	check(t, err == nil, "resign w1: %v", err)
	req.Claim.Reviews[1], err = nex.SignGradedReview(fx.w2ID, nex.GradedReview{
		ProtocolID: fx.swarmID, StageID: fx.namespace, TargetDigest: req.Claim.PayloadSHA256, ReviewerID: fx.w2Pub.ID(),
		ModelFamily: "model-beta", Severity: nex.SeverityMinor, Approve: true, Score: 0.95, Assessment: "ok", ChallengeDigest: rebind,
	})
	check(t, err == nil, "resign w2: %v", err)

	_, err = eng.Apply(context.Background(), req)
	check(t, errors.Is(err, nex.ErrCustodyPayloadMismatch), "1-byte post-receipt swap expected ErrCustodyPayloadMismatch, got %v", err)

	// Direct 1-byte tamper on packet payload bytes also fails closed.
	directTamper := fx.makeApplyRequest(t, "req-swap-2", "idem-swap-2", nex.PacketKindBundle, origPayload, false)
	directTamper.Claim.SelectedPackets[0].PayloadBytes = bytes.Clone(directTamper.Claim.SelectedPackets[0].PayloadBytes)
	directTamper.Claim.SelectedPackets[0].PayloadBytes[len(directTamper.Claim.SelectedPackets[0].PayloadBytes)-1] ^= 0x01
	_, err = eng.Apply(context.Background(), directTamper)
	check(t, err != nil, "expected error for 1-byte packet tamper")
	check(t, actCalls.Load() == 0, "actuator must never run on swapped payload")
}

// Case 7: Dark packet kinds (transcript, repl_log) rejected + PacketFetcher support & dark rejection.
func TestCustodyGate_DarkPacketKindsAndPacketFetcher(t *testing.T) {
	t.Parallel()
	fx := newCustodyGateFixture(t, nex.CustodyNamespaceGitPush)

	// Policy AllowedKinds rejecting dark kinds.
	for _, dark := range []nex.PacketKind{nex.PacketKindTranscript, nex.PacketKindREPLLog} {
		badCfg := fx.cfg
		badCfg.Policy.AllowedKinds = append(slices.Clone(fx.cfg.Policy.AllowedKinds), dark)
		check(t, errors.Is(badCfg.Validate(), nex.ErrCustodyDisallowedKind), "policy dark kind %q expected ErrCustodyDisallowedKind, got %v", dark, badCfg.Validate())
	}

	eng := fx.newEngine(t, WithCustodyActuatorFunc(func(context.Context, CustodyActuationInput) (CustodyActuationResult, error) {
		return CustodyActuationResult{ExternalReceiptID: "act-dark-test"}, nil
	}))

	// Claim carrying dark packet kinds rejected.
	for i, dark := range []nex.PacketKind{nex.PacketKindTranscript, nex.PacketKindREPLLog} {
		req := fx.makeApplyRequest(t, fmt.Sprintf("req-dark-%d", i), fmt.Sprintf("idem-dark-%d", i), dark, []byte("private-trace-data"), false)
		_, err := eng.Apply(context.Background(), req)
		check(t, errors.Is(err, nex.ErrCustodyDisallowedKind), "claim dark kind %q expected ErrCustodyDisallowedKind, got %v", dark, err)
	}

	// Selective stream + PacketFetcher: valid missing packet completes seal verification,
	// whereas a rogue fetcher returning a dark packet fails closed.
	builder, err := nex.NewPacketStreamBuilder(fx.authorID, "stream-selective-1", nex.PacketKindBundle, 2, 1024)
	check(t, err == nil, "NewPacketStreamBuilder: %v", err)
	p0, err := builder.AppendPacket([]byte("chunk-0-artifact"), fx.now.Add(-20*time.Second))
	check(t, err == nil, "AppendPacket(0): %v", err)
	p1, err := builder.AppendPacket([]byte("chunk-1-extra"), fx.now.Add(-19*time.Second))
	check(t, err == nil, "AppendPacket(1): %v", err)
	manifest, err := builder.Manifest("two packet stream")
	check(t, err == nil, "Manifest: %v", err)
	seal, err := builder.Seal("two packet seal")
	check(t, err == nil, "Seal: %v", err)
	pr0, err := builder.ProofAt(0)
	check(t, err == nil, "ProofAt(0): %v", err)
	pr1, err := builder.ProofAt(1)
	check(t, err == nil, "ProofAt(1): %v", err)

	selPayloadSHA := sha256HexBytes(p0.PayloadBytes)
	_, recJSON, recDigest := fx.makeSignedReceipt(t, fx.brokerID, fx.brokerPriv, 0, selPayloadSHA)
	bind := nex.ComputeCustodyReviewBinding(fx.swarmID, fx.namespace, manifest.StreamID, selPayloadSHA, recDigest)
	rev1, err := nex.SignGradedReview(fx.w1ID, nex.GradedReview{
		ProtocolID: fx.swarmID, StageID: fx.namespace, TargetDigest: selPayloadSHA, ReviewerID: fx.w1Pub.ID(),
		ModelFamily: "model-alpha", Severity: nex.SeverityAdvisory, Approve: true, Score: 0.95, Assessment: "ok", ChallengeDigest: bind,
	})
	check(t, err == nil, "rev1: %v", err)
	rev2, err := nex.SignGradedReview(fx.w2ID, nex.GradedReview{
		ProtocolID: fx.swarmID, StageID: fx.namespace, TargetDigest: selPayloadSHA, ReviewerID: fx.w2Pub.ID(),
		ModelFamily: "model-beta", Severity: nex.SeverityMinor, Approve: true, Score: 0.95, Assessment: "ok", ChallengeDigest: bind,
	})
	check(t, err == nil, "rev2: %v", err)

	selReq := CustodyGateApplyRequest{
		RequestID:      "req-fetch-1",
		IdempotencyKey: "idem-fetch-1",
		SourcePeer:     "peer-parent",
		Namespace:      fx.namespace,
		Claim: nex.BoundaryProofClaim{
			Version:                nex.BoundaryClaimVersionV1,
			ClaimID:                "claim-fetch-1",
			SwarmID:                fx.swarmID,
			Namespace:              fx.namespace,
			IdempotencyKey:         "idem-fetch-1",
			PayloadKind:            nex.PacketKindBundle,
			PayloadSHA256:          selPayloadSHA,
			BrokerID:               fx.brokerID,
			AuthorPub:              fx.authorPub,
			Manifest:               manifest,
			Seal:                   seal,
			SelectedPackets:        []nex.SignedPacket{p0},
			Proofs:                 []nex.PacketMerkleProof{pr0},
			ExecutionReceiptDigest: recDigest,
			Reviews:                []nex.GradedReview{rev1, rev2},
			SoDBundle: nex.CausalSoDProofBundle{
				Actors: []nex.ActorIdentity{
					{ID: fx.authorPub.ID(), PubKey: bytes.Clone(fx.authorPub.Signing), ModelFamily: "model-gamma", ConvID: "conv-a"},
					{ID: fx.w1Pub.ID(), PubKey: bytes.Clone(fx.w1Pub.Signing), ModelFamily: "model-alpha", ConvID: "conv-w1"},
					{ID: fx.w2Pub.ID(), PubKey: bytes.Clone(fx.w2Pub.Signing), ModelFamily: "model-beta", ConvID: "conv-w2"},
				},
				Stages: []nex.StageArtifactEvent{{
					StageID: "stage-sel", Generation: 1, WorkerID: fx.authorPub.ID(),
					Reviewers: []string{fx.w1Pub.ID(), fx.w2Pub.ID()}, ArtifactLineageID: selPayloadSHA,
				}},
			},
			CreatedAtUTC: fx.now.Add(-15 * time.Second).Format(time.RFC3339Nano),
			ExpiresAtUTC: fx.now.Add(15 * time.Minute).Format(time.RFC3339Nano),
		},
		ReceiptJSON:  recJSON,
		TimestampUTC: fx.now.Format(time.RFC3339Nano),
	}

	// Rogue fetcher returning dark transcript packet fails closed.
	darkFetcherFx := newCustodyGateFixture(t, nex.CustodyNamespaceGitPush)
	darkFetcherFx.cfg.Policy = fx.cfg.Policy
	darkFetcherFx.cfg.PinnedBrokerKeys = fx.cfg.PinnedBrokerKeys
	darkEng := darkFetcherFx.newEngine(t,
		WithCustodyPacketFetcher(PacketFetcherFunc(func(context.Context, CustodyPacketFetchRequest) ([]CustodyPacketWithProof, error) {
			darkPkt := p1
			darkPkt.Kind = nex.PacketKindTranscript
			return []CustodyPacketWithProof{{Packet: darkPkt, Proof: &pr1}}, nil
		})),
		WithCustodyActuatorFunc(func(context.Context, CustodyActuationInput) (CustodyActuationResult, error) {
			return CustodyActuationResult{ExternalReceiptID: "should-not-run"}, nil
		}),
	)
	_, err = darkEng.Apply(context.Background(), selReq)
	check(t, errors.Is(err, nex.ErrCustodyDisallowedKind), "dark fetched packet expected ErrCustodyDisallowedKind, got %v", err)

	// Valid fetcher supplying missing non-dark packet + proof succeeds.
	var fetchedCalled atomic.Int64
	goodFetcherFx := newCustodyGateFixture(t, nex.CustodyNamespaceGitPush)
	goodFetcherFx.cfg.Policy = fx.cfg.Policy
	goodFetcherFx.cfg.PinnedBrokerKeys = fx.cfg.PinnedBrokerKeys
	goodEng := goodFetcherFx.newEngine(t,
		WithCustodyPacketFetcher(PacketFetcherFunc(func(_ context.Context, freq CustodyPacketFetchRequest) ([]CustodyPacketWithProof, error) {
			fetchedCalled.Add(1)
			check(t, len(freq.MissingRanges) == 1 && freq.MissingRanges[0].Start == 1 && freq.MissingRanges[0].End == 1, "missing=%+v", freq.MissingRanges)
			return []CustodyPacketWithProof{{Packet: p1, Proof: &pr1}}, nil
		})),
		WithCustodyActuatorFunc(func(_ context.Context, in CustodyActuationInput) (CustodyActuationResult, error) {
			check(t, string(in.Payload) == "chunk-0-artifact", "payload=%q", string(in.Payload))
			return CustodyActuationResult{ExternalReceiptID: "act-fetched-ok"}, nil
		}),
	)
	resp, err := goodEng.Apply(context.Background(), selReq)
	check(t, err == nil && resp.Confirmed && fetchedCalled.Load() == 1, "valid fetcher: err=%v resp=%+v calls=%d", err, resp, fetchedCalled.Load())
}

// Case 8: SQLite idempotent replay (call count == 1, incl. reopen + concurrent race) and same-key conflicting payload rejection.
func TestCustodyGate_SQLiteIdempotentReplayReopenRaceAndConflict(t *testing.T) {
	t.Parallel()
	fx := newCustodyGateFixture(t, nex.CustodyNamespaceGitPush)

	var actCalls atomic.Int64
	countingAct := WithCustodyActuatorFunc(func(_ context.Context, in CustodyActuationInput) (CustodyActuationResult, error) {
		n := actCalls.Add(1)
		time.Sleep(10 * time.Millisecond)
		return CustodyActuationResult{
			ExternalReceiptID: fmt.Sprintf("ext-%s-%d", in.Request.IdempotencyKey, n),
			Output:            map[string]any{"invocation": n, "payload_len": len(in.Payload)},
		}, nil
	})

	eng, err := NewCustodyGateEngineWithConfig(fx.cfg, WithCustodyClock(func() time.Time { return fx.now }), countingAct)
	check(t, err == nil, "NewCustodyGateEngineWithConfig: %v", err)

	payloadA := []byte("idempotent-payload-A")
	req1 := fx.makeApplyRequest(t, "req-idem-1", "idem-shared-key", nex.PacketKindBundle, payloadA, false)

	resp1, err := eng.Apply(context.Background(), req1)
	check(t, err == nil && resp1.Confirmed && actCalls.Load() == 1, "apply 1: err=%v calls=%d", err, actCalls.Load())

	// Same RequestID replay returns exact cached signed response without re-actuating.
	resp2, err := eng.Apply(context.Background(), req1)
	check(t, err == nil && resp2.Confirmed && actCalls.Load() == 1, "replay same reqID: err=%v calls=%d", err, actCalls.Load())
	check(t, bytes.Equal(resp1.Signature, resp2.Signature) && resp1.ExternalReceiptID == resp2.ExternalReceiptID, "cached replay signature mismatch")

	// New RequestID replay returns validly signed response with matching RequestID & same ExternalReceiptID without re-actuating.
	reqNewID := req1
	reqNewID.RequestID = "req-idem-retry-2"
	resp3, err := eng.Apply(context.Background(), reqNewID)
	check(t, err == nil && resp3.Confirmed && actCalls.Load() == 1, "replay new reqID: err=%v calls=%d", err, actCalls.Load())
	check(t, resp3.RequestID == "req-idem-retry-2" && resp3.ExternalReceiptID == resp1.ExternalReceiptID, "rebound replay: %+v", resp3)
	check(t, VerifyCustodyGateApplyResponse(resp3, fx.custPub) == nil, "rebound replay signature invalid")

	// Simulate process restart by closing and reopening a brand-new engine on the same SQLite + audit log.
	check(t, eng.Close() == nil, "close engine 1")

	var reopenCalls atomic.Int64
	eng2, err := NewCustodyGateEngineWithConfig(
		fx.cfg,
		WithCustodyClock(func() time.Time { return fx.now.Add(2 * time.Hour) }), // even past original claim expiry
		WithCustodyActuatorFunc(func(context.Context, CustodyActuationInput) (CustodyActuationResult, error) {
			reopenCalls.Add(1)
			return CustodyActuationResult{ExternalReceiptID: "must-not-run"}, nil
		}),
	)
	check(t, err == nil, "reopen engine 2: %v", err)
	t.Cleanup(func() { _ = eng2.Close() })

	respReopen, err := eng2.Apply(context.Background(), req1)
	check(t, err == nil && respReopen.Confirmed && reopenCalls.Load() == 0 && actCalls.Load() == 1, "reopen replay: err=%v calls=%d/%d", err, actCalls.Load(), reopenCalls.Load())
	check(t, bytes.Equal(respReopen.Signature, resp1.Signature), "reopen replay did not return exact cached signature")

	// Conflicting payload under the same (namespace, idempotency_key) must fail closed with ErrCustodyGateConflict.
	payloadB := []byte("conflicting-payload-B")
	conflictReq := fx.makeApplyRequest(t, "req-idem-conflict", "idem-shared-key", nex.PacketKindBundle, payloadB, false)
	_, err = eng2.Apply(context.Background(), conflictReq)
	check(t, errors.Is(err, ErrCustodyGateConflict), "conflicting payload expected ErrCustodyGateConflict, got %v", err)
	check(t, reopenCalls.Load() == 0 && actCalls.Load() == 1, "conflict must not actuate")

	// Concurrent race on a fresh (namespace, idempotency_key): 12 goroutines -> exactly 1 actuation.
	var raceCalls atomic.Int64
	raceFx := newCustodyGateFixture(t, nex.CustodyNamespaceGitPush)
	raceEng := raceFx.newEngine(t, WithCustodyActuatorFunc(func(_ context.Context, in CustodyActuationInput) (CustodyActuationResult, error) {
		n := raceCalls.Add(1)
		time.Sleep(15 * time.Millisecond)
		return CustodyActuationResult{ExternalReceiptID: fmt.Sprintf("race-%d", n)}, nil
	}))
	raceBase := raceFx.makeApplyRequest(t, "req-race-0", "idem-race-key", nex.PacketKindBundle, []byte("concurrent-payload"), false)

	const workers = 12
	var wg sync.WaitGroup
	start := make(chan struct{})
	resps := make([]CustodyGateApplyResponse, workers)
	errs := make([]error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			r := raceBase
			r.RequestID = fmt.Sprintf("req-race-%d", idx)
			<-start
			resps[idx], errs[idx] = raceEng.Apply(context.Background(), r)
		}(i)
	}
	close(start)
	wg.Wait()

	check(t, raceCalls.Load() == 1, "concurrent race actuation count = %d, want 1", raceCalls.Load())
	for i := range workers {
		check(t, errs[i] == nil && resps[i].Confirmed, "worker %d err=%v resp=%+v", i, errs[i], resps[i])
		check(t, resps[i].ExternalReceiptID == "race-1", "worker %d receipt=%q want race-1", i, resps[i].ExternalReceiptID)
		check(t, VerifyCustodyGateApplyResponse(resps[i], raceFx.custPub) == nil, "worker %d invalid sig", i)
	}

	entries, err := VerifyCustodyAuditLog(fx.cfg.AuditLogPath)
	check(t, err == nil && len(entries) == 5, "reopened audit log chain: err=%v len=%d", err, len(entries))
}

// Case 9: Cross-namespace GradedReview replay rejected.
func TestCustodyGate_CrossNamespaceReviewReplay(t *testing.T) {
	t.Parallel()
	fx := newCustodyGateFixture(t, nex.CustodyNamespaceRelease)
	eng := fx.newEngine(t)

	_, manifestBytes := fx.makeReleaseManifestBytes(t, "v1.4.2")
	req := fx.makeApplyRequest(t, "req-xns-1", "idem-xns-1", nex.PacketKindRelease, manifestBytes, true)

	// Re-sign witness reviews under namespace "git_push" and attempt to replay on "release".
	wrongBind := nex.ComputeCustodyReviewBinding(fx.swarmID, nex.CustodyNamespaceGitPush, req.Claim.Manifest.StreamID, req.Claim.PayloadSHA256, req.Claim.ExecutionReceiptDigest)
	var err error
	req.Claim.Reviews[0], err = nex.SignGradedReview(fx.w1ID, nex.GradedReview{
		ProtocolID: fx.swarmID, StageID: nex.CustodyNamespaceGitPush, TargetDigest: req.Claim.PayloadSHA256,
		ReviewerID: fx.w1Pub.ID(), ModelFamily: "model-alpha", Severity: nex.SeverityAdvisory,
		Approve: true, Score: 0.99, Assessment: "approved git_push only", ChallengeDigest: wrongBind,
	})
	check(t, err == nil, "sign cross-ns w1: %v", err)
	req.Claim.Reviews[1], err = nex.SignGradedReview(fx.w2ID, nex.GradedReview{
		ProtocolID: fx.swarmID, StageID: nex.CustodyNamespaceGitPush, TargetDigest: req.Claim.PayloadSHA256,
		ReviewerID: fx.w2Pub.ID(), ModelFamily: "model-beta", Severity: nex.SeverityMinor,
		Approve: true, Score: 0.99, Assessment: "approved git_push only", ChallengeDigest: wrongBind,
	})
	check(t, err == nil, "sign cross-ns w2: %v", err)
	// Re-sign ActionCard for the modified claim so only cross-namespace review replay is tested.
	req.ActionCardReplyRaw = fx.signActionCardReply(t, fx.ownerPriv, req.Claim, "approve", fx.now.Add(-2*time.Second), true)

	_, err = eng.Apply(context.Background(), req)
	check(t, errors.Is(err, nex.ErrCustodyClaim), "cross-namespace GradedReview replay expected ErrCustodyClaim, got %v", err)
}

// Case 10: Non-zero ExitCode / tampered receipt digest / unpinned broker.
func TestCustodyGate_ReceiptExitCodeTamperAndUnpinnedBroker(t *testing.T) {
	t.Parallel()
	fx := newCustodyGateFixture(t, nex.CustodyNamespaceGitPush)
	eng := fx.newEngine(t, WithCustodyActuatorFunc(func(context.Context, CustodyActuationInput) (CustodyActuationResult, error) {
		return CustodyActuationResult{ExternalReceiptID: "should-not-run"}, nil
	}))

	payload := []byte("receipt-hardening-payload")
	payloadSHA := sha256HexBytes(payload)

	// 10a: Non-zero ExitCode (valid signature by pinned broker).
	nzReq := fx.makeApplyRequest(t, "req-rcpt-nz", "idem-rcpt-nz", nex.PacketKindBundle, payload, false)
	_, nzJSON, nzDigest := fx.makeSignedReceipt(t, fx.brokerID, fx.brokerPriv, 1, payloadSHA)
	nzReq.ReceiptJSON = nzJSON
	nzReq.Claim.ExecutionReceiptDigest = nzDigest
	rebind := nex.ComputeCustodyReviewBinding(fx.swarmID, fx.namespace, nzReq.Claim.Manifest.StreamID, payloadSHA, nzDigest)
	var err error
	nzReq.Claim.Reviews[0], err = nex.SignGradedReview(fx.w1ID, nex.GradedReview{
		ProtocolID: fx.swarmID, StageID: fx.namespace, TargetDigest: payloadSHA, ReviewerID: fx.w1Pub.ID(),
		ModelFamily: "model-alpha", Severity: nex.SeverityAdvisory, Approve: true, Score: 0.95, Assessment: "ok", ChallengeDigest: rebind,
	})
	check(t, err == nil, "resign w1: %v", err)
	nzReq.Claim.Reviews[1], err = nex.SignGradedReview(fx.w2ID, nex.GradedReview{
		ProtocolID: fx.swarmID, StageID: fx.namespace, TargetDigest: payloadSHA, ReviewerID: fx.w2Pub.ID(),
		ModelFamily: "model-beta", Severity: nex.SeverityMinor, Approve: true, Score: 0.95, Assessment: "ok", ChallengeDigest: rebind,
	})
	check(t, err == nil, "resign w2: %v", err)
	_, err = eng.Apply(context.Background(), nzReq)
	check(t, errors.Is(err, ErrCustodyGateReceipt) && strings.Contains(err.Error(), "exit_code"), "non-zero exit_code got %v", err)

	// 10b: Tampered ReceiptJSON (digest mismatch against claim.ExecutionReceiptDigest).
	tamperReq := fx.makeApplyRequest(t, "req-rcpt-tamper", "idem-rcpt-tamper", nex.PacketKindBundle, payload, false)
	tamperReq.ReceiptJSON = append(bytes.Clone(tamperReq.ReceiptJSON), ' ')
	_, err = eng.Apply(context.Background(), tamperReq)
	check(t, errors.Is(err, ErrCustodyGateReceipt), "tampered receipt digest expected ErrCustodyGateReceipt, got %v", err)

	// 10c: Missing ReceiptJSON.
	emptyRcptReq := fx.makeApplyRequest(t, "req-rcpt-empty", "idem-rcpt-empty", nex.PacketKindBundle, payload, false)
	emptyRcptReq.ReceiptJSON = nil
	_, err = eng.Apply(context.Background(), emptyRcptReq)
	check(t, errors.Is(err, ErrCustodyGateReceipt), "missing receipt expected ErrCustodyGateReceipt, got %v", err)

	// 10d: Unpinned broker ID.
	unpinnedPriv, _, err := buildbroker.GenerateSigningKeyPair()
	check(t, err == nil, "gen unpinned broker: %v", err)
	unpinnedReq := fx.makeApplyRequest(t, "req-rcpt-unpin", "idem-rcpt-unpin", nex.PacketKindBundle, payload, false)
	unpinnedReq.Claim.BrokerID = "broker-rogue-99"
	_, unpinJSON, unpinDigest := fx.makeSignedReceipt(t, "broker-rogue-99", unpinnedPriv, 0, payloadSHA)
	unpinnedReq.ReceiptJSON = unpinJSON
	unpinnedReq.Claim.ExecutionReceiptDigest = unpinDigest
	rebind2 := nex.ComputeCustodyReviewBinding(fx.swarmID, fx.namespace, unpinnedReq.Claim.Manifest.StreamID, payloadSHA, unpinDigest)
	unpinnedReq.Claim.Reviews[0], err = nex.SignGradedReview(fx.w1ID, nex.GradedReview{
		ProtocolID: fx.swarmID, StageID: fx.namespace, TargetDigest: payloadSHA, ReviewerID: fx.w1Pub.ID(),
		ModelFamily: "model-alpha", Severity: nex.SeverityAdvisory, Approve: true, Score: 0.95, Assessment: "ok", ChallengeDigest: rebind2,
	})
	check(t, err == nil, "resign w1: %v", err)
	unpinnedReq.Claim.Reviews[1], err = nex.SignGradedReview(fx.w2ID, nex.GradedReview{
		ProtocolID: fx.swarmID, StageID: fx.namespace, TargetDigest: payloadSHA, ReviewerID: fx.w2Pub.ID(),
		ModelFamily: "model-beta", Severity: nex.SeverityMinor, Approve: true, Score: 0.95, Assessment: "ok", ChallengeDigest: rebind2,
	})
	check(t, err == nil, "resign w2: %v", err)
	_, err = eng.Apply(context.Background(), unpinnedReq)
	check(t, errors.Is(err, ErrCustodyGateUnpinnedBroker), "unpinned broker expected ErrCustodyGateUnpinnedBroker, got %v", err)

	// 10e: Pinned broker ID but receipt signed with rogue private key (invalid Ed25519 signature).
	badSigReq := fx.makeApplyRequest(t, "req-rcpt-badsig", "idem-rcpt-badsig", nex.PacketKindBundle, payload, false)
	_, badSigJSON, badSigDigest := fx.makeSignedReceipt(t, fx.brokerID, unpinnedPriv, 0, payloadSHA)
	badSigReq.ReceiptJSON = badSigJSON
	badSigReq.Claim.ExecutionReceiptDigest = badSigDigest
	rebind3 := nex.ComputeCustodyReviewBinding(fx.swarmID, fx.namespace, badSigReq.Claim.Manifest.StreamID, payloadSHA, badSigDigest)
	badSigReq.Claim.Reviews[0], err = nex.SignGradedReview(fx.w1ID, nex.GradedReview{
		ProtocolID: fx.swarmID, StageID: fx.namespace, TargetDigest: payloadSHA, ReviewerID: fx.w1Pub.ID(),
		ModelFamily: "model-alpha", Severity: nex.SeverityAdvisory, Approve: true, Score: 0.95, Assessment: "ok", ChallengeDigest: rebind3,
	})
	check(t, err == nil, "resign w1: %v", err)
	badSigReq.Claim.Reviews[1], err = nex.SignGradedReview(fx.w2ID, nex.GradedReview{
		ProtocolID: fx.swarmID, StageID: fx.namespace, TargetDigest: payloadSHA, ReviewerID: fx.w2Pub.ID(),
		ModelFamily: "model-beta", Severity: nex.SeverityMinor, Approve: true, Score: 0.95, Assessment: "ok", ChallengeDigest: rebind3,
	})
	check(t, err == nil, "resign w2: %v", err)
	_, err = eng.Apply(context.Background(), badSigReq)
	check(t, errors.Is(err, ErrCustodyGateReceipt) && errors.Is(err, buildbroker.ErrInvalidSignature), "rogue broker sig expected ErrInvalidSignature, got %v", err)
}

// Case 11: Symlink & unsafe file mode rejection (config, signer keys, state DB, audit log) + deterministic PolicyHash.
func TestCustodyGate_SymlinkUnsafeModesAndPolicyHash(t *testing.T) {
	t.Parallel()
	fx := newCustodyGateFixture(t, nex.CustodyNamespaceRelease)
	dir := t.TempDir()

	custKeyPath := filepath.Join(dir, "custodian.key")
	relKeyPath := filepath.Join(dir, "release.key")
	check(t, release.SavePrivateKey(custKeyPath, fx.custPriv) == nil, "SavePrivateKey(cust)")
	check(t, release.SavePrivateKey(relKeyPath, fx.relPriv) == nil, "SavePrivateKey(rel)")

	diskCfg := CustodyGateConfig{
		CustodianPeerID:        fx.cfg.CustodianPeerID,
		Policy:                 fx.cfg.Policy,
		CustodianSignerKeyPath: custKeyPath,
		ReleaseSignerKeyPath:   relKeyPath,
		OwnerPublicKey:         hex.EncodeToString(fx.ownerPub),
		PinnedBrokerKeys:       fx.cfg.PinnedBrokerKeys,
		StateDBPath:            filepath.Join(dir, "state.sqlite"),
		AuditLogPath:           filepath.Join(dir, "audit.jsonl"),
	}
	cfgRaw, err := json.MarshalIndent(diskCfg, "", "  ")
	check(t, err == nil, "marshal diskCfg: %v", err)

	validCfgPath := filepath.Join(dir, "custody.json")
	check(t, os.WriteFile(validCfgPath, cfgRaw, 0o640) == nil, "write 0640 config")
	loaded, err := LoadCustodyGateConfig(validCfgPath)
	check(t, err == nil && loaded.PolicyHash() == fx.cfg.PolicyHash(), "LoadCustodyGateConfig valid: err=%v hash=%s want=%s", err, loaded.PolicyHash(), fx.cfg.PolicyHash())

	// PolicyHash determinism across key encoding (base64 vs hex) and slice/branch canonicalization.
	altCfg := diskCfg
	altCfg.OwnerPublicKey = base64.StdEncoding.EncodeToString(fx.ownerPub)
	altCfg.PinnedBrokerKeys = map[string]string{fx.brokerID: base64.StdEncoding.EncodeToString(fx.brokerPub)}
	check(t, altCfg.PolicyHash() == loaded.PolicyHash(), "PolicyHash should be invariant to hex vs base64 pubkey encoding")
	mutCfg := altCfg
	mutCfg.Policy.MinWitnesses = 1
	check(t, mutCfg.PolicyHash() != loaded.PolicyHash(), "PolicyHash must change when policy changes")

	// Config symlink rejected.
	symCfgPath := filepath.Join(dir, "custody-sym.json")
	check(t, os.Symlink(validCfgPath, symCfgPath) == nil, "symlink config")
	_, err = LoadCustodyGateConfig(symCfgPath)
	check(t, errors.Is(err, ErrCustodyGateConfig) && strings.Contains(err.Error(), "symlink"), "symlink config got %v", err)

	// Config mode&0o022 != 0 (0664 and 0642) rejected.
	for _, badMode := range []os.FileMode{0o664, 0o642, 0o660} {
		badPath := filepath.Join(dir, fmt.Sprintf("cfg-%04o.json", badMode))
		check(t, os.WriteFile(badPath, cfgRaw, 0o600) == nil, "write badMode cfg")
		check(t, os.Chmod(badPath, badMode) == nil, "chmod badMode cfg")
		_, err := LoadCustodyGateConfig(badPath)
		check(t, errors.Is(err, ErrCustodyGateConfig) && strings.Contains(err.Error(), "insecure permissions"), "config mode %04o got %v", badMode, err)
	}

	// Signer key symlink and mode&0o077 != 0 rejected.
	symKeyPath := filepath.Join(dir, "cust-sym.key")
	check(t, os.Symlink(custKeyPath, symKeyPath) == nil, "symlink key")
	badKeyCfg := diskCfg
	badKeyCfg.CustodianSignerKeyPath = symKeyPath
	badKeyCfgPath := filepath.Join(dir, "bad-sym-key.json")
	check(t, os.WriteFile(badKeyCfgPath, mustJSON(t, badKeyCfg), 0o600) == nil, "write bad-sym-key cfg")
	_, err = LoadCustodyGateConfig(badKeyCfgPath)
	check(t, errors.Is(err, ErrCustodyGateConfig) && strings.Contains(err.Error(), "symlink"), "symlink signer key got %v", err)

	for _, badKeyMode := range []os.FileMode{0o640, 0o644, 0o604} {
		permKeyPath := filepath.Join(dir, fmt.Sprintf("perm-%04o.key", badKeyMode))
		check(t, release.SavePrivateKey(permKeyPath, fx.custPriv) == nil, "save perm key")
		check(t, os.Chmod(permKeyPath, badKeyMode) == nil, "chmod perm key")
		c := diskCfg
		c.CustodianSignerKeyPath = permKeyPath
		cPath := filepath.Join(dir, fmt.Sprintf("cfg-key-%04o.json", badKeyMode))
		check(t, os.WriteFile(cPath, mustJSON(t, c), 0o600) == nil, "write cfg-key")
		_, err := LoadCustodyGateConfig(cPath)
		check(t, errors.Is(err, ErrCustodyGateConfig) && strings.Contains(err.Error(), "insecure permissions"), "signer key mode %04o got %v", badKeyMode, err)
	}

	// StateDBPath symlink & unsafe mode rejected.
	realDB := filepath.Join(dir, "real.sqlite")
	check(t, os.WriteFile(realDB, []byte{}, 0o644) == nil, "write 0644 db")
	badDBCfg := loaded
	badDBCfg.StateDBPath = realDB
	_, err = NewCustodyGateEngineWithConfig(badDBCfg)
	check(t, errors.Is(err, ErrCustodyGateConfig), "0644 state_db_path expected error, got %v", err)

	symDB := filepath.Join(dir, "sym.sqlite")
	check(t, os.Symlink(realDB, symDB) == nil, "symlink db")
	badDBCfg.StateDBPath = symDB
	_, err = NewCustodyGateEngineWithConfig(badDBCfg)
	check(t, errors.Is(err, ErrCustodyGateConfig) && strings.Contains(err.Error(), "symlink"), "symlink state_db_path got %v", err)

	// AuditLogPath symlink & unsafe mode rejected.
	realAudit := filepath.Join(dir, "real.jsonl")
	check(t, os.WriteFile(realAudit, []byte{}, 0o644) == nil, "write 0644 audit")
	badAuditCfg := loaded
	badAuditCfg.AuditLogPath = realAudit
	_, err = NewCustodyGateEngineWithConfig(badAuditCfg)
	check(t, errors.Is(err, ErrCustodyGateAuditLog), "0644 audit_log_path expected ErrCustodyGateAuditLog, got %v", err)

	symAudit := filepath.Join(dir, "sym.jsonl")
	check(t, os.Symlink(realAudit, symAudit) == nil, "symlink audit")
	badAuditCfg.AuditLogPath = symAudit
	_, err = NewCustodyGateEngineWithConfig(badAuditCfg)
	check(t, errors.Is(err, ErrCustodyGateAuditLog) && strings.Contains(err.Error(), "symlink"), "symlink audit_log_path got %v", err)

	// Runtime audit log symlink swap after engine startup must also fail closed on append.
	rtEng := fx.newEngine(t)
	check(t, os.Symlink(filepath.Join(dir, "victim.jsonl"), fx.cfg.AuditLogPath) == nil, "runtime symlink swap")
	_, manifestBytes := fx.makeReleaseManifestBytes(t, "v1.4.9")
	rtReq := fx.makeApplyRequest(t, "req-rt-sym", "idem-rt-sym", nex.PacketKindRelease, manifestBytes, true)
	_, err = rtEng.Apply(context.Background(), rtReq)
	check(t, errors.Is(err, ErrCustodyGateAuditLog) && strings.Contains(err.Error(), "symlink"), "runtime symlink audit swap got %v", err)
}

// Case 12: HandleTurn apply/status contract, NDJSON Runner parity, lazy config loading, and zero forbidden imports.
func TestCustodyGate_HandleTurnApplyStatusAndNDJSON(t *testing.T) {
	t.Parallel()
	fx := newCustodyGateFixture(t, nex.CustodyNamespaceRelease)

	// Explicitly assert custody_gate.go has ZERO forbidden internal imports.
	imports := mustParsedImports(t, "custody_gate.go")
	for _, imp := range imports {
		for _, forbidden := range []string{
			"github.com/WillBeebe/nectere/v2/internal/swarm",
			"github.com/WillBeebe/nectere/v2/internal/mcp",
			"github.com/WillBeebe/nectere/v2/internal/comlinkbridge",
			"github.com/WillBeebe/nectere/v2/internal/server",
			"github.com/WillBeebe/nectere/v2/internal/nexumledger",
		} {
			check(t, imp != forbidden, "custody_gate.go must not import %s", imp)
		}
	}

	eng := fx.newEngine(t)
	check(t, eng.Name() == "custody-gate", "Name() = %q", eng.Name())
	check(t, slices.Contains(eng.Capabilities(), "custody_apply") && slices.Contains(eng.Capabilities(), "custody_status"), "caps=%v", eng.Capabilities())

	auth := activeconv.ExecAuthEnvelope{SwarmID: fx.swarmID, MemberName: "custody-gate", Role: "operator"}
	_, manifestBytes := fx.makeReleaseManifestBytes(t, "v1.4.3")
	applyReq := fx.makeApplyRequest(t, "req-ht-apply", "idem-ht-1", nex.PacketKindRelease, manifestBytes, true)

	// 1) Status before apply -> Found=false, Confirmed=false, signed CustodyGateStatusResponse, MCPCalls==0.
	statusReq := CustodyGateStatusRequest{
		RequestID:      "req-ht-status-before",
		SourcePeer:     "peer-parent",
		SwarmID:        fx.swarmID,
		Namespace:      nex.CustodyNamespaceRelease,
		IdempotencyKey: "idem-ht-1",
	}
	stBeforeResp := mustTurn(t, eng, nil, auth, TurnRequest{
		Payload: mustJSON(t, CustodyGateTurnPayload{Action: "status", Status: &statusReq}),
	})
	stBefore := stBeforeResp.Data.(CustodyGateStatusResponse)
	check(t, stBeforeResp.Action == "status" && stBeforeResp.MCPCalls == 0 && !stBefore.Found && !stBefore.Confirmed && stBefore.Status == "not_found", "status before: %+v", stBefore)
	check(t, VerifyCustodyGateStatusResponse(stBefore, fx.custPub) == nil, "VerifyCustodyGateStatusResponse(before) failed")

	// 2) Apply via HandleTurn -> Action="applied", Confirmed=true, signed CustodyGateApplyResponse, MCPCalls==0.
	applyTurnResp := mustTurn(t, eng, nil, auth, TurnRequest{
		Payload: mustJSON(t, CustodyGateTurnPayload{Action: "apply", Apply: &applyReq}),
	})
	applied := applyTurnResp.Data.(CustodyGateApplyResponse)
	check(t, applyTurnResp.Action == "applied" && applyTurnResp.MCPCalls == 0 && applied.Confirmed && applied.ActionCardVerified, "apply turn: %+v", applied)
	check(t, VerifyCustodyGateApplyResponse(applied, fx.custPub) == nil, "VerifyCustodyGateApplyResponse(turn) failed")

	// 3) Status after apply via NDJSON Runner.Serve -> Found=true, Confirmed=true, ZeroLLMTokens=true, MCPCalls==0.
	statusReqAfter := statusReq
	statusReqAfter.RequestID = "req-ht-status-after"
	frames := strings.Join([]string{
		string(mustJSON(t, IncomingMessage{ID: "1", Type: "init"})),
		string(mustJSON(t, IncomingMessage{ID: "2", Type: "ping"})),
		string(mustJSON(t, IncomingMessage{ID: "3", Type: "turn", Payload: mustJSON(t, CustodyGateTurnPayload{Action: "status", Status: &statusReqAfter})})),
		string(mustJSON(t, IncomingMessage{ID: "4", Type: "shutdown"})),
	}, "\n") + "\n"
	var outBuf bytes.Buffer
	check(t, NewRunner(eng).Serve(context.Background(), strings.NewReader(frames), &outBuf) == nil, "Runner.Serve failed")
	lines := strings.Split(strings.TrimSpace(outBuf.String()), "\n")
	check(t, len(lines) == 4, "expected 4 NDJSON lines, got %d: %s", len(lines), outBuf.String())

	var statusMsg OutgoingMessage
	check(t, json.Unmarshal([]byte(lines[2]), &statusMsg) == nil, "decode status NDJSON line")
	check(t, statusMsg.OK && statusMsg.ZeroLLMTokens && statusMsg.MCPCalls == 0 && statusMsg.Action == "status" && statusMsg.Agent == "custody-gate", "statusMsg=%+v", statusMsg)
	var stAfter CustodyGateStatusResponse
	check(t, json.Unmarshal(mustJSON(t, statusMsg.Data), &stAfter) == nil, "decode CustodyGateStatusResponse")
	check(t, stAfter.Found && stAfter.Confirmed && stAfter.Status == "confirmed" && stAfter.ExternalReceiptID == applied.ExternalReceiptID && stAfter.PayloadSHA256 == applied.PayloadSHA256, "stAfter=%+v", stAfter)
	check(t, VerifyCustodyGateStatusResponse(stAfter, fx.custPub) == nil, "VerifyCustodyGateStatusResponse(after) failed")

	// Cross-swarm status query must not leak existence.
	crossSwarmReq := statusReqAfter
	crossSwarmReq.RequestID = "req-ht-xswarm"
	crossSwarmReq.SwarmID = "swm-other-unauthorized"
	crossResp, err := eng.Status(context.Background(), crossSwarmReq)
	check(t, err == nil && !crossResp.Found && !crossResp.Confirmed, "cross-swarm status leaked: %+v", crossResp)

	// Unsupported action fails closed.
	_, err = eng.HandleTurn(context.Background(), nil, auth, TurnRequest{Payload: json.RawMessage(`{"action":"drop_tables"}`)})
	check(t, err != nil, "unsupported action must fail closed")

	// Zero-arg NewCustodyGateEngine() loads config lazily from NECTERE_CUSTODY_GATE_CONFIG and rejects runtime override.
	lazyDir := t.TempDir()
	custKeyPath := filepath.Join(lazyDir, "cust.key")
	relKeyPath := filepath.Join(lazyDir, "rel.key")
	check(t, release.SavePrivateKey(custKeyPath, fx.custPriv) == nil, "save cust key")
	check(t, release.SavePrivateKey(relKeyPath, fx.relPriv) == nil, "save rel key")
	lazyCfg := CustodyGateConfig{
		CustodianPeerID:        fx.cfg.CustodianPeerID,
		Policy:                 fx.cfg.Policy,
		CustodianSignerKeyPath: custKeyPath,
		ReleaseSignerKeyPath:   relKeyPath,
		OwnerPublicKey:         hex.EncodeToString(fx.ownerPub),
		PinnedBrokerKeys:       fx.cfg.PinnedBrokerKeys,
		StateDBPath:            filepath.Join(lazyDir, "lazy.sqlite"),
		AuditLogPath:           filepath.Join(lazyDir, "lazy.jsonl"),
	}
	lazyCfgPath := filepath.Join(lazyDir, "gate.json")
	check(t, os.WriteFile(lazyCfgPath, mustJSON(t, lazyCfg), 0o600) == nil, "write lazy cfg")

	lazyEng := NewCustodyGateEngine(
		WithCustodyClock(func() time.Time { return fx.now }),
		WithCustodyGetenv(func(k string) string {
			if k == EnvCustodyGateConfig {
				return lazyCfgPath
			}
			return ""
		}),
	)
	t.Cleanup(func() { _ = lazyEng.Close() })
	lazyTurnResp := mustTurn(t, lazyEng, nil, auth, TurnRequest{
		Payload: mustJSON(t, CustodyGateTurnPayload{Action: "status", Status: &statusReq}),
	})
	check(t, lazyTurnResp.Action == "status", "lazy engine turn: %+v", lazyTurnResp)

	// Attempting to swap config_path on an already initialized engine must fail closed.
	_, err = lazyEng.HandleTurn(context.Background(), nil, auth, TurnRequest{
		Payload: mustJSON(t, CustodyGateTurnPayload{Action: "status", ConfigPath: filepath.Join(lazyDir, "other.json"), Status: &statusReq}),
	})
	check(t, err != nil && strings.Contains(err.Error(), "override"), "runtime config_path override must fail closed, got %v", err)
}
