package posta

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/exthelper"
	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
	"github.com/WillBeebe/nectere/v2/internal/reproduction"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/posta/keyring"
	specwitness "github.com/WillBeebe/speculum/witness"
)

// ---------------------------------------------------------------------------
// Shared test fixtures: dual Posta services, Speculum pairs, Nexum V3 handoffs,
// and a zero-Python --oneshot external Concordia verifier subprocess shim.
// ---------------------------------------------------------------------------

type peerNode struct {
	id   *libposta.PrivateIdentity
	keys *StaticKeyProvider
	svc  *Service
}

func newPeerNode(t *testing.T, name string, clk *fakeClock) *peerNode {
	t.Helper()
	root := t.TempDir()
	priv, err := libposta.GenerateIdentity(name)
	if err != nil {
		t.Fatalf("GenerateIdentity(%s): %v", name, err)
	}
	keys := NewStaticKeyProvider(priv)
	svc, err := OpenService(Config{
		Enabled:               true,
		SpoolDir:              filepath.Join(root, "spool"),
		CheckpointPath:        filepath.Join(root, "cp", "keyring.cp.json"),
		ServiceCheckpointPath: filepath.Join(root, "cp", "service.cp.json"),
		LocalIdentityID:       priv.ID,
		LocalIdentityPub:      priv.Public,
		Keys:                  keys,
		Clock:                 clk.Now,
	})
	if err != nil {
		t.Fatalf("OpenService(%s): %v", name, err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return &peerNode{id: priv, keys: keys, svc: svc}
}

func pinMutualPeers(t *testing.T, clk *fakeClock, a, b *peerNode) {
	t.Helper()
	pinOne := func(local, remote *peerNode) {
		conf := keyring.OperatorConfirmation{
			Confirmed: true, OperatorID: "op-" + local.id.ID, ConfirmedAt: clk.Now(),
			ExpectedContactID: remote.id.ID, ExpectedNewFP: remote.id.Public.Fingerprint, ExpectedGeneration: 0,
		}
		if _, err := local.svc.PinContactOutOfBand(context.Background(), ContactRecord{
			ContactID:         remote.id.ID,
			DisplayName:       "Peer " + remote.id.ID,
			AllowedRoutes:     []string{RouteDirectSSH, RouteOfflineFile},
			SSHHostAlias:      remote.id.ID + "-ssh",
			ReplyMailboxAlias: remote.id.ID + "-reply",
			Approved:          true,
			Status:            ContactStatusApproved,
		}, remote.id.Public, conf, "qr-verified"); err != nil {
			t.Fatalf("PinContactOutOfBand(%s->%s): %v", local.id.ID, remote.id.ID, err)
		}
	}
	pinOne(a, b)
	pinOne(b, a)
}

func buildTestRequiredMethodHandoff(t *testing.T, criteria, domain, policySHA, slot string, proofBytes []byte, accepted bool) (nex.TaskHandoffV3, nex.TaskHandoffV3Pins, string) {
	t.Helper()
	ownerKey, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("owner identity: %v", err)
	}
	workerKey, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("worker identity: %v", err)
	}
	witnessKey, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("witness identity: %v", err)
	}
	ownerPub, _ := ownerKey.Public()
	workerPub, _ := workerKey.Public()
	witnessPub, _ := witnessKey.Public()

	criteriaHash := nex.Hash(criteria)
	methodHash, err := RequiredMethodHash(domain, policySHA)
	if err != nil {
		t.Fatalf("RequiredMethodHash: %v", err)
	}
	acceptanceHash := RequiredMethodAcceptanceHash(criteriaHash, methodHash, slot)
	goalID := nex.Hash("posta-evidence-goal:" + slot + ":" + policySHA)
	task := nex.TaskSpec{
		GoalID: goalID, Nonce: "ev-" + policySHA[:8], Purpose: "Verify deferred Posta evidence",
		Scope: "posta/evidence/v1", SpecificationHash: nex.Hash("spec:" + slot),
		AcceptanceHash: acceptanceHash, FailurePolicyHash: nex.Hash("fail-closed"),
		Authority: ownerPub, Outputs: []string{"output", slot}, FailureOutputs: []string{"failure"},
	}

	protoID := "proto-" + nex.Hash(goalID+task.ID())[:12]
	spec := nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   protoID,
		Nonce:        "attempt-1",
		Purpose:      task.Purpose,
		Participants: []nex.Public{ownerPub, workerPub, witnessPub},
		Stages: []nex.StageSpec{{
			ID:               "execute",
			Name:             "Verify deferred evidence",
			Kind:             nex.StageKindWork,
			Entry:            true,
			Terminal:         true,
			AllowedWorkers:   []string{workerPub.ID()},
			AllowedWitnesses: []string{witnessPub.ID()},
			AllowedDeciders:  []string{ownerPub.ID()},
			Quorum:           &nex.WitnessQuorum{RequiredM: 1, TotalN: 1, RequiredFamilies: 1},
		}},
		ReviewPolicy: nex.GradedReviewPolicy{BlockOnCritical: true, MaxAllowedMajor: 0, MinAverageScore: 0.75},
	}
	specDigest, err := spec.Digest()
	if err != nil {
		t.Fatalf("spec.Digest: %v", err)
	}

	report, err := nex.SignStageReport(workerKey, nex.StageReport{
		ProtocolID: protoID, SpecDigest: specDigest, StageID: "execute",
		WorkerID: workerPub.ID(), ModelFamily: "google",
		Digest: sha256Hex(proofBytes), Summary: "verified evidence proof", SubmittedAt: 1700000010,
	})
	if err != nil {
		t.Fatalf("SignStageReport: %v", err)
	}
	challenge, err := nex.ComputeReviewChallengeDigest(spec, "execute", report.Digest)
	if err != nil {
		t.Fatalf("ComputeReviewChallengeDigest: %v", err)
	}
	sev, score, qStatus := nex.SeverityAdvisory, 0.99, nex.QuorumAccepted
	if !accepted {
		sev, score, qStatus = nex.SeverityBlocking, 0.1, nex.QuorumRejected
	}
	review, err := nex.SignGradedReview(witnessKey, nex.GradedReview{
		ProtocolID: protoID, StageID: "execute", TargetDigest: report.Digest,
		ReviewerID: witnessPub.ID(), ModelFamily: "anthropic",
		Severity: sev, Approve: accepted, Score: score,
		Assessment: "independent evidence check", ChallengeDigest: challenge,
	})
	if err != nil {
		t.Fatalf("SignGradedReview: %v", err)
	}
	transcript := nex.ProtocolV3Transcript{
		ProtocolID: protoID,
		Stages:     []nex.StageExecution{{StageID: "execute", Report: &report, Reviews: []nex.GradedReview{review}, Status: qStatus}},
	}
	trDigest, err := nex.ComputeProtocolV3TranscriptDigest(spec, transcript)
	if err != nil {
		t.Fatalf("ComputeProtocolV3TranscriptDigest: %v", err)
	}

	claim, err := nex.SignTaskClaimV3(ownerKey, nex.TaskClaimV3{
		GoalID: task.GoalID, TaskID: task.ID(), AuthorityID: ownerPub.ID(),
		WorkerID: workerPub.ID(), RequestID: "claim-1", ProtocolID: protoID,
		SpecDigest: specDigest, ExpectedGeneration: 0, Generation: 1, LeaseUntilHeight: 50,
	})
	if err != nil {
		t.Fatalf("SignTaskClaimV3: %v", err)
	}

	proofRef := nex.ArtifactRef{Digest: sha256Hex(proofBytes), Size: uint64(len(proofBytes)), MediaType: "application/json"}
	outRef := nex.ArtifactRef{Digest: nex.Hash("primary-output"), Size: 14, MediaType: "application/json"}
	outcome := nex.TaskAccepted
	resOut, workOut, disp := "accept", nex.WorkCompleted, nex.DispositionContinue
	outputs := []nex.NamedArtifact{{Name: "output", Ref: outRef}, {Name: slot, Ref: proofRef}}
	artifacts := []nex.TaskArtifact{{Slot: "output", Digest: outRef.Digest}, {Slot: slot, Digest: proofRef.Digest}}
	if !accepted {
		outcome = nex.TaskRejected
		resOut, workOut, disp = "reject", nex.WorkRejected, nex.DispositionRetry
		outputs = []nex.NamedArtifact{{Name: "failure", Ref: proofRef}}
		artifacts = []nex.TaskArtifact{{Slot: "failure", Digest: proofRef.Digest}}
	}

	terminal, err := nex.SignTaskTerminalBindingV3(ownerKey, nex.TaskTerminalBindingV3{
		GoalID: task.GoalID, TaskID: task.ID(), AuthorityID: ownerPub.ID(), WorkerID: workerPub.ID(),
		ProtocolID: protoID, SpecDigest: specDigest, TranscriptDigest: trDigest,
		Generation: 1, FinalizedAtHeight: 10, SelectedStageID: "execute", SelectedReportDigest: report.Digest,
		Outcome: outcome, ProtocolPhase: "complete", ResolutionOutcome: resOut, WorkOutcome: workOut,
		Disposition: disp, ReasonHash: nex.Hash("verified"),
		Manifest:  &nex.EvidenceManifest{MethodHash: methodHash, Outputs: outputs},
		Artifacts: artifacts,
	})
	if err != nil {
		t.Fatalf("SignTaskTerminalBindingV3: %v", err)
	}
	handoff, err := nex.BuildTaskHandoffV3(task, claim, spec, transcript, terminal, nil, nex.TrustedSoDContextV3{})
	if err != nil {
		t.Fatalf("BuildTaskHandoffV3: %v", err)
	}
	pins := nex.TaskHandoffV3Pins{
		ExpectedTaskID:     task.ID(),
		ExpectedResultHash: nex.Hash(handoff.Result),
		ExpectedAuthority:  ownerPub.ID(),
	}
	return handoff, pins, criteriaHash
}

// ---------------------------------------------------------------------------
// Speculum reproduction & regression workflow tests (reproduce.v1)
// ---------------------------------------------------------------------------

type speculumFixture struct {
	ownerID   nex.Identity
	witnessID nex.Identity
	policy    reproduction.Policy
	pin       ReproducePin
	source    string
	recipe    string
	ownerOut  string
	witnessOut string
	evidence  reproduction.Evidence
}

func newSpeculumFixture(t *testing.T, now time.Time, policyRef string, isRegression bool) *speculumFixture {
	t.Helper()
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "source.tar")
	recPath := filepath.Join(dir, "recipe.yaml")
	ownerPath := filepath.Join(dir, "owner.bin")
	witnessPath := filepath.Join(dir, "witness.bin")
	if err := os.WriteFile(srcPath, []byte("pinned-source-tree-v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(recPath, []byte("pinned-recipe-v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ownerPath, []byte("reproducible-binary-bytes-v1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(witnessPath, []byte("reproducible-binary-bytes-v1"), 0o600); err != nil {
		t.Fatal(err)
	}

	srcHash := sha256Hex([]byte("pinned-source-tree-v1\n"))
	recHash := sha256Hex([]byte("pinned-recipe-v1\n"))

	ownerKey, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	witnessKey, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ownerPub, _ := ownerKey.Public()
	witnessPub, _ := witnessKey.Public()

	pair := specwitness.Pair{Schema: "tessera/pair/v1", Owner: ownerPub, Witness: witnessPub}
	inputs := specwitness.Inputs{Source: srcHash, Recipe: recHash}
	reqPkt, err := specwitness.Issue(pair, inputs, ownerKey, now)
	if err != nil {
		t.Fatalf("specwitness.Issue: %v", err)
	}
	pol := reproduction.Policy{
		Pair: pair, Inputs: inputs, Request: reqPkt,
		OwnerID: ownerPub.ID(), WitnessID: witnessPub.ID(),
	}
	job, err := specwitness.Open(pair, inputs, reqPkt, now)
	if err != nil {
		t.Fatalf("specwitness.Open: %v", err)
	}
	ownerReply, err := job.Respond(specwitness.Owner, ownerKey, ownerPath, now)
	if err != nil {
		t.Fatalf("job.Respond(owner): %v", err)
	}
	witnessReply, err := job.Respond(specwitness.Witness, witnessKey, witnessPath, now)
	if err != nil {
		t.Fatalf("job.Respond(witness): %v", err)
	}

	suiteID := ""
	if isRegression {
		suiteID = "regression-suite-v2"
	}
	return &speculumFixture{
		ownerID: ownerKey, witnessID: witnessKey, policy: pol,
		pin: ReproducePin{
			PolicyRef:         policyRef,
			PolicyRevision:    "pol-rev-1",
			ChallengeID:       "chal-build-42",
			TaskGeneration:    1,
			Method:            reproduction.MethodByte,
			IsRegression:      isRegression,
			RegressionSuiteID: suiteID,
			Policy:            pol,
			PolicyDeadline:    now.Add(6 * time.Hour),
		},
		source: srcPath, recipe: recPath, ownerOut: ownerPath, witnessOut: witnessPath,
		evidence: reproduction.Evidence{Owner: &ownerReply, Witness: &witnessReply},
	}
}

func TestSpeculumReproduceWorkflowEndToEndAndMissingInputs(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC))
	alice := newPeerNode(t, "alice", clk)
	bob := newPeerNode(t, "bob", clk)
	pinMutualPeers(t, clk, alice, bob)

	fx := newSpeculumFixture(t, clk.Now(), "speculum-build-v1", false)

	// 1. Alice seals once & queues reproduce.v1 invitation.
	outItem, err := alice.svc.EnqueueReproduceInvitation(ctx, EnqueueReproduceRequest{
		ContactID:    bob.id.ID,
		RouteID:      RouteDirectSSH,
		WorkRef:      "build-release-v1",
		Summary:      "Reproduce pinned release binary offline",
		Scope:        []string{"build-repro"},
		ReplyMailbox: "alice-reply",
		Pin:          fx.pin,
		TTL:          4 * time.Hour,
		RequestID:    "enq-repro-1",
	})
	if err != nil {
		t.Fatalf("EnqueueReproduceInvitation: %v", err)
	}
	rawInv, _, err := alice.svc.ReadOutboxSealedBytes(ctx, outItem.OutboxID)
	if err != nil {
		t.Fatalf("ReadOutboxSealedBytes: %v", err)
	}
	origEnv, err := libposta.UnmarshalEnvelopeBounded(rawInv, int(policy.MaxEnvelopeBytes))
	if err != nil {
		t.Fatalf("UnmarshalEnvelopeBounded: %v", err)
	}

	// 2. Bob admits & opens as human.
	admitRes, err := bob.svc.AdmitEnvelopeBytes(ctx, rawInv, AdmitOptions{Source: RouteDirectSSH})
	if err != nil || !admitRes.Admitted {
		t.Fatalf("AdmitEnvelopeBytes: %+v %v", admitRes, err)
	}
	openRes, err := bob.svc.OpenInvitation(ctx, OpenRequest{
		EnvelopeID: admitRes.EnvelopeID, ActorIsHuman: true, RequestID: "open-1",
	})
	if err != nil {
		t.Fatalf("OpenInvitation: %v", err)
	}

	// 3. Inspect with missing inputs: surfaces missing inputs cleanly WITHOUT fetching or building.
	missingDir := t.TempDir()
	missingSource := filepath.Join(missingDir, "absent-source.tar")
	missingRecipe := filepath.Join(missingDir, "absent-recipe.yaml")
	inspMissing, err := InspectReproduceInvitation(openRes, fx.pin, LocalReproduceInputs{
		SourcePath: missingSource,
		RecipePath: missingRecipe,
	}, clk.Now())
	if err != nil {
		t.Fatalf("InspectReproduceInvitation(missing): %v", err)
	}
	if inspMissing.ReadyToVerify || len(inspMissing.MissingInputs) != 2 {
		t.Fatalf("expected 2 missing inputs and ReadyToVerify=false, got %+v", inspMissing)
	}
	// Prove zero auto-fetch/auto-build files were created.
	for _, p := range []string{missingSource, missingRecipe} {
		if _, statErr := os.Stat(p); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("InspectReproduceInvitation unexpectedly created %s", p)
		}
	}
	// Approve with RequireLocalInputsPresent=true must fail closed without advancing inbox revision.
	if _, _, err := bob.svc.ApproveReproduceContinuation(ctx, ApproveReproduceRequest{
		OpenResult: openRes, Pin: fx.pin,
		LocalInputs:               LocalReproduceInputs{SourcePath: missingSource, RecipePath: missingRecipe},
		ExpectedRevision:          openRes.Item.Revision,
		RequestID:                 "approve-missing",
		ActorIsHuman:              true,
		RequireLocalInputsPresent: true,
	}); !errors.Is(err, ErrMissingEvidenceInputs) {
		t.Fatalf("expected ErrMissingEvidenceInputs, got %v", err)
	}

	// 4. Mismatched local source digest is surfaced as digest_mismatch.
	wrongSrc := filepath.Join(missingDir, "wrong-source.tar")
	if err := os.WriteFile(wrongSrc, []byte("tampered-source\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	inspWrong, err := InspectReproduceInvitation(openRes, fx.pin, LocalReproduceInputs{
		SourcePath: wrongSrc, RecipePath: fx.recipe,
	}, clk.Now())
	if err != nil {
		t.Fatalf("InspectReproduceInvitation(wrong digest): %v", err)
	}
	if inspWrong.ReadyToVerify || len(inspWrong.MissingInputs) != 1 || inspWrong.MissingInputs[0].Reason != "digest_mismatch" {
		t.Fatalf("expected digest_mismatch on source, got %+v", inspWrong.MissingInputs)
	}

	// 5. With locally verified pinned inputs, Bob explicitly approves offline continuation (still no build).
	localOK := LocalReproduceInputs{SourcePath: fx.source, RecipePath: fx.recipe, OwnerArtifactPath: fx.ownerOut}
	decRes, inspOK, err := bob.svc.ApproveReproduceContinuation(ctx, ApproveReproduceRequest{
		OpenResult: openRes, Pin: fx.pin, LocalInputs: localOK,
		ExpectedRevision: openRes.Item.Revision, RequestID: "approve-repro-1",
		ActorIsHuman: true, RequireLocalInputsPresent: true,
	})
	if err != nil {
		t.Fatalf("ApproveReproduceContinuation: %v", err)
	}
	if !inspOK.ReadyToVerify || decRes.Operation == nil || decRes.Operation.WorkflowKind != WorkflowKindSpeculumReproduce {
		t.Fatalf("unexpected continuation approval: insp=%+v dec=%+v", inspOK, decRes)
	}

	// 6. Separately produced local build verified at submission + response.v1 queued.
	bobStage := filepath.Join(t.TempDir(), "bob-stage")
	subRes, err := bob.svc.SubmitReproduceEvidence(ctx, SubmitReproduceRequest{
		OperationID:         decRes.Operation.OperationID,
		OpenResult:          openRes,
		Pin:                 fx.pin,
		StageDir:            bobStage,
		Evidence:            fx.evidence,
		OwnerArtifactPath:   fx.ownerOut,
		WitnessArtifactPath: fx.witnessOut,
		Reply: ReproduceReplyOptions{
			EnqueueReply:       true,
			ReplyPolicyEnabled: true,
			OperatorApproved:   true,
			ActorIsHuman:       true,
			RouteID:            RouteDirectSSH,
		},
	})
	if err != nil {
		t.Fatalf("SubmitReproduceEvidence: %v", err)
	}
	if subRes.Operation.State != "completed" || subRes.ReplyOutbox == nil || subRes.ProofSHA256 == "" {
		t.Fatalf("unexpected submission result: %+v", subRes)
	}

	// 7. Alice receives Bob's signed response.v1 reply and independently verifies
	// actual signed Speculum replies, actual artifact bytes, AND Nexum VerifyRequiredMethod.
	rawReply, _, err := bob.svc.ReadOutboxSealedBytes(ctx, subRes.ReplyOutbox.OutboxID)
	if err != nil {
		t.Fatalf("ReadOutboxSealedBytes(reply): %v", err)
	}
	replyEnv, err := libposta.UnmarshalEnvelopeBounded(rawReply, int(policy.MaxEnvelopeBytes))
	if err != nil {
		t.Fatalf("UnmarshalEnvelopeBounded(reply): %v", err)
	}
	aliceAdmit, err := alice.svc.AdmitEnvelopeBytes(ctx, rawReply, AdmitOptions{Source: RouteDirectSSH})
	if err != nil || !aliceAdmit.Admitted {
		t.Fatalf("Alice admit reply: %+v %v", aliceAdmit, err)
	}
	aliceOpen, err := alice.svc.OpenInvitation(ctx, OpenRequest{
		EnvelopeID: aliceAdmit.EnvelopeID, ActorIsHuman: true, RequestID: "alice-open-reply",
	})
	if err != nil {
		t.Fatalf("Alice open reply: %v", err)
	}

	handoff, pins, criteriaHash := buildTestRequiredMethodHandoff(t, "Reproduce release binary", SpeculumMethodDomain, subRes.StageResult.ReproductionSHA256, SpeculumProofSlot, subRes.ProofBytes, true)
	aliceStage := filepath.Join(t.TempDir(), "alice-stage")
	accRes, err := AcceptReproduceReply(ctx, AcceptReproduceReplyRequest{
		OriginalEnvelope:    origEnv,
		OriginalInvitation:  openRes.Opened.Invitation,
		ReplyEnvelope:       replyEnv,
		ReplyInvitation:     aliceOpen.Opened.Invitation,
		Pin:                 fx.pin,
		StageDir:            aliceStage,
		Evidence:            fx.evidence,
		OwnerArtifactPath:   fx.ownerOut,
		WitnessArtifactPath: fx.witnessOut,
		NexumRequiredMethod: &RequiredMethodEvidence{
			Handoff:      handoff,
			Pins:         pins,
			CriteriaHash: criteriaHash,
			MethodDomain: SpeculumMethodDomain,
			PolicySHA256: subRes.StageResult.ReproductionSHA256,
			Slot:         SpeculumProofSlot,
			ProofBytes:   subRes.ProofBytes,
		},
		Now: clk.Now(),
	})
	if err != nil {
		t.Fatalf("AcceptReproduceReply: %v", err)
	}
	if !accRes.Accepted || accRes.ProofSHA256 != subRes.ProofSHA256 || accRes.ArtifactDigest.SHA256 != sha256Hex([]byte("reproducible-binary-bytes-v1")) {
		t.Fatalf("unexpected acceptance result: %+v", accRes)
	}

	// 8. Tampered Nexum required-method proof or altered witness bytes MUST fail acceptance.
	tamperedProof := bytes.Clone(subRes.ProofBytes)
	tamperedProof[0] ^= 1
	if _, err := AcceptReproduceReply(ctx, AcceptReproduceReplyRequest{
		OriginalEnvelope: origEnv, OriginalInvitation: openRes.Opened.Invitation,
		ReplyEnvelope: replyEnv, ReplyInvitation: aliceOpen.Opened.Invitation,
		Pin: fx.pin, StageDir: aliceStage, Evidence: fx.evidence,
		OwnerArtifactPath: fx.ownerOut, WitnessArtifactPath: fx.witnessOut,
		NexumRequiredMethod: &RequiredMethodEvidence{
			Handoff: handoff, Pins: pins, CriteriaHash: criteriaHash,
			MethodDomain: SpeculumMethodDomain, PolicySHA256: subRes.StageResult.ReproductionSHA256,
			Slot: SpeculumProofSlot, ProofBytes: tamperedProof,
		},
		Now: clk.Now(),
	}); !errors.Is(err, ErrReplyVerificationFailed) {
		t.Fatalf("expected tampered required-method proof rejection, got %v", err)
	}
}

func TestSpeculumRegressionAndSecurityFailClosed(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC))
	alice := newPeerNode(t, "alice", clk)
	bob := newPeerNode(t, "bob", clk)
	carol := newPeerNode(t, "carol", clk)
	pinMutualPeers(t, clk, alice, bob)
	pinMutualPeers(t, clk, alice, carol)

	// 1. Pinned regression suite uses the exact same pattern without commands from mail.
	fx := newSpeculumFixture(t, clk.Now(), "speculum-regression-v1", true)
	outItem, err := alice.svc.EnqueueReproduceInvitation(ctx, EnqueueReproduceRequest{
		ContactID: bob.id.ID, RouteID: RouteDirectSSH,
		WorkRef: "regression-run-2026", Summary: "Run pinned regression verification offline",
		Scope: []string{"regression-suite-v2"}, ReplyMailbox: "alice-reply",
		Pin: fx.pin, TTL: 4 * time.Hour, RequestID: "enq-reg-1",
	})
	if err != nil {
		t.Fatalf("EnqueueReproduceInvitation(regression): %v", err)
	}
	rawInv, _, _ := alice.svc.ReadOutboxSealedBytes(ctx, outItem.OutboxID)
	admitRes, err := bob.svc.AdmitEnvelopeBytes(ctx, rawInv, AdmitOptions{Source: RouteDirectSSH})
	if err != nil {
		t.Fatalf("admit regression: %v", err)
	}
	openRes, err := bob.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: admitRes.EnvelopeID, ActorIsHuman: true, RequestID: "open-reg"})
	if err != nil {
		t.Fatalf("open regression: %v", err)
	}
	decRes, _, err := bob.svc.ApproveReproduceContinuation(ctx, ApproveReproduceRequest{
		OpenResult: openRes, Pin: fx.pin,
		LocalInputs:               LocalReproduceInputs{SourcePath: fx.source, RecipePath: fx.recipe, RegressionSuiteID: "regression-suite-v2"},
		ExpectedRevision:          openRes.Item.Revision,
		RequestID:                 "approve-reg-1",
		ActorIsHuman:              true,
		RequireLocalInputsPresent: true,
	})
	if err != nil || decRes.Operation.WorkflowKind != WorkflowKindSpeculumRegression {
		t.Fatalf("ApproveReproduceContinuation(regression): dec=%+v err=%v", decRes, err)
	}
	// Changing RegressionSuiteID at submission MUST fail RevalidateContinuation.
	if _, err := bob.svc.SubmitReproduceEvidence(ctx, SubmitReproduceRequest{
		OperationID: decRes.Operation.OperationID, OpenResult: openRes, Pin: fx.pin,
		StageDir: t.TempDir(), Evidence: fx.evidence,
		OwnerArtifactPath: fx.ownerOut, WitnessArtifactPath: fx.witnessOut,
		RegressionSuiteID: "other-suite",
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict on mismatched regression suite ID, got %v", err)
	}

	// 2. Commands, shell metacharacters, paths, and URLs in mail are rejected.
	badCases := []struct {
		name string
		edit func(*libposta.Invitation)
	}{
		{"scope_shell_cmd", func(inv *libposta.Invitation) { inv.Scope = []string{"sh -c make"} }},
		{"scope_path_traversal", func(inv *libposta.Invitation) { inv.Scope = []string{"../etc/passwd"} }},
		{"scope_url", func(inv *libposta.Invitation) { inv.Scope = []string{"https://attacker.example/recipe"} }},
		{"workref_shell", func(inv *libposta.Invitation) { inv.WorkRef = "build;rm" }},
		{"constraint_command", func(inv *libposta.Invitation) { inv.Constraints["command"] = "make test" }},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			cloned := openRes
			invCopy := openRes.Opened.Invitation
			invCopy.Scope = slices.Clone(invCopy.Scope)
			invCopy.Constraints = make(map[string]string, len(openRes.Opened.Invitation.Constraints))
			for k, v := range openRes.Opened.Invitation.Constraints {
				invCopy.Constraints[k] = v
			}
			tc.edit(&invCopy)
			openedCopy := *openRes.Opened
			openedCopy.Invitation = invCopy
			cloned.Opened = &openedCopy
			if _, err := InspectReproduceInvitation(cloned, fx.pin, LocalReproduceInputs{SourcePath: fx.source, RecipePath: fx.recipe}, clk.Now()); !errors.Is(err, ErrCommandInMail) {
				t.Fatalf("case %s: expected ErrCommandInMail, got %v", tc.name, err)
			}
		})
	}

	// 3. Altered artifact bytes or tampered witness signature fail closed at submission.
	alteredWitness := filepath.Join(t.TempDir(), "altered.bin")
	if err := os.WriteFile(alteredWitness, []byte("tampered-binary-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := bob.svc.SubmitReproduceEvidence(ctx, SubmitReproduceRequest{
		OperationID: decRes.Operation.OperationID, OpenResult: openRes, Pin: fx.pin,
		StageDir: t.TempDir(), Evidence: fx.evidence,
		OwnerArtifactPath: fx.ownerOut, WitnessArtifactPath: alteredWitness,
		RegressionSuiteID: "regression-suite-v2",
	}); err == nil {
		t.Fatalf("expected failure for altered witness artifact bytes")
	}

	// 4. Crash recovery on BOTH sides of visibility points in SubmitReproduceEvidence.
	stageDir := filepath.Join(t.TempDir(), "crash-stage")
	injected := errors.New("simulated crash")
	for _, crashPoint := range []string{
		"repro_before_stage",
		"repro_after_stage_before_op_update",
		"repro_after_op_update_before_reply",
	} {
		_, err := bob.svc.SubmitReproduceEvidence(ctx, SubmitReproduceRequest{
			OperationID: decRes.Operation.OperationID, OpenResult: openRes, Pin: fx.pin,
			StageDir: stageDir, Evidence: fx.evidence,
			OwnerArtifactPath: fx.ownerOut, WitnessArtifactPath: fx.witnessOut,
			RegressionSuiteID: "regression-suite-v2",
			Reply:             ReproduceReplyOptions{EnqueueReply: true, ReplyPolicyEnabled: true, OperatorApproved: true, ActorIsHuman: true, RouteID: RouteDirectSSH},
			CrashHook: func(pt string) error {
				if pt == crashPoint {
					return injected
				}
				return nil
			},
		})
		if !errors.Is(err, injected) {
			t.Fatalf("crashPoint %s: expected injected crash, got %v", crashPoint, err)
		}
	}
	// Clean recovery after all 3 crash boundaries yields ONE consistent completion + ONE outbox reply.
	recovered1, err := bob.svc.SubmitReproduceEvidence(ctx, SubmitReproduceRequest{
		OperationID: decRes.Operation.OperationID, OpenResult: openRes, Pin: fx.pin,
		StageDir: stageDir, Evidence: fx.evidence,
		OwnerArtifactPath: fx.ownerOut, WitnessArtifactPath: fx.witnessOut,
		RegressionSuiteID: "regression-suite-v2",
		Reply:             ReproduceReplyOptions{EnqueueReply: true, ReplyPolicyEnabled: true, OperatorApproved: true, ActorIsHuman: true, RouteID: RouteDirectSSH},
	})
	if err != nil {
		t.Fatalf("recovery SubmitReproduceEvidence: %v", err)
	}
	recovered2, err := bob.svc.SubmitReproduceEvidence(ctx, SubmitReproduceRequest{
		OperationID: decRes.Operation.OperationID, OpenResult: openRes, Pin: fx.pin,
		StageDir: stageDir, Evidence: fx.evidence,
		OwnerArtifactPath: fx.ownerOut, WitnessArtifactPath: fx.witnessOut,
		RegressionSuiteID: "regression-suite-v2",
		Reply:             ReproduceReplyOptions{EnqueueReply: true, ReplyPolicyEnabled: true, OperatorApproved: true, ActorIsHuman: true, RouteID: RouteDirectSSH},
	})
	if err != nil {
		t.Fatalf("idempotent replay SubmitReproduceEvidence: %v", err)
	}
	if recovered1.ReplyOutbox.OutboxID != recovered2.ReplyOutbox.OutboxID || recovered1.ProofSHA256 != recovered2.ProofSHA256 {
		t.Fatalf("expected single idempotent reply across recovery: %+v vs %+v", recovered1.ReplyOutbox, recovered2.ReplyOutbox)
	}

	// 5. Wrong sender (Carol replying to Bob's invitation) fails AcceptReproduceReply closed.
	origEnv, _ := libposta.UnmarshalEnvelopeBounded(rawInv, int(policy.MaxEnvelopeBytes))
	forgedInv, err := (libposta.ResponseProfile{
		OriginalEnvelopeDigest: openRes.Item.EnvelopeDigest,
		OriginalInvitationID:   openRes.Opened.Invitation.InvitationID,
		Revision:               1, Decision: "verified", OriginalProfile: libposta.ProfileReproduce,
		EvidenceDigest: "sha256:" + recovered1.ProofSHA256,
		Expiry:         openRes.Item.EffectiveExpiresAt,
	}).ToInvitation(libposta.InvitationMeta{WorkRef: "forged-reply", Summary: "forged"})
	if err != nil {
		t.Fatal(err)
	}
	forgedEnv, err := libposta.Seal(carol.id, alice.id.Public, forgedInv, libposta.SealOptions{
		Now: clk.Now(), ExpiresAt: openRes.Item.EffectiveExpiresAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AcceptReproduceReply(ctx, AcceptReproduceReplyRequest{
		OriginalEnvelope: origEnv, OriginalInvitation: openRes.Opened.Invitation,
		ReplyEnvelope: forgedEnv, ReplyInvitation: forgedInv,
		Pin: fx.pin, StageDir: t.TempDir(), Evidence: fx.evidence,
		OwnerArtifactPath: fx.ownerOut, WitnessArtifactPath: fx.witnessOut,
		PortusOptions: portus.Options{}, Now: clk.Now(),
	}); !errors.Is(err, ErrReplyVerificationFailed) {
		t.Fatalf("expected forged sender rejection, got %v", err)
	}

	// 6. Declined response.v1 reply returns Accepted=false cleanly without error.
	declInv, err := (libposta.ResponseProfile{
		OriginalEnvelopeDigest: openRes.Item.EnvelopeDigest,
		OriginalInvitationID:   openRes.Opened.Invitation.InvitationID,
		Revision:               2, Decision: "decline", OriginalProfile: libposta.ProfileReproduce,
		Expiry: openRes.Item.EffectiveExpiresAt,
	}).ToInvitation(libposta.InvitationMeta{WorkRef: "decline-repro", Summary: "Cannot reproduce"})
	if err != nil {
		t.Fatal(err)
	}
	declEnv, err := libposta.Seal(bob.id, alice.id.Public, declInv, libposta.SealOptions{
		Now: clk.Now(), ExpiresAt: openRes.Item.EffectiveExpiresAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	declAcc, err := AcceptReproduceReply(ctx, AcceptReproduceReplyRequest{
		OriginalEnvelope: origEnv, OriginalInvitation: openRes.Opened.Invitation,
		ReplyEnvelope: declEnv, ReplyInvitation: declInv,
		Pin: fx.pin, StageDir: t.TempDir(), Now: clk.Now(),
	})
	if err != nil || declAcc.Accepted || declAcc.Decision != "decline" {
		t.Fatalf("expected clean decline result, got %+v err=%v", declAcc, err)
	}

	// 7. Revoking sender key before SubmitReproduceEvidence blocks continuation via RevalidateContinuation.
	if _, err := bob.svc.RevokeContact(ctx, alice.id.ID, "key_compromised", keyring.OperatorConfirmation{
		Confirmed: true, OperatorID: "op-bob", ConfirmedAt: clk.Now(),
		ExpectedContactID: alice.id.ID, ExpectedOldFP: alice.id.Public.Fingerprint,
	}); err != nil {
		t.Fatalf("RevokeContact: %v", err)
	}
	if _, err := bob.svc.SubmitReproduceEvidence(ctx, SubmitReproduceRequest{
		OperationID: decRes.Operation.OperationID, OpenResult: openRes, Pin: fx.pin,
		StageDir: stageDir, Evidence: fx.evidence,
		OwnerArtifactPath: fx.ownerOut, WitnessArtifactPath: fx.witnessOut,
		RegressionSuiteID: "regression-suite-v2",
	}); !errors.Is(err, ErrTrustBlocked) {
		t.Fatalf("expected ErrTrustBlocked after contact revocation, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Zero-Python --oneshot external Concordia verifier shim + study.v1 tests
// ---------------------------------------------------------------------------

func testConcordiaKeyID(pub ed25519.PublicKey) string {
	sum := sha256.Sum256(pub)
	return "ed25519:" + hex.EncodeToString(sum[:8])
}

func testConcordiaSummaryPayload(s ConcordiaLabSummary) []byte {
	return []byte(fmt.Sprintf(
		"concordia.summary/v1\nstudy_id=%s\ndefinition_digest=%s\nlab_id=%s\ncount=%d\nsum_scaled=%d\ndecimal_places=%d\ncreated_at=%s\nkey_id=%s\n",
		s.StudyID, s.DefinitionDigest, s.LabID, s.Count, s.SumScaled, s.DecimalPlaces, s.CreatedAt, s.KeyID,
	))
}

func signTestConcordiaSummary(t *testing.T, priv ed25519.PrivateKey, s ConcordiaLabSummary) ([]byte, ConcordiaLabSummary) {
	t.Helper()
	pub := priv.Public().(ed25519.PublicKey)
	s.Schema = ConcordiaSummarySchema
	s.KeyID = testConcordiaKeyID(pub)
	sig := ed25519.Sign(priv, testConcordiaSummaryPayload(s))
	s.Signature = base64.StdEncoding.EncodeToString(sig)
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("marshal summary: %v", err)
	}
	return raw, s
}

func testConcordiaPolicySHA(study ConcordiaStudyDefinition, kr ConcordiaKeyring) string {
	b, _ := json.Marshal(struct {
		Study   ConcordiaStudyDefinition `json:"study"`
		Keyring ConcordiaKeyring         `json:"keyring"`
	}{Study: study, Keyring: kr})
	return sha256Hex(b)
}

func installFakePostaConcordiaBin(t *testing.T, mode string) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }
	binPath := filepath.Join(t.TempDir(), "nectere-concordia-posta-test")
	script := "#!/bin/sh\nexec env GO_WANT_POSTA_CONCORDIA_HELPER=" + quote(mode) + " " +
		quote(exe) + " -test.run='^TestHelperPostaConcordiaVerifier$' -- \"$@\"\n"
	if err := os.WriteFile(binPath, []byte(script), 0o700); err != nil {
		t.Fatalf("write fake concordia bin: %v", err)
	}
	t.Setenv(ConcordiaBinEnv, binPath)
	return binPath
}

// TestHelperPostaConcordiaVerifier implements a genuine zero-Python --oneshot
// NDJSON external Concordia verifier that checks Ed25519 signatures, keyring
// membership, duplicate labs, sample/lab thresholds, policy digest, and exact
// rational count-weighted aggregation over unequal cohorts.
func TestHelperPostaConcordiaVerifier(t *testing.T) {
	mode := os.Getenv("GO_WANT_POSTA_CONCORDIA_HELPER")
	if mode == "" {
		return
	}
	raw, err := io.ReadAll(os.Stdin)
	if err != nil {
		os.Exit(2)
	}
	var msg exthelper.IncomingMessage
	if err := json.Unmarshal(bytes.TrimSpace(raw), &msg); err != nil {
		os.Exit(2)
	}
	var payload struct {
		Action       string `json:"action"`
		PolicySHA256 string `json:"policy_sha256"`
		InputBase64  string `json:"input_base64"`
	}
	if err := json.Unmarshal(msg.Payload, &payload); err != nil {
		os.Exit(2)
	}
	proof, err := base64.StdEncoding.DecodeString(payload.InputBase64)
	if err != nil {
		os.Exit(2)
	}
	writeResp := func(exitCode int, resp map[string]any) {
		b, _ := json.Marshal(resp)
		_, _ = os.Stdout.Write(append(b, '\n'))
		os.Exit(exitCode)
	}
	fail := func(msgText string) {
		writeResp(1, map[string]any{
			"id": msg.ID, "type": "turn_result", "ok": false, "error": msgText,
			"data": map[string]any{
				"method_domain": ConcordiaMethodDomain, "passed": false, "dissent": true,
				"policy_sha256": payload.PolicySHA256, "proof_sha256": sha256Hex(proof), "error": msgText,
			},
		})
	}

	var in ConcordiaAggregationInput
	if err := json.Unmarshal(proof, &in); err != nil || in.Schema != ConcordiaInputSchema {
		fail("invalid concordia input")
	}
	if testConcordiaPolicySHA(in.Study, in.Keyring) != payload.PolicySHA256 {
		fail("aggregation: policy digest mismatch")
	}

	pubByLab := make(map[string]ed25519.PublicKey, len(in.Keyring.Labs))
	keyIDByLab := make(map[string]string, len(in.Keyring.Labs))
	expectedLabs := make([]string, 0, len(in.Keyring.Labs))
	for _, l := range in.Keyring.Labs {
		pubBytes, decErr := base64.StdEncoding.DecodeString(l.PublicKeyBase64)
		if decErr != nil || len(pubBytes) != ed25519.PublicKeySize {
			fail("invalid keyring public key")
		}
		pubByLab[l.LabID] = ed25519.PublicKey(pubBytes)
		keyIDByLab[l.LabID] = l.KeyID
		expectedLabs = append(expectedLabs, l.LabID)
	}
	slices.Sort(expectedLabs)

	seen := make(map[string]struct{}, len(in.Summaries))
	var totalCount, totalSumScaled int64
	sumOfMeans := new(big.Rat)
	scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(in.Study.DecimalPlaces)), nil)
	var receivedLabs []string
	var labContribs []map[string]any

	for _, s := range in.Summaries {
		if _, dup := seen[s.LabID]; dup {
			fail("duplicate lab summary")
		}
		seen[s.LabID] = struct{}{}
		pub, ok := pubByLab[s.LabID]
		if !ok || keyIDByLab[s.LabID] != s.KeyID {
			fail("unknown lab or key mismatch")
		}
		if s.StudyID != in.Study.StudyID || s.DecimalPlaces != in.Study.DecimalPlaces {
			fail("incompatible study definition")
		}
		if s.Count < in.Study.MinSamplesPerLab {
			fail("sample count below required threshold")
		}
		sig, decErr := base64.StdEncoding.DecodeString(s.Signature)
		if decErr != nil || !ed25519.Verify(pub, testConcordiaSummaryPayload(s), sig) {
			fail("invalid Ed25519 summary signature")
		}
		totalCount += s.Count
		totalSumScaled += s.SumScaled
		receivedLabs = append(receivedLabs, s.LabID)
		labMean := new(big.Rat).SetFrac(big.NewInt(s.SumScaled), new(big.Int).Mul(big.NewInt(s.Count), scale))
		sumOfMeans.Add(sumOfMeans, labMean)
		labContribs = append(labContribs, map[string]any{
			"lab_id": s.LabID, "key_id": s.KeyID, "count": s.Count, "sum_scaled": s.SumScaled,
			"mean_decimal": ratDecimal(labMean),
		})
	}
	if len(in.Summaries) < in.Study.MinLabs {
		fail("verified summaries are below the required quorum threshold")
	}
	for _, lc := range labContribs {
		cnt := lc["count"].(int64)
		lc["weight_share"] = float64(cnt) / float64(totalCount)
	}
	weightedRat := new(big.Rat).SetFrac(big.NewInt(totalSumScaled), new(big.Int).Mul(big.NewInt(totalCount), scale))
	unweightedRat := new(big.Rat).Quo(sumOfMeans, big.NewRat(int64(len(in.Summaries)), 1))
	wFloat, _ := weightedRat.Float64()
	uFloat, _ := unweightedRat.Float64()

	var missingLabs []string
	for _, id := range expectedLabs {
		if _, ok := seen[id]; !ok {
			missingLabs = append(missingLabs, id)
		}
	}
	reportObj := map[string]any{
		"schema": ConcordiaReportSchema, "project": "nectere", "status": "ok",
		"summary": fmt.Sprintf("Verified %d lab summaries across %d samples.", len(in.Summaries), totalCount),
		"result": map[string]any{
			"aggregation_sha256":  payload.PolicySHA256,
			"study_id":            in.Study.StudyID,
			"metric_name":         in.Study.MetricName,
			"unit":                in.Study.Unit,
			"definition_digest":   in.Summaries[0].DefinitionDigest,
			"expected_labs":       expectedLabs,
			"received_labs":       receivedLabs,
			"missing_labs":        missingLabs,
			"min_labs_required":   in.Study.MinLabs,
			"min_samples_per_lab": in.Study.MinSamplesPerLab,
			"aggregate": map[string]any{
				"schema":                     "concordia.aggregate/v1",
				"study_id":                   in.Study.StudyID,
				"definition_digest":          in.Summaries[0].DefinitionDigest,
				"decimal_places":             in.Study.DecimalPlaces,
				"lab_count":                  len(in.Summaries),
				"min_labs_required":          in.Study.MinLabs,
				"min_samples_per_lab":        in.Study.MinSamplesPerLab,
				"total_count":                totalCount,
				"total_sum_scaled":           totalSumScaled,
				"weighted_mean":              wFloat,
				"weighted_mean_decimal":      ratDecimal(weightedRat),
				"weighted_mean_exact_ratio":  weightedRat.String(),
				"unweighted_mean_of_means":   uFloat,
				"unweighted_mean_decimal":    ratDecimal(unweightedRat),
				"unweighted_mean_exact_ratio": unweightedRat.String(),
				"labs":                       labContribs,
			},
		},
	}
	reportBytes, _ := json.Marshal(reportObj)
	data := map[string]any{
		"action":        payload.Action,
		"method_domain": ConcordiaMethodDomain,
		"passed":        true,
		"dissent":       mode == "dissent",
		"policy_sha256": payload.PolicySHA256,
		"proof_sha256":  sha256Hex(proof),
		"report_sha256": sha256Hex(reportBytes),
		"report_base64": base64.StdEncoding.EncodeToString(reportBytes),
	}
	writeResp(0, map[string]any{"id": msg.ID, "type": "turn_result", "ok": true, "data": data})
}

func ratDecimal(r *big.Rat) string {
	if r.IsInt() {
		return r.Num().String()
	}
	return strings.TrimRight(strings.TrimRight(r.FloatString(6), "0"), ".")
}

func TestConcordiaStudyUnequalCohortsAndFailClosed(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 25, 14, 0, 0, 0, time.UTC))
	coord := newPeerNode(t, "coord", clk)
	labA := newPeerNode(t, "lab-a", clk)
	labB := newPeerNode(t, "lab-b", clk)
	pinMutualPeers(t, clk, coord, labA)
	pinMutualPeers(t, clk, coord, labB)

	pubA, privA, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pubB, privB, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	study := ConcordiaStudyDefinition{
		Schema: ConcordiaStudySchema, StudyID: "cohort-study-1",
		MetricName: "latency", ValueColumn: "value", DecimalPlaces: 2, Unit: "ms",
		MinSamplesPerLab: 5, MinLabs: 2,
	}
	studyDefBytes, _ := json.Marshal(study)
	studyDefDigest := "sha256:" + sha256Hex(studyDefBytes)
	kr := ConcordiaKeyring{
		Schema: ConcordiaKeyringSchema,
		Labs: []ConcordiaKeyringLab{
			{LabID: "lab-a", KeyID: testConcordiaKeyID(pubA), PublicKeyBase64: base64.StdEncoding.EncodeToString(pubA)},
			{LabID: "lab-b", KeyID: testConcordiaKeyID(pubB), PublicKeyBase64: base64.StdEncoding.EncodeToString(pubB)},
		},
	}
	aggPolicySHA := testConcordiaPolicySHA(study, kr)
	pin := StudyPin{
		Study: study, Keyring: kr, StudyDefinitionDigest: studyDefDigest,
		AggregationPolicyRef: "concordia-weighted-v1", AggregationPolicySHA256: aggPolicySHA,
		PolicyRevision: "study-rev-1", Round: 1, MinQuorum: 2,
		Deadline: clk.Now().Add(6 * time.Hour),
	}

	// Coordinator invites both labs to study round 1.
	sendStudyInvite := func(lab *peerNode, reqID string) (*libposta.Envelope, OpenResult) {
		ob, err := coord.svc.EnqueueStudyInvitation(ctx, EnqueueStudyRequest{
			ContactID: lab.id.ID, RouteID: RouteDirectSSH,
			WorkRef: "study-round-1-" + lab.id.ID, Summary: "Participate in cohort study round 1 (signed summary only)",
			ReplyMailbox: "coord-reply", Pin: pin, TTL: 4 * time.Hour, RequestID: reqID,
		})
		if err != nil {
			t.Fatalf("EnqueueStudyInvitation(%s): %v", lab.id.ID, err)
		}
		raw, _, err := coord.svc.ReadOutboxSealedBytes(ctx, ob.OutboxID)
		if err != nil {
			t.Fatal(err)
		}
		origEnv, err := libposta.UnmarshalEnvelopeBounded(raw, int(policy.MaxEnvelopeBytes))
		if err != nil {
			t.Fatal(err)
		}
		admit, err := lab.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{Source: RouteDirectSSH})
		if err != nil || !admit.Admitted {
			t.Fatalf("Admit(%s): %+v %v", lab.id.ID, admit, err)
		}
		opened, err := lab.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: admit.EnvelopeID, ActorIsHuman: true, RequestID: "open-" + lab.id.ID})
		if err != nil {
			t.Fatalf("Open(%s): %v", lab.id.ID, err)
		}
		return origEnv, opened
	}
	origEnvA, openA := sendStudyInvite(labA, "inv-lab-a")
	origEnvB, openB := sendStudyInvite(labB, "inv-lab-b")

	// Unequal cohorts:
	// Lab A: count=10, sum_scaled=2000 (mean=2.00, weight=0.25)
	// Lab B: count=30, sum_scaled=18000 (mean=6.00, weight=0.75)
	// Weighted mean = (2000+18000)/(40*100) = 5.00 ("5/1") != unweighted mean 4.00 ("4/1")!
	sumBytesA, _ := signTestConcordiaSummary(t, privA, ConcordiaLabSummary{
		StudyID: study.StudyID, DefinitionDigest: studyDefDigest, LabID: "lab-a",
		Count: 10, SumScaled: 2000, DecimalPlaces: 2, CreatedAt: clk.Now().Format(time.RFC3339),
	})
	sumBytesB, _ := signTestConcordiaSummary(t, privB, ConcordiaLabSummary{
		StudyID: study.StudyID, DefinitionDigest: studyDefDigest, LabID: "lab-b",
		Count: 30, SumScaled: 18000, DecimalPlaces: 2, CreatedAt: clk.Now().Format(time.RFC3339),
	})

	// 1. Disclosure consent MUST be explicitly granted before submitting any summary reference.
	for name, badConsent := range map[string]DisclosureConsent{
		"not_approved":       {Approved: false, ActorIsHuman: true, OperatorID: "op-a", SummaryOnlyAcknowledged: true},
		"not_human":          {Approved: true, ActorIsHuman: false, OperatorID: "op-a", SummaryOnlyAcknowledged: true},
		"no_summary_ack":     {Approved: true, ActorIsHuman: true, OperatorID: "op-a", SummaryOnlyAcknowledged: false},
		"wrong_study_bound":  {Approved: true, ActorIsHuman: true, OperatorID: "op-a", SummaryOnlyAcknowledged: true, ExpectedStudyID: "other"},
		"wrong_policy_bound": {Approved: true, ActorIsHuman: true, OperatorID: "op-a", SummaryOnlyAcknowledged: true, ExpectedPolicyDigest: "sha256:" + strings.Repeat("0", 64)},
	} {
		t.Run("consent_"+name, func(t *testing.T) {
			if _, err := labA.svc.ApproveAndSubmitStudySummary(ctx, SubmitStudySummaryRequest{
				OpenResult: openA, Pin: pin, LocalLabID: "lab-a", SignedSummaryBytes: sumBytesA,
				Consent: badConsent, ExpectedRevision: openA.Item.Revision, RequestID: "deny-" + name,
				RouteID: RouteDirectSSH, ReplyPolicyEnabled: true,
			}); !errors.Is(err, ErrDisclosureConsentRequired) {
				t.Fatalf("expected ErrDisclosureConsentRequired, got %v", err)
			}
		})
	}

	// 2. Raw rows / CSV / unknown fields MUST fail closed with ErrRawRowsDisallowed.
	goodConsentA := DisclosureConsent{
		Approved: true, ActorIsHuman: true, OperatorID: "op-lab-a", SummaryOnlyAcknowledged: true,
		ExpectedStudyID: study.StudyID, ExpectedRound: 1, ExpectedPolicyDigest: "sha256:" + aggPolicySHA,
	}
	for name, rawPayload := range map[string][]byte{
		"raw_csv":          []byte("participant,value\np1,2.00\np2,2.00\n"),
		"raw_rows_field":   []byte(`{"schema":"concordia.summary/v1","study_id":"cohort-study-1","raw_rows":[1,2,3]}`),
		"participant_rows": []byte(`{"schema":"concordia.summary/v1","study_id":"cohort-study-1","participant_rows":[{"v":2}]}`),
	} {
		t.Run("raw_rows_"+name, func(t *testing.T) {
			if _, err := labA.svc.ApproveAndSubmitStudySummary(ctx, SubmitStudySummaryRequest{
				OpenResult: openA, Pin: pin, LocalLabID: "lab-a", SignedSummaryBytes: rawPayload,
				Consent: goodConsentA, ExpectedRevision: openA.Item.Revision, RequestID: "raw-" + name,
				RouteID: RouteDirectSSH, ReplyPolicyEnabled: true,
			}); !errors.Is(err, ErrRawRowsDisallowed) {
				t.Fatalf("expected ErrRawRowsDisallowed, got %v", err)
			}
		})
	}

	// 3. Both labs approve disclosure and emit signed response.v1 carrying ONLY summary digests.
	subA, err := labA.svc.ApproveAndSubmitStudySummary(ctx, SubmitStudySummaryRequest{
		OpenResult: openA, Pin: pin, LocalLabID: "lab-a", SignedSummaryBytes: sumBytesA,
		Consent: goodConsentA, ExpectedRevision: openA.Item.Revision, RequestID: "submit-lab-a",
		RouteID: RouteDirectSSH, ReplyPolicyEnabled: true,
	})
	if err != nil || subA.Decision.OutboxItem == nil {
		t.Fatalf("ApproveAndSubmitStudySummary(lab-a): %+v %v", subA, err)
	}
	subB, err := labB.svc.ApproveAndSubmitStudySummary(ctx, SubmitStudySummaryRequest{
		OpenResult: openB, Pin: pin, LocalLabID: "lab-b", SignedSummaryBytes: sumBytesB,
		Consent: DisclosureConsent{
			Approved: true, ActorIsHuman: true, OperatorID: "op-lab-b", SummaryOnlyAcknowledged: true,
			ExpectedStudyID: study.StudyID, ExpectedRound: 1, ExpectedPolicyDigest: "sha256:" + aggPolicySHA,
		},
		ExpectedRevision: openB.Item.Revision, RequestID: "submit-lab-b",
		RouteID: RouteDirectSSH, ReplyPolicyEnabled: true,
	})
	if err != nil || subB.Decision.OutboxItem == nil {
		t.Fatalf("ApproveAndSubmitStudySummary(lab-b): %+v %v", subB, err)
	}

	receiveReply := func(lab *peerNode, origEnv *libposta.Envelope, origInv libposta.Invitation, outboxID string, sumBytes []byte) ReceivedStudySummary {
		raw, _, err := lab.svc.ReadOutboxSealedBytes(ctx, outboxID)
		if err != nil {
			t.Fatal(err)
		}
		repEnv, err := libposta.UnmarshalEnvelopeBounded(raw, int(policy.MaxEnvelopeBytes))
		if err != nil {
			t.Fatal(err)
		}
		admit, err := coord.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{Source: RouteDirectSSH})
		if err != nil {
			t.Fatal(err)
		}
		opened, err := coord.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: admit.EnvelopeID, ActorIsHuman: true, RequestID: "coord-open-" + lab.id.ID})
		if err != nil {
			t.Fatal(err)
		}
		return ReceivedStudySummary{
			OriginalEnvelope: origEnv, OriginalInvitation: origInv,
			ReplyEnvelope: repEnv, ReplyInvitation: opened.Opened.Invitation,
			SummaryBytes: sumBytes,
		}
	}
	recA := receiveReply(labA, origEnvA, openA.Opened.Invitation, subA.Decision.OutboxItem.OutboxID, sumBytesA)
	recB := receiveReply(labB, origEnvB, openB.Opened.Invitation, subB.Decision.OutboxItem.OutboxID, sumBytesB)

	// 4. Missing, relative, or non-executable NECTERE_CONCORDIA_BIN MUST fail closed (no fallback mean).
	t.Setenv(ConcordiaBinEnv, "")
	if _, err := VerifyStudyAggregation(VerifyStudyAggregationRequest{
		Pin: pin, Received: []ReceivedStudySummary{recA, recB}, Now: clk.Now(),
	}); !errors.Is(err, ErrConcordiaVerifierUnavailable) {
		t.Fatalf("expected ErrConcordiaVerifierUnavailable when binary unset, got %v", err)
	}
	t.Setenv(ConcordiaBinEnv, "relative/nectere-concordia")
	if _, err := VerifyStudyAggregation(VerifyStudyAggregationRequest{
		Pin: pin, Received: []ReceivedStudySummary{recA, recB}, Now: clk.Now(),
	}); !errors.Is(err, ErrConcordiaVerifierUnavailable) {
		t.Fatalf("expected ErrConcordiaVerifierUnavailable for relative path, got %v", err)
	}
	nonExec := filepath.Join(t.TempDir(), "not-exec")
	if err := os.WriteFile(nonExec, []byte("#!/bin/sh\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(ConcordiaBinEnv, nonExec)
	if _, err := VerifyStudyAggregation(VerifyStudyAggregationRequest{
		Pin: pin, Received: []ReceivedStudySummary{recA, recB}, Now: clk.Now(),
	}); !errors.Is(err, ErrConcordiaVerifierUnavailable) {
		t.Fatalf("expected ErrConcordiaVerifierUnavailable for non-executable file, got %v", err)
	}

	// 5. Install external Concordia verifier binary.
	installFakePostaConcordiaBin(t, "ok")

	// Below quorum (1 of 2 labs) MUST fail closed.
	if _, err := VerifyStudyAggregation(VerifyStudyAggregationRequest{
		Pin: pin, Received: []ReceivedStudySummary{recA}, Now: clk.Now(),
	}); !errors.Is(err, ErrConcordiaQuorumNotMet) {
		t.Fatalf("expected ErrConcordiaQuorumNotMet for 1/2 labs, got %v", err)
	}

	// Lab B explicitly declining leaves 1/2 attested labs -> below quorum -> fails closed.
	declineInvB, err := (libposta.ResponseProfile{
		OriginalEnvelopeDigest: openB.Item.EnvelopeDigest,
		OriginalInvitationID:   openB.Opened.Invitation.InvitationID,
		Revision:               1, Decision: "decline", OriginalProfile: libposta.ProfileStudy,
		Expiry: openB.Item.EffectiveExpiresAt,
	}).ToInvitation(libposta.InvitationMeta{WorkRef: "decline-study-b", Summary: "Lab B declines study round"})
	if err != nil {
		t.Fatal(err)
	}
	declineEnvB, err := libposta.Seal(labB.id, coord.id.Public, declineInvB, libposta.SealOptions{
		Now: clk.Now(), ExpiresAt: openB.Item.EffectiveExpiresAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyStudyAggregation(VerifyStudyAggregationRequest{
		Pin: pin,
		Received: []ReceivedStudySummary{
			recA,
			{OriginalEnvelope: origEnvB, OriginalInvitation: openB.Opened.Invitation, ReplyEnvelope: declineEnvB, ReplyInvitation: declineInvB},
		},
		Now: clk.Now(),
	}); !errors.Is(err, ErrConcordiaQuorumNotMet) {
		t.Fatalf("expected ErrConcordiaQuorumNotMet when Lab B declines, got %v", err)
	}

	// Bad Ed25519 signature inside summary (even when Posta reply digest matches) MUST fail closed via external verifier.
	badSigSumBytes := bytes.ReplaceAll(bytes.Clone(sumBytesB), []byte("18000"), []byte("18001"))
	badSigInvB, err := (libposta.ResponseProfile{
		OriginalEnvelopeDigest: openB.Item.EnvelopeDigest,
		OriginalInvitationID:   openB.Opened.Invitation.InvitationID,
		Revision:               2, Decision: "attested", OriginalProfile: libposta.ProfileStudy,
		EvidenceDigest: "sha256:" + sha256Hex(badSigSumBytes),
		Expiry:         openB.Item.EffectiveExpiresAt,
	}).ToInvitation(libposta.InvitationMeta{WorkRef: "bad-sig-b", Summary: "Tampered summary"})
	if err != nil {
		t.Fatal(err)
	}
	badSigEnvB, err := libposta.Seal(labB.id, coord.id.Public, badSigInvB, libposta.SealOptions{
		Now: clk.Now(), ExpiresAt: openB.Item.EffectiveExpiresAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyStudyAggregation(VerifyStudyAggregationRequest{
		Pin: pin,
		Received: []ReceivedStudySummary{
			recA,
			{OriginalEnvelope: origEnvB, OriginalInvitation: openB.Opened.Invitation, ReplyEnvelope: badSigEnvB, ReplyInvitation: badSigInvB, SummaryBytes: badSigSumBytes},
		},
		Now: clk.Now(),
	}); !errors.Is(err, ErrReplyVerificationFailed) {
		t.Fatalf("expected external verifier Ed25519 signature rejection, got %v", err)
	}

	// Duplicate lab MUST fail closed.
	if _, err := VerifyStudyAggregation(VerifyStudyAggregationRequest{
		Pin: pin, Received: []ReceivedStudySummary{recA, recA}, Now: clk.Now(),
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for duplicate lab, got %v", err)
	}

	// Tampered summary bytes (mismatched digest vs reply) MUST fail closed.
	tamperedRecB := recB
	tamperedRecB.SummaryBytes = bytes.ReplaceAll(bytes.Clone(sumBytesB), []byte("18000"), []byte("18001"))
	if _, err := VerifyStudyAggregation(VerifyStudyAggregationRequest{
		Pin: pin, Received: []ReceivedStudySummary{recA, tamperedRecB}, Now: clk.Now(),
	}); !errors.Is(err, ErrReplyVerificationFailed) {
		t.Fatalf("expected ErrReplyVerificationFailed on tampered summary bytes, got %v", err)
	}

	// 6. Happy path: unequal-cohort verification via ExternalConcordiaProvider + nex.VerifyRequiredMethod.
	aggRes, err := VerifyStudyAggregation(VerifyStudyAggregationRequest{
		Pin: pin, Received: []ReceivedStudySummary{recA, recB}, Now: clk.Now(),
	})
	if err != nil {
		t.Fatalf("VerifyStudyAggregation: %v", err)
	}
	agg := aggRes.Report.Result.Aggregate
	if agg.LabCount != 2 || agg.TotalCount != 40 || agg.TotalSumScaled != 20000 {
		t.Fatalf("unexpected aggregate totals: %+v", agg)
	}
	if agg.WeightedMeanDecimal != "5" || agg.WeightedMeanExactRatio != "5/1" {
		t.Fatalf("expected unequal-cohort sample-weighted mean 5 (5/1), got %s (%s)", agg.WeightedMeanDecimal, agg.WeightedMeanExactRatio)
	}
	if agg.UnweightedMeanDecimal != "4" || agg.UnweightedMeanExactRatio != "4/1" {
		t.Fatalf("expected unweighted mean of means 4 (4/1), got %s (%s)", agg.UnweightedMeanDecimal, agg.UnweightedMeanExactRatio)
	}

	// Bind finalized Nexum V3 required-method handoff and verify exact output bytes.
	handoff, pins, criteriaHash := buildTestRequiredMethodHandoff(t, "Verify Concordia cohort aggregate", ConcordiaMethodDomain, aggPolicySHA, ConcordiaAggregationSlot, aggRes.ProofBytes, true)
	if _, err := VerifyStudyAggregation(VerifyStudyAggregationRequest{
		Pin:                 pin,
		Received:            []ReceivedStudySummary{recA, recB},
		ExpectedOutputBytes: aggRes.ReportBytes,
		NexumRequiredMethod: &RequiredMethodEvidence{
			Handoff: handoff, Pins: pins, CriteriaHash: criteriaHash,
			MethodDomain: ConcordiaMethodDomain, PolicySHA256: aggPolicySHA,
			Slot: ConcordiaAggregationSlot, ProofBytes: aggRes.ProofBytes,
		},
		Now: clk.Now(),
	}); err != nil {
		t.Fatalf("VerifyStudyAggregation with Nexum VerifyRequiredMethod: %v", err)
	}

	// Rejected Nexum handoff or altered ExpectedOutputBytes MUST fail closed.
	rejHandoff, rejPins, rejCriteria := buildTestRequiredMethodHandoff(t, "Verify Concordia cohort aggregate", ConcordiaMethodDomain, aggPolicySHA, ConcordiaAggregationSlot, aggRes.ProofBytes, false)
	if _, err := VerifyStudyAggregation(VerifyStudyAggregationRequest{
		Pin:      pin,
		Received: []ReceivedStudySummary{recA, recB},
		NexumRequiredMethod: &RequiredMethodEvidence{
			Handoff: rejHandoff, Pins: rejPins, CriteriaHash: rejCriteria,
			MethodDomain: ConcordiaMethodDomain, PolicySHA256: aggPolicySHA,
			Slot: ConcordiaAggregationSlot, ProofBytes: aggRes.ProofBytes,
		},
		Now: clk.Now(),
	}); !errors.Is(err, ErrReplyVerificationFailed) {
		t.Fatalf("expected rejected Nexum handoff to fail closed, got %v", err)
	}
	alteredOut := bytes.Clone(aggRes.ReportBytes)
	alteredOut[len(alteredOut)-2] ^= 1
	if _, err := VerifyStudyAggregation(VerifyStudyAggregationRequest{
		Pin: pin, Received: []ReceivedStudySummary{recA, recB}, ExpectedOutputBytes: alteredOut, Now: clk.Now(),
	}); !errors.Is(err, ErrReplyVerificationFailed) {
		t.Fatalf("expected altered expected output rejection, got %v", err)
	}
}
