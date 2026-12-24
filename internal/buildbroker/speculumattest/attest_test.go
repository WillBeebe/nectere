package speculumattest

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/speculum"
)

func TestDeriveNexIdentityPassesSpeculumValidation(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	id1, pub1, err := DeriveNexIdentity(priv)
	if err != nil {
		t.Fatalf("DeriveNexIdentity: %v", err)
	}
	if err := speculum.ValidatePublicKey(pub1); err != nil {
		t.Fatalf("ValidatePublicKey: %v", err)
	}
	id2, pub2, err := DeriveNexIdentity(priv)
	if err != nil {
		t.Fatalf("DeriveNexIdentity repeat: %v", err)
	}
	if pub1.ID() != pub2.ID() || string(id1.Encryption) != string(id2.Encryption) {
		t.Fatalf("expected deterministic identity derivation, got %q vs %q", pub1.ID(), pub2.ID())
	}
	if _, _, err := DeriveNexIdentity(ed25519.PrivateKey("short")); err == nil {
		t.Fatal("expected error for invalid key length")
	}
}

func TestAttestReceiptAndVerifyOffline(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	im := &buildbroker.InputManifest{
		SchemaVersion: buildbroker.InputManifestSchemaVersion,
		CommandArgv:   []string{"go", "test", "./..."},
		Complete:      true,
		Mutable:       false,
	}
	unsigned := buildbroker.ExecutionReceipt{
		Domain:              buildbroker.ExecutionReceiptDomain,
		RunnerID:            "runner-1",
		WorkspaceKey:        "ws-1",
		BaseCommitSHA:       strings.Repeat("a", 40),
		TreeSHA256:          strings.Repeat("b", 64),
		CommandArgv:         []string{"go", "test", "./..."},
		ExitCode:            0,
		StdoutSHA256:        strings.Repeat("c", 64),
		StdoutTail:          "ok\n",
		DurationMs:          42,
		TimestampUTC:        time.Now().UTC(),
		InputManifestSHA256: im.Digest(),
		InputManifest:       im,
	}
	signed, err := buildbroker.SignExecutionReceipt(priv, unsigned)
	if err != nil {
		t.Fatalf("SignExecutionReceipt: %v", err)
	}

	ref, err := AttestReceipt(context.Background(), signed, priv, buildbroker.ProvenanceIdentity{
		OperatorID:      "op-alpha",
		HostID:          "host-alpha",
		IsolationDomain: "local-sandbox",
	})
	if err != nil {
		t.Fatalf("AttestReceipt: %v", err)
	}
	if ref.Verdict != VerdictAttested {
		t.Fatalf("got verdict %q, want %q", ref.Verdict, VerdictAttested)
	}
	att, digest, err := VerifyAttestationRef(ref)
	if err != nil {
		t.Fatalf("VerifyAttestationRef: %v", err)
	}
	if digest == "" || att.OperatorID != "op-alpha" || att.HostID != "host-alpha" {
		t.Fatalf("unexpected verified attestation: digest=%q op=%q host=%q", digest, att.OperatorID, att.HostID)
	}

	// Tampering with envelope bytes must fail closed.
	tampered := ref.Clone()
	var env speculum.ExtendedAttestationEnvelope
	if err := json.Unmarshal(tampered.EnvelopeJSON, &env); err != nil {
		t.Fatal(err)
	}
	env.Payload.HostID = "host-evil"
	tampered.EnvelopeJSON, _ = json.Marshal(env)
	tampered.Digest = ""
	if _, _, err := VerifyAttestationRef(tampered); err == nil {
		t.Fatal("expected tampered envelope to fail verification")
	}
}

func TestAttestReceiptMutableReturnsUnverifiable(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	im := &buildbroker.InputManifest{
		SchemaVersion:    buildbroker.InputManifestSchemaVersion,
		CommandArgv:      []string{"go", "test", "./..."},
		Complete:         false,
		Mutable:          true,
		IncompleteReason: "input mutated during execution",
	}
	unsigned := buildbroker.ExecutionReceipt{
		Domain:              buildbroker.ExecutionReceiptDomain,
		RunnerID:            "runner-1",
		WorkspaceKey:        "ws-1",
		TreeSHA256:          strings.Repeat("b", 64),
		CommandArgv:         []string{"go", "test", "./..."},
		StdoutSHA256:        strings.Repeat("c", 64),
		TimestampUTC:        time.Now().UTC(),
		InputManifestSHA256: im.Digest(),
		InputManifest:       im,
	}
	signed, err := buildbroker.SignExecutionReceipt(priv, unsigned)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := AttestReceipt(context.Background(), signed, priv, buildbroker.ProvenanceIdentity{})
	if err != nil {
		t.Fatalf("AttestReceipt mutable: %v", err)
	}
	if ref.Verdict != VerdictUnverifiable {
		t.Fatalf("got verdict %q, want %q", ref.Verdict, VerdictUnverifiable)
	}
	if !strings.Contains(ref.Reason, "mutated") {
		t.Fatalf("unexpected reason: %q", ref.Reason)
	}
}

func TestBuildBrokerCoalescedFollowersShareAttestation(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var runs atomic.Int32
	var attestCalls atomic.Int32

	out := "ok  \texample.com/pkg\t0.01s\n"
	outSum := sha256.Sum256([]byte(out))

	broker, err := buildbroker.NewBroker(buildbroker.Config{
		RunnerID:   "coalesce-broker",
		SigningKey: priv,
		HomeDir:    t.TempDir(),
		Identity: buildbroker.ProvenanceIdentity{
			OperatorID: "op-coalesce",
			HostID:     "host-coalesce",
		},
		AttestOnRun: func(ctx context.Context, receipt buildbroker.ExecutionReceipt, pk ed25519.PrivateKey, id buildbroker.ProvenanceIdentity) (*buildbroker.AttestationRef, error) {
			attestCalls.Add(1)
			return AttestReceipt(ctx, receipt, pk, id)
		},
		HostCapacityProvider: func(context.Context) (buildbroker.HostCapacity, error) {
			return buildbroker.HostCapacity{CPUCores: 8, LoadAvg1m: 0.1, FreeRAMBytes: 8 << 30, TotalRAMBytes: 16 << 30}, nil
		},
		TreeHashProvider: func(context.Context, string) (string, string, error) {
			return strings.Repeat("a", 40), strings.Repeat("b", 64), nil
		},
		PkgClosureProvider: func(context.Context, string, []string) (string, error) {
			return strings.Repeat("c", 64), nil
		},
		Runner: func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
			if runs.Add(1) == 1 {
				close(started)
				<-release
			}
			return buildbroker.ExecOutput{
				ExitCode:     0,
				StdoutSHA256: hex.EncodeToString(outSum[:]),
				StdoutTail:   out,
				StdoutBytes:  int64(len(out)),
				DurationMs:   5,
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	t.Cleanup(func() { _ = broker.Close() })

	wsDir := t.TempDir()
	req := buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "test", "./..."},
		RunClass:     buildbroker.RunClassPurePinned,
	}

	var wg sync.WaitGroup
	results := make([]buildbroker.RunResult, 2)
	errs := make([]error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		results[0], errs[0] = broker.Run(context.Background(), req)
	}()
	<-started
	go func() {
		defer wg.Done()
		results[1], errs[1] = broker.Run(context.Background(), req)
	}()
	time.Sleep(40 * time.Millisecond)
	close(release)
	wg.Wait()

	for i := range 2 {
		if errs[i] != nil {
			t.Fatalf("caller %d error: %v", i, errs[i])
		}
		if results[i].Attestation == nil || results[i].Attestation.Verdict != VerdictAttested {
			t.Fatalf("caller %d missing attested ref: %+v", i, results[i].Attestation)
		}
		if _, _, err := VerifyAttestationRef(results[i].Attestation); err != nil {
			t.Fatalf("caller %d VerifyAttestationRef: %v", i, err)
		}
	}
	if runs.Load() != 1 || attestCalls.Load() != 1 {
		t.Fatalf("expected 1 execution and 1 attestation for coalesced flight, got runs=%d attest=%d", runs.Load(), attestCalls.Load())
	}
	if results[0].Attestation.Digest != results[1].Attestation.Digest {
		t.Fatalf("coalesced follower received different attestation digest: %q vs %q", results[0].Attestation.Digest, results[1].Attestation.Digest)
	}
}
