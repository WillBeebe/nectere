package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSwarmVerifyPassed(t *testing.T) {
	cases := []struct {
		raw  string
		want bool
	}{
		{`{"swarm_id":"s","all_verified":true,"total_checked":3}`, true},
		{`{"swarm_id":"s","all_verified":false,"total_checked":3}`, false},
		{`{"swarm_id":"s"}`, false},
		{`not json`, false},
	}
	for _, tc := range cases {
		if got := swarmVerifyPassed([]byte(tc.raw)); got != tc.want {
			t.Fatalf("swarmVerifyPassed(%s) = %v, want %v", tc.raw, got, tc.want)
		}
	}
}

func TestSwarmVerifyBundleAndProofVerifierDirectIngestion(t *testing.T) {
	dir := t.TempDir()
	key := make([]byte, 32)
	ledger, err := nexumledger.OpenRunLedger(dir, "bundle-verify", "purpose", "constraints", "policy", key)
	if err != nil {
		t.Fatal(err)
	}
	att, err := ledger.RegisterAndClaimTask("t1", "verify bundle task", "accepted", nil, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	fin, err := ledger.CompleteAttempt(att, nex.TaskAccepted, "deliverable", "ok", nil)
	if err != nil {
		t.Fatal(err)
	}
	var handoff nex.TaskHandoffV3
	if err := json.Unmarshal(fin.HandoffJSON, &handoff); err != nil {
		t.Fatal(err)
	}
	resultHash := nex.Hash(fin.Result)

	coordID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	coordPub, err := coordID.Public()
	if err != nil {
		t.Fatal(err)
	}
	receipt := execagents.TaskLifecycleReceiptPayload{
		Version:        1,
		SwarmID:        "swm-bundle-1",
		TaskName:       "t2_skipped",
		TaskID:         "task-skip-1",
		FromStatus:     "pending",
		ToStatus:       "skipped",
		Reason:         "not needed",
		Actor:          "coordinator",
		AuthorityPubID: coordPub.ID(),
		AuthorityPub:   coordPub,
		Timestamp:      time.Now().UTC().Truncate(time.Second),
	}
	receipt.Signature = hex.EncodeToString(nex.Sign(coordID, "nectere.task_lifecycle.v1", receipt))

	// 1. Valid bundle (handoff only): passes raw ProofVerifierEngine and dag-ctl --bundle.
	bundle := execagents.ProofExportBundleInput{
		SwarmID:       "swm-bundle-1",
		GoalID:        "goal-1",
		PlanHead:      "head-1",
		ExportedAtUTC: time.Now().UTC(),
		AllVerified:   true,
		TaskHandoffs: []execagents.ExportedTaskHandoffInput{
			{
				TaskName:   "t1",
				TaskID:     fin.TaskID,
				ProtocolID: fin.ProtocolID,
				Head:       fin.Head,
				ResultHash: resultHash,
				Outcome:    nex.TaskAccepted,
				Verified:   true,
				Handoff:    handoff,
			},
		},
	}
	rawBundle, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}

	// Direct raw ProofExportBundle ingestion into ProofVerifierEngine (nectere-proof-verifier).
	eng := execagents.NewProofVerifierEngine()
	resp, err := eng.HandleTurn(context.Background(), nil, activeconv.ExecAuthEnvelope{}, execagents.TurnRequest{
		Payload: rawBundle,
	})
	if err != nil {
		t.Fatalf("HandleTurn(raw ProofExportBundle): %v", err)
	}
	if resp.Action != "verified" {
		t.Fatalf("HandleTurn action = %q, want verified (%s)", resp.Action, resp.Summary)
	}

	// CLI helper: dag-ctl swarm verify --bundle <file> [--pretty] and stdin '-'.
	bundleFile := filepath.Join(t.TempDir(), "proof.json")
	if err := os.WriteFile(bundleFile, rawBundle, 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	ok, err := runSwarmVerifyBundle(context.Background(), bundleFile, "", "", false, nil, &out)
	if err != nil || !ok || !swarmVerifyPassed(out.Bytes()) {
		t.Fatalf("runSwarmVerifyBundle(valid) ok=%v err=%v out=%s", ok, err, out.String())
	}
	out.Reset()
	ok, err = runSwarmVerifyBundle(context.Background(), "-", "", "", true, bytes.NewReader(rawBundle), &out)
	if err != nil || !ok || !strings.Contains(out.String(), "Verify [PASS] (offline bundle)") {
		t.Fatalf("runSwarmVerifyBundle(stdin pretty) ok=%v err=%v out=%s", ok, err, out.String())
	}

	// 2. Tampered bundle (wrong result_hash, even with all_verified=true claimed) must FAIL CLOSED.
	tampered := bundle
	tampered.TaskHandoffs = []execagents.ExportedTaskHandoffInput{bundle.TaskHandoffs[0]}
	tampered.TaskHandoffs[0].ResultHash = strings.Repeat("0", 64)
	tamperedRaw, err := json.Marshal(tampered)
	if err != nil {
		t.Fatal(err)
	}
	tamperedFile := filepath.Join(t.TempDir(), "tampered.json")
	if err := os.WriteFile(tamperedFile, tamperedRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	ok, err = runSwarmVerifyBundle(context.Background(), tamperedFile, "", "", false, nil, &out)
	if err != nil || ok || swarmVerifyPassed(out.Bytes()) {
		t.Fatalf("runSwarmVerifyBundle(tampered) unexpectedly passed: ok=%v err=%v out=%s", ok, err, out.String())
	}

	// 3. Bundle with LifecycleReceipt fails closed without external trust map, passes with trust map.
	withLifecycle := bundle
	withLifecycle.LifecycleReceipts = []execagents.TaskLifecycleReceiptPayload{receipt}
	withLifecycle.ClaimedLifecycleAuthorities = map[string]nex.Public{coordPub.ID(): coordPub}
	lcRaw, err := json.Marshal(withLifecycle)
	if err != nil {
		t.Fatal(err)
	}
	lcFile := filepath.Join(t.TempDir(), "lifecycle.json")
	if err := os.WriteFile(lcFile, lcRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	ok, err = runSwarmVerifyBundle(context.Background(), lcFile, "", "", false, nil, &out)
	if err != nil || ok {
		t.Fatalf("lifecycle bundle without external trust map must fail closed: ok=%v err=%v out=%s", ok, err, out.String())
	}
	trustFile := filepath.Join(t.TempDir(), "trust.json")
	trustBytes, err := json.Marshal(map[string]nex.Public{coordPub.ID(): coordPub})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(trustFile, trustBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	ok, err = runSwarmVerifyBundle(context.Background(), lcFile, trustFile, "", false, nil, &out)
	if err != nil || !ok {
		t.Fatalf("lifecycle bundle with external trust map failed: ok=%v err=%v out=%s", ok, err, out.String())
	}
}
