package fidescli

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/fides"
	"github.com/WillBeebe/nectere/v2/internal/fidestest"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestPortableStandingCLI(t *testing.T) {
	dir := t.TempDir()
	run := func(args ...string) []byte {
		t.Helper()
		var out bytes.Buffer
		if err := Run(args, &out); err != nil {
			t.Fatalf("%s: %v", args[0], err)
		}
		return out.Bytes()
	}
	reject := func(args ...string) {
		t.Helper()
		var out bytes.Buffer
		if err := Run(args, &out); err == nil || out.Len() != 0 {
			t.Fatalf("%s should have failed without output", args[0])
		}
	}
	keyPath := filepath.Join(dir, "principal.key")
	var principal struct {
		PublicID string     `json:"public_id"`
		Public   nex.Public `json:"public"`
	}
	pub := run("keygen", "--out", keyPath)
	if err := decode(pub, &principal); err != nil || principal.PublicID != principal.Public.ID() {
		t.Fatal("expected only the generated public identity", err)
	}
	st, err := os.Stat(keyPath)
	if err != nil || st.Mode().Perm() != 0600 {
		t.Fatal("expected owner-only key")
	}
	reject("keygen", "--out", keyPath)
	f := fidestest.New(t)
	h := f.Handoff(t, 1, nex.TaskAccepted, false)
	pins := fides.Pins{SubjectID: h.Claim.WorkerID, Handoffs: []fides.HandoffPin{{TaskID: h.Task.ID(), ResultHash: nex.Hash(h.Result)}}}
	proofs := jsonFile(t, h)
	proposeArgs := []string{"propose", "--key", keyPath, "--proofs", proofs, "--pins", jsonFile(t, pins)}
	proposal := jsonFile(t, json.RawMessage(run(proposeArgs...)))
	if err := os.Chmod(keyPath, 0644); err != nil {
		t.Fatal(err)
	}
	reject(proposeArgs...)
	pinPath := filepath.Join(dir, "binding.pin")
	accept := []string{"accept", "--proposal", proposal, "--goal-id", h.Task.GoalID, "--principal-id", principal.PublicID}
	reject(append(accept, "--key", jsonFile(t, f.WitnessKey()))...)
	binding := run(append(accept, "--key", jsonFile(t, f.WorkerKey()), "--pin-out", pinPath)...)
	var bindingPin fides.Pins
	b := budget(4096)
	if err := b.read(pinPath, &bindingPin); err != nil || len(bindingPin.BindingHashes) != 1 || bindingPin.SubjectID != principal.PublicID {
		t.Fatal("missing binding pin", err)
	}
	pins.SubjectID, pins.BindingHashes = bindingPin.SubjectID, bindingPin.BindingHashes
	evidence := []string{"--proofs", proofs, "--binding", jsonFile(t, json.RawMessage(binding))}
	checkpoint := filepath.Join(dir, "observer.pin")
	attest := append([]string{"attest", "--scope-hash", nex.Hash("observed jobs"), "--revision", "2", "--pins", jsonFile(t, pins)}, evidence...)
	reject(append(attest, "--key", jsonFile(t, f.WorkerKey()))...)
	observer := filepath.Join(dir, "observer.key")
	run("keygen", "--out", observer)
	attestation := run(append(attest, "--key", observer, "--pin-out", checkpoint)...)
	withProof := append(evidence, "--attestation", jsonFile(t, json.RawMessage(attestation)))
	reject(append([]string{"compute", "--pins", jsonFile(t, pins)}, withProof...)...)
	pins.Attestation = new(fides.AttestationPin)
	if err := b.read(checkpoint, pins.Attestation); err != nil {
		t.Fatal(err)
	}
	common := append([]string{"--pins", jsonFile(t, pins)}, withProof...)
	raw := run(append([]string{"compute"}, common...)...)
	var s fides.Standing
	if err := decode(raw, &s); err != nil || s.Coverage != fides.Attested || s.Attestation == nil || s.Attestation.Revision != 2 || s.Accepted != 1 {
		t.Fatal("invalid attested standing", err)
	}
	verify := []string{"verify", "--standing", jsonFile(t, s)}
	if string(run(append(verify, common...)...)) != "verified\n" {
		t.Fatal("unexpected verification result")
	}
	pins.Attestation.Revision++
	reject(append(append(verify, "--pins", jsonFile(t, pins)), withProof...)...)
}

func TestSwarmSigningRequiresExplicitConsent(t *testing.T) {
	f := fidestest.New(t)
	w, err := f.WorkerKey().Public()
	if err != nil {
		t.Fatal(err)
	}
	p, err := fides.ProposeBinding(f.WitnessKey(), w, nex.Hash("goal"))
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"accept", "--proposal", jsonFile(t, p), "--swarm", "s", "--member", "w", "--principal-id", p.Principal.ID(), "--goal-id", p.GoalID}
	if Run(args, io.Discard) == nil {
		t.Fatal("offline CLI accepted a host operation")
	}
	calls := 0
	signer := func(swarm, member, principalID string, proposal fides.IdentityBinding) (fides.IdentityBinding, error) {
		calls++
		if swarm != "s" || member != "w" || principalID != p.Principal.ID() {
			t.Fatal("wrong worker or principal")
		}
		if calls > 1 {
			return proposal, nil // untrusted response lacks the worker signature
		}
		return fides.AcceptBinding(proposal, f.WorkerKey())
	}
	for _, i := range []int{8, 10} {
		wrong := append([]string{}, args...)
		wrong[i] = nex.Hash("different")
		if RunWithSigner(wrong, io.Discard, signer) == nil || calls != 0 {
			t.Fatal("contacted signer without matching principal and goal")
		}
	}
	if err := RunWithSigner(args, io.Discard, signer); err != nil || calls != 1 {
		t.Fatal(err)
	}
	if RunWithSigner(args, io.Discard, signer) == nil {
		t.Fatal("accepted unsigned response")
	}
}
