//go:build !google3

package comlinkbridge

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/comlink/delivery"
	"github.com/WillBeebe/comlink/handset"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/session"
)

func TestConfigFromEnvCarrierMode(t *testing.T) {
	t.Setenv(EnvComlinkMode, "")
	t.Setenv(EnvComlinkInProcess, "")
	t.Setenv("NECTERE_COMLINK_HANDSET", "")
	t.Setenv("NECTERE_COMLINK_STATE", "/tmp/state")

	// Default is subprocess, which requires NECTERE_COMLINK_HANDSET.
	if _, ok := ConfigFromEnv(); ok {
		t.Fatal("expected ConfigFromEnv=false when handset binary is unset in default subprocess mode")
	}

	// NECTERE_COMLINK_MODE=inproc enables in-process mode without NECTERE_COMLINK_HANDSET.
	t.Setenv(EnvComlinkMode, "inproc")
	cfg, ok := ConfigFromEnv()
	if !ok || !cfg.InProcess {
		t.Fatalf("mode=inproc: ok=%v inproc=%v", ok, cfg.InProcess)
	}

	// Missing state still returns false in inproc mode.
	t.Setenv("NECTERE_COMLINK_STATE", "")
	if _, ok := ConfigFromEnv(); ok {
		t.Fatal("expected ConfigFromEnv=false when state dir is unset")
	}
	t.Setenv("NECTERE_COMLINK_STATE", "/tmp/state")

	// NECTERE_COMLINK_MODE=subprocess overrides NECTERE_COMLINK_INPROCESS=1.
	t.Setenv(EnvComlinkMode, "subprocess")
	t.Setenv(EnvComlinkInProcess, "1")
	if _, ok := ConfigFromEnv(); ok {
		t.Fatal("expected subprocess override to require NECTERE_COMLINK_HANDSET")
	}
	t.Setenv("NECTERE_COMLINK_HANDSET", "/usr/local/bin/comlink")
	cfg, ok = ConfigFromEnv()
	if !ok || cfg.InProcess {
		t.Fatalf("mode=subprocess override: ok=%v inproc=%v", ok, cfg.InProcess)
	}

	// NECTERE_COMLINK_INPROCESS=1 alone enables in-process mode without binary.
	t.Setenv(EnvComlinkMode, "")
	t.Setenv("NECTERE_COMLINK_HANDSET", "")
	cfg, ok = ConfigFromEnv()
	if !ok || !cfg.InProcess {
		t.Fatalf("inprocess=1: ok=%v inproc=%v", ok, cfg.InProcess)
	}
}

func TestNormalizeCarrierTypedNilInProc(t *testing.T) {
	var typedNil *InProcCarrier
	if normalizeCarrier(typedNil) != nil {
		t.Fatal("typed-nil *InProcCarrier did not normalize to untyped nil")
	}
	if !typedNil.Closed() || typedNil.SupportsOutcomes() || typedNil.SelfNumber() != "" {
		t.Fatal("typed-nil *InProcCarrier helpers returned unexpected values")
	}
}

func TestMapHandsetErrorAndDeliveryError(t *testing.T) {
	conflict := handset.NewError(handset.CodeLiveHandsetConflict, true, 409, "register", "already live", nil)
	mapped := mapHandsetError(conflict)
	var he *HandsetError
	if !errors.As(mapped, &he) || !he.IsLiveHandsetConflict() || he.IsPermanent() || he.HTTPStatus != 409 || he.Phase != "register" {
		t.Fatalf("unexpected mapped conflict: %+v", mapped)
	}

	revoked := handset.NewError(handset.CodeRevoked, false, 403, "register", "revoked", nil)
	mapped = mapHandsetError(revoked)
	if !errors.As(mapped, &he) || !he.IsPermanent() || he.IsTransient() {
		t.Fatalf("unexpected mapped revoked: %+v", mapped)
	}

	plain := errors.New("plain err")
	if mapHandsetError(plain) != plain {
		t.Fatal("plain error was unexpectedly wrapped")
	}

	// DeliveryEnvelopeFromError unwraps github.com/WillBeebe/comlink/delivery.Error directly.
	dEnv := delivery.Local(delivery.CallClosed, "call-1", 7, errors.New("gone\x00"))
	dErr := delivery.Wrap(dEnv, errors.New("gone"))
	gotEnv, ok := DeliveryEnvelopeFromError(dErr)
	if !ok || gotEnv.Outcome != OutcomeCallClosed || gotEnv.Call != "call-1" || gotEnv.Seq != 7 || strings.ContainsRune(gotEnv.Reason, 0) {
		t.Fatalf("DeliveryEnvelopeFromError(delivery.Error) = (%+v, %v)", gotEnv, ok)
	}
}

func TestConnectInProcessValidation(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
		opts ClientOptions
	}{
		{"relative_state", Config{StateDir: "rel"}, ClientOptions{}},
		{"relative_local", Config{StateDir: "/tmp/s", LocalConfig: "rel.json"}, ClientOptions{}},
		{"cert_without_key", Config{StateDir: "/tmp/s", ClientCert: "/tmp/c.pem"}, ClientOptions{}},
		{"key_without_cert", Config{StateDir: "/tmp/s", ClientKey: "/tmp/k.pem"}, ClientOptions{}},
		{"unbuffered_events", Config{StateDir: "/tmp/s"}, ClientOptions{Events: make(chan Event)}},
		{"missing_local_file", Config{StateDir: "/tmp/s", LocalConfig: filepath.Join(t.TempDir(), "missing.json")}, ClientOptions{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ConnectInProcess(context.Background(), tc.cfg, tc.opts); err == nil {
				t.Fatalf("%s: expected error", tc.name)
			}
		})
	}
}

func TestInProcCarrierLocalLifecycleContactsProfileAndAgreement(t *testing.T) {
	sockDir, err := os.MkdirTemp("/tmp", "nx-ip-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	if err := os.Chmod(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}

	mother, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	rootPub, err := mother.Public()
	if err != nil {
		t.Fatal(err)
	}
	roots := map[string]string{"mother00": base64.StdEncoding.EncodeToString(rootPub.Signing)}
	numA := "mother00" + strings.Repeat("a", 120)
	numB := "mother00" + strings.Repeat("b", 120)
	endpoint := "invalid://no-network"

	base := t.TempDir()
	prep := func(label, selfNum, peerNum string) (Config, string) {
		dir := filepath.Join(base, label)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		id, err := circuit.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		pub, err := id.Public()
		if err != nil {
			t.Fatal(err)
		}
		cred, err := circuit.Mint(mother, selfNum, pub)
		if err != nil {
			t.Fatal(err)
		}
		writeJSON := func(p string, v any) {
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, raw, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		writeJSON(filepath.Join(dir, "roots.json"), roots)
		profPath := filepath.Join(dir, "handset.json")
		writeJSON(profPath, handset.Config{
			Audience:   endpoint,
			Identity:   id,
			Credential: cred,
			Roots:      roots,
		})
		localPath := filepath.Join(dir, "local.json")
		writeJSON(localPath, handset.LocalConfig{Dir: sockDir, Peers: []string{peerNum}, Only: true})
		return Config{
			InProcess:           true,
			AgreementUnixHeight: true,
			StateDir:            dir,
			LocalConfig:         localPath,
			Endpoint:            endpoint,
			MaxCalls:            4,
		}, profPath
	}

	cfgA, profA := prep("a", numA, numB)
	cfgB, _ := prep("b", numB, numA)

	// Populate address book for ResolvePeerNumber.
	book := handset.AddressBook{Path: profA + ".contacts.json"}
	if err := book.Save(handset.Contact{Name: "peer-b", Number: numB, CommunicationApproved: true}); err != nil {
		t.Fatal(err)
	}
	numC := "mother00" + strings.Repeat("c", 120)
	if err := book.Save(handset.Contact{Name: "unapproved", Number: numC, CommunicationApproved: false}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cA, err := Connect(ctx, cfgA, ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cA.Close()
	cB, err := Connect(ctx, cfgB, ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cB.Close()

	gotA, mcA, err := cA.Register(ctx, 4)
	if err != nil || gotA != numA || mcA != 4 {
		t.Fatalf("Register A: num=%q mc=%d err=%v", gotA, mcA, err)
	}
	// Idempotent re-register.
	if gotA2, _, err := cA.Register(ctx, 4); err != nil || gotA2 != numA {
		t.Fatalf("Register A repeat: num=%q err=%v", gotA2, err)
	}
	// Second carrier on same profile hits live_handset_conflict.
	dupA, err := ConnectInProcess(ctx, cfgA, ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer dupA.Close()
	if _, _, err := dupA.Register(ctx, 2); err == nil {
		t.Fatal("expected live_handset_conflict for duplicate carrier")
	} else {
		var he *HandsetError
		if !errors.As(err, &he) || !he.IsLiveHandsetConflict() {
			t.Fatalf("expected IsLiveHandsetConflict, got %v", err)
		}
	}

	if _, _, err := cB.Register(ctx, 4); err != nil {
		t.Fatalf("Register B: %v", err)
	}
	if !cA.SupportsOutcomes() || cA.SelfNumber() != numA {
		t.Fatal("unexpected carrier status")
	}

	// ResolvePeerNumber checks.
	if n, err := cA.ResolvePeerNumber(ctx, "PEER-B"); err != nil || n != numB {
		t.Fatalf("ResolvePeerNumber approved: %q %v", n, err)
	}
	if _, err := cA.ResolvePeerNumber(ctx, "unapproved"); err == nil {
		t.Fatal("expected unapproved contact error")
	}
	if _, err := cA.ResolvePeerNumber(ctx, "missing"); err == nil {
		t.Fatal("expected missing contact error")
	}

	// UpdateProfile + Whois + WhoisProfile.
	if _, err := cB.UpdateProfile(ctx, IntroductionProfile{Name: "NodeB", Bio: "role=worker;tags=go"}); err != nil {
		t.Fatalf("UpdateProfile B: %v", err)
	}
	if online, err := cA.Whois(ctx, numB); err != nil || !online {
		t.Fatalf("Whois B: online=%v err=%v", online, err)
	}
	wp, err := cA.WhoisProfile(ctx, numB)
	if err != nil || !wp.Online || wp.Introduction == nil || wp.Introduction.Name != "NodeB" {
		t.Fatalf("WhoisProfile B: %+v err=%v", wp, err)
	}

	// Dial, Answer, SayFrame, ErrFrameTooLarge.
	callID, err := cA.Dial(ctx, numB)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	waitEvent := func(c Carrier, want string) Event {
		for {
			ev, ok := c.NextEvent(ctx)
			if !ok {
				t.Fatalf("NextEvent closed waiting for %q", want)
			}
			if ev.Type == want {
				return ev
			}
		}
	}
	ringEv := waitEvent(cB, "ring")
	if ringEv.Call != callID || ringEv.From != numA {
		t.Fatalf("unexpected ring: %+v", ringEv)
	}
	if err := cB.Answer(ctx, callID); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	waitEvent(cA, "answer")

	if err := cA.SayFrame(ctx, callID, strings.Repeat("x", MaxEventTextBytes+1)); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("SayFrame oversized err = %v", err)
	}
	if err := cA.SayFrame(ctx, callID, `{"nectere_op":"host_heartbeat"}`); err != nil {
		t.Fatalf("SayFrame: %v", err)
	}
	if sayEv := waitEvent(cB, "say"); sayEv.Text != `{"nectere_op":"host_heartbeat"}` {
		t.Fatalf("unexpected say: %+v", sayEv)
	}

	// DirectAgreementCarrier OpenAgreementTerms + "agreement" event + ViewAgreementOnCall.
	now := uint64(time.Now().Unix())
	dA := cA.(DirectAgreementCarrier)
	dB := cB.(DirectAgreementCarrier)
	terms := &session.Terms{
		Version:           nex.ProtocolVersionV2,
		TaskID:            nex.Hash("task-inproc"),
		Generation:        1,
		SpecificationHash: nex.Hash("spec"),
		AcceptanceHash:    nex.Hash("acc"),
		FailurePolicyHash: nex.Hash("fail"),
		LimitsHash:        nex.Hash("lim"),
		WorkByHeight:      now + 60,
		ReturnByHeight:    now + 360,
		DissentPolicy:     "record",
		SuccessArtifacts:  []string{"out"},
		FailureArtifacts:  []string{"failure"},
	}
	protoID, err := dA.OpenAgreementTerms(ctx, callID, "p", "o", "s", "nonce-inproc-1", terms)
	if err != nil || len(protoID) != 64 {
		t.Fatalf("OpenAgreementTerms: id=%q err=%v", protoID, err)
	}
	agEv := waitEvent(cB, "agreement")
	if agEv.Call != callID || agEv.Text != "" {
		t.Fatalf("unexpected agreement event: %+v", agEv)
	}
	specB, selfB, peerB, err := dB.ViewAgreementOnCall(ctx, protoID, callID)
	if err != nil || specB.Nonce != "nonce-inproc-1" || selfB == "" || peerB == "" || selfB == peerB {
		t.Fatalf("ViewAgreementOnCall: spec=%+v self=%q peer=%q err=%v", specB.Nonce, selfB, peerB, err)
	}
	if _, err := cB.AgreementView(ctx, protoID); err != nil {
		t.Fatalf("AgreementView: %v", err)
	}
	// Also verify the generic Carrier.AgreementOpen / AgreementViewOnCall JSON surface.
	openRaw, err := cA.AgreementOpen(ctx, map[string]any{
		"call":    callID,
		"purpose": "p2",
		"outcome": "o2",
		"scope":   "s2",
		"nonce":   "nonce-inproc-2",
		"terms":   terms,
	})
	if err != nil {
		t.Fatalf("AgreementOpen: %v", err)
	}
	var opened struct {
		Agreement struct {
			AgreementID string
		} `json:"agreement"`
	}
	if err := json.Unmarshal(openRaw, &opened); err != nil || len(opened.Agreement.AgreementID) != 64 {
		t.Fatalf("AgreementOpen decode: raw=%s err=%v", openRaw, err)
	}
	waitEvent(cB, "agreement")
	if _, err := cB.AgreementViewOnCall(ctx, opened.Agreement.AgreementID, callID); err != nil {
		t.Fatalf("AgreementViewOnCall: %v", err)
	}

	// Hangup + Close releases profile lease so a fresh carrier can register.
	if err := cA.Hangup(ctx, callID); err != nil {
		t.Fatalf("Hangup: %v", err)
	}
	cA.Close()
	<-cA.Done()
	if !cA.Closed() {
		t.Fatal("cA not closed")
	}
	reA, err := ConnectInProcess(ctx, cfgA, ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer reA.Close()
	if _, _, err := reA.Register(ctx, 4); err != nil {
		t.Fatalf("re-register after Close failed (lease leaked?): %v", err)
	}
}
