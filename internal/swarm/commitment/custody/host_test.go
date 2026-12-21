package custody

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

// --- Test Doubles (Thread-Safe, Wipe-Counted, Provider-Bound) ---

func reviewedProviderIdentity() ProviderIdentity {
	return ProviderIdentity{
		ID:       "nexum/he/ct-reviewed-test",
		Revision: "ct-rev-2026-12-19",
		Profile:  ProviderProfileHardenedCTReviewed,
	}
}

func reviewedProviderGate(id ProviderIdentity) ProviderGate {
	return ProviderGateFunc(func(providerID string, req ProviderRequirement) (ProviderReadiness, error) {
		plat := runtime.GOOS + "/" + runtime.GOARCH
		ops, err := req.RequiredSecretOps()
		if err != nil {
			return ProviderReadiness{BlockerCode: BlockerUnsupportedPrivacyMode, Platform: plat}, err
		}
		if ops == 0 {
			return ProviderReadiness{EnforceEligible: true, Platform: plat}, nil
		}
		if providerID != "" && providerID != id.ID {
			return ProviderReadiness{BlockerCode: BlockerProviderNotRegistered, Platform: plat}, ErrProviderNotRegistered
		}
		return ProviderReadiness{
			Identity:            id,
			EnforceEligible:     true,
			MinModulusBits:      3072,
			MaxModulusBits:      8192,
			MaxThresholdParties: 64,
			Platform:            plat,
		}, nil
	})
}

type fakeShare struct {
	provider  ProviderIdentity
	actor     string
	index     int
	wipeCount atomic.Int32
	calls     atomic.Int32
	onPartial func(snap any) (any, error)
}

func (s *fakeShare) ProviderIdentity() ProviderIdentity { return s.provider }
func (s *fakeShare) Actor() string                      { return s.actor }
func (s *fakeShare) Index() int                         { return s.index }
func (s *fakeShare) Wipe()                              { s.wipeCount.Add(1) }
func (s *fakeShare) ComputePartial(snap any) (any, error) {
	s.calls.Add(1)
	if s.onPartial != nil {
		return s.onPartial(snap)
	}
	return fmt.Sprintf("partial:%s:%v", s.actor, snap), nil
}

type fakeDealer struct {
	mu           sync.Mutex
	provider     ProviderIdentity
	bundle       any
	shares       map[string]*fakeShare
	abortCount   atomic.Int32
	wipedUndet   atomic.Int32
	detachErrFor string
}

func newFakeDealer(provider ProviderIdentity, actors []string, bundle any) (*fakeDealer, map[string]*fakeShare) {
	shares := make(map[string]*fakeShare, len(actors))
	all := make(map[string]*fakeShare, len(actors))
	for i, a := range actors {
		sh := &fakeShare{provider: provider, actor: a, index: i + 1}
		shares[a] = sh
		all[a] = sh
	}
	return &fakeDealer{provider: provider, bundle: bundle, shares: shares}, all
}

func (d *fakeDealer) ProviderIdentity() ProviderIdentity { return d.provider }
func (d *fakeDealer) PublicBundle() (any, error)         { return d.bundle, nil }
func (d *fakeDealer) Remaining() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.shares)
}
func (d *fakeDealer) DetachShare(actor string) (ShareCustodian, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.detachErrFor == actor {
		return nil, errors.New("injected detach failure")
	}
	sh, ok := d.shares[actor]
	if !ok {
		return nil, errors.New("share unavailable or already detached")
	}
	delete(d.shares, actor)
	return sh, nil
}
func (d *fakeDealer) Abort() {
	d.abortCount.Add(1)
	d.mu.Lock()
	rem := d.shares
	d.shares = nil
	d.mu.Unlock()
	for _, sh := range rem {
		sh.Wipe()
		d.wipedUndet.Add(1)
	}
}

type fakeTallyKey struct {
	provider  ProviderIdentity
	bits      int
	bundle    any
	wipeCount atomic.Int32
	calls     atomic.Int32
	onDecrypt func(snap any) (any, error)
}

func (k *fakeTallyKey) ProviderIdentity() ProviderIdentity { return k.provider }
func (k *fakeTallyKey) Bits() int                          { return k.bits }
func (k *fakeTallyKey) PublicBundle() (any, error)         { return k.bundle, nil }
func (k *fakeTallyKey) Wipe()                              { k.wipeCount.Add(1) }
func (k *fakeTallyKey) DecryptTally(snap any) (any, error) {
	k.calls.Add(1)
	if k.onDecrypt != nil {
		return k.onDecrypt(snap)
	}
	return fmt.Sprintf("plain:%v", snap), nil
}

// --- 1. Generated Contract, Manifest & Redaction Tests ---

func TestGeneratedContractManifestAndRedaction(t *testing.T) {
	if CustodyABI != "fari.custody/1" {
		t.Fatalf("CustodyABI = %q, want fari.custody/1", CustodyABI)
	}
	if CustodyProfile != "go-custody-v1" {
		t.Fatalf("CustodyProfile = %q, want go-custody-v1", CustodyProfile)
	}
	src, err := os.ReadFile("accord.fari")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(src)
	if want := hex.EncodeToString(sum[:]); SourceSHA256 != want {
		t.Fatalf("SourceSHA256 = %q, want %q", SourceSHA256, want)
	}

	// Verify faribuild loads custody.fari.gen.json and validates accord_gen.go.
	targets, err := faribuild.LoadManifest("custody.fari.gen.json")
	if err != nil {
		t.Fatalf("faribuild.LoadManifest failed: %v", err)
	}
	if len(targets) != 1 || targets[0].Kind != faribuild.TargetGoCustody || targets[0].ABI != faribuild.CustodyABI {
		t.Fatalf("unexpected manifest targets: %+v", targets)
	}
	if err := faribuild.VerifyDigest(targets[0]); err != nil {
		t.Fatalf("faribuild.VerifyDigest failed: %v", err)
	}

	// AST audit on accord_gen.go: closed 14-method unexported custodyHost, zero exported handles, zero raw accessors.
	genBytes, err := os.ReadFile("accord_gen.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "accord_gen.go", genBytes, 0)
	if err != nil {
		t.Fatalf("parse accord_gen.go: %v", err)
	}
	var hostIface *ast.InterfaceType
	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.GenDecl:
			for _, sp := range d.Specs {
				if ts, ok := sp.(*ast.TypeSpec); ok {
					if ts.Name.Name == "custodyHost" {
						hostIface, _ = ts.Type.(*ast.InterfaceType)
					}
					if ts.Name.IsExported() && ts.Name.Name != "CustodyMode" {
						t.Errorf("unexpected exported type %q in accord_gen.go", ts.Name.Name)
					}
				}
			}
		case *ast.FuncDecl:
			if d.Recv != nil && (d.Name.Name == "Bytes" || d.Name.Name == "Value" || d.Name.Name == "RawBytes") {
				t.Errorf("forbidden accessor method %q in accord_gen.go", d.Name.Name)
			}
		}
	}
	if hostIface == nil || len(hostIface.Methods.List) != 14 {
		t.Fatalf("expected closed 14-method custodyHost interface, got %v", hostIface)
	}

	// Verify ALL exported & unexported handles redact formatting and refuse serialization.
	h, err := NewHost(HostConfig{RuntimeMode: ModeOff})
	if err != nil {
		t.Fatal(err)
	}
	scope, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "swm-redact", GateID: "gate-redact", Privacy: PrivacyPublic,
	})
	if err != nil {
		t.Fatal(err)
	}
	guard, err := h.NewSetupGuard(scope)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()

	ds, _ := mintDealerSecretHandle(1, 2, 3)
	sl, _ := mintShareLeaseHandle(1, 3, 4)
	tk, _ := mintTallyKeyLeaseHandle(1, 4, 5)
	cp, _ := mintCommitPermitHandle(1, 5, 6)
	rp, _ := mintReleasePermitHandle(1, 6, 7)
	params, _ := newCustodyParams(3072, 2, 3)

	redactedValues := []any{
		h, scope, guard, h.driver,
		DealerRef{handleRef{1, 2, 3, custodyKindDealerSecret}},
		ShareLeaseRef{handleRef{1, 3, 4, custodyKindShareLease}},
		NextLeaseRef{handleRef{1, 4, 5, custodyKindNextLeaseOrClosed}},
		TallyKeyRef{handleRef{1, 5, 6, custodyKindTallyKeyLease}},
		BundleRef{handleRef{1, 6, 7, custodyKindPublicBundle}},
		SnapshotRef{handleRef{1, 7, 8, custodyKindCustodySnapshot}},
		ShareProofRef{handleRef{1, 8, 9, custodyKindShareProof}},
		ds, sl, tk, cp, rp, params,
	}
	for i, v := range redactedValues {
		if got := fmt.Sprintf("%v", v); got != "<custody:redacted>" {
			t.Errorf("value[%d] (%T) %%v = %q, want <custody:redacted>", i, v, got)
		}
		if got := fmt.Sprintf("%#v", v); got != "<custody:redacted>" {
			t.Errorf("value[%d] (%T) %%#v = %q, want <custody:redacted>", i, v, got)
		}
		if _, err := json.Marshal(v); err == nil {
			t.Errorf("value[%d] (%T) unexpectedly allowed json.Marshal", i, v)
		}
		if tm, ok := v.(interface{ MarshalText() ([]byte, error) }); ok {
			if _, err := tm.MarshalText(); err == nil {
				t.Errorf("value[%d] (%T) unexpectedly allowed MarshalText", i, v)
			}
		} else {
			t.Errorf("value[%d] (%T) missing MarshalText", i, v)
		}
	}
}

// --- 2. NECTERE_FARI_CUSTODY=off|shadow|enforce, Shadow Isolation & Gate Pins ---

func TestRuntimeModesShadowAndGatePins(t *testing.T) {
	t.Setenv(EnvFariCustody, "")
	if m, err := RuntimeModeFromEnv(); err != nil || m != ModeOff {
		t.Fatalf("empty env = (%q, %v), want (off, nil)", m, err)
	}
	for _, tc := range []struct {
		raw  string
		want RuntimeMode
		ok   bool
	}{
		{"off", ModeOff, true},
		{"  SHADOW  ", ModeShadow, true},
		{"Enforce", ModeEnforce, true},
		{"true", "", false},
		{"v2", "", false},
		{"bypass", "", false},
	} {
		got, err := ParseRuntimeMode(tc.raw)
		if tc.ok && (err != nil || got != tc.want) {
			t.Fatalf("ParseRuntimeMode(%q) = (%q, %v), want (%q, nil)", tc.raw, got, err, tc.want)
		}
		if !tc.ok && !errors.Is(err, ErrInvalidCustodyMode) {
			t.Fatalf("ParseRuntimeMode(%q) = (%q, %v), want ErrInvalidCustodyMode", tc.raw, got, err)
		}
	}

	t.Setenv(EnvFariCustody, "bogus")
	if _, err := NewHost(HostConfig{}); !errors.Is(err, ErrInvalidCustodyMode) {
		t.Fatalf("NewHost with bogus env = %v, want ErrInvalidCustodyMode", err)
	}

	// Shadow mode MUST NEVER invoke any secret-bearing backend callback.
	t.Setenv(EnvFariCustody, "shadow")
	forbiddenBackend := Backend{
		BeginSetup: func(SetupBackendRequest) (DealerResource, error) {
			t.Fatal("shadow mode invoked BeginSetup")
			return nil, nil
		},
		BeginTallyKey: func(SingleKeyBackendRequest) (TallyKeyResource, error) {
			t.Fatal("shadow mode invoked BeginTallyKey")
			return nil, nil
		},
		Contribute: func(ShareCustodian, any) (any, bool, error) {
			t.Fatal("shadow mode invoked Contribute")
			return nil, false, nil
		},
		DecryptTally: func(TallyKeyResource, any) (any, error) {
			t.Fatal("shadow mode invoked DecryptTally")
			return nil, nil
		},
	}
	h, err := NewHost(HostConfig{Backend: forbiddenBackend})
	if err != nil {
		t.Fatal(err)
	}
	if h.RuntimeMode() != ModeShadow {
		t.Fatalf("RuntimeMode = %q, want shadow", h.RuntimeMode())
	}

	sh1 := h.EvaluateShadow(ShadowEvalRequest{
		Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3, ObservedCategory: CategoryOK,
	})
	if !sh1.Matched || !sh1.UsesLocalSecrets || !sh1.IsThreshold || !sh1.NeedsDealer || sh1.NeedsSingleKey {
		t.Fatalf("unexpected shadow local-threshold result: %+v", sh1)
	}
	sh2 := h.EvaluateShadow(ShadowEvalRequest{
		Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3071, Threshold: 2, Total: 3, ObservedCategory: CategoryInvalidParams,
	})
	if !sh2.Matched || sh2.ExpectedCategory != CategoryInvalidParams {
		t.Fatalf("shadow failed to reject odd modulus: %+v", sh2)
	}
	sh3 := h.EvaluateShadow(ShadowEvalRequest{
		Privacy: PrivacyMode("sealed_paillier"), LocalCustody: true, ObservedCategory: CategoryOK,
	})
	if sh3.Matched || sh3.ExpectedCategory != CategoryUnsupportedProfile {
		t.Fatalf("shadow failed to flag retired sealed_paillier mismatch: %+v", sh3)
	}
	snap := h.MetricsSnapshot()
	if snap.ChecksByMode[ModeShadow] != 3 || snap.DecisionMismatches != 1 {
		t.Fatalf("unexpected shadow metrics: %+v", snap)
	}

	// GatePin verification rejects absent/corrupt/mismatched pins.
	sc, pin, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s1", GateID: "g1", Privacy: PrivacyTwoPhaseSealed, LocalCustody: true, ModulusBits: 3072,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.VerifyGatePin(sc, pin); err != nil {
		t.Fatalf("VerifyGatePin(valid) = %v", err)
	}
	badABI := pin
	badABI.CustodyABI = "fari.custody/0"
	if !errors.Is(h.VerifyGatePin(sc, badABI), ErrPinMismatch) {
		t.Fatal("VerifyGatePin accepted stale ABI pin")
	}
	badMode := pin
	badMode.RuntimeMode = ModeEnforce
	if !errors.Is(h.VerifyGatePin(sc, badMode), ErrPinMismatch) {
		t.Fatal("VerifyGatePin accepted mismatched runtime mode pin")
	}
	_ = h.RevokeAndCloseScope(sc, CloseReasonCompleted)
}

// --- 3. Hard Provider Review Gate ---

func TestHardProviderReviewGate(t *testing.T) {
	var beginSetupCalls, beginKeyCalls atomic.Int32
	hEnforce, err := NewHost(HostConfig{
		RuntimeMode: ModeEnforce,
		Backend: Backend{
			BeginSetup: func(SetupBackendRequest) (DealerResource, error) {
				beginSetupCalls.Add(1)
				return nil, errors.New("should not be called")
			},
			BeginTallyKey: func(SingleKeyBackendRequest) (TallyKeyResource, error) {
				beginKeyCalls.Add(1)
				return nil, errors.New("should not be called")
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Secret-bearing local threshold MUST fail closed before admission under enforce.
	if _, _, err := hEnforce.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s1", GateID: "g-thresh", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3,
	}); !errors.Is(err, ErrProviderNotReviewed) {
		t.Fatalf("enforce local threshold with reference provider = %v, want ErrProviderNotReviewed", err)
	}
	// Secret-bearing single authority MUST fail closed before admission under enforce.
	if _, _, err := hEnforce.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s1", GateID: "g-single", Privacy: PrivacyTwoPhaseSealed, LocalCustody: true, ModulusBits: 3072,
	}); !errors.Is(err, ErrProviderNotReviewed) {
		t.Fatalf("enforce single authority with reference provider = %v, want ErrProviderNotReviewed", err)
	}
	// Retired V2 sealed_paillier MUST fail closed.
	if _, _, err := hEnforce.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s1", GateID: "g-v2", Privacy: PrivacyMode("sealed_paillier"), LocalCustody: true,
	}); !errors.Is(err, ErrUnsupportedPrivacyMode) {
		t.Fatalf("enforce retired sealed_paillier = %v, want ErrUnsupportedPrivacyMode", err)
	}
	if beginSetupCalls.Load() != 0 || beginKeyCalls.Load() != 0 || hEnforce.ActiveScopeCount() != 0 {
		t.Fatalf("enforce gate leaked allocation before rejection: setup=%d key=%d scopes=%d",
			beginSetupCalls.Load(), beginKeyCalls.Load(), hEnforce.ActiveScopeCount())
	}

	// Public and external zero-secret threshold MUST succeed under enforce with ZERO provider dependency.
	pubScope, pubPin, err := hEnforce.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s1", GateID: "g-pub", Privacy: PrivacyPublic,
	})
	if err != nil || !pubPin.Provider.IsZero() {
		t.Fatalf("enforce public mode failed: pin=%+v err=%v", pubPin, err)
	}
	extScope, extPin, err := hEnforce.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s1", GateID: "g-ext", Privacy: PrivacyThresholdPaillier, LocalCustody: false, LocalVoterEncrypt: false,
	})
	if err != nil || !extPin.Provider.IsZero() {
		t.Fatalf("enforce external threshold failed: pin=%+v err=%v", extPin, err)
	}
	_ = hEnforce.RevokeAndCloseScope(pubScope, CloseReasonCompleted)
	_ = hEnforce.RevokeAndCloseScope(extScope, CloseReasonCompleted)

	// Defense-in-depth: a buggy custom gate returning err==nil for reference_unreviewed MUST still fail closed in enforce.
	buggyGate := ProviderGateFunc(func(string, ProviderRequirement) (ProviderReadiness, error) {
		return ProviderReadiness{
			Identity:        ReferenceProviderIdentity(),
			EnforceEligible: true,
			MinModulusBits:  3072,
			MaxModulusBits:  8192,
		}, nil
	})
	hBuggy, err := NewHost(HostConfig{RuntimeMode: ModeEnforce, ProviderGate: buggyGate})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := hBuggy.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s1", GateID: "g-bug", Privacy: PrivacyTwoPhaseSealed, LocalCustody: true, ModulusBits: 3072,
	}); !errors.Is(err, ErrProviderNotReviewed) {
		t.Fatalf("Host failed to reject unreviewed provider from misconfigured gate: %v", err)
	}

	// Reviewed hardened_ct_reviewed provider succeeds under enforce, and mismatched backend resource is rejected + wiped.
	revID := reviewedProviderIdentity()
	wrongKey := &fakeTallyKey{provider: ReferenceProviderIdentity(), bits: 3072, bundle: "pk"}
	hReviewed, err := NewHost(HostConfig{
		RuntimeMode:  ModeEnforce,
		ProviderGate: reviewedProviderGate(revID),
		Backend: Backend{
			BeginTallyKey: func(SingleKeyBackendRequest) (TallyKeyResource, error) {
				return wrongKey, nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sc, pin, err := hReviewed.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s1", GateID: "g-rev", Privacy: PrivacyTwoPhaseSealed, LocalCustody: true, ModulusBits: 3072, ProviderID: revID.ID,
	})
	if err != nil || !pin.Provider.Equal(revID) {
		t.Fatalf("enforce with reviewed provider failed: pin=%+v err=%v", pin, err)
	}
	if _, _, _, err := hReviewed.BeginSingleTallyKey(sc, 3072, OperationContext{CallerID: "coord"}); !errors.Is(err, ErrProviderMismatch) {
		t.Fatalf("expected ErrProviderMismatch on wrong-provider key, got %v", err)
	}
	if wrongKey.wipeCount.Load() != 1 {
		t.Fatalf("mismatched key wipeCount = %d, want 1", wrongKey.wipeCount.Load())
	}
	_ = hReviewed.RevokeAndCloseScope(sc, CloseReasonTerminalFailure)
}

// --- 4 & 5. Provisional Scopes, SetupGuard (Undetached + Detached), Competing Open Isolation ---

func TestSetupGuardUndetachedAndDetachedCleanupAndCompetingOpenIsolation(t *testing.T) {
	provID := ReferenceProviderIdentity()
	actors := []string{"auth-1", "auth-2", "auth-3"}
	h, err := NewHost(HostConfig{RuntimeMode: ModeOff})
	if err != nil {
		t.Fatal(err)
	}

	// Case A: Failure before any detach -> wipes all undetached dealer shares.
	scA, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "swm", GateID: "g-fail-a", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	dA, sharesA := newFakeDealer(provID, actors, "bundle-a")
	gA, err := h.NewSetupGuard(scA)
	if err != nil {
		t.Fatal(err)
	}
	if err := gA.AttachDealer(dA); err != nil {
		t.Fatal(err)
	}
	gA.Close()
	for _, a := range actors {
		if sharesA[a].wipeCount.Load() != 1 {
			t.Fatalf("Case A: share %s wipeCount=%d, want 1", a, sharesA[a].wipeCount.Load())
		}
	}

	// Case B: Failure mid-detach (1 detached, 2 undetached) -> wipes BOTH detached and undetached.
	scB, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "swm", GateID: "g-fail-b", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	dB, sharesB := newFakeDealer(provID, actors, "bundle-b")
	dB.detachErrFor = "auth-2"
	gB, err := h.NewSetupGuard(scB)
	if err != nil {
		t.Fatal(err)
	}
	if err := gB.AttachDealer(dB); err != nil {
		t.Fatal(err)
	}
	if _, err := gB.DetachShare("auth-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := gB.DetachShare("auth-2"); err == nil {
		t.Fatal("expected injected detach error")
	}
	// Incomplete commit must also fail closed.
	if _, _, err := gB.Commit("acc-b", nil); !errors.Is(err, ErrSetupIncomplete) {
		t.Fatalf("incomplete commit = %v, want ErrSetupIncomplete", err)
	}
	gB.Close()
	gB.Close() // idempotent!
	for _, a := range actors {
		if sharesB[a].wipeCount.Load() != 1 {
			t.Fatalf("Case B: share %s wipeCount=%d, want 1", a, sharesB[a].wipeCount.Load())
		}
	}

	// Case C: All detached, registry rejects -> wipes ALL detached custodians + dealer.
	scC, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "swm", GateID: "g-fail-c", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	dC, sharesC := newFakeDealer(provID, actors, "bundle-c")
	gC, err := h.NewSetupGuard(scC)
	if err != nil {
		t.Fatal(err)
	}
	_ = gC.AttachDealer(dC)
	for _, a := range actors {
		if _, err := gC.DetachShare(a); err != nil {
			t.Fatal(err)
		}
	}
	regErr := errors.New("registry write failed")
	if _, _, err := gC.Commit("acc-c", func(map[string]ShareCustodian) error { return regErr }); !errors.Is(err, regErr) {
		t.Fatalf("Commit on registry failure = %v, want %v", err, regErr)
	}
	gC.Close()
	for _, a := range actors {
		if sharesC[a].wipeCount.Load() != 1 {
			t.Fatalf("Case C: share %s wipeCount=%d, want 1", a, sharesC[a].wipeCount.Load())
		}
	}

	// Case D: Commit live gate g-live, then competing open for g-live fails and NEVER wipes g-live!
	scLive, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "swm", GateID: "g-live", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	dLive, sharesLive := newFakeDealer(provID, actors, "bundle-live")
	gLive, err := h.NewSetupGuard(scLive)
	if err != nil {
		t.Fatal(err)
	}
	_ = gLive.AttachDealer(dLive)
	for _, a := range actors {
		if _, err := gLive.DetachShare(a); err != nil {
			t.Fatal(err)
		}
	}
	liveLeases, _, err := gLive.Commit("acc-live", nil)
	if err != nil || len(liveLeases) != 3 {
		t.Fatalf("gLive.Commit failed: leases=%d err=%v", len(liveLeases), err)
	}
	gLive.Close() // must be a no-op after Commit!
	if _, err := h.BindScope(scLive, "acc-live-2"); !errors.Is(err, ErrScopeAlreadyBound) {
		t.Fatalf("double BindScope = %v, want ErrScopeAlreadyBound", err)
	}

	// Competing open for SAME (swm, g-live):
	scComp, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "swm", GateID: "g-live", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	dComp, sharesComp := newFakeDealer(provID, actors, "bundle-comp")
	gComp, err := h.NewSetupGuard(scComp)
	if err != nil {
		t.Fatal(err)
	}
	_ = gComp.AttachDealer(dComp)
	for _, a := range actors {
		if _, err := gComp.DetachShare(a); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := gComp.Commit("acc-comp", nil); !errors.Is(err, ErrGateAlreadyExists) {
		t.Fatalf("competing Commit = %v, want ErrGateAlreadyExists", err)
	}
	gComp.Close()
	for _, a := range actors {
		if sharesComp[a].wipeCount.Load() != 1 {
			t.Fatalf("competing share %s wipeCount=%d, want 1", a, sharesComp[a].wipeCount.Load())
		}
		if sharesLive[a].wipeCount.Load() != 0 {
			t.Fatalf("EXISTING live gate share %s was WIPED by competing open!", a)
		}
	}
	// Existing gate must still be registered and usable!
	gotScope, _, err := h.LookupGate("swm", "g-live")
	if err != nil || gotScope.scopeID != scLive.scopeID {
		t.Fatalf("existing live gate corrupted after competing open: %v", err)
	}
	snapRef, err := h.FreezeSnapshot(scLive, "agg-live-1", "snap-live")
	if err != nil {
		t.Fatal(err)
	}
	res, err := h.ContributeShare(scLive, liveLeases["auth-1"], snapRef, OperationContext{CallerID: "auth-1"})
	if err != nil || res.Partial == nil {
		t.Fatalf("existing live gate unusable after competing open: res=%+v err=%v", res, err)
	}

	// Case E: 8 concurrent goroutines racing SetupGuard.Commit on a fresh gate -> exactly 1 wins.
	const racers = 8
	var (
		wg          sync.WaitGroup
		winners     atomic.Int32
		losers      atomic.Int32
		racerShares = make([]map[string]*fakeShare, racers)
		winnerIdx   atomic.Int32
	)
	winnerIdx.Store(-1)
	startCh := make(chan struct{})
	for i := range racers {
		i := i
		scR, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
			SwarmID: "swm", GateID: "g-race", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3,
		})
		if err != nil {
			t.Fatal(err)
		}
		dR, shR := newFakeDealer(provID, actors, fmt.Sprintf("bundle-race-%d", i))
		racerShares[i] = shR
		gR, err := h.NewSetupGuard(scR)
		if err != nil {
			t.Fatal(err)
		}
		_ = gR.AttachDealer(dR)
		for _, a := range actors {
			_, _ = gR.DetachShare(a)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer gR.Close()
			<-startCh
			_, _, cErr := gR.Commit(fmt.Sprintf("acc-race-%d", i), nil)
			if cErr == nil {
				winners.Add(1)
				winnerIdx.Store(int32(i))
			} else if errors.Is(cErr, ErrGateAlreadyExists) {
				losers.Add(1)
			} else {
				t.Errorf("racer %d unexpected commit err: %v", i, cErr)
			}
		}()
	}
	close(startCh)
	wg.Wait()
	if winners.Load() != 1 || losers.Load() != racers-1 {
		t.Fatalf("race winners=%d losers=%d, want 1 and %d", winners.Load(), losers.Load(), racers-1)
	}
	winI := int(winnerIdx.Load())
	for i := range racers {
		for _, a := range actors {
			wantWipe := int32(1)
			if i == winI {
				wantWipe = 0
			}
			if got := racerShares[i][a].wipeCount.Load(); got != wantWipe {
				t.Fatalf("racer %d (winner=%d) share %s wipeCount=%d, want %d", i, winI, a, got, wantWipe)
			}
		}
	}

	h.Shutdown()
	if h.ActiveHandleCount() != 0 || h.ActiveScopeCount() != 0 {
		t.Fatalf("leaked handles/scopes after shutdown: handles=%d scopes=%d", h.ActiveHandleCount(), h.ActiveScopeCount())
	}
}

// --- 6. Generation-Checked Handles, Copied Value Anti-Replay, Unlocked Callbacks & Stale Epoch ---

func TestGenerationCheckedHandlesUnlockedCallbacksAndStaleEpoch(t *testing.T) {
	provID := ReferenceProviderIdentity()
	actors := []string{"alice", "bob", "carol"}

	var (
		mu              sync.Mutex
		blockContribute bool
		enteredCh       chan struct{}
		releaseCh       chan struct{}
	)

	h, err := NewHost(HostConfig{
		RuntimeMode: ModeOff,
		Backend: Backend{
			BeginSetup: func(SetupBackendRequest) (DealerResource, error) {
				d, _ := newFakeDealer(provID, actors, "pub-bundle")
				return d, nil
			},
			Contribute: func(cust ShareCustodian, snap any) (any, bool, error) {
				mu.Lock()
				block := blockContribute
				ent := enteredCh
				rel := releaseCh
				mu.Unlock()
				if block {
					close(ent)
					<-rel
				}
				p, err := cust.ComputePartial(snap)
				return p, true, err
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	sc, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s1", GateID: "g1", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	openRes, err := h.OpenLocalThreshold(sc, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 3, Authorities: actors}, OperationContext{CallerID: "coord"})
	if err != nil {
		t.Fatal(err)
	}
	// Attempting FreezeSnapshot on an unbound provisional scope MUST fail closed.
	if _, err := h.FreezeSnapshot(sc, "agg-1", "snap-1"); !errors.Is(err, ErrScopeNotBound) {
		t.Fatalf("FreezeSnapshot on provisional scope = %v, want ErrScopeNotBound", err)
	}
	if _, err := h.BindScope(sc, "acc-1"); err != nil {
		t.Fatal(err)
	}
	snap1, err := h.FreezeSnapshot(sc, "agg-1", "snap-1")
	if err != nil {
		t.Fatal(err)
	}

	// Cross-authority rejection: bob cannot spend alice's lease.
	aliceGen1 := openRes.Leases["alice"]
	aliceCopy := aliceGen1 // copied Go value!
	if _, err := h.ContributeShare(sc, aliceGen1, snap1, OperationContext{CallerID: "bob"}); !errors.Is(err, ErrAuthorityMismatch) {
		t.Fatalf("bob spending alice lease = %v, want ErrAuthorityMismatch", err)
	}

	// Cross-scope forgery rejection.
	otherSc, _, err := h.BeginProvisionalScope(ScopeOpenRequest{SwarmID: "s1", GateID: "g-other", Privacy: PrivacyPublic})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.ContributeShare(otherSc, aliceGen1, snap1, OperationContext{CallerID: "alice"}); !errors.Is(err, ErrHandleScopeMismatch) {
		t.Fatalf("cross-scope ContributeShare = %v, want ErrHandleScopeMismatch", err)
	}
	_ = h.RevokeAndCloseScope(otherSc, CloseReasonCompleted)

	// Spend gen-1 legitimately -> returns gen-2; copied Go value aliceCopy (gen-1) MUST fail!
	res1, err := h.ContributeShare(sc, aliceGen1, snap1, OperationContext{CallerID: "alice"})
	if err != nil || res1.Partial == nil || res1.NextLease.IsZero() {
		t.Fatalf("gen-1 contribute failed: res=%+v err=%v", res1, err)
	}
	if _, err := h.ContributeShare(sc, aliceCopy, snap1, OperationContext{CallerID: "alice"}); !errors.Is(err, ErrStaleHandle) {
		t.Fatalf("copied Go value spent consumed generation: err=%v, want ErrStaleHandle", err)
	}

	// Concurrent 20-way race on copies of aliceGen2 -> exactly 1 succeeds!
	aliceGen2 := res1.NextLease
	var (
		wg        sync.WaitGroup
		okCount   atomic.Int32
		errCount  atomic.Int32
		aliceGen3 ShareLeaseRef
		gen3Mu    sync.Mutex
	)
	goCh := make(chan struct{})
	for range 20 {
		leaseDup := aliceGen2
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-goCh
			r, cErr := h.ContributeShare(sc, leaseDup, snap1, OperationContext{CallerID: "alice"})
			if cErr == nil {
				okCount.Add(1)
				gen3Mu.Lock()
				aliceGen3 = r.NextLease
				gen3Mu.Unlock()
			} else if errors.Is(cErr, ErrStaleHandle) || errors.Is(cErr, ErrHandleInUse) {
				errCount.Add(1)
			} else {
				t.Errorf("unexpected concurrent spend err: %v", cErr)
			}
		}()
	}
	close(goCh)
	wg.Wait()
	if okCount.Load() != 1 || errCount.Load() != 19 {
		t.Fatalf("20-way race on same generation: ok=%d err=%d, want 1 and 19", okCount.Load(), errCount.Load())
	}

	// Unlocked backend callback + Stale-epoch disposal + fresh gen+1 recovery:
	enteredCh = make(chan struct{})
	releaseCh = make(chan struct{})
	mu.Lock()
	blockContribute = true
	mu.Unlock()

	type contribOut struct {
		res *ContributeResult
		err error
	}
	doneCh := make(chan contribOut, 1)
	go func() {
		r, e := h.ContributeShare(sc, aliceGen3, snap1, OperationContext{CallerID: "alice"})
		doneCh <- contribOut{r, e}
	}()
	<-enteredCh

	// Prove Host mutex is NOT held while backend callback is blocked:
	if _, _, err := h.LookupGate("s1", "g1"); err != nil {
		t.Fatalf("LookupGate failed while backend blocked: %v", err)
	}
	// Advance ballot epoch while contribution is in-flight!
	ep, err := h.AdvanceBallotEpoch(sc)
	if err != nil || ep != 2 {
		t.Fatalf("AdvanceBallotEpoch = (%d, %v), want (2, nil)", ep, err)
	}
	mu.Lock()
	blockContribute = false
	mu.Unlock()
	close(releaseCh)

	out := <-doneCh
	if !errors.Is(out.err, ErrStaleEpoch) {
		t.Fatalf("stale-epoch completion err = %v, want ErrStaleEpoch", out.err)
	}
	if out.res == nil || out.res.Partial != nil || out.res.NextLease.IsZero() {
		t.Fatalf("stale-epoch completion must discard partial and mint fresh gen+1 lease: %+v", out.res)
	}
	// Old snap1 (epoch 1) MUST be rejected; old aliceGen3 MUST be rejected; fresh gen+1 on epoch 2 succeeds!
	if _, err := h.ContributeShare(sc, out.res.NextLease, snap1, OperationContext{CallerID: "alice"}); !errors.Is(err, ErrStaleHandle) && !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("old epoch-1 snapshot unexpectedly accepted: %v", err)
	}
	snap2, err := h.FreezeSnapshot(sc, "agg-2", "snap-2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.ContributeShare(sc, aliceGen3, snap2, OperationContext{CallerID: "alice"}); !errors.Is(err, ErrStaleHandle) {
		t.Fatalf("retired gen-3 accepted on epoch 2: %v", err)
	}
	resEp2, err := h.ContributeShare(sc, out.res.NextLease, snap2, OperationContext{CallerID: "alice"})
	if err != nil || resEp2.Partial == nil {
		t.Fatalf("fresh gen+1 failed on epoch 2: res=%+v err=%v", resEp2, err)
	}

	_ = h.RevokeAndCloseScope(sc, CloseReasonCompleted)
	if h.ActiveHandleCount() != 0 {
		t.Fatalf("leaked handles after close: %d", h.ActiveHandleCount())
	}
}

// --- 7. Revoke -> Drain -> Wipe Once Under -race ---

func TestRevokeDrainWipeOrderingAndExactlyOnce(t *testing.T) {
	provID := ReferenceProviderIdentity()
	actors := []string{"alice", "bob"}
	entered := make(chan struct{})
	release := make(chan struct{})
	var aliceShare, bobShare *fakeShare

	h, err := NewHost(HostConfig{
		RuntimeMode: ModeOff,
		Backend: Backend{
			BeginSetup: func(SetupBackendRequest) (DealerResource, error) {
				d, all := newFakeDealer(provID, actors, "bundle")
				aliceShare = all["alice"]
				bobShare = all["bob"]
				return d, nil
			},
			Contribute: func(cust ShareCustodian, snap any) (any, bool, error) {
				if cust.Actor() == "alice" {
					close(entered)
					<-release
				}
				p, err := cust.ComputePartial(snap)
				return p, true, err
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	sc, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s-rdw", GateID: "g-rdw", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	openRes, err := h.OpenLocalThreshold(sc, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 2, Authorities: actors}, OperationContext{CallerID: "coord"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.BindScope(sc, "acc-rdw"); err != nil {
		t.Fatal(err)
	}
	snapRef, err := h.FreezeSnapshot(sc, "agg-rdw", "snap-rdw")
	if err != nil {
		t.Fatal(err)
	}

	// Start in-flight borrow on alice.
	contribErrCh := make(chan error, 1)
	go func() {
		_, cErr := h.ContributeShare(sc, openRes.Leases["alice"], snapRef, OperationContext{CallerID: "alice"})
		contribErrCh <- cErr
	}()
	<-entered

	// Launch 6 concurrent RevokeAndCloseScope / CloseGate callers while borrow is in flight.
	var closeWG sync.WaitGroup
	closeDone := make(chan struct{})
	for i := range 6 {
		closeWG.Add(1)
		go func(idx int) {
			defer closeWG.Done()
			if idx%2 == 0 {
				_ = h.RevokeAndCloseScope(sc, CloseReasonCancelled)
			} else {
				_ = h.CloseGate("s-rdw", "g-rdw", CloseReasonExpired)
			}
		}(i)
	}
	go func() {
		closeWG.Wait()
		close(closeDone)
	}()

	// Step 1 (Revoke First): wait until revocation removes the active gate index,
	// then verify bob's new call IMMEDIATELY sees ErrScopeRevoked while alice is still in flight.
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, _, err := h.LookupGate("s-rdw", "g-rdw"); errors.Is(err, ErrScopeNotFound) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("scope revocation did not take effect promptly")
		}
		time.Sleep(1 * time.Millisecond)
	}
	if _, err := h.ContributeShare(sc, openRes.Leases["bob"], snapRef, OperationContext{CallerID: "bob"}); !errors.Is(err, ErrScopeRevoked) {
		t.Fatalf("bob call after revoke = %v, want ErrScopeRevoked", err)
	}

	// Step 2 (Drain Before Wipe): while alice's borrow is still in flight, wipe MUST NOT have run and close MUST block!
	select {
	case <-closeDone:
		t.Fatal("RevokeAndCloseScope returned BEFORE in-flight borrow drained!")
	case <-time.After(15 * time.Millisecond):
	}
	if aliceShare.wipeCount.Load() != 0 || bobShare.wipeCount.Load() != 0 {
		t.Fatalf("shares wiped BEFORE in-flight borrow drained: alice=%d bob=%d", aliceShare.wipeCount.Load(), bobShare.wipeCount.Load())
	}

	// Release borrow -> drain completes -> wipe runs EXACTLY ONCE!
	close(release)
	if cErr := <-contribErrCh; !errors.Is(cErr, ErrScopeRevoked) {
		t.Fatalf("in-flight contribute after revoke err = %v, want ErrScopeRevoked", cErr)
	}
	<-closeDone

	if aliceShare.wipeCount.Load() != 1 || bobShare.wipeCount.Load() != 1 {
		t.Fatalf("share wipe counts = (alice:%d, bob:%d), want (1, 1)", aliceShare.wipeCount.Load(), bobShare.wipeCount.Load())
	}
	if h.ActiveHandleCount() != 0 || h.ActiveScopeCount() != 0 {
		t.Fatalf("leaked handles/scopes after revoke-drain-wipe: handles=%d scopes=%d", h.ActiveHandleCount(), h.ActiveScopeCount())
	}
	snap := h.MetricsSnapshot()
	if snap.CleanupOpened != snap.CleanupClosed {
		t.Fatalf("cleanup imbalance: opened=%d closed=%d", snap.CleanupOpened, snap.CleanupClosed)
	}

	// Shutdown blocks any future scope admission.
	h.Shutdown()
	if _, _, err := h.BeginProvisionalScope(ScopeOpenRequest{SwarmID: "s2", GateID: "g2", Privacy: PrivacyPublic}); !errors.Is(err, ErrHostShuttingDown) {
		t.Fatalf("BeginProvisionalScope after Shutdown = %v, want ErrHostShuttingDown", err)
	}
}

func TestCloseShareLeaseRevokeDrainWipeAndCleanFailureRecovery(t *testing.T) {
	provID := ReferenceProviderIdentity()
	actors := []string{"alice", "bob"}
	var (
		aliceShare, bobShare *fakeShare
		entered              = make(chan struct{})
		release              = make(chan struct{})
		failBobOnce          atomic.Bool
	)
	failBobOnce.Store(true)

	h, err := NewHost(HostConfig{
		RuntimeMode: ModeOff,
		Backend: Backend{
			BeginSetup: func(SetupBackendRequest) (DealerResource, error) {
				d, all := newFakeDealer(provID, actors, "pub")
				aliceShare = all["alice"]
				bobShare = all["bob"]
				return d, nil
			},
			Contribute: func(cust ShareCustodian, snap any) (any, bool, error) {
				if cust.Actor() == "alice" {
					close(entered)
					<-release
					p, err := cust.ComputePartial(snap)
					return p, true, err
				}
				if failBobOnce.CompareAndSwap(true, false) {
					return nil, true, errors.New("transient share error")
				}
				p, err := cust.ComputePartial(snap)
				return p, false, err // explicit closed state on second call
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	sc, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s-slot", GateID: "g-slot", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	openRes, err := h.OpenLocalThreshold(sc, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 2, Authorities: actors}, OperationContext{CallerID: "coord"})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = h.BindScope(sc, "acc-slot")
	snapRef, _ := h.FreezeSnapshot(sc, "agg-slot", "snap-slot")

	// 1. Clean failure on bob consumes gen-1 and hands back fresh gen-2 lease; old gen-1 cannot replay.
	bobGen1 := openRes.Leases["bob"]
	failRes, err := h.ContributeShare(sc, bobGen1, snapRef, OperationContext{CallerID: "bob"})
	if err == nil || failRes == nil || failRes.NextLease.IsZero() || failRes.LeaseClosed {
		t.Fatalf("clean failure did not return fresh gen-2 lease: res=%+v err=%v", failRes, err)
	}
	if _, err := h.ContributeShare(sc, bobGen1, snapRef, OperationContext{CallerID: "bob"}); !errors.Is(err, ErrStaleHandle) {
		t.Fatalf("consumed gen-1 replayed after clean failure: %v", err)
	}
	// Using gen-2 succeeds and returns explicit closed state (wiping bobShare once!).
	closedRes, err := h.ContributeShare(sc, failRes.NextLease, snapRef, OperationContext{CallerID: "bob"})
	if err != nil || !closedRes.LeaseClosed || !closedRes.NextLease.IsZero() || bobShare.wipeCount.Load() != 1 {
		t.Fatalf("explicit closed contribution failed: res=%+v wipe=%d err=%v", closedRes, bobShare.wipeCount.Load(), err)
	}

	// 2. Per-slot CloseShareLease racing in-flight alice borrow: revokes slot, drains borrow, wipes alice ONCE without closing scope!
	aliceErrCh := make(chan error, 1)
	go func() {
		_, cErr := h.ContributeShare(sc, openRes.Leases["alice"], snapRef, OperationContext{CallerID: "alice"})
		aliceErrCh <- cErr
	}()
	<-entered

	closeSlotDone := make(chan error, 1)
	go func() {
		closeSlotDone <- h.CloseShareLease(sc, openRes.Leases["alice"])
	}()
	select {
	case err := <-closeSlotDone:
		t.Fatalf("CloseShareLease returned before in-flight borrow drained: %v", err)
	case <-time.After(15 * time.Millisecond):
	}
	if aliceShare.wipeCount.Load() != 0 {
		t.Fatalf("aliceShare wiped before slot drain completed: %d", aliceShare.wipeCount.Load())
	}
	close(release)
	if err := <-aliceErrCh; !errors.Is(err, ErrScopeRevoked) {
		t.Fatalf("alice in-flight borrow after CloseShareLease = %v, want ErrScopeRevoked", err)
	}
	if err := <-closeSlotDone; err != nil {
		t.Fatalf("CloseShareLease failed: %v", err)
	}
	if aliceShare.wipeCount.Load() != 1 {
		t.Fatalf("aliceShare wipeCount = %d, want 1", aliceShare.wipeCount.Load())
	}

	_ = h.RevokeAndCloseScope(sc, CloseReasonCompleted)
	if aliceShare.wipeCount.Load() != 1 || bobShare.wipeCount.Load() != 1 {
		t.Fatalf("scope close double-wiped shares: alice=%d bob=%d", aliceShare.wipeCount.Load(), bobShare.wipeCount.Load())
	}
}

// --- 8. Retry Receipt Lookup & Conflict Rejection (Including Post-Terminal Cleanup!) ---

func TestRetryReceiptLookupAndConflictRejection(t *testing.T) {
	provID := ReferenceProviderIdentity()
	actors := []string{"alice", "bob"}
	var (
		contributeCalls atomic.Int32
		combineCalls    atomic.Int32
		releaseCalls    atomic.Int32
	)
	h, err := NewHost(HostConfig{
		RuntimeMode: ModeOff,
		Backend: Backend{
			BeginSetup: func(SetupBackendRequest) (DealerResource, error) {
				d, _ := newFakeDealer(provID, actors, "pub-bundle")
				return d, nil
			},
			Contribute: func(cust ShareCustodian, snap any) (any, bool, error) {
				contributeCalls.Add(1)
				p, err := cust.ComputePartial(snap)
				return p, true, err
			},
			CombineTally: func(snap, bundle any) (any, error) {
				combineCalls.Add(1)
				return "plaintext-winner:opt-a", nil
			},
			VerifyTally: func(plain, bundle any) (any, error) {
				return "verified-winner:opt-a", nil
			},
			ReleaseTally: func(verified any, audience string) (any, error) {
				releaseCalls.Add(1)
				return fmt.Sprintf("published:%s:%v", audience, verified), nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	sc, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s-rec", GateID: "g-rec", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	openOp := OperationContext{CallerID: "coord", OperationID: "op-open-1", RequestDigest: "sha256:open-req-1"}
	openRes, err := h.OpenLocalThreshold(sc, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 2, Authorities: actors}, openOp)
	if err != nil {
		t.Fatal(err)
	}
	// Retry OpenLocalThreshold -> receipt lookup!
	openRetry, err := h.OpenLocalThreshold(sc, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 2, Authorities: actors}, openOp)
	if err != nil || !openRetry.FromReceipt || openRetry.PublicBundle != openRes.PublicBundle {
		t.Fatalf("open retry failed: res=%+v err=%v", openRetry, err)
	}
	if _, err := h.BindScope(sc, "acc-rec"); err != nil {
		t.Fatal(err)
	}
	snapRef, err := h.FreezeSnapshot(sc, "agg-rec", "snap-rec")
	if err != nil {
		t.Fatal(err)
	}

	// Missing caller or digest when OperationID is set fails closed.
	if _, err := h.ContributeShare(sc, openRes.Leases["alice"], snapRef, OperationContext{OperationID: "op-bad"}); !errors.Is(err, ErrInvalidOperationContext) {
		t.Fatalf("missing caller/digest = %v, want ErrInvalidOperationContext", err)
	}

	// Commit alice partial with receipt.
	aliceOp := OperationContext{CallerID: "alice", OperationID: "op-partial-alice", RequestDigest: "sha256:part-alice-ep1"}
	first, err := h.ContributeShare(sc, openRes.Leases["alice"], snapRef, aliceOp)
	if err != nil || first.FromReceipt || contributeCalls.Load() != 1 {
		t.Fatalf("first contribute failed: res=%+v calls=%d err=%v", first, contributeCalls.Load(), err)
	}
	// Authorized retry with SAME consumed lease handle returns committed receipt WITHOUT re-running backend!
	retry, err := h.ContributeShare(sc, openRes.Leases["alice"], snapRef, aliceOp)
	if err != nil || !retry.FromReceipt || retry.Partial != first.Partial || contributeCalls.Load() != 1 {
		t.Fatalf("retry contribute failed: res=%+v calls=%d err=%v", retry, contributeCalls.Load(), err)
	}
	// Unauthorized caller retry MUST fail closed.
	if _, err := h.ContributeShare(sc, openRes.Leases["alice"], snapRef, OperationContext{
		CallerID: "mallory", OperationID: aliceOp.OperationID, RequestDigest: aliceOp.RequestDigest,
	}); !errors.Is(err, ErrUnauthorizedRetry) {
		t.Fatalf("unauthorized retry = %v, want ErrUnauthorizedRetry", err)
	}
	// Conflicting request digest reuse MUST fail closed.
	if _, err := h.ContributeShare(sc, openRes.Leases["alice"], snapRef, OperationContext{
		CallerID: "alice", OperationID: aliceOp.OperationID, RequestDigest: "sha256:different-request",
	}); !errors.Is(err, ErrConflictingReceipt) {
		t.Fatalf("conflicting digest retry = %v, want ErrConflictingReceipt", err)
	}

	// Commit terminal combine+verify+release, THEN run RevokeAndCloseScope(Completed) wiping all private handles!
	tallyOp := OperationContext{CallerID: "coord", OperationID: "op-tally-final", RequestDigest: "sha256:tally-agg-rec"}
	pub1, err := h.CombineAndReleaseThresholdTally(sc, snapRef, openRes.Bundle, "swarm-members", tallyOp)
	if err != nil || pub1.FromReceipt || combineCalls.Load() != 1 || releaseCalls.Load() != 1 {
		t.Fatalf("first terminal tally failed: res=%+v combine=%d release=%d err=%v", pub1, combineCalls.Load(), releaseCalls.Load(), err)
	}
	if err := h.RevokeAndCloseScope(sc, CloseReasonCompleted); err != nil {
		t.Fatal(err)
	}
	if h.ActiveHandleCount() != 0 {
		t.Fatalf("private handles still active after CloseReasonCompleted: %d", h.ActiveHandleCount())
	}

	// Authorized retry AFTER terminal cleanup MUST return the verified public result without re-tallying!
	pubRetry, err := h.CombineAndReleaseThresholdTally(sc, snapRef, openRes.Bundle, "swarm-members", tallyOp)
	if err != nil || !pubRetry.FromReceipt || pubRetry.Published != pub1.Published || combineCalls.Load() != 1 || releaseCalls.Load() != 1 {
		t.Fatalf("post-close terminal receipt lookup failed: res=%+v combine=%d release=%d err=%v", pubRetry, combineCalls.Load(), releaseCalls.Load(), err)
	}
	// Unauthorized or conflicting retry after close MUST still fail closed!
	if _, err := h.CombineAndReleaseThresholdTally(sc, snapRef, openRes.Bundle, "swarm-members", OperationContext{
		CallerID: "intruder", OperationID: tallyOp.OperationID, RequestDigest: tallyOp.RequestDigest,
	}); !errors.Is(err, ErrUnauthorizedRetry) {
		t.Fatalf("post-close unauthorized retry = %v, want ErrUnauthorizedRetry", err)
	}
	if _, err := h.CombineAndReleaseThresholdTally(sc, snapRef, openRes.Bundle, "swarm-members", OperationContext{
		CallerID: "coord", OperationID: "op-brand-new", RequestDigest: "sha256:new",
	}); !errors.Is(err, ErrScopeRevoked) {
		t.Fatalf("new operation on closed scope = %v, want ErrScopeRevoked", err)
	}
}

// --- 9. Full End-to-End Lifecycles Across All Modes + Verification Failure Blocking Release ---

func TestFullLifecyclesAllModesAndVerificationFailureBlocksRelease(t *testing.T) {
	revID := reviewedProviderIdentity()
	actors := []string{"a1", "a2", "a3"}
	var (
		failVerifyTally atomic.Bool
		releaseCount    atomic.Int32
		lastKey         *fakeTallyKey
	)

	h, err := NewHost(HostConfig{
		RuntimeMode:  ModeEnforce,
		ProviderGate: reviewedProviderGate(revID),
		Backend: Backend{
			BeginSetup: func(SetupBackendRequest) (DealerResource, error) {
				d, _ := newFakeDealer(revID, actors, "threshold-pub-bundle")
				return d, nil
			},
			BeginTallyKey: func(req SingleKeyBackendRequest) (TallyKeyResource, error) {
				lastKey = &fakeTallyKey{provider: revID, bits: req.Bits, bundle: "single-pub-bundle"}
				return lastKey, nil
			},
			VerifyCiphertext: func(ct, bundle any) (any, error) {
				if ct == "bad-ct" {
					return nil, errors.New("bad CDS94 proof")
				}
				return "verified:" + fmt.Sprint(ct), nil
			},
			VerifyShareProof: func(proof, snap, bundle any) (any, error) {
				if proof == "bad-proof" {
					return nil, errors.New("bad Chaum-Pedersen proof")
				}
				return "verified:" + fmt.Sprint(proof), nil
			},
			CombineTally: func(snap, bundle any) (any, error) {
				return "combined-plain", nil
			},
			VerifyTally: func(plain, bundle any) (any, error) {
				if failVerifyTally.Load() {
					return nil, errors.New("bad GMR proof")
				}
				return "verified-tally", nil
			},
			ReleaseTally: func(verified any, audience string) (any, error) {
				releaseCount.Add(1)
				return fmt.Sprintf("released[%s]:%v", audience, verified), nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// (a) Single-authority two_phase_sealed full lifecycle + abort path.
	scS, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "swm", GateID: "g-single", Privacy: PrivacyTwoPhaseSealed, LocalCustody: true, ModulusBits: 3072, ProviderID: revID.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	tkRef, bRef, _, err := h.BeginSingleTallyKey(scS, 3072, OperationContext{CallerID: "coord"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.BindScope(scS, "acc-single"); err != nil {
		t.Fatal(err)
	}
	if got, err := h.VerifyBallotCiphertext(scS, bRef, "ct-1"); err != nil || got != "verified:ct-1" {
		t.Fatalf("VerifyBallotCiphertext = (%v, %v)", got, err)
	}
	if _, err := h.VerifyBallotCiphertext(scS, bRef, "bad-ct"); !errors.Is(err, ErrVerificationFailed) {
		t.Fatalf("bad ciphertext err = %v, want ErrVerificationFailed", err)
	}
	snapS, err := h.FreezeSnapshot(scS, "agg-s", "snap-s")
	if err != nil {
		t.Fatal(err)
	}
	// Verification failure on VerifyTally MUST block ReleaseTally!
	failVerifyTally.Store(true)
	if _, err := h.DecryptAndReleaseSingleTally(scS, tkRef, snapS, bRef, "aud", OperationContext{CallerID: "coord"}); !errors.Is(err, ErrVerificationFailed) {
		t.Fatalf("bad tally proof err = %v, want ErrVerificationFailed", err)
	}
	if releaseCount.Load() != 0 {
		t.Fatalf("ReleaseTally was called despite VerifyTally failure! count=%d", releaseCount.Load())
	}
	if lastKey.wipeCount.Load() != 1 {
		t.Fatalf("consumed single tally key not wiped after decrypt: %d", lastKey.wipeCount.Load())
	}
	// Spent tkRef cannot be re-used!
	failVerifyTally.Store(false)
	if _, err := h.DecryptAndReleaseSingleTally(scS, tkRef, snapS, bRef, "aud", OperationContext{CallerID: "coord"}); !errors.Is(err, ErrStaleHandle) {
		t.Fatalf("spent TallyKeyRef reused: %v", err)
	}
	_ = h.RevokeAndCloseScope(scS, CloseReasonTerminalFailure)

	// Single-authority happy path + AbortSingleTallyKey path.
	scS2, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "swm", GateID: "g-single-ok", Privacy: PrivacyTwoPhaseSealed, LocalCustody: true, ModulusBits: 3072, ProviderID: revID.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	tk2, b2, _, err := h.BeginSingleTallyKey(scS2, 3072, OperationContext{CallerID: "coord"})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = h.BindScope(scS2, "acc-single-ok")
	snapS2, _ := h.FreezeSnapshot(scS2, "agg-s2", "snap-s2")
	pubS2, err := h.DecryptAndReleaseSingleTally(scS2, tk2, snapS2, b2, "voters", OperationContext{CallerID: "coord", OperationID: "op-s2", RequestDigest: "sha256:s2"})
	if err != nil || pubS2.Published != "released[voters]:verified-tally" {
		t.Fatalf("single tally happy path failed: %+v, %v", pubS2, err)
	}
	_ = h.RevokeAndCloseScope(scS2, CloseReasonCompleted)

	// AbortSingleTallyKey and BeginLocalThreshold -> AbortLocalThreshold + CloseShareLease.
	scAb, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "swm", GateID: "g-abort", Privacy: PrivacyTwoPhaseSealed, LocalCustody: true, ModulusBits: 3072, ProviderID: revID.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	tkAb, _, _, err := h.BeginSingleTallyKey(scAb, 3072, OperationContext{CallerID: "coord"})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.AbortSingleTallyKey(scAb, tkAb); err != nil {
		t.Fatalf("AbortSingleTallyKey failed: %v", err)
	}
	if lastKey.wipeCount.Load() != 1 {
		t.Fatalf("aborted tally key wipeCount=%d, want 1", lastKey.wipeCount.Load())
	}
	_ = h.RevokeAndCloseScope(scAb, CloseReasonCancelled)

	// (b) Dealer split setup + abort + full local threshold lifecycle (VerifyThresholdPartial + CloseNextShareLease + CloseShareLease).
	scTh, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "swm", GateID: "g-th", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3, ProviderID: revID.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	dealerAb, err := h.BeginLocalThreshold(scTh, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 3, Authorities: actors}, OperationContext{CallerID: "coord"})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.AbortLocalThreshold(scTh, dealerAb); err != nil {
		t.Fatalf("AbortLocalThreshold failed: %v", err)
	}
	if err := h.AbortLocalThreshold(scTh, dealerAb); !errors.Is(err, ErrStaleHandle) {
		t.Fatalf("double AbortLocalThreshold = %v, want ErrStaleHandle", err)
	}
	dealer2, err := h.BeginLocalThreshold(scTh, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 3, Authorities: actors}, OperationContext{CallerID: "coord"})
	if err != nil {
		t.Fatal(err)
	}
	finRes, err := h.FinishLocalThreshold(scTh, dealer2, actors, OperationContext{CallerID: "coord"})
	if err != nil || len(finRes.Leases) != 3 {
		t.Fatalf("FinishLocalThreshold = (%+v, %v)", finRes, err)
	}
	_, _ = h.BindScope(scTh, "acc-th")
	snapTh, _ := h.FreezeSnapshot(scTh, "agg-th", "snap-th")
	c1, err := h.ContributeShare(scTh, finRes.Leases["a1"], snapTh, OperationContext{CallerID: "a1"})
	if err != nil {
		t.Fatal(err)
	}
	if _, verP, err := h.VerifyThresholdPartial(scTh, snapTh, finRes.Bundle, c1.Partial); err != nil || !strings.HasPrefix(fmt.Sprint(verP), "verified:") {
		t.Fatalf("VerifyThresholdPartial = (%v, %v)", verP, err)
	}
	if _, _, err := h.VerifyThresholdPartial(scTh, snapTh, finRes.Bundle, "bad-proof"); !errors.Is(err, ErrVerificationFailed) {
		t.Fatalf("bad partial proof err = %v, want ErrVerificationFailed", err)
	}
	pubTh, err := h.CombineAndReleaseThresholdTally(scTh, snapTh, finRes.Bundle, "swarm", OperationContext{CallerID: "coord"})
	if err != nil || pubTh.Published != "released[swarm]:verified-tally" {
		t.Fatalf("CombineAndReleaseThresholdTally = (%+v, %v)", pubTh, err)
	}
	if err := h.CloseNextShareLease(scTh, c1.NextRaw); err != nil {
		t.Fatalf("CloseNextShareLease failed: %v", err)
	}
	if err := h.CloseShareLease(scTh, finRes.Leases["a2"]); err != nil {
		t.Fatalf("CloseShareLease failed: %v", err)
	}
	_ = h.RevokeAndCloseScope(scTh, CloseReasonCompleted)

	// (c) External threshold under enforce with ZERO secret provider dependency.
	scExt, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "swm", GateID: "g-ext", Privacy: PrivacyThresholdPaillier, LocalCustody: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	bExt, err := h.RegisterPublicBundle(scExt, "ext-pub-bundle")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = h.BindScope(scExt, "acc-ext")
	snapExt, _ := h.FreezeSnapshot(scExt, "agg-ext", "snap-ext")
	if _, _, err := h.VerifyThresholdPartial(scExt, snapExt, bExt, "ext-partial-1"); err != nil {
		t.Fatalf("external VerifyThresholdPartial failed: %v", err)
	}
	pubExt, err := h.CombineAndReleaseThresholdTally(scExt, snapExt, bExt, "external", OperationContext{CallerID: "coord"})
	if err != nil || pubExt.Published != "released[external]:verified-tally" {
		t.Fatalf("external CombineAndReleaseThresholdTally = (%+v, %v)", pubExt, err)
	}
	_ = h.RevokeAndCloseScope(scExt, CloseReasonCompleted)

	// Confirm zero leaked live handles or scopes, and balanced cleanup counts!
	if h.ActiveHandleCount() != 0 || h.ActiveScopeCount() != 0 {
		t.Fatalf("leaked live state: handles=%d scopes=%d", h.ActiveHandleCount(), h.ActiveScopeCount())
	}
	m := h.MetricsSnapshot()
	if m.CleanupOpened != m.CleanupClosed || m.VerificationFailures != 3 {
		t.Fatalf("unexpected metrics after full lifecycle suite: %+v", m)
	}
}

// Verify that repo-wide faribuild.Discover picks up custody.fari.gen.json cleanly.
func TestFaribuildDiscoverIncludesCustodyManifest(t *testing.T) {
	repoRoot := filepath.Clean(filepath.Join("..", "..", "..", ".."))
	targets, err := faribuild.Discover(repoRoot)
	if err != nil {
		t.Fatalf("faribuild.Discover(%s): %v", repoRoot, err)
	}
	found := false
	for _, rt := range targets {
		if rt.DisplayOut == "internal/swarm/commitment/custody/accord_gen.go" {
			found = true
			if rt.Kind != faribuild.TargetGoCustody || rt.ABI != faribuild.CustodyABI || rt.Package != "custody" {
				t.Fatalf("unexpected discovered custody target: %+v", rt)
			}
		}
	}
	if !found {
		t.Fatalf("faribuild.Discover did not find internal/swarm/commitment/custody/accord_gen.go")
	}
}

func TestCanary100SyntheticLifecyclesPerMode(t *testing.T) {
	revID := reviewedProviderIdentity()
	actors := []string{"a1", "a2", "a3"}
	h, err := NewHost(HostConfig{
		RuntimeMode:  ModeEnforce,
		ProviderGate: reviewedProviderGate(revID),
		Backend: Backend{
			BeginSetup: func(SetupBackendRequest) (DealerResource, error) {
				d, _ := newFakeDealer(revID, actors, "pub-thresh")
				return d, nil
			},
			BeginTallyKey: func(req SingleKeyBackendRequest) (TallyKeyResource, error) {
				return &fakeTallyKey{provider: revID, bits: req.Bits, bundle: "pub-single"}, nil
			},
			CombineTally: func(snap, bundle any) (any, error) { return "plain", nil },
			VerifyTally:  func(plain, bundle any) (any, error) { return "verified", nil },
			ReleaseTally: func(v any, aud string) (any, error) { return "pub:" + aud, nil },
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	const n = 100
	for i := range n {
		// 1. Single-authority lifecycle.
		sc1, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
			SwarmID: "canary", GateID: fmt.Sprintf("single-%d", i), Privacy: PrivacyTwoPhaseSealed, LocalCustody: true, ModulusBits: 3072, ProviderID: revID.ID,
		})
		if err != nil {
			t.Fatal(err)
		}
		tk, b1, _, err := h.BeginSingleTallyKey(sc1, 3072, OperationContext{CallerID: "coord"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.BindScope(sc1, fmt.Sprintf("acc-s-%d", i)); err != nil {
			t.Fatal(err)
		}
		sn1, err := h.FreezeSnapshot(sc1, fmt.Sprintf("agg-s-%d", i), "snap")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.DecryptAndReleaseSingleTally(sc1, tk, sn1, b1, "aud", OperationContext{CallerID: "coord"}); err != nil {
			t.Fatal(err)
		}
		if err := h.RevokeAndCloseScope(sc1, CloseReasonCompleted); err != nil {
			t.Fatal(err)
		}

		// 2. External threshold lifecycle (zero provider dependency).
		sc2, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
			SwarmID: "canary", GateID: fmt.Sprintf("ext-%d", i), Privacy: PrivacyThresholdPaillier, LocalCustody: false,
		})
		if err != nil {
			t.Fatal(err)
		}
		b2, err := h.RegisterPublicBundle(sc2, "pub-ext")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.BindScope(sc2, fmt.Sprintf("acc-e-%d", i)); err != nil {
			t.Fatal(err)
		}
		sn2, err := h.FreezeSnapshot(sc2, fmt.Sprintf("agg-e-%d", i), "snap")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.CombineAndReleaseThresholdTally(sc2, sn2, b2, "aud", OperationContext{CallerID: "coord"}); err != nil {
			t.Fatal(err)
		}
		if err := h.RevokeAndCloseScope(sc2, CloseReasonCompleted); err != nil {
			t.Fatal(err)
		}

		// 3. Local threshold lifecycle.
		sc3, _, err := h.BeginProvisionalScope(ScopeOpenRequest{
			SwarmID: "canary", GateID: fmt.Sprintf("loc-%d", i), Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3, ProviderID: revID.ID,
		})
		if err != nil {
			t.Fatal(err)
		}
		or, err := h.OpenLocalThreshold(sc3, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 3, Authorities: actors}, OperationContext{CallerID: "coord"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.BindScope(sc3, fmt.Sprintf("acc-l-%d", i)); err != nil {
			t.Fatal(err)
		}
		sn3, err := h.FreezeSnapshot(sc3, fmt.Sprintf("agg-l-%d", i), "snap")
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range actors[:2] {
			if _, err := h.ContributeShare(sc3, or.Leases[a], sn3, OperationContext{CallerID: a}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := h.CombineAndReleaseThresholdTally(sc3, sn3, or.Bundle, "aud", OperationContext{CallerID: "coord"}); err != nil {
			t.Fatal(err)
		}
		if err := h.RevokeAndCloseScope(sc3, CloseReasonCompleted); err != nil {
			t.Fatal(err)
		}
	}

	if h.ActiveHandleCount() != 0 || h.ActiveScopeCount() != 0 {
		t.Fatalf("leaked handles/scopes after 300 canary lifecycles: handles=%d scopes=%d", h.ActiveHandleCount(), h.ActiveScopeCount())
	}
	m := h.MetricsSnapshot()
	if m.CleanupOpened != 300 || m.CleanupClosed != 300 || m.DecisionMismatches != 0 || m.VerificationFailures != 0 {
		t.Fatalf("unexpected canary metrics: %+v", m)
	}
}

func TestStaleCompletionDisposedBeforeRevokeReturnsAndOpenPartialFailureCleansAll(t *testing.T) {
	provID := ReferenceProviderIdentity()
	actors := []string{"a1", "a2", "a3"}

	// Part 1: In-flight BeginSetup completes after scope revocation -> dealer MUST be aborted
	// BEFORE RevokeAndCloseScope returns!
	entered := make(chan struct{})
	release := make(chan struct{})
	var staleDealer *fakeDealer
	var staleShares map[string]*fakeShare
	h1, err := NewHost(HostConfig{
		RuntimeMode: ModeOff,
		Backend: Backend{
			BeginSetup: func(SetupBackendRequest) (DealerResource, error) {
				d, sh := newFakeDealer(provID, actors, "stale-bundle")
				staleDealer = d
				staleShares = sh
				close(entered)
				<-release
				return d, nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sc1, _, err := h1.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s-stale", GateID: "g-stale", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	beginErrCh := make(chan error, 1)
	go func() {
		_, bErr := h1.BeginLocalThreshold(sc1, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 3, Authorities: actors}, OperationContext{CallerID: "coord"})
		beginErrCh <- bErr
	}()
	<-entered

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- h1.RevokeAndCloseScope(sc1, CloseReasonCancelled)
	}()
	time.Sleep(10 * time.Millisecond)
	close(release)
	if err := <-closeDone; err != nil {
		t.Fatalf("RevokeAndCloseScope failed: %v", err)
	}
	// Immediately upon RevokeAndCloseScope returning, staleDealer and ALL its shares MUST already be wiped!
	if staleDealer.abortCount.Load() != 1 {
		t.Fatalf("staleDealer abortCount=%d right after RevokeAndCloseScope returned, want 1", staleDealer.abortCount.Load())
	}
	for _, a := range actors {
		if staleShares[a].wipeCount.Load() != 1 {
			t.Fatalf("stale share %s wipeCount=%d, want 1", a, staleShares[a].wipeCount.Load())
		}
	}
	if err := <-beginErrCh; !errors.Is(err, ErrScopeRevoked) {
		t.Fatalf("stale BeginLocalThreshold err = %v, want ErrScopeRevoked", err)
	}

	// Part 2: Mid-OpenLocalThreshold detach failure wipes BOTH detached and undetached shares and leaves 0 live handles.
	var failShares map[string]*fakeShare
	h2, err := NewHost(HostConfig{
		RuntimeMode: ModeOff,
		Backend: Backend{
			BeginSetup: func(SetupBackendRequest) (DealerResource, error) {
				d, sh := newFakeDealer(provID, actors, "fail-bundle")
				d.detachErrFor = "a2"
				failShares = sh
				return d, nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sc2, _, err := h2.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s-mid", GateID: "g-mid", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h2.OpenLocalThreshold(sc2, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 3, Authorities: actors}, OperationContext{CallerID: "coord"}); err == nil {
		t.Fatal("OpenLocalThreshold unexpectedly succeeded with detach failure")
	}
	for _, a := range actors {
		if failShares[a].wipeCount.Load() != 1 {
			t.Fatalf("mid-open failure share %s wipeCount=%d, want 1", a, failShares[a].wipeCount.Load())
		}
	}
	if h2.ActiveHandleCount() != 0 {
		t.Fatalf("leaked live handles after failed OpenLocalThreshold: %d", h2.ActiveHandleCount())
	}
	_ = h2.RevokeAndCloseScope(sc2, CloseReasonTerminalFailure)
}

func TestNoRuntimeModeDowngradeAndScopePrivacyModeEnforcement(t *testing.T) {
	provID := ReferenceProviderIdentity()
	actors := []string{"a1", "a2", "a3"}
	var setupCalls, keyCalls atomic.Int32

	// 1. An enforce host MUST reject any per-call downgrade (off or shadow) in BOTH
	// BeginProvisionalScope and CheckProviderReadiness, with zero backend calls.
	hEnforce, err := NewHost(HostConfig{
		RuntimeMode: ModeEnforce,
		Backend: Backend{
			BeginSetup: func(SetupBackendRequest) (DealerResource, error) {
				setupCalls.Add(1)
				d, _ := newFakeDealer(provID, actors, "bundle")
				return d, nil
			},
			BeginTallyKey: func(req SingleKeyBackendRequest) (TallyKeyResource, error) {
				keyCalls.Add(1)
				return &fakeTallyKey{provider: provID, bits: req.Bits, bundle: "pk"}, nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, weaker := range []RuntimeMode{ModeOff, ModeShadow} {
		if _, _, err := hEnforce.BeginProvisionalScope(ScopeOpenRequest{
			SwarmID: "s-dg", GateID: "g-dg-th", Privacy: PrivacyThresholdPaillier, LocalCustody: true,
			ModulusBits: 3072, Threshold: 2, Total: 3, RuntimeMode: weaker,
		}); !errors.Is(err, ErrPinMismatch) {
			t.Fatalf("enforce host accepted BeginProvisionalScope downgrade to %q: %v", weaker, err)
		}
		if _, _, err := hEnforce.BeginProvisionalScope(ScopeOpenRequest{
			SwarmID: "s-dg", GateID: "g-dg-pub", Privacy: PrivacyPublic, RuntimeMode: weaker,
		}); !errors.Is(err, ErrPinMismatch) {
			t.Fatalf("enforce host accepted public BeginProvisionalScope downgrade to %q: %v", weaker, err)
		}
		if _, err := hEnforce.CheckProviderReadiness("", ProviderRequirement{
			Privacy: PrivacyTwoPhaseSealed, LocalCustody: true, ModulusBits: 3072, RuntimeMode: weaker,
		}); !errors.Is(err, ErrPinMismatch) {
			t.Fatalf("enforce host accepted CheckProviderReadiness downgrade to %q: %v", weaker, err)
		}
	}
	// EvaluateShadow on an enforce host must evaluate against enforce (blocking unreviewed provider), never downgrade.
	shEnf := hEnforce.EvaluateShadow(ShadowEvalRequest{
		Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3,
		ObservedCategory: CategoryProviderBlocked,
	})
	if !shEnf.Matched || shEnf.ExpectedCategory != CategoryProviderBlocked {
		t.Fatalf("EvaluateShadow on enforce host weakened check: %+v", shEnf)
	}

	// Shadow host MUST reject downgrade to ModeOff.
	hShadow, err := NewHost(HostConfig{RuntimeMode: ModeShadow})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := hShadow.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s-sh", GateID: "g-sh", Privacy: PrivacyPublic, RuntimeMode: ModeOff,
	}); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("shadow host accepted downgrade to off: %v", err)
	}
	if _, err := hShadow.CheckProviderReadiness("", ProviderRequirement{
		Privacy: PrivacyTwoPhaseSealed, LocalCustody: true, ModulusBits: 3072, RuntimeMode: ModeOff,
	}); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("shadow host CheckProviderReadiness accepted downgrade to off: %v", err)
	}

	// Off host MAY upgrade a single request to ModeEnforce (which then enforces the review gate!).
	hOff, err := NewHost(HostConfig{
		RuntimeMode: ModeOff,
		Backend: Backend{
			BeginSetup: func(SetupBackendRequest) (DealerResource, error) {
				setupCalls.Add(1)
				d, _ := newFakeDealer(provID, actors, "bundle")
				return d, nil
			},
			BeginTallyKey: func(req SingleKeyBackendRequest) (TallyKeyResource, error) {
				keyCalls.Add(1)
				return &fakeTallyKey{provider: provID, bits: req.Bits, bundle: "pk"}, nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := hOff.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s-up", GateID: "g-up", Privacy: PrivacyTwoPhaseSealed, LocalCustody: true,
		ModulusBits: 3072, RuntimeMode: ModeEnforce,
	}); !errors.Is(err, ErrProviderNotReviewed) {
		t.Fatalf("off host upgrade to enforce = %v, want ErrProviderNotReviewed", err)
	}

	// 2. Scope privacy/custody mode enforcement: key or dealer allocation MUST fail closed
	// on public, external-threshold, or mismatched-mode scopes (on both enforce and off hosts).
	pubSc, _, err := hEnforce.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s-m", GateID: "g-pub", Privacy: PrivacyPublic,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hEnforce.RevokeAndCloseScope(pubSc, CloseReasonCompleted)

	if _, _, _, err := hEnforce.BeginSingleTallyKey(pubSc, 3072, OperationContext{CallerID: "coord"}); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("BeginSingleTallyKey on public scope = %v, want ErrPinMismatch", err)
	}
	if _, err := hEnforce.OpenLocalThreshold(pubSc, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 3, Authorities: actors}, OperationContext{CallerID: "coord"}); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("OpenLocalThreshold on public scope = %v, want ErrPinMismatch", err)
	}
	if _, err := hEnforce.BeginLocalThreshold(pubSc, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 3, Authorities: actors}, OperationContext{CallerID: "coord"}); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("BeginLocalThreshold on public scope = %v, want ErrPinMismatch", err)
	}
	if _, err := hEnforce.RegisterPublicBundle(pubSc, "fake-bundle"); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("RegisterPublicBundle on public scope = %v, want ErrPinMismatch", err)
	}
	// SetupGuard on public scope must reject committing dealer or tally key.
	pubGuard, err := hEnforce.NewSetupGuard(pubSc)
	if err != nil {
		t.Fatal(err)
	}
	pubKey := &fakeTallyKey{provider: provID, bits: 3072, bundle: "pk"}
	_ = pubGuard.AttachTallyKey(pubKey)
	if _, _, err := pubGuard.Commit("acc-pub-bad", nil); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("SetupGuard.Commit(tallyKey) on public scope = %v, want ErrPinMismatch", err)
	}
	pubGuard.Close()
	if pubKey.wipeCount.Load() != 1 {
		t.Fatalf("rejected public SetupGuard key not wiped: %d", pubKey.wipeCount.Load())
	}

	// External-threshold scope (LocalCustody: false) on enforce host MUST reject local key & dealer allocation.
	extSc, _, err := hEnforce.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s-m", GateID: "g-ext", Privacy: PrivacyThresholdPaillier, LocalCustody: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hEnforce.RevokeAndCloseScope(extSc, CloseReasonCompleted)

	if _, _, _, err := hEnforce.BeginSingleTallyKey(extSc, 3072, OperationContext{CallerID: "coord"}); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("BeginSingleTallyKey on external-threshold scope = %v, want ErrPinMismatch", err)
	}
	if _, err := hEnforce.OpenLocalThreshold(extSc, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 3, Authorities: actors}, OperationContext{CallerID: "coord"}); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("OpenLocalThreshold on external-threshold scope = %v, want ErrPinMismatch", err)
	}
	if _, err := hEnforce.BeginLocalThreshold(extSc, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 3, Authorities: actors}, OperationContext{CallerID: "coord"}); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("BeginLocalThreshold on external-threshold scope = %v, want ErrPinMismatch", err)
	}
	extGuard, err := hEnforce.NewSetupGuard(extSc)
	if err != nil {
		t.Fatal(err)
	}
	extDealer, extShares := newFakeDealer(provID, actors, "b")
	_ = extGuard.AttachDealer(extDealer)
	for _, a := range actors {
		_, _ = extGuard.DetachShare(a)
	}
	if _, _, err := extGuard.Commit("acc-ext-bad", nil); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("SetupGuard.Commit(dealer) on external-threshold scope = %v, want ErrPinMismatch", err)
	}
	extGuard.Close()
	for _, a := range actors {
		if extShares[a].wipeCount.Load() != 1 {
			t.Fatalf("rejected external-threshold SetupGuard share %s not wiped", a)
		}
	}

	// Wrong-mode swaps on off host:
	// (a) two_phase_sealed (LocalCustody: true) rejects threshold dealer/partial/combine operations.
	singleSc, _, err := hOff.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s-m", GateID: "g-single", Privacy: PrivacyTwoPhaseSealed, LocalCustody: true, ModulusBits: 3072,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hOff.RevokeAndCloseScope(singleSc, CloseReasonCompleted)
	if _, err := hOff.OpenLocalThreshold(singleSc, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 3, Authorities: actors}, OperationContext{CallerID: "coord"}); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("OpenLocalThreshold on two_phase_sealed scope = %v, want ErrPinMismatch", err)
	}
	if _, err := hOff.BeginLocalThreshold(singleSc, LocalThresholdOpenRequest{Bits: 3072, Threshold: 2, Total: 3, Authorities: actors}, OperationContext{CallerID: "coord"}); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("BeginLocalThreshold on two_phase_sealed scope = %v, want ErrPinMismatch", err)
	}

	// (b) two_phase_sealed (LocalCustody: false) rejects BeginSingleTallyKey.
	singleNoLocalSc, _, err := hOff.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s-m", GateID: "g-single-nolocal", Privacy: PrivacyTwoPhaseSealed, LocalCustody: false, ModulusBits: 3072,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hOff.RevokeAndCloseScope(singleNoLocalSc, CloseReasonCompleted)
	if _, _, _, err := hOff.BeginSingleTallyKey(singleNoLocalSc, 3072, OperationContext{CallerID: "coord"}); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("BeginSingleTallyKey on LocalCustody=false two_phase_sealed scope = %v, want ErrPinMismatch", err)
	}

	// (c) local threshold rejects BeginSingleTallyKey.
	locThSc, _, err := hOff.BeginProvisionalScope(ScopeOpenRequest{
		SwarmID: "s-m", GateID: "g-locth", Privacy: PrivacyThresholdPaillier, LocalCustody: true, ModulusBits: 3072, Threshold: 2, Total: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hOff.RevokeAndCloseScope(locThSc, CloseReasonCompleted)
	if _, _, _, err := hOff.BeginSingleTallyKey(locThSc, 3072, OperationContext{CallerID: "coord"}); !errors.Is(err, ErrPinMismatch) {
		t.Fatalf("BeginSingleTallyKey on local-threshold scope = %v, want ErrPinMismatch", err)
	}

	if setupCalls.Load() != 0 || keyCalls.Load() != 0 {
		t.Fatalf("forbidden backend calls executed: setup=%d key=%d", setupCalls.Load(), keyCalls.Load())
	}
}
