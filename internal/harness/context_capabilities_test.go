package harness_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/harness/antigravity"
	"github.com/WillBeebe/nectere/v2/internal/harness/claude"
	"github.com/WillBeebe/nectere/v2/internal/harness/codex"
	"github.com/WillBeebe/nectere/v2/internal/harness/cursor"
	"github.com/WillBeebe/nectere/v2/internal/harness/opencode"
	"github.com/WillBeebe/nectere/v2/internal/harness/vertexmaas"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type nonDeclaringDriver struct {
	lsclient.API
	meta harness.Meta
}

func (d *nonDeclaringDriver) DriverMeta() harness.Meta { return d.meta }
func (d *nonDeclaringDriver) Close() error             { return nil }

type declaringDriver struct {
	nonDeclaringDriver
	bySession map[string]contextelastic.HostCapabilities
}

func (d *declaringDriver) ContextCapabilities(sessionID string) contextelastic.HostCapabilities {
	if caps, ok := d.bySession[sessionID]; ok {
		return caps.Clone()
	}
	return contextelastic.NewHostCapabilities(contextelastic.HostFake, "worker")
}

func assertAllCapabilitiesFalse(t *testing.T, label string, caps contextelastic.HostCapabilities) {
	t.Helper()
	if err := caps.Validate(); err != nil {
		t.Fatalf("%s: Validate() err = %v", label, err)
	}
	for _, flag := range harness.ContextCapabilityFlags() {
		if caps.Has(flag) {
			t.Fatalf("%s: expected capability %s to default false, got true (%+v)", label, flag, caps)
		}
	}
}

func TestContextCapabilities_NonDeclaringDriversConservativeDefaultFalse(t *testing.T) {
	flags := harness.ContextCapabilityFlags()
	if len(flags) != 9 {
		t.Fatalf("expected 9 capability flags, got %d (%v)", len(flags), flags)
	}

	assertAllCapabilitiesFalse(t, "nil_driver", harness.ContextCapabilities(nil, ""))
	assertAllCapabilitiesFalse(t, "stub_custom", harness.ContextCapabilities(&nonDeclaringDriver{
		meta: harness.Meta{Name: "custom-host", Connected: true},
	}, "sess-1"))
	assertAllCapabilitiesFalse(t, "stub_antigravity_without_iface", harness.ContextCapabilities(&nonDeclaringDriver{
		meta: harness.Meta{Name: harness.HostAntigravity, Connected: true},
	}, "sess-1"))

	// All external CLI drivers currently do not declare ContextCapabilitiesProvider.
	assertAllCapabilitiesFalse(t, "claude_offline", harness.ContextCapabilities(claude.New(nil), "sess-c"))
	assertAllCapabilitiesFalse(t, "codex_offline", harness.ContextCapabilities(codex.New(nil), "sess-x"))
	assertAllCapabilitiesFalse(t, "cursor_offline", harness.ContextCapabilities(cursor.New(nil), "sess-r"))
	assertAllCapabilitiesFalse(t, "opencode_offline", harness.ContextCapabilities(opencode.New(nil), "sess-o"))

	// Adapted drivers preserve non-declaring conservatism.
	adapted := harness.AsRuntimeAPI(&nonDeclaringDriver{
		meta: harness.Meta{Name: harness.HostCodex, Connected: true},
	})
	assertAllCapabilitiesFalse(t, "adapted_non_declaring", harness.ContextCapabilities(adapted, "sess-a"))
}

func TestContextCapabilities_AntigravityHonestFlags(t *testing.T) {
	// Offline antigravity driver defaults all nine flags false.
	agOffline := antigravity.New(nil)
	defer func() { _ = agOffline.Close() }()
	offCaps := harness.ContextCapabilities(agOffline, "conv-off")
	assertAllCapabilitiesFalse(t, "antigravity_offline", offCaps)
	if offCaps.Surface != contextelastic.HostAntigravity {
		t.Fatalf("offline antigravity surface = %q, want %q", offCaps.Surface, contextelastic.HostAntigravity)
	}

	// Connected antigravity driver reports honest legacy capabilities matching baseline matrix.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	agLive := antigravity.New(lsclient.New(srv.URL, "test-csrf"))
	defer func() { _ = agLive.Close() }()

	liveCaps := harness.ContextCapabilities(agLive, "conv-live")
	if err := liveCaps.Validate(); err != nil {
		t.Fatalf("live antigravity caps Validate() = %v", err)
	}
	if liveCaps.Surface != contextelastic.HostAntigravity {
		t.Fatalf("surface = %q, want %q", liveCaps.Surface, contextelastic.HostAntigravity)
	}
	if !liveCaps.Has(contextelastic.CapObserveUsage) {
		t.Fatal("connected antigravity must support observe_usage")
	}
	if !liveCaps.Has(contextelastic.CapNativeCompact) {
		t.Fatal("connected antigravity must support native_compact")
	}
	for _, disallowed := range []contextelastic.CapabilityFlag{
		contextelastic.CapObserveTurn,
		contextelastic.CapAdmitOwned,
		contextelastic.CapProjectMessages,
		contextelastic.CapRestoreRef,
		contextelastic.CapFreshSession,
		contextelastic.CapAtomicRebind,
		contextelastic.CapVerifyEffect,
	} {
		if liveCaps.Has(disallowed) {
			t.Fatalf("connected antigravity must NOT claim %s", disallowed)
		}
	}
	if !slices.Contains(liveCaps.Unknown, contextelastic.CapObserveTurn) || !slices.Contains(liveCaps.Unknown, contextelastic.CapVerifyEffect) {
		t.Fatalf("connected antigravity Unknown = %v, want observe_turn and verify_effect", liveCaps.Unknown)
	}

	// Adapter unwrapping works for connected Antigravity as well.
	adaptedAG := harness.AsRuntimeAPI(agLive)
	adaptedCaps := harness.ContextCapabilities(adaptedAG, "conv-live")
	if !adaptedCaps.Has(contextelastic.CapNativeCompact) || !adaptedCaps.Has(contextelastic.CapObserveUsage) {
		t.Fatalf("adapted antigravity caps mismatch: %+v", adaptedCaps)
	}
}

func TestContextCapabilities_VertexMaaSHonestFlagsAndRevocable(t *testing.T) {
	// Offline vertexmaas driver is conservative default-false.
	vmOffline := vertexmaas.New(nil)
	defer func() { _ = vmOffline.Close() }()
	assertAllCapabilitiesFalse(t, "vertexmaas_offline", harness.ContextCapabilities(vmOffline, ""))

	// Connected vertexmaas driver implements ContextCapabilitiesProvider honestly.
	vmLive := vertexmaas.New(
		vertexmaas.TokenFunc(func(context.Context) (string, error) { return "tok", nil }),
		vertexmaas.WithEndpoint("https://aiplatform.googleapis.com/v1beta1/projects/p/locations/global/endpoints/openapi"),
	)
	defer func() { _ = vmLive.Close() }()

	if _, ok := any(vmLive).(harness.ContextCapabilitiesProvider); !ok {
		t.Fatal("vertexmaas.Driver must implement harness.ContextCapabilitiesProvider")
	}

	caps := harness.ContextCapabilities(vmLive, "sess-worker")
	if err := caps.Validate(); err != nil {
		t.Fatalf("vertexmaas caps Validate() = %v", err)
	}
	if caps.Surface != contextelastic.HostDirectBuilder {
		t.Fatalf("vertexmaas surface = %q, want %q", caps.Surface, contextelastic.HostDirectBuilder)
	}
	for _, wantTrue := range []contextelastic.CapabilityFlag{
		contextelastic.CapObserveTurn,
		contextelastic.CapObserveUsage,
		contextelastic.CapAdmitOwned,
		contextelastic.CapProjectMessages,
		contextelastic.CapRestoreRef,
		contextelastic.CapVerifyEffect,
	} {
		if !caps.Has(wantTrue) {
			t.Fatalf("connected vertexmaas worker expected %s=true", wantTrue)
		}
	}
	for _, wantFalse := range []contextelastic.CapabilityFlag{
		contextelastic.CapNativeCompact,
		contextelastic.CapFreshSession,
		contextelastic.CapAtomicRebind,
	} {
		if caps.Has(wantFalse) {
			t.Fatalf("connected vertexmaas worker expected %s=false", wantFalse)
		}
	}

	// Revoking one capability on a session leaves other sessions and other flags unaffected.
	cidA, err := vmLive.StartCascade(context.Background(), lsclient.StartCascadeParams{RequestedModel: "xai/grok-4"})
	if err != nil {
		t.Fatal(err)
	}
	cidB, err := vmLive.StartCascade(context.Background(), lsclient.StartCascadeParams{RequestedModel: "xai/grok-4"})
	if err != nil {
		t.Fatal(err)
	}
	if err := vmLive.RevokeContextCapability(cidA, contextelastic.CapProjectMessages, "session_isolation_check"); err != nil {
		t.Fatalf("RevokeContextCapability err = %v", err)
	}
	capsA := harness.ContextCapabilities(vmLive, cidA)
	capsB := harness.ContextCapabilities(vmLive, cidB)
	if capsA.Has(contextelastic.CapProjectMessages) {
		t.Fatal("cidA should have project_messages revoked")
	}
	if !capsA.Has(contextelastic.CapAdmitOwned) || !capsA.Has(contextelastic.CapRestoreRef) {
		t.Fatalf("cidA revoking project_messages should leave other capabilities intact: %+v", capsA)
	}
	if !capsB.Has(contextelastic.CapProjectMessages) {
		t.Fatal("cidB must remain unaffected by cidA revocation")
	}

	// Independent provider returning invalid capabilities fails closed.
	badProvider := &declaringDriver{
		nonDeclaringDriver: nonDeclaringDriver{meta: harness.Meta{Name: harness.HostCodex, Connected: true}},
		bySession: map[string]contextelastic.HostCapabilities{
			"bad": {Surface: contextelastic.HostSurface("invalid_surface"), Role: "worker", ObserveTurn: true},
		},
	}
	assertAllCapabilitiesFalse(t, "invalid_provider_fail_closed", harness.ContextCapabilities(badProvider, "bad"))

	// Unwrap through RuntimeAPI works for declaring providers.
	adaptedVM := harness.AsRuntimeAPI(vmLive)
	if !harness.ContextCapabilities(adaptedVM, cidB).Has(contextelastic.CapAdmitOwned) {
		t.Fatal("adapted vertexmaas driver must preserve ContextCapabilitiesProvider")
	}
	if err := harness.CheckDriverContextAction(context.Background(), adaptedVM, cidB, contextelastic.ActionAdmit); err != nil {
		t.Fatalf("CheckDriverContextAction(ActionAdmit) = %v", err)
	}
	if err := harness.CheckDriverContextAction(context.Background(), adaptedVM, cidA, contextelastic.ActionDemote); err == nil {
		t.Fatal("CheckDriverContextAction(ActionDemote) on revoked session must fail")
	}
}
