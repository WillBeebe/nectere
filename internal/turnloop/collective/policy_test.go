package collective

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func TestFariPolicyDigestMatchesSource(t *testing.T) {
	targets, err := faribuild.LoadManifest("fari.gen.json")
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if len(targets) != 1 {
		t.Fatalf("expected 1 manifest target, got %d", len(targets))
	}
	if err := faribuild.VerifyDigest(targets[0]); err != nil {
		t.Fatalf("VerifyDigest failed (regenerate with farigen): %v", err)
	}
	if got := PolicySourceSHA256(); len(got) != 64 {
		t.Fatalf("unexpected PolicySourceSHA256 %q", got)
	}
}

// TestZeroProviderOrRuntimeDeps structurally proves that production files in
// internal/turnloop/collective cannot make external LLM/provider/network calls
// and introduce zero circular runtime dependencies.
func TestZeroProviderOrRuntimeDeps(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Clean(name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(p, "github.com/WillBeebe/nectere/v2/v2") &&
				p != "github.com/WillBeebe/nectere/v2/internal/turnloop/contract" &&
				p != "github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria" {
				t.Fatalf("%s must only depend on stdlib + turnloop/contract + cogitamus/startermemoria, found %q", name, p)
			}
			for _, forbidden := range []string{"net", "net/http", "modernc.org/sqlite", "unsafe", "C"} {
				if p == forbidden || strings.HasPrefix(p, forbidden+"/") {
					t.Fatalf("%s must not import %q (zero external provider/network calls)", name, p)
				}
			}
		}
	}
}

func TestFariCollectivePolicyDecisionsAndDamping(t *testing.T) {
	// Workforce mode checks.
	if res, err := CollectivePolicyWorkforceMode(CollectivePolicyWorkforceModeInput{
		HasReady: true, HasOpenings: true, HasFit: true,
	}); err != nil || res.Ruling != "grant" || res.Value != "expand" {
		t.Fatalf("expected expand, got (%+v, %v)", res, err)
	}
	if res, err := CollectivePolicyWorkforceMode(CollectivePolicyWorkforceModeInput{
		SerialFrontier: true,
	}); err != nil || res.Ruling != "grant" || res.Value != "serial_restraint" {
		t.Fatalf("expected serial_restraint, got (%+v, %v)", res, err)
	}
	if res, err := CollectivePolicyWorkforceMode(CollectivePolicyWorkforceModeInput{
		HasReady: true, HasOpenings: true, HasFit: false,
	}); err != nil || res.Ruling != "grant" || res.Value != "blocked" {
		t.Fatalf("expected blocked when zero fit, got (%+v, %v)", res, err)
	}
	if res, err := CollectivePolicyWorkforceMode(CollectivePolicyWorkforceModeInput{
		OverTarget: true,
	}); err != nil || res.Ruling != "grant" || res.Value != "contract" {
		t.Fatalf("expected contract when over_target, got (%+v, %v)", res, err)
	}
	if res, err := CollectivePolicyWorkforceMode(CollectivePolicyWorkforceModeInput{
		OverTarget: true, HasReady: true, HasOpenings: true, HasFit: true, PoolBlocked: true,
	}); err != nil || res.Ruling != "grant" || res.Value != "contract" {
		t.Fatalf("over_target must take precedence over expand/blocked, got (%+v, %v)", res, err)
	}

	// Resource disposition partial fit -> blocked_partial (Fixture 1d).
	if res, err := CollectivePolicyResourceDisposition(CollectivePolicyResourceDispositionInput{
		HasDemand: true, PartialFit: true,
	}); err != nil || res.Value != "blocked_partial" {
		t.Fatalf("expected blocked_partial, got (%+v, %v)", res, err)
	}

	// Progress missing evidence -> unknown (never act).
	if res, err := CollectivePolicyProgressDisposition(CollectivePolicyProgressDispositionInput{
		MissingEvidence: true,
	}); err != nil || res.Value != "unknown" {
		t.Fatalf("expected unknown on missing evidence, got (%+v, %v)", res, err)
	}

	// Model pin protection never overridden.
	if res, err := CollectivePolicyModelDisposition(CollectivePolicyModelDispositionInput{
		PinProtected: true, SmallerFeasible: true, TightBudgetOrQuota: true,
	}); err != nil || res.Value != "pin_keep" {
		t.Fatalf("expected pin_keep, got (%+v, %v)", res, err)
	}

	// Cooperation never yields when expanding workers on same group.
	if res, err := CollectivePolicyCooperationDisposition(CollectivePolicyCooperationDispositionInput{
		BlockedSiblings: true, HasSafeYield: true, ExpandingWorkers: true,
	}); err != nil || res.Value != "keep" {
		t.Fatalf("expected keep when expanding workers, got (%+v, %v)", res, err)
	}

	// Completion settlement restricted to coordinator and non-degraded.
	if res, err := CollectivePolicyCompletionDisposition(CollectivePolicyCompletionDispositionInput{
		AllWorkDone: true, ActorRole: "coordinator", FallbackOrUnknown: false,
	}); err != nil || res.Value != "propose_settlement" {
		t.Fatalf("expected propose_settlement for coordinator, got (%+v, %v)", res, err)
	}
	if res, err := CollectivePolicyCompletionDisposition(CollectivePolicyCompletionDispositionInput{
		AllWorkDone: true, ActorRole: "coordinator", FallbackOrUnknown: true,
	}); err != nil || res.Value != "defer_degraded" {
		t.Fatalf("expected defer_degraded when degraded, got (%+v, %v)", res, err)
	}
	if res, err := CollectivePolicyCompletionDisposition(CollectivePolicyCompletionDispositionInput{
		AllWorkDone: true, ActorRole: "worker", FallbackOrUnknown: false,
	}); err != nil || res.Value != "authority_exceeded" {
		t.Fatalf("expected authority_exceeded for worker, got (%+v, %v)", res, err)
	}

	// Damping guard dampens opposite or repeated direction when state unchanged,
	// but NEVER dampens when material_change is true.
	for _, pair := range [][2]string{
		{"expand", "contract"},
		{"contract", "expand"},
		{"expand", "yield"},
		{"yield", "expand"},
		{"expand", "expand"},
		{"contract", "contract"},
		{"yield", "yield"},
	} {
		if res, err := CollectivePolicyDampingGuard(CollectivePolicyDampingGuardInput{
			PrevDirection: pair[0], NextDirection: pair[1], MaterialChange: false,
		}); err != nil || res.Ruling != "deny" {
			t.Fatalf("expected deny for unchanged %v, got (%+v, %v)", pair, res, err)
		}
		if res, err := CollectivePolicyDampingGuard(CollectivePolicyDampingGuardInput{
			PrevDirection: pair[0], NextDirection: pair[1], MaterialChange: true,
		}); err != nil || res.Ruling != "grant" {
			t.Fatalf("expected grant on material change %v, got (%+v, %v)", pair, res, err)
		}
	}
}
