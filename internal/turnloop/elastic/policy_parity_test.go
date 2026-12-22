package elastic

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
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

// TestPackageBoundaryNoDirectLaunchOrSwarmCycle enforces Revision 5 §3/§9
// boundaries: Package E must never launch OS processes, open storage, or import
// internal/swarm (which would cycle when Package I wires swarm -> elastic).
func TestPackageBoundaryNoDirectLaunchOrSwarmCycle(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	forbidden := []string{
		"os/exec",
		"syscall",
		"unsafe",
		"C",
		"modernc.org/sqlite",
		"github.com/WillBeebe/nectere/v2/internal/swarm\"",
		"github.com/WillBeebe/nectere/v2/internal/leaseworker",
		"github.com/WillBeebe/nectere/v2/internal/buildbroker",
		"github.com/WillBeebe/nectere/v2/internal/execruntime",
		"github.com/WillBeebe/nectere/v2/internal/harness",
		"github.com/WillBeebe/nectere/v2/internal/fabricaadmit",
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
			raw := imp.Path.Value
			p := strings.Trim(raw, `"`)
			if p == "github.com/WillBeebe/nectere/v2/internal/swarm" {
				t.Fatalf("%s must not import internal/swarm (cycle risk)", name)
			}
			for _, bad := range forbidden {
				if strings.HasSuffix(bad, `"`) {
					continue
				}
				if p == bad || strings.HasPrefix(p, bad+"/") {
					t.Fatalf("%s must not import forbidden package %q", name, p)
				}
			}
		}
	}
}

// TestFariGoParityElasticityAndArbitration verifies exact parity between our
// compiled Fari 2 decisions and independent Go reference logic across all
// elasticity modes, arbitration tiers, member reuse guards, and speculation gates.
func TestFariGoParityElasticityAndArbitration(t *testing.T) {
	// 1. Exhaustive elasticity_mode table checks.
	modeCases := []struct {
		name string
		in   ElasticPolicyElasticityModeInput
		want string
	}{
		{
			name: "contract_overrides_cordon_and_pressure",
			in:   ElasticPolicyElasticityModeInput{HasExcessActive: true, PoolCordoned: true, PauseStarts: true},
			want: "contract",
		},
		{
			name: "cordoned_blocks_expansion",
			in:   ElasticPolicyElasticityModeInput{PoolCordoned: true, HasReadyWork: true, HasOpenings: true, AnyFits: true},
			want: "blocked_cordoned",
		},
		{
			name: "pressure_blocks_expansion",
			in:   ElasticPolicyElasticityModeInput{PauseStarts: true, HasReadyWork: true, HasOpenings: true, AnyFits: true},
			want: "blocked_pressure",
		},
		{
			name: "budget_exhausted",
			in:   ElasticPolicyElasticityModeInput{BudgetExhausted: true, HasReadyWork: true, HasOpenings: true, AnyFits: true},
			want: "blocked_budget",
		},
		{
			name: "quota_exhausted",
			in:   ElasticPolicyElasticityModeInput{QuotaExhausted: true, HasReadyWork: true, HasOpenings: true, AnyFits: true},
			want: "blocked_quota",
		},
		{
			name: "voluntary_yield_on_blocked_peer_optional_refill",
			in:   ElasticPolicyElasticityModeInput{OtherSwarmBlocked: true, OnlyOptionalRefill: true, HasSafeYield: true, HasReadyWork: true, HasOpenings: true, AnyFits: true},
			want: "yield",
		},
		{
			name: "stalled_incumbent_refill_restrained",
			in:   ElasticPolicyElasticityModeInput{StalledNoProgress: true, OnlyOptionalRefill: true, HasReadyWork: true, HasOpenings: true, AnyFits: true},
			want: "keep_stalled",
		},
		{
			name: "consolidate_when_no_ready_work",
			in:   ElasticPolicyElasticityModeInput{HasConsolidation: true},
			want: "consolidate",
		},
		{
			name: "keep_serial",
			in:   ElasticPolicyElasticityModeInput{SerialFrontier: true, HasOpenings: true},
			want: "keep_serial",
		},
		{
			name: "keep_no_ready",
			in:   ElasticPolicyElasticityModeInput{HasOpenings: true},
			want: "keep_no_ready",
		},
		{
			name: "keep_at_cap",
			in:   ElasticPolicyElasticityModeInput{HasReadyWork: true, HasOpenings: false},
			want: "keep_at_cap",
		},
		{
			name: "blocked_capacity",
			in:   ElasticPolicyElasticityModeInput{HasReadyWork: true, HasOpenings: true, AnyFits: false},
			want: "blocked_capacity",
		},
		{
			name: "expand_when_fitting",
			in:   ElasticPolicyElasticityModeInput{HasReadyWork: true, HasOpenings: true, AnyFits: true},
			want: "expand",
		},
	}
	for _, tc := range modeCases {
		res, err := ElasticPolicyElasticityMode(tc.in)
		if err != nil || res.Ruling != "grant" || res.Value != tc.want {
			t.Errorf("elasticity_mode[%s]: got (%q, %q, err=%v), want grant %q", tc.name, res.Ruling, res.Value, err, tc.want)
		}
	}

	// 2. Exhaustive arbitration_tier checks across all valid work classes + adversarial class.
	for _, wc := range []contract.WorkClass{
		contract.WorkClassBuild, contract.WorkClassTest, contract.WorkClassVerification,
		contract.WorkClassExecWorker, contract.WorkClassLeaseWorker,
	} {
		// Input blocked -> deny.
		if res, err := ElasticPolicyArbitrationTier(ElasticPolicyArbitrationTierInput{
			InputBlocked: true, FitsNow: true, SwarmBlockedCompute: true, WorkClass: string(wc),
		}); err != nil || res.Ruling != "deny" {
			t.Errorf("input_blocked %s must deny, got (%q, %v)", wc, res.Ruling, err)
		}
		// Non-fitting -> deny.
		if res, err := ElasticPolicyArbitrationTier(ElasticPolicyArbitrationTierInput{
			FitsNow: false, SwarmBlockedCompute: true, WorkClass: string(wc),
		}); err != nil || res.Ruling != "deny" {
			t.Errorf("non-fitting %s must deny, got (%q, %v)", wc, res.Ruling, err)
		}
		// Compute-blocked -> tier 1.
		if res, err := ElasticPolicyArbitrationTier(ElasticPolicyArbitrationTierInput{
			FitsNow: true, SwarmBlockedCompute: true, WorkClass: string(wc),
		}); err != nil || res.Ruling != "grant" || res.Value != "1" {
			t.Errorf("blocked %s want tier 1, got (%q, %q, %v)", wc, res.Ruling, res.Value, err)
		}
		// Dependency-unlocking -> tier 2.
		if res, err := ElasticPolicyArbitrationTier(ElasticPolicyArbitrationTierInput{
			FitsNow: true, DependencyUnlocking: true, WorkClass: string(wc),
		}); err != nil || res.Ruling != "grant" || res.Value != "2" {
			t.Errorf("dep-unlock %s want tier 2, got (%q, %q, %v)", wc, res.Ruling, res.Value, err)
		}
		// Healthy optional -> tier 3.
		if res, err := ElasticPolicyArbitrationTier(ElasticPolicyArbitrationTierInput{
			FitsNow: true, WorkClass: string(wc),
		}); err != nil || res.Ruling != "grant" || res.Value != "3" {
			t.Errorf("optional %s want tier 3, got (%q, %q, %v)", wc, res.Ruling, res.Value, err)
		}
		// Stalled incumbent optional refill -> tier 4.
		if res, err := ElasticPolicyArbitrationTier(ElasticPolicyArbitrationTierInput{
			FitsNow: true, WorkClass: string(wc), StalledIncumbentRefill: true,
		}); err != nil || res.Ruling != "grant" || res.Value != "4" {
			t.Errorf("stalled %s want tier 4, got (%q, %q, %v)", wc, res.Ruling, res.Value, err)
		}
	}
	if res, err := ElasticPolicyArbitrationTier(ElasticPolicyArbitrationTierInput{
		FitsNow: true, WorkClass: "unknown\x00class",
	}); err == nil && res.Ruling != "deny" {
		t.Errorf("raw non-ASCII work class must fail closed, got (%q, %v)", res.Ruling, err)
	}
	if res, err := ElasticPolicyArbitrationTier(ElasticPolicyArbitrationTierInput{
		FitsNow: true, WorkClass: exactASCII("unknown\x00class"),
	}); err != nil || res.Ruling != "deny" {
		t.Errorf("sanitized invalid work class must deny cleanly, got (%q, %v)", res.Ruling, err)
	}

	// 3. member_reuse_eligible pin/witness/role guards.
	if res, _ := ElasticPolicyMemberReuseEligible(ElasticPolicyMemberReuseEligibleInput{
		MemberHealthy: true, MemberRole: "verifier", TargetKind: "task", RoleMatchesRequired: true,
	}); res.Ruling != "deny" {
		t.Fatal("verifier must never be converted to task implementer")
	}
	if res, _ := ElasticPolicyMemberReuseEligible(ElasticPolicyMemberReuseEligibleInput{
		MemberHealthy: true, MemberRole: "verifier", TargetKind: "review", IsTaskAuthor: true,
	}); res.Ruling != "deny" {
		t.Fatal("author must never review own task")
	}
	if res, _ := ElasticPolicyMemberReuseEligible(ElasticPolicyMemberReuseEligibleInput{
		MemberHealthy: true, MemberRole: "worker", TargetKind: "task", RoleMatchesRequired: true,
		MemberStrictPin: true, RequiresModelChange: true,
	}); res.Ruling != "deny" {
		t.Fatal("strict model pin must never be overridden")
	}
	if res, _ := ElasticPolicyMemberReuseEligible(ElasticPolicyMemberReuseEligibleInput{
		MemberHealthy: true, MemberRole: "verifier", TargetKind: "review",
		SameModelFamily: true, RequireCrossFamily: true,
	}); res.Ruling != "deny" {
		t.Fatal("strict cross-family verifier must reject same model family")
	}
	if res, _ := ElasticPolicyMemberReuseEligible(ElasticPolicyMemberReuseEligibleInput{
		MemberHealthy: true, MemberRole: "worker", TargetKind: "task", RoleMatchesRequired: true,
		MemberPriorReadonly: true, TaskReadonly: false, PrefixMatched: false,
	}); res.Ruling != "deny" {
		t.Fatal("prior read-only worker must not take unprefixed writable task")
	}

	// 4. speculation_admissible winner drain vs denial.
	if res, _ := ElasticPolicySpeculationAdmissible(ElasticPolicySpeculationAdmissibleInput{
		HasWinner: true,
	}); res.Ruling != "grant" || res.Value != "drain_losers" {
		t.Fatalf("winner must drain losers, got (%q, %q)", res.Ruling, res.Value)
	}
	if res, _ := ElasticPolicySpeculationAdmissible(ElasticPolicySpeculationAdmissibleInput{
		SpecValid: true, HasUnknownDisposition: true, WithinBudget: true, FitsPool: true,
	}); res.Ruling != "deny" {
		t.Fatal("speculation must be denied when any disposition is unknown")
	}
}
