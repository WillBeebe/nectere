package contract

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

func TestZeroInternalDepsInProductionCode(t *testing.T) {
	allowedInternalSubpkgs := map[string]bool{
		"github.com/WillBeebe/nectere/v2/internal/turnloop/contract/internal/resw5": true,
		"github.com/WillBeebe/nectere/v2/internal/turnloop/contract/internal/decw5": true,
	}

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
			if strings.HasPrefix(p, "github.com/WillBeebe/nectere/v2") && !allowedInternalSubpkgs[p] {
				t.Fatalf("%s must remain a leaf package with zero internal nectere deps (except private resw5/decw5 Fari subpackages), found %q", name, p)
			}
			if strings.Contains(p, "modernc.org/sqlite") || p == "unsafe" || p == "C" {
				t.Fatalf("%s must not import %q", name, p)
			}
		}
	}

	for _, subDir := range []string{
		filepath.Join("internal", "resw5"),
		filepath.Join("internal", "decw5"),
	} {
		subEntries, err := os.ReadDir(subDir)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", subDir, err)
		}
		goFileCount := 0
		for _, entry := range subEntries {
			name := entry.Name()
			if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			goFileCount++
			fullPath := filepath.Join(subDir, name)
			f, err := parser.ParseFile(fset, filepath.Clean(fullPath), nil, parser.ImportsOnly)
			if err != nil {
				t.Fatalf("parse %s: %v", fullPath, err)
			}
			for _, imp := range f.Imports {
				p := strings.Trim(imp.Path.Value, `"`)
				if strings.Contains(p, ".") || p == "unsafe" || p == "C" || strings.HasPrefix(p, "github.com/WillBeebe/nectere/v2") || strings.HasPrefix(p, "nectere") {
					t.Fatalf("%s must import Go stdlib only (no '.', unsafe, C, or nectere prefix), found %q", fullPath, p)
				}
			}
		}
		if goFileCount == 0 {
			t.Fatalf("expected at least one non-test .go file in %s", subDir)
		}
	}
}

func TestVocabularyDigestAndVersionCompatibility(t *testing.T) {
	d1 := VocabularyDigest()
	d2 := VocabularyDigest()
	if d1 == "" || len(d1) != 64 || d1 != d2 {
		t.Fatalf("non-deterministic or malformed vocabulary digest: %q vs %q", d1, d2)
	}
	if err := CheckVersionCompatibility(SchemaVersion, VocabularyVersion, d1, true); err != nil {
		t.Fatalf("valid versions rejected: %v", err)
	}
	if err := CheckVersionCompatibility(SchemaVersion, VocabularyVersion, "", false); err != nil {
		t.Fatalf("optional digest rejected: %v", err)
	}
	if err := CheckVersionCompatibility(SchemaVersion, VocabularyVersion, "", true); err == nil {
		t.Fatal("missing required digest should fail")
	}
	if err := CheckVersionCompatibility("nectere/turnloop-contract/v99", VocabularyVersion, d1, true); err == nil {
		t.Fatal("mismatched schema should fail")
	}
	if err := CheckVersionCompatibility(SchemaVersion, "nectere/turnloop-fari/v99", d1, true); err == nil {
		t.Fatal("mismatched vocabulary version should fail")
	}
	if err := CheckVersionCompatibility(SchemaVersion, VocabularyVersion, strings.Repeat("0", 64), true); err == nil {
		t.Fatal("mismatched vocabulary digest should fail")
	}
}

func adversarialStrings() []string {
	return []string{
		"",
		" ",
		"\t",
		"WORKFORCE",
		"act ",
		" act",
		"unknown_item",
		"expand\x00",
		"expand\n",
		"\xff\xfe",
		strings.Repeat("a", MaxFariTextBytes),
		strings.Repeat("a", MaxFariTextBytes+1),
	}
}

func TestFariParityVocabulariesAndAdversarialInputs(t *testing.T) {
	for _, d := range AllDimensions() {
		if !d.Valid() {
			t.Errorf("dimension %q should be valid", d)
		}
	}
	for _, s := range AllDispositionStatuses() {
		if !s.Valid() {
			t.Errorf("disposition %q should be valid", s)
		}
	}
	for _, a := range AllActionKinds() {
		if !a.Valid() {
			t.Errorf("action %q should be valid", a)
		}
		rank, err := a.PhaseRank()
		if err != nil || rank < 1 || rank > 7 {
			t.Errorf("action %q invalid phase rank: rank=%d err=%v", a, rank, err)
		}
	}
	for _, r := range AllReasonCodes() {
		if !r.Valid() {
			t.Errorf("reason %q should be valid", r)
		}
	}
	for _, bad := range adversarialStrings() {
		if Dimension(bad).Valid() {
			t.Errorf("adversarial dimension %q accepted", bad)
		}
		if DispositionStatus(bad).Valid() {
			t.Errorf("adversarial disposition %q accepted", bad)
		}
		if ActionKind(bad).Valid() {
			t.Errorf("adversarial action %q accepted", bad)
		}
		if ReasonCode(bad).Valid() {
			t.Errorf("adversarial reason %q accepted", bad)
		}
		if PriorityBand(bad).Valid() {
			t.Errorf("adversarial priority band %q accepted", bad)
		}
	}
}

func TestFariActionAuthorityAndPairCompatibility(t *testing.T) {
	// Active lease rewrite is ALWAYS denied regardless of role or budget.
	if _, err := CheckActionAuthority(ActionSplitTask, RoleCoordinator, true, true, true); err == nil {
		t.Fatal("active lease rewrite must be denied")
	}
	// Coordinator within budget and scope can auto-apply expand.
	mode, err := CheckActionAuthority(ActionExpand, RoleCoordinator, true, true, false)
	if err != nil || mode != AuthorityAutoApply {
		t.Fatalf("coordinator auto_apply failed: mode=%q err=%v", mode, err)
	}
	// Coordinator over budget or scope downgrades to proposal_only.
	mode, err = CheckActionAuthority(ActionExpand, RoleCoordinator, false, true, false)
	if err != nil || mode != AuthorityProposalOnly {
		t.Fatalf("coordinator over-budget should be proposal_only: mode=%q err=%v", mode, err)
	}
	// Worker recommendations never self-authorize.
	mode, err = CheckActionAuthority(ActionExpand, RoleWorker, true, true, false)
	if err != nil || mode != AuthorityProposalOnly {
		t.Fatalf("worker action should be proposal_only: mode=%q err=%v", mode, err)
	}
	// Settlement is proposal_only for coordinator and denied for worker.
	mode, err = CheckActionAuthority(ActionProposeSettlement, RoleCoordinator, true, true, false)
	if err != nil || mode != AuthorityProposalOnly {
		t.Fatalf("coordinator propose_settlement should be proposal_only: mode=%q err=%v", mode, err)
	}
	if _, err := CheckActionAuthority(ActionProposeSettlement, RoleWorker, true, true, false); err == nil {
		t.Fatal("worker propose_settlement must be denied")
	}

	// Incompatible pairs on same subject.
	badPairs := [][2]ActionKind{
		{ActionExpand, ActionContract},
		{ActionContract, ActionExpand},
		{ActionExpand, ActionYield},
		{ActionAssignMember, ActionRetireMember},
		{ActionWakeMember, ActionRetireMember},
		{ActionTaperModel, ActionEscalateModel},
		{ActionSplitTask, ActionMergeTasks},
	}
	for _, pair := range badPairs {
		if err := CheckActionPairCompatible(pair[0], pair[1]); err == nil {
			t.Errorf("pair (%s, %s) should be incompatible", pair[0], pair[1])
		}
	}
	// Orthogonal compatible actions.
	goodPairs := [][2]ActionKind{
		{ActionExpand, ActionStartVerification},
		{ActionExpand, ActionSplitTask},
		{ActionWakeMember, ActionExpand},
		{ActionStartVerification, ActionSplitTask},
	}
	for _, pair := range goodPairs {
		if err := CheckActionPairCompatible(pair[0], pair[1]); err != nil {
			t.Errorf("pair (%s, %s) should be compatible: %v", pair[0], pair[1], err)
		}
	}
}

func TestFariCallerAuthorityMatrixAndEnforcement(t *testing.T) {
	// Only supervisor can consume_start, report_scope_state, close_hold.
	for _, caller := range []CallerKind{CallerRunner, CallerPoolOwner, CallerObserver, CallerOptimizer, CallerMemoria} {
		for _, op := range []AuthorityOperation{OpConsumeStart, OpReportScopeState, OpCloseHold} {
			if err := CheckCallerAuthority(caller, op); err == nil {
				t.Errorf("caller %q must not be allowed %q", caller, op)
			}
		}
	}
	for _, op := range []AuthorityOperation{OpConsumeStart, OpReportScopeState, OpCloseHold, OpReadStatus} {
		if err := CheckCallerAuthority(CallerSupervisor, op); err != nil {
			t.Errorf("supervisor should be allowed %q: %v", op, err)
		}
	}

	// Observer, optimizer, and memoria can NEVER submit, admit, or commit grants.
	for _, caller := range []CallerKind{CallerObserver, CallerOptimizer, CallerMemoria} {
		for _, op := range []AuthorityOperation{OpSubmit, OpAdmit, OpCommitGrant, OpReleaseFabrica, OpPublishDemand} {
			if err := CheckCallerAuthority(caller, op); err == nil {
				t.Errorf("caller %q must not be allowed %q", caller, op)
			}
		}
		if err := CheckCallerAuthority(caller, OpReadStatus); err != nil {
			t.Errorf("caller %q should be allowed read_status: %v", caller, err)
		}
	}
	if err := CheckCallerAuthority(CallerOptimizer, OpRecommend); err != nil {
		t.Errorf("optimizer should be allowed recommend: %v", err)
	}
	if err := CheckCallerAuthority(CallerMemoria, OpAdvise); err != nil {
		t.Errorf("memoria should be allowed advise: %v", err)
	}

	// Enforcement fail-closed check on non-Linux.
	if err := CheckEnforcementAllowed(EnforcementCgroupV2SystemdBwrap, "linux", false); err != nil {
		t.Errorf("linux cgroup v2 should be allowed: %v", err)
	}
	if err := CheckEnforcementAllowed(EnforcementCgroupV2SystemdBwrap, "darwin", false); err == nil {
		t.Error("cgroup_v2 on darwin must fail closed")
	}
	if err := CheckEnforcementAllowed(EnforcementProcessGroupBounded, "darwin", false); err == nil {
		t.Error("process_group_bounded on darwin without opt-in must fail closed")
	}
	if err := CheckEnforcementAllowed(EnforcementProcessGroupBounded, "darwin", true); err != nil {
		t.Errorf("process_group_bounded with explicit opt-in should succeed: %v", err)
	}
}
