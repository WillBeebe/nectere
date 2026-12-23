package cipolicy

import "testing"

func TestResolveBundlePolicy(t *testing.T) {
	necterePol, err := ResolveBundlePolicy(BundleHostHostNectere)
	if err != nil {
		t.Fatal(err)
	}
	if !necterePol.NeedsSidecarRunner() || necterePol.NeedsBinDagRunner() || necterePol.ChecksFlatAgents() {
		t.Fatalf("unexpected HostNectere policy: %+v", necterePol)
	}

	codexPol, err := ResolveBundlePolicy(BundleHostHostCodex)
	if err != nil {
		t.Fatal(err)
	}
	if !codexPol.ChecksCodexHooks() || !codexPol.ChecksFlatAgents() || !codexPol.AgentToml() {
		t.Fatalf("unexpected HostCodex policy: %+v", codexPol)
	}

	if _, err := ResolveBundlePolicy(BundleHost(99)); err == nil {
		t.Fatal("expected error for invalid BundleHost tag")
	}
}

func TestResolveCommandPolicy(t *testing.T) {
	dagPol, err := ResolveCommandPolicy(CommandRoleRoleDagRunner)
	if err != nil {
		t.Fatal(err)
	}
	if dagPol.ModuleKind() != ModuleKindModNectereV2 || !dagPol.NeedsPinnedDeps() || dagPol.NeedsExternalRev() {
		t.Fatalf("unexpected RoleDagRunner policy: %+v", dagPol)
	}

	extPol, err := ResolveCommandPolicy(CommandRoleRoleExternal)
	if err != nil {
		t.Fatal(err)
	}
	if extPol.ModuleKind() != ModuleKindModNectereExt || extPol.NeedsPinnedDeps() || !extPol.NeedsExternalRev() {
		t.Fatalf("unexpected RoleExternal policy: %+v", extPol)
	}
}

func TestCodexSvgAndTimingDecisions(t *testing.T) {
	in, err := NewCodexInstallInput(false, MarketplaceStateMarketConflict)
	if err != nil {
		t.Fatal(err)
	}
	act, err := ResolveCodexInstall(in)
	if err != nil || act != CodexInstallActionActionRejectConflict {
		t.Fatalf("got (%v, %v), want ActionRejectConflict", act, err)
	}

	svgIn, err := NewSvgCheckInput(true, false, false, false, false)
	if err != nil {
		t.Fatal(err)
	}
	svgOut, err := JudgeSvgBanner(svgIn)
	if err != nil || svgOut != SvgBannerStatusSvgValid {
		t.Fatalf("got (%v, %v), want SvgValid", svgOut, err)
	}

	tm, err := ResolveTimingMode(TimingModeTimingBoth)
	if err != nil || !tm.RunNonRace() || !tm.RunRace() {
		t.Fatalf("unexpected TimingBoth plan: %+v, err=%v", tm, err)
	}
}
