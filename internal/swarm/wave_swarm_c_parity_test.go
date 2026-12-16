package swarm

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm/routing"
)

const waveSwarmCOraclePath = "testdata/wave_swarm_c_oracle.json"

// --- Verbatim second oracles (pre-port Go bodies) ---

func origIsTrivialReadOnlyScoutMemberOrTask(mem *MemberRecord, rec *TaskRecord) bool {
	if mem != nil && strings.EqualFold(strings.TrimSpace(mem.Agent), "micro-shard-scout") {
		return true
	}
	if rec != nil && rec.ReadOnly {
		tier := strings.TrimSpace(rec.CostTier)
		if tier == "" || strings.EqualFold(tier, CostTierTrivial) {
			return true
		}
		if mem != nil && EffectiveQuotaClass(mem.QuotaClass, mem.Role) == QuotaClassTrivial {
			return true
		}
	}
	return false
}

func origAnnealMinRank(costTier string) int {
	minRank := CostTierRank(costTier)
	if minRank == 3 {
		return 2
	}
	return minRank
}

func origIsComposerModelID(s string) bool {
	low := strings.ToLower(strings.TrimSpace(s))
	return low == "composer" || strings.HasPrefix(low, "composer-")
}

func origIsMemberHardPinnedFromTaper(mem *MemberRecord) bool {
	return mem != nil && mem.ExplicitModelPin && !mem.AllowSpillover
}

func origIsMemberProtectedFromStartTaper(mem *MemberRecord) bool {
	if mem == nil || mem.State == MemberStateKilled {
		return true
	}
	if mem.Name == RoleCoordinator || mem.Role == RoleCoordinator || mem.Role == RoleVerifier || UsesVerifierReserve(mem.QuotaClass, mem.Role) {
		return true
	}
	if mem.Transport == TransportExec ||
		EffectiveQuotaClass(mem.QuotaClass, mem.Role) == QuotaClassZeroToken ||
		activeconvIsExecConvIDForTest(mem.ConversationID) {
		return true
	}
	return false
}

func origIsMemberProtectedFromTaper(mem *MemberRecord, pol DynamicModelPolicy) bool {
	if origIsMemberProtectedFromStartTaper(mem) {
		return true
	}
	if isComlinkMember(mem) {
		return !pol.ParentMidTaskComlinkEnabled
	}
	return false
}

func origDefaultTreatmentPctForMode(mode string) int {
	if origNormalizeTaperMode(mode) == TaperModeActive {
		return DefaultTaperActiveTreatmentPct
	}
	return DefaultTaperTreatmentPct
}

func origNormalizeTaperMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case TaperModeOff, "disabled", "none", "false", "0":
		return TaperModeOff
	case TaperModeShadow, "dry_run", "dry-run", "observe", "default":
		return TaperModeShadow
	case TaperModeAB:
		return TaperModeAB
	case TaperModeActive, "on", "enabled", "enable", "live", "enforce", "true", "1":
		return TaperModeActive
	default:
		return ""
	}
}

func origRemoteProgressRunnableForTaper(snap RemoteTaskProgressSnapshot) bool {
	if snap.Killed || snap.ReportingWork || snap.WaitingStepCount > 0 {
		return false
	}
	if st := strings.ToUpper(strings.TrimSpace(snap.Status)); st != "" && !strings.Contains(st, "RUNNING") {
		return false
	}
	return true
}

// --- Golden oracle schema ---

type waveSwarmCOracleFixture struct {
	Version              int                            `json:"version"`
	TrivialScout         []trivialScoutOracleCase       `json:"trivial_scout"`
	AnnealMinRank        []annealMinRankOracleCase      `json:"anneal_min_rank"`
	ComposerModelID      []composerModelOracleCase      `json:"composer_model_id"`
	HardPinned           []hardPinnedOracleCase         `json:"hard_pinned"`
	StartProtected       []startProtectedOracleCase     `json:"start_protected"`
	MidProtected         []midProtectedOracleCase       `json:"mid_protected"`
	DefaultTreatmentPct []defaultTreatmentPctCase    `json:"default_treatment_pct"`
	NormalizeTaperMode  []normalizeTaperModeCase     `json:"normalize_taper_mode"`
	RemoteRunnable      []remoteRunnableOracleCase   `json:"remote_runnable"`
}

type trivialScoutOracleCase struct {
	MemNil      bool   `json:"mem_nil"`
	Agent       string `json:"agent"`
	MemQC       string `json:"mem_qc"`
	MemRole     string `json:"mem_role"`
	RecNil      bool   `json:"rec_nil"`
	RecReadOnly bool   `json:"rec_read_only"`
	RecCostTier string `json:"rec_cost_tier"`
	Want        bool   `json:"want"`
}

type annealMinRankOracleCase struct {
	CostTier string `json:"cost_tier"`
	Want     int    `json:"want"`
}

type composerModelOracleCase struct {
	Input string `json:"input"`
	Want  bool   `json:"want"`
}

type hardPinnedOracleCase struct {
	MemNil   bool `json:"mem_nil"`
	Explicit bool `json:"explicit"`
	Spill    bool `json:"spill"`
	Want     bool `json:"want"`
}

type startProtectedOracleCase struct {
	MemNil    bool   `json:"mem_nil"`
	State     string `json:"state"`
	Name      string `json:"name"`
	Role      string `json:"role"`
	QC        string `json:"qc"`
	Transport string `json:"transport"`
	ConvID    string `json:"conv_id"`
	Want      bool   `json:"want"`
}

type midProtectedOracleCase struct {
	StartProtected startProtectedOracleCase `json:"start"`
	HostKind       string                   `json:"host_kind"`
	HostID         string                   `json:"host_id"`
	ParentMid      bool                     `json:"parent_mid"`
	Want           bool                     `json:"want"`
}

type defaultTreatmentPctCase struct {
	Mode string `json:"mode"`
	Want int    `json:"want"`
}

type normalizeTaperModeCase struct {
	Raw  string `json:"raw"`
	Want string `json:"want"`
}

type remoteRunnableOracleCase struct {
	Killed        bool   `json:"killed"`
	ReportingWork bool   `json:"reporting_work"`
	WaitingSteps  int    `json:"waiting_steps"`
	Status        string `json:"status"`
	Want          bool   `json:"want"`
}

func buildWaveSwarmCOracleFixture() waveSwarmCOracleFixture {
	f := waveSwarmCOracleFixture{Version: 1}

	// 1. TrivialScout
	agents := []string{
		"", "micro-shard-scout", " MICRO-SHARD-SCOUT ", "  micro-shard-scout  ",
		"micro-shard-scout-", "micro-shard-scout\xff", "micro-ſhard-scout", "worker",
	}
	tiers := []string{"", "trivial", "TRIVIAL", "trivial\xff", "standard", "complex", "critical"}
	qcs := []string{"", QuotaClassTrivial, QuotaClassZeroToken, QuotaClassVerifier}
	for _, memNil := range []bool{false, true} {
		for _, ag := range agents {
			for _, qc := range qcs {
				for _, recNil := range []bool{false, true} {
					for _, ro := range []bool{false, true} {
						for _, tier := range tiers {
							var mem *MemberRecord
							if !memNil {
								mem = &MemberRecord{Agent: ag, QuotaClass: qc, Role: RoleWorker}
							}
							var rec *TaskRecord
							if !recNil {
								rec = &TaskRecord{ReadOnly: ro, CostTier: tier}
							}
							f.TrivialScout = append(f.TrivialScout, trivialScoutOracleCase{
								MemNil:      memNil,
								Agent:       ag,
								MemQC:       qc,
								MemRole:     RoleWorker,
								RecNil:      recNil,
								RecReadOnly: ro,
								RecCostTier: tier,
								Want:        isTrivialReadOnlyScoutMemberOrTask(mem, rec),
							})
						}
					}
				}
			}
		}
	}
	longA := strings.Repeat("a", 2100)
	for _, tc := range []struct {
		mem *MemberRecord
		rec *TaskRecord
	}{
		{&MemberRecord{Agent: longA, QuotaClass: QuotaClassTrivial, Role: RoleWorker}, &TaskRecord{ReadOnly: true, CostTier: "standard"}},
		{&MemberRecord{Agent: "worker", QuotaClass: longA, Role: RoleWorker}, &TaskRecord{ReadOnly: true, CostTier: "standard"}},
		{&MemberRecord{Agent: "worker", QuotaClass: QuotaClassTrivial, Role: RoleWorker}, &TaskRecord{ReadOnly: true, CostTier: longA}},
		{&MemberRecord{Agent: longA, QuotaClass: QuotaClassStandard, Role: RoleVerifier}, &TaskRecord{ReadOnly: true, CostTier: "standard"}},
	} {
		f.TrivialScout = append(f.TrivialScout, trivialScoutOracleCase{
			Agent:       tc.mem.Agent,
			MemQC:       tc.mem.QuotaClass,
			MemRole:     tc.mem.Role,
			RecReadOnly: tc.rec.ReadOnly,
			RecCostTier: tc.rec.CostTier,
			Want:        isTrivialReadOnlyScoutMemberOrTask(tc.mem, tc.rec),
		})
	}

	// 2. AnnealMinRank
	for _, tier := range []string{
		"", "trivial", "standard", "complex", "critical", "unknown",
		"TRIVIAL", "COMPLEX", "  complex  ", "complex\xff", strings.Repeat("a", 2100),
	} {
		f.AnnealMinRank = append(f.AnnealMinRank, annealMinRankOracleCase{
			CostTier: tier,
			Want:     annealMinRank(tier),
		})
	}

	// 3. ComposerModelID
	composerInputs := []string{
		"", "   ", "composer", "COMPOSER", " composer ", "composer-", "composer-1", "COMPOSER-2",
		"  composer-fast  ", "composer_", "my-composer", "composer-" + strings.Repeat("x", 2100),
		"COMPOSER-" + strings.Repeat("Z", 2100), "  composer-\x00  ",
		"composer-\xff", "composer\xff", "\xffcomposer", "\x00composer",
	}
	for _, in := range composerInputs {
		f.ComposerModelID = append(f.ComposerModelID, composerModelOracleCase{
			Input: in,
			Want:  isComposerModelID(in),
		})
	}

	// 4. HardPinned
	for _, memNil := range []bool{false, true} {
		for _, exp := range []bool{false, true} {
			for _, spill := range []bool{false, true} {
				var mem *MemberRecord
				if !memNil {
					mem = &MemberRecord{ExplicitModelPin: exp, AllowSpillover: spill}
				}
				f.HardPinned = append(f.HardPinned, hardPinnedOracleCase{
					MemNil:   memNil,
					Explicit: exp,
					Spill:    spill,
					Want:     isMemberHardPinnedFromTaper(mem),
				})
			}
		}
	}

	// 5. StartProtected
	states := []string{MemberStateWorking, MemberStateKilled}
	names := []string{"w1", RoleCoordinator}
	roles := []string{RoleWorker, RoleCoordinator, RoleVerifier}
	startQCs := []string{"", QuotaClassZeroToken, QuotaClassVerifier}
	transports := []string{"", TransportExec, TransportLocal}
	convs := []string{"conv-1", "exec:123"}
	f.StartProtected = append(f.StartProtected, startProtectedOracleCase{
		MemNil: true,
		Want:   isMemberProtectedFromStartTaper(nil),
	})
	for _, st := range states {
		for _, nm := range names {
			for _, rl := range roles {
				for _, qc := range startQCs {
					for _, tr := range transports {
						for _, cv := range convs {
							mem := &MemberRecord{
								State:          st,
								Name:           nm,
								Role:           rl,
								QuotaClass:     qc,
								Transport:      tr,
								ConversationID: cv,
							}
							f.StartProtected = append(f.StartProtected, startProtectedOracleCase{
								MemNil:    false,
								State:     st,
								Name:      nm,
								Role:      rl,
								QC:        qc,
								Transport: tr,
								ConvID:    cv,
								Want:      isMemberProtectedFromStartTaper(mem),
							})
						}
					}
				}
			}
		}
	}
	startEdgeCases := []*MemberRecord{
		{State: MemberStateWorking, Name: strings.Repeat("n", 2100), Role: RoleWorker, ConversationID: "conv-edge-1"},
		{State: MemberStateWorking, Name: "w1", Role: RoleWorker, ConversationID: "  exec:123  "},
		{State: MemberStateWorking, Name: "w1", Role: RoleWorker, ConversationID: "exec:123\xff"},
		{State: MemberStateWorking, Name: "w1\xff", Role: RoleWorker, Transport: TransportLocal, ConversationID: strings.Repeat("c", 2100)},
		{State: MemberStateKilled + "\xff", Name: "w1", Role: RoleWorker, QuotaClass: QuotaClassVerifier + "\xff"},
	}
	for _, mem := range startEdgeCases {
		f.StartProtected = append(f.StartProtected, startProtectedOracleCase{
			MemNil:    false,
			State:     mem.State,
			Name:      mem.Name,
			Role:      mem.Role,
			QC:        mem.QuotaClass,
			Transport: mem.Transport,
			ConvID:    mem.ConversationID,
			Want:      isMemberProtectedFromStartTaper(mem),
		})
	}

	// 6. MidProtected
	for _, parentMid := range []bool{false, true} {
		for _, comlinkWay := range []struct {
			transport string
			convID    string
		}{
			{"", "conv-1"},
			{TransportComlink, "conv-1"},
			{TransportLocal, "comlink:peer-1"},
			{TransportLocal, "  comlink:peer-2  "},
			{TransportLocal, "comlink:peer\xff"},
			{TransportLocal, strings.Repeat("c", 2100)},
		} {
			for _, sp := range []startProtectedOracleCase{
				{MemNil: true},
				{State: MemberStateWorking, Name: "w1", Role: RoleWorker},
				{State: MemberStateKilled, Name: "w1", Role: RoleWorker},
				{State: MemberStateWorking, Name: "w1", Role: RoleVerifier},
			} {
				spCase := sp
				if !spCase.MemNil && spCase.Transport == "" {
					spCase.Transport = comlinkWay.transport
					spCase.ConvID = comlinkWay.convID
				}
				var mem *MemberRecord
				if !spCase.MemNil {
					mem = &MemberRecord{
						State:          spCase.State,
						Name:           spCase.Name,
						Role:           spCase.Role,
						QuotaClass:     spCase.QC,
						Transport:      spCase.Transport,
						ConversationID: spCase.ConvID,
					}
				}
				pol := DynamicModelPolicy{ParentMidTaskComlinkEnabled: parentMid}
				f.MidProtected = append(f.MidProtected, midProtectedOracleCase{
					StartProtected: spCase,
					ParentMid:      parentMid,
					Want:           isMemberProtectedFromTaper(mem, pol),
				})
			}
		}
	}

	// 7 & 8. NormalizeTaperMode & DefaultTreatmentPctForMode
	modes := []string{
		"", "   ", "off", "OFF", "disabled", "none", "false", "0",
		"shadow", "dry_run", "dry-run", "  dry-run  ", "observe", "default",
		"ab", "AB",
		"active", "ACTIVE", "on", "enabled", "enable", "live", "enforce", "true", "1",
		strings.Repeat(" ", 2100) + "active", "active" + strings.Repeat("x", 2100),
		"unknown", "\xffactive", "active\xff", "invalid\xff", strings.Repeat("x", 2100),
	}
	for _, m := range modes {
		f.NormalizeTaperMode = append(f.NormalizeTaperMode, normalizeTaperModeCase{
			Raw:  m,
			Want: NormalizeTaperMode(m),
		})
		f.DefaultTreatmentPct = append(f.DefaultTreatmentPct, defaultTreatmentPctCase{
			Mode: m,
			Want: DefaultTreatmentPctForMode(m),
		})
	}

	// 9. RemoteProgressRunnableForTaper
	statuses := []string{
		"", "   ", "RUNNING", "running", "TASK_STATUS_RUNNING", "COMPLETED", "PENDING",
		"RUNNING\xff", "RUNNING\x00", "\x00RUNNING",
	}
	for _, killed := range []bool{false, true} {
		for _, rw := range []bool{false, true} {
			for _, ws := range []int{math.MinInt, -1, 0, 1, 2, math.MaxInt} {
				for _, st := range statuses {
					snap := RemoteTaskProgressSnapshot{
						Killed:           killed,
						ReportingWork:    rw,
						WaitingStepCount: ws,
						Status:           st,
					}
					f.RemoteRunnable = append(f.RemoteRunnable, remoteRunnableOracleCase{
						Killed:        killed,
						ReportingWork: rw,
						WaitingSteps:  ws,
						Status:        st,
						Want:          remoteProgressRunnableForTaper(snap),
					})
				}
			}
		}
	}
	longStatuses := []string{
		strings.Repeat(" ", 2100),
		strings.Repeat("A", 2045) + "RUNNING" + strings.Repeat("B", 100),
		strings.Repeat("A", 2100) + "RUNNING",
		strings.Repeat("A", 5000) + "RUNNING",
		strings.Repeat("A", 2100) + "DONE",
		strings.Repeat("\xff", 2100),
	}
	for _, st := range longStatuses {
		for _, blocked := range []bool{false, true} {
			snap := RemoteTaskProgressSnapshot{
				Killed:           blocked,
				WaitingStepCount: 0,
				Status:           st,
			}
			f.RemoteRunnable = append(f.RemoteRunnable, remoteRunnableOracleCase{
				Killed:        blocked,
				ReportingWork: false,
				WaitingSteps:  0,
				Status:        st,
				Want:          remoteProgressRunnableForTaper(snap),
			})
		}
	}

	return f
}

func activeconvIsExecConvIDForTest(id string) bool {
	return strings.HasPrefix(strings.TrimSpace(id), "exec:")
}

func TestWaveSwarmCConstantsMatchFari(t *testing.T) {
	if CostTierTrivial != "trivial" || QuotaClassTrivial != "trivial" {
		t.Fatalf("trivial constant mismatch: CostTierTrivial=%q QuotaClassTrivial=%q", CostTierTrivial, QuotaClassTrivial)
	}
	if MemberStateKilled != "killed" || RoleCoordinator != "coordinator" || RoleVerifier != "verifier" ||
		TransportExec != "exec" || QuotaClassZeroToken != "zero_token" {
		t.Fatalf("taper protection constant mismatch")
	}
	if TaperModeOff != "off" || TaperModeShadow != "shadow" || TaperModeAB != "ab" || TaperModeActive != "active" ||
		routing.ModeAB != "ab" || DefaultTaperActiveTreatmentPct != 100 || DefaultTaperTreatmentPct != 50 ||
		TransportComlink != "comlink" {
		t.Fatalf("taper policy constant mismatch")
	}
}

func TestWaveSwarmCOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := buildWaveSwarmCOracleFixture()
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatalf("marshal oracle: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(waveSwarmCOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(waveSwarmCOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatalf("write oracle: %v", err)
		}
		t.Logf("generated %s (%d bytes)", waveSwarmCOraclePath, len(raw))
	}

	raw, err := os.ReadFile(waveSwarmCOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", waveSwarmCOraclePath, err)
	}
	var fix waveSwarmCOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", waveSwarmCOraclePath, err)
	}
	if len(fix.TrivialScout) == 0 || len(fix.AnnealMinRank) == 0 || len(fix.ComposerModelID) == 0 ||
		len(fix.HardPinned) == 0 || len(fix.StartProtected) == 0 || len(fix.MidProtected) == 0 ||
		len(fix.DefaultTreatmentPct) == 0 || len(fix.NormalizeTaperMode) == 0 || len(fix.RemoteRunnable) == 0 {
		t.Fatalf("oracle fixture missing cases")
	}

	for i, tc := range fix.TrivialScout {
		var mem *MemberRecord
		if !tc.MemNil {
			mem = &MemberRecord{Agent: tc.Agent, QuotaClass: tc.MemQC, Role: tc.MemRole}
		}
		var rec *TaskRecord
		if !tc.RecNil {
			rec = &TaskRecord{ReadOnly: tc.RecReadOnly, CostTier: tc.RecCostTier}
		}
		if got := isTrivialReadOnlyScoutMemberOrTask(mem, rec); got != tc.Want {
			t.Fatalf("TrivialScout[%d]: got %v, want %v", i, got, tc.Want)
		}
		if got := origIsTrivialReadOnlyScoutMemberOrTask(mem, rec); got != tc.Want {
			t.Fatalf("origTrivialScout[%d]: got %v, want %v", i, got, tc.Want)
		}
	}
	for i, tc := range fix.AnnealMinRank {
		if got := annealMinRank(tc.CostTier); got != tc.Want {
			t.Fatalf("AnnealMinRank[%d]: got %v, want %v", i, got, tc.Want)
		}
		if got := origAnnealMinRank(tc.CostTier); got != tc.Want {
			t.Fatalf("origAnnealMinRank[%d]: got %v, want %v", i, got, tc.Want)
		}
	}
	for i, tc := range fix.ComposerModelID {
		if got := isComposerModelID(tc.Input); got != tc.Want {
			t.Fatalf("ComposerModelID[%d]: got %v, want %v", i, got, tc.Want)
		}
		if got := origIsComposerModelID(tc.Input); got != tc.Want {
			t.Fatalf("origComposerModelID[%d]: got %v, want %v", i, got, tc.Want)
		}
	}
	for i, tc := range fix.HardPinned {
		var mem *MemberRecord
		if !tc.MemNil {
			mem = &MemberRecord{ExplicitModelPin: tc.Explicit, AllowSpillover: tc.Spill}
		}
		if got := isMemberHardPinnedFromTaper(mem); got != tc.Want {
			t.Fatalf("HardPinned[%d]: got %v, want %v", i, got, tc.Want)
		}
		if got := origIsMemberHardPinnedFromTaper(mem); got != tc.Want {
			t.Fatalf("origHardPinned[%d]: got %v, want %v", i, got, tc.Want)
		}
	}
	for i, tc := range fix.StartProtected {
		var mem *MemberRecord
		if !tc.MemNil {
			mem = &MemberRecord{
				State:          tc.State,
				Name:           tc.Name,
				Role:           tc.Role,
				QuotaClass:     tc.QC,
				Transport:      tc.Transport,
				ConversationID: tc.ConvID,
			}
		}
		if got := isMemberProtectedFromStartTaper(mem); got != tc.Want {
			t.Fatalf("StartProtected[%d]: got %v, want %v", i, got, tc.Want)
		}
		if got := origIsMemberProtectedFromStartTaper(mem); got != tc.Want {
			t.Fatalf("origStartProtected[%d]: got %v, want %v", i, got, tc.Want)
		}
	}
	for i, tc := range fix.MidProtected {
		var mem *MemberRecord
		if !tc.StartProtected.MemNil {
			mem = &MemberRecord{
				State:          tc.StartProtected.State,
				Name:           tc.StartProtected.Name,
				Role:           tc.StartProtected.Role,
				QuotaClass:     tc.StartProtected.QC,
				Transport:      tc.StartProtected.Transport,
				ConversationID: tc.StartProtected.ConvID,
				HostKind:       tc.HostKind,
			}
		}
		pol := DynamicModelPolicy{ParentMidTaskComlinkEnabled: tc.ParentMid}
		if got := isMemberProtectedFromTaper(mem, pol); got != tc.Want {
			t.Fatalf("MidProtected[%d]: got %v, want %v", i, got, tc.Want)
		}
		if got := origIsMemberProtectedFromTaper(mem, pol); got != tc.Want {
			t.Fatalf("origMidProtected[%d]: got %v, want %v", i, got, tc.Want)
		}
	}
	for i, tc := range fix.DefaultTreatmentPct {
		if got := DefaultTreatmentPctForMode(tc.Mode); got != tc.Want {
			t.Fatalf("DefaultTreatmentPct[%d]: got %v, want %v", i, got, tc.Want)
		}
		if got := origDefaultTreatmentPctForMode(tc.Mode); got != tc.Want {
			t.Fatalf("origDefaultTreatmentPct[%d]: got %v, want %v", i, got, tc.Want)
		}
	}
	for i, tc := range fix.NormalizeTaperMode {
		if got := NormalizeTaperMode(tc.Raw); got != tc.Want {
			t.Fatalf("NormalizeTaperMode[%d]: got %q, want %q", i, got, tc.Want)
		}
		if got := origNormalizeTaperMode(tc.Raw); got != tc.Want {
			t.Fatalf("origNormalizeTaperMode[%d]: got %q, want %q", i, got, tc.Want)
		}
	}
	for i, tc := range fix.RemoteRunnable {
		snap := RemoteTaskProgressSnapshot{
			Killed:           tc.Killed,
			ReportingWork:    tc.ReportingWork,
			WaitingStepCount: tc.WaitingSteps,
			Status:           tc.Status,
		}
		if got := remoteProgressRunnableForTaper(snap); got != tc.Want {
			t.Fatalf("RemoteRunnable[%d]: got %v, want %v", i, got, tc.Want)
		}
		if got := origRemoteProgressRunnableForTaper(snap); got != tc.Want {
			t.Fatalf("origRemoteRunnable[%d]: got %v, want %v", i, got, tc.Want)
		}
	}
}

func TestWaveSwarmCParityGenerated(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x7761_7665, 0x2026_1216))
	randStr := func(pool []string) string {
		if rng.IntN(4) == 0 {
			return pool[rng.IntN(len(pool))]
		}
		n := rng.IntN(24)
		b := make([]byte, n)
		for i := range b {
			switch rng.IntN(5) {
			case 0:
				b[i] = byte(rng.IntN(32)) // control chars
			case 1:
				b[i] = byte(128 + rng.IntN(128)) // non-ASCII / invalid UTF-8
			default:
				b[i] = byte(32 + rng.IntN(95))
			}
		}
		if rng.IntN(20) == 0 {
			return strings.Repeat("A", 2100) + string(b)
		}
		return string(b)
	}
	const N = 2500
	for i := range N {
		// 1. isTrivialReadOnlyScoutMemberOrTask
		var mem *MemberRecord
		if rng.IntN(5) != 0 {
			mem = &MemberRecord{
				Agent:      randStr([]string{"", "micro-shard-scout", "MICRO-SHARD-SCOUT", "worker"}),
				QuotaClass: randStr([]string{"", QuotaClassTrivial, QuotaClassZeroToken, QuotaClassVerifier}),
				Role:       randStr([]string{"", RoleWorker, RoleVerifier, RoleCoordinator}),
			}
		}
		var rec *TaskRecord
		if rng.IntN(5) != 0 {
			rec = &TaskRecord{
				ReadOnly: rng.IntN(2) == 0,
				CostTier: randStr([]string{"", "trivial", "TRIVIAL", "standard", "complex", "critical"}),
			}
		}
		if got, want := isTrivialReadOnlyScoutMemberOrTask(mem, rec), origIsTrivialReadOnlyScoutMemberOrTask(mem, rec); got != want {
			t.Fatalf("gen[%d] TrivialScout: got %v, want %v", i, got, want)
		}

		// 2. annealMinRank
		ct := randStr([]string{"", "trivial", "standard", "complex", "critical", "unknown"})
		if got, want := annealMinRank(ct), origAnnealMinRank(ct); got != want {
			t.Fatalf("gen[%d] AnnealMinRank(%q): got %d, want %d", i, ct, got, want)
		}

		// 3. isComposerModelID
		cm := randStr([]string{"", "composer", "COMPOSER", "composer-1", "composer-" + strings.Repeat("x", 2100), "other"})
		if got, want := isComposerModelID(cm), origIsComposerModelID(cm); got != want {
			t.Fatalf("gen[%d] ComposerModelID(%q): got %v, want %v", i, cm, got, want)
		}

		// 4. isMemberHardPinnedFromTaper
		if mem != nil {
			mem.ExplicitModelPin = rng.IntN(2) == 0
			mem.AllowSpillover = rng.IntN(2) == 0
		}
		if got, want := isMemberHardPinnedFromTaper(mem), origIsMemberHardPinnedFromTaper(mem); got != want {
			t.Fatalf("gen[%d] HardPinned: got %v, want %v", i, got, want)
		}

		// 5. isMemberProtectedFromStartTaper
		if mem != nil {
			mem.State = randStr([]string{MemberStateWorking, MemberStateKilled})
			mem.Name = randStr([]string{"w1", RoleCoordinator})
			mem.Transport = randStr([]string{"", TransportExec, TransportLocal})
			mem.ConversationID = randStr([]string{"", "conv-1", "exec:123"})
		}
		if got, want := isMemberProtectedFromStartTaper(mem), origIsMemberProtectedFromStartTaper(mem); got != want {
			t.Fatalf("gen[%d] StartProtected: got %v, want %v", i, got, want)
		}

		// 6. isMemberProtectedFromTaper
		if mem != nil {
			switch rng.IntN(3) {
			case 0:
				mem.Transport = TransportComlink
			case 1:
				mem.Transport = TransportLocal
				mem.ConversationID = "comlink:peer-1"
			default:
				mem.HostKind = ""
			}
		}
		pol := DynamicModelPolicy{ParentMidTaskComlinkEnabled: rng.IntN(2) == 0}
		if got, want := isMemberProtectedFromTaper(mem, pol), origIsMemberProtectedFromTaper(mem, pol); got != want {
			t.Fatalf("gen[%d] MidProtected: got %v, want %v", i, got, want)
		}

		// 7 & 8. DefaultTreatmentPctForMode & NormalizeTaperMode
		tm := randStr([]string{"off", "disabled", "none", "false", "0", "shadow", "dry_run", "ab", "active", "on", "true", "1", ""})
		if got, want := NormalizeTaperMode(tm), origNormalizeTaperMode(tm); got != want {
			t.Fatalf("gen[%d] NormalizeTaperMode(%q): got %q, want %q", i, tm, got, want)
		}
		if got, want := DefaultTreatmentPctForMode(tm), origDefaultTreatmentPctForMode(tm); got != want {
			t.Fatalf("gen[%d] DefaultTreatmentPctForMode(%q): got %d, want %d", i, tm, got, want)
		}

		// 9. remoteProgressRunnableForTaper
		wsPool := []int{math.MinInt, -1, 0, 1, 2, math.MaxInt}
		snap := RemoteTaskProgressSnapshot{
			Killed:           rng.IntN(4) == 0,
			ReportingWork:    rng.IntN(4) == 0,
			WaitingStepCount: wsPool[rng.IntN(len(wsPool))],
			Status: randStr([]string{
				"", "RUNNING", "running", "TASK_RUNNING", "COMPLETED",
				strings.Repeat("A", 2045) + "RUNNING" + strings.Repeat("B", 100),
				strings.Repeat("x", 2100) + "RUNNING",
			}),
		}
		if got, want := remoteProgressRunnableForTaper(snap), origRemoteProgressRunnableForTaper(snap); got != want {
			t.Fatalf("gen[%d] RemoteRunnable: got %v, want %v", i, got, want)
		}
	}
}

// --- Benchmarks: Old vs New ---

func BenchmarkIsTrivialReadOnlyScoutMemberOrTask_Old(b *testing.B) {
	mem := &MemberRecord{Agent: "worker", QuotaClass: "standard", Role: RoleWorker}
	rec := &TaskRecord{ReadOnly: true, CostTier: "trivial"}
	for b.Loop() {
		_ = origIsTrivialReadOnlyScoutMemberOrTask(mem, rec)
	}
}

func BenchmarkIsTrivialReadOnlyScoutMemberOrTask_New(b *testing.B) {
	mem := &MemberRecord{Agent: "worker", QuotaClass: "standard", Role: RoleWorker}
	rec := &TaskRecord{ReadOnly: true, CostTier: "trivial"}
	for b.Loop() {
		_ = isTrivialReadOnlyScoutMemberOrTask(mem, rec)
	}
}

func BenchmarkAnnealMinRank_Old(b *testing.B) {
	for b.Loop() {
		_ = origAnnealMinRank("complex")
	}
}

func BenchmarkAnnealMinRank_New(b *testing.B) {
	for b.Loop() {
		_ = annealMinRank("complex")
	}
}

func BenchmarkIsComposerModelID_Old(b *testing.B) {
	for b.Loop() {
		_ = origIsComposerModelID("composer-1")
	}
}

func BenchmarkIsComposerModelID_New(b *testing.B) {
	for b.Loop() {
		_ = isComposerModelID("composer-1")
	}
}

func BenchmarkIsMemberHardPinnedFromTaper_Old(b *testing.B) {
	mem := &MemberRecord{ExplicitModelPin: true, AllowSpillover: false}
	for b.Loop() {
		_ = origIsMemberHardPinnedFromTaper(mem)
	}
}

func BenchmarkIsMemberHardPinnedFromTaper_New(b *testing.B) {
	mem := &MemberRecord{ExplicitModelPin: true, AllowSpillover: false}
	for b.Loop() {
		_ = isMemberHardPinnedFromTaper(mem)
	}
}

func BenchmarkIsMemberProtectedFromStartTaper_Old(b *testing.B) {
	mem := &MemberRecord{State: MemberStateWorking, Name: "w1", Role: RoleWorker}
	for b.Loop() {
		_ = origIsMemberProtectedFromStartTaper(mem)
	}
}

func BenchmarkIsMemberProtectedFromStartTaper_New(b *testing.B) {
	mem := &MemberRecord{State: MemberStateWorking, Name: "w1", Role: RoleWorker}
	for b.Loop() {
		_ = isMemberProtectedFromStartTaper(mem)
	}
}

func BenchmarkIsMemberProtectedFromTaper_Old(b *testing.B) {
	mem := &MemberRecord{State: MemberStateWorking, Name: "w1", Role: RoleWorker, HostKind: TransportComlink}
	pol := DynamicModelPolicy{ParentMidTaskComlinkEnabled: true}
	for b.Loop() {
		_ = origIsMemberProtectedFromTaper(mem, pol)
	}
}

func BenchmarkIsMemberProtectedFromTaper_New(b *testing.B) {
	mem := &MemberRecord{State: MemberStateWorking, Name: "w1", Role: RoleWorker, HostKind: TransportComlink}
	pol := DynamicModelPolicy{ParentMidTaskComlinkEnabled: true}
	for b.Loop() {
		_ = isMemberProtectedFromTaper(mem, pol)
	}
}

func BenchmarkDefaultTreatmentPctForMode_Old(b *testing.B) {
	for b.Loop() {
		_ = origDefaultTreatmentPctForMode("active")
	}
}

func BenchmarkDefaultTreatmentPctForMode_New(b *testing.B) {
	for b.Loop() {
		_ = DefaultTreatmentPctForMode("active")
	}
}

func BenchmarkNormalizeTaperMode_Old(b *testing.B) {
	for b.Loop() {
		_ = origNormalizeTaperMode("dry-run")
	}
}

func BenchmarkNormalizeTaperMode_New(b *testing.B) {
	for b.Loop() {
		_ = NormalizeTaperMode("dry-run")
	}
}

func BenchmarkRemoteProgressRunnableForTaper_Old(b *testing.B) {
	snap := RemoteTaskProgressSnapshot{Status: "RUNNING"}
	for b.Loop() {
		_ = origRemoteProgressRunnableForTaper(snap)
	}
}

func BenchmarkRemoteProgressRunnableForTaper_New(b *testing.B) {
	snap := RemoteTaskProgressSnapshot{Status: "RUNNING"}
	for b.Loop() {
		_ = remoteProgressRunnableForTaper(snap)
	}
}

var _ = fmt.Sprintf
