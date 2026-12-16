package routing

import (
	"bytes"
	"encoding/json"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	routingGatesOraclePath = "testdata/routing_gates_oracle.json"
	taperCommitOraclePath  = "testdata/taper_commit_oracle.json"
)

type modeOracleCase struct {
	Input string `json:"input"`
	Want  bool   `json:"want"`
}

type actuateOracleCase struct {
	Mode string `json:"mode"`
	Arm  string `json:"arm"`
	Want bool   `json:"want"`
}

type strategyOracleCase struct {
	Category string `json:"category"`
	Want     string `json:"want"`
}

type routingGatesOracleFixture struct {
	Version              int                  `json:"version"`
	EnabledModeCases     []modeOracleCase     `json:"enabled_mode_cases"`
	ActuatingModeCases   []modeOracleCase     `json:"actuating_mode_cases"`
	ShouldActuateCases   []actuateOracleCase  `json:"should_actuate_cases"`
	StrategyCases        []strategyOracleCase `json:"strategy_cases"`
	ClaimableStatusCases []modeOracleCase     `json:"claimable_status_cases"`
}

type taperBlockedOracleCase struct {
	Generation       uint64 `json:"generation"`
	AnnealBlockedGen uint64 `json:"anneal_blocked_gen"`
	ExplicitModelPin bool   `json:"explicit_model_pin"`
	AllowSpillover   bool   `json:"allow_spillover"`
	Want             bool   `json:"want"`
}

type commitActionOracleCase struct {
	Action           string `json:"action"`
	Generation       uint64 `json:"generation"`
	AnnealBlockedGen uint64 `json:"anneal_blocked_gen"`
	ExplicitModelPin bool   `json:"explicit_model_pin"`
	AllowSpillover   bool   `json:"allow_spillover"`
	Want             bool   `json:"want"`
}

type taperCommitOracleFixture struct {
	Version           int                      `json:"version"`
	TaperBlockedCases []taperBlockedOracleCase `json:"taper_blocked_cases"`
	CommitActionCases []commitActionOracleCase `json:"commit_action_cases"`
}

// Original Go bodies retained verbatim from internal/swarm/routing/policy.go
// as test-only second oracles.
func origIsEnabledMode(mode string) bool {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case ModeShadow, ModeAB, ModeActive:
		return true
	default:
		return false
	}
}

func origIsActuatingMode(mode string) bool {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case ModeAB, ModeActive:
		return true
	default:
		return false
	}
}

func origShouldActuate(mode, arm string) bool {
	return origIsActuatingMode(mode) && arm == ArmTreatment
}

func origStrategyForCategory(cat string) string {
	switch cat {
	case CategoryThinkingEffort:
		return StrategyThinkingOnly
	case CategoryModelTier:
		return StrategyModelTier
	default:
		return StrategyAuto
	}
}

func origIsStartEvalClaimableStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case StatusUnclaimed, StatusWaitingPaths:
		return true
	default:
		return false
	}
}

func origIsMidTaskTaperDownBlocked(generation, annealBlockedGen uint64, explicitModelPin, allowSpillover bool) bool {
	return generation >= 2 ||
		(annealBlockedGen > 0 && generation <= annealBlockedGen) ||
		(explicitModelPin && !allowSpillover)
}

func origCanCommitMidTaskAction(action string, generation, annealBlockedGen uint64, explicitModelPin, allowSpillover bool) bool {
	if action == ActionEscalate {
		return !(explicitModelPin && !allowSpillover)
	}
	return !origIsMidTaskTaperDownBlocked(generation, annealBlockedGen, explicitModelPin, allowSpillover)
}

func modeOracleInputs() []string {
	return []string{
		"",
		" ",
		"\t\n",
		"\u00a0shadow\u2003",
		"off",
		" OFF ",
		"shadow",
		" Shadow ",
		"\tSHADOW\n",
		"ab",
		" AB ",
		"active",
		"Active",
		"ACTIVE",
		"unknown",
		"shadow\x00",
		"active\xff",
		"\x80\xff",
		"ab" + strings.Repeat(" ", oracleMaxFariTextBytes),
		strings.Repeat(" ", oracleMaxFariTextBytes) + "ab",
		strings.Repeat("a", oracleMaxFariTextBytes),
		strings.Repeat("a", oracleMaxFariTextBytes+1),
	}
}

func armOracleInputs() []string {
	return []string{
		"",
		"control",
		"treatment",
		" treatment ",
		"TREATMENT",
		"treatment\x00",
		"treatment\xff",
		strings.Repeat("t", oracleMaxFariTextBytes),
		strings.Repeat("t", oracleMaxFariTextBytes+1),
	}
}

func categoryOracleInputs() []string {
	return []string{
		"",
		" ",
		CategoryThinkingEffort,
		CategoryModelTier,
		" thinking_effort ",
		"THINKING_EFFORT",
		"model_tier ",
		"MODEL_TIER",
		"auto",
		"other",
		CategoryThinkingEffort + "\x00",
		CategoryModelTier + "\xff",
		"\x80\xff",
		strings.Repeat("c", oracleMaxFariTextBytes),
		strings.Repeat("c", oracleMaxFariTextBytes+1),
	}
}

func claimableStatusOracleInputs() []string {
	return []string{
		"",
		" ",
		"\t\r\n",
		StatusUnclaimed,
		" UNCLAIMED ",
		"\u00a0unclaimed\u2003",
		StatusWaitingPaths,
		"\tWaiting_Paths\n",
		"active",
		"reported",
		"waiting_deps",
		"waiting_gate",
		"waiting_hold",
		StatusAccepted,
		StatusRejected,
		StatusIncomplete,
		StatusSkipped,
		StatusSuperseded,
		StatusCancelled,
		"unclaimed\x00",
		"waiting_paths\xff",
		"\xff\xfe",
		"unclaimed" + strings.Repeat(" ", oracleMaxFariTextBytes),
		strings.Repeat(" ", oracleMaxFariTextBytes) + "unclaimed",
		strings.Repeat("u", oracleMaxFariTextBytes),
		strings.Repeat("u", oracleMaxFariTextBytes+1),
	}
}

func genAxes() []uint64 {
	return []uint64{0, 1, 2, 3, math.MaxUint64 - 1, math.MaxUint64}
}

func commitActionAxes() []string {
	return []string{
		"",
		ActionKeep,
		ActionTaperThinking,
		ActionTaperModel,
		ActionEscalate,
		" escalate ",
		"ESCALATE",
		"escalate\x00",
		"escalate\xff",
		strings.Repeat("e", oracleMaxFariTextBytes+1),
	}
}

func writeOracleJSON(path string, v any) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, buf.Bytes(), 0o644)
}

func TestRoutingGatesOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := routingGatesOracleFixture{Version: 1}
		for _, m := range modeOracleInputs() {
			fix.EnabledModeCases = append(fix.EnabledModeCases, modeOracleCase{Input: m, Want: IsEnabledMode(m)})
			fix.ActuatingModeCases = append(fix.ActuatingModeCases, modeOracleCase{Input: m, Want: IsActuatingMode(m)})
		}
		for _, m := range modeOracleInputs() {
			for _, a := range armOracleInputs() {
				fix.ShouldActuateCases = append(fix.ShouldActuateCases, actuateOracleCase{
					Mode: m, Arm: a, Want: ShouldActuate(m, a),
				})
			}
		}
		for _, c := range categoryOracleInputs() {
			fix.StrategyCases = append(fix.StrategyCases, strategyOracleCase{
				Category: c, Want: StrategyForCategory(c),
			})
		}
		for _, s := range claimableStatusOracleInputs() {
			fix.ClaimableStatusCases = append(fix.ClaimableStatusCases, modeOracleCase{
				Input: s, Want: IsStartEvalClaimableStatus(s),
			})
		}
		if err := writeOracleJSON(routingGatesOraclePath, fix); err != nil {
			t.Fatalf("write %s: %v", routingGatesOraclePath, err)
		}
		t.Logf("generated %s", routingGatesOraclePath)
	}

	raw, err := os.ReadFile(routingGatesOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", routingGatesOraclePath, err)
	}
	var fix routingGatesOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", routingGatesOraclePath, err)
	}
	if len(fix.EnabledModeCases) != len(modeOracleInputs()) ||
		len(fix.ActuatingModeCases) != len(modeOracleInputs()) ||
		len(fix.ShouldActuateCases) != len(modeOracleInputs())*len(armOracleInputs()) ||
		len(fix.StrategyCases) != len(categoryOracleInputs()) ||
		len(fix.ClaimableStatusCases) != len(claimableStatusOracleInputs()) {
		t.Fatalf("unexpected case counts in %s", routingGatesOraclePath)
	}

	var enT, enF int
	for i, tc := range fix.EnabledModeCases {
		if tc.Want {
			enT++
		} else {
			enF++
		}
		if got := IsEnabledMode(tc.Input); got != tc.Want {
			t.Fatalf("enabled[%d] (%q): got %t, want %t", i, tc.Input, got, tc.Want)
		}
		if got := origIsEnabledMode(tc.Input); got != tc.Want {
			t.Fatalf("enabled[%d] (%q): orig got %t, want %t", i, tc.Input, got, tc.Want)
		}
	}
	if enT == 0 || enF == 0 {
		t.Fatalf("enabled oracle missing true/false balance")
	}

	var acT, acF int
	for i, tc := range fix.ActuatingModeCases {
		if tc.Want {
			acT++
		} else {
			acF++
		}
		if got := IsActuatingMode(tc.Input); got != tc.Want {
			t.Fatalf("actuating[%d] (%q): got %t, want %t", i, tc.Input, got, tc.Want)
		}
		if got := origIsActuatingMode(tc.Input); got != tc.Want {
			t.Fatalf("actuating[%d] (%q): orig got %t, want %t", i, tc.Input, got, tc.Want)
		}
	}
	if acT == 0 || acF == 0 {
		t.Fatalf("actuating oracle missing true/false balance")
	}

	var saT, saF int
	for i, tc := range fix.ShouldActuateCases {
		if tc.Want {
			saT++
		} else {
			saF++
		}
		if got := ShouldActuate(tc.Mode, tc.Arm); got != tc.Want {
			t.Fatalf("should_actuate[%d] (%q, %q): got %t, want %t", i, tc.Mode, tc.Arm, got, tc.Want)
		}
		if got := origShouldActuate(tc.Mode, tc.Arm); got != tc.Want {
			t.Fatalf("should_actuate[%d] (%q, %q): orig got %t, want %t", i, tc.Mode, tc.Arm, got, tc.Want)
		}
	}
	if saT == 0 || saF == 0 {
		t.Fatalf("should_actuate oracle missing true/false balance")
	}

	strats := map[string]int{}
	for i, tc := range fix.StrategyCases {
		strats[tc.Want]++
		if got := StrategyForCategory(tc.Category); got != tc.Want {
			t.Fatalf("strategy[%d] (%q): got %q, want %q", i, tc.Category, got, tc.Want)
		}
		if got := origStrategyForCategory(tc.Category); got != tc.Want {
			t.Fatalf("strategy[%d] (%q): orig got %q, want %q", i, tc.Category, got, tc.Want)
		}
	}
	if strats[StrategyThinkingOnly] == 0 || strats[StrategyModelTier] == 0 || strats[StrategyAuto] == 0 {
		t.Fatalf("strategy oracle missing all 3 outputs: %v", strats)
	}

	var clT, clF int
	for i, tc := range fix.ClaimableStatusCases {
		if tc.Want {
			clT++
		} else {
			clF++
		}
		if got := IsStartEvalClaimableStatus(tc.Input); got != tc.Want {
			t.Fatalf("claimable[%d] (%q): got %t, want %t", i, tc.Input, got, tc.Want)
		}
		if got := origIsStartEvalClaimableStatus(tc.Input); got != tc.Want {
			t.Fatalf("claimable[%d] (%q): orig got %t, want %t", i, tc.Input, got, tc.Want)
		}
	}
	if clT == 0 || clF == 0 {
		t.Fatalf("claimable oracle missing true/false balance")
	}
}

func TestTaperCommitOracle(t *testing.T) {
	commitGens := []uint64{0, 1, 2, 3, math.MaxUint64}
	wantBlocked := len(genAxes()) * len(genAxes()) * 4
	wantCommit := len(commitActionAxes()) * len(commitGens) * len(commitGens) * 4

	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := taperCommitOracleFixture{Version: 1}
		for _, gen := range genAxes() {
			for _, blk := range genAxes() {
				for _, exp := range []bool{false, true} {
					for _, spill := range []bool{false, true} {
						fix.TaperBlockedCases = append(fix.TaperBlockedCases, taperBlockedOracleCase{
							Generation: gen, AnnealBlockedGen: blk, ExplicitModelPin: exp, AllowSpillover: spill,
							Want: IsMidTaskTaperDownBlocked(gen, blk, exp, spill),
						})
					}
				}
			}
		}
		for _, act := range commitActionAxes() {
			for _, gen := range commitGens {
				for _, blk := range commitGens {
					for _, exp := range []bool{false, true} {
						for _, spill := range []bool{false, true} {
							fix.CommitActionCases = append(fix.CommitActionCases, commitActionOracleCase{
								Action: act, Generation: gen, AnnealBlockedGen: blk, ExplicitModelPin: exp, AllowSpillover: spill,
								Want: CanCommitMidTaskAction(act, gen, blk, exp, spill),
							})
						}
					}
				}
			}
		}
		if err := writeOracleJSON(taperCommitOraclePath, fix); err != nil {
			t.Fatalf("write %s: %v", taperCommitOraclePath, err)
		}
		t.Logf("generated %s", taperCommitOraclePath)
	}

	raw, err := os.ReadFile(taperCommitOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", taperCommitOraclePath, err)
	}
	var fix taperCommitOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", taperCommitOraclePath, err)
	}
	if len(fix.TaperBlockedCases) != wantBlocked || len(fix.CommitActionCases) != wantCommit {
		t.Fatalf("unexpected case counts in %s: blocked=%d (want %d), commit=%d (want %d)",
			taperCommitOraclePath, len(fix.TaperBlockedCases), wantBlocked, len(fix.CommitActionCases), wantCommit)
	}

	var tbT, tbF int
	for i, tc := range fix.TaperBlockedCases {
		if tc.Want {
			tbT++
		} else {
			tbF++
		}
		if got := IsMidTaskTaperDownBlocked(tc.Generation, tc.AnnealBlockedGen, tc.ExplicitModelPin, tc.AllowSpillover); got != tc.Want {
			t.Fatalf("taper_blocked[%d]: got %t, want %t", i, got, tc.Want)
		}
		if got := origIsMidTaskTaperDownBlocked(tc.Generation, tc.AnnealBlockedGen, tc.ExplicitModelPin, tc.AllowSpillover); got != tc.Want {
			t.Fatalf("taper_blocked[%d]: orig got %t, want %t", i, got, tc.Want)
		}
	}
	if tbT == 0 || tbF == 0 {
		t.Fatalf("taper_blocked oracle missing true/false balance")
	}

	var cmT, cmF int
	for i, tc := range fix.CommitActionCases {
		if tc.Want {
			cmT++
		} else {
			cmF++
		}
		if got := CanCommitMidTaskAction(tc.Action, tc.Generation, tc.AnnealBlockedGen, tc.ExplicitModelPin, tc.AllowSpillover); got != tc.Want {
			t.Fatalf("commit_action[%d]: got %t, want %t", i, got, tc.Want)
		}
		if got := origCanCommitMidTaskAction(tc.Action, tc.Generation, tc.AnnealBlockedGen, tc.ExplicitModelPin, tc.AllowSpillover); got != tc.Want {
			t.Fatalf("commit_action[%d]: orig got %t, want %t", i, got, tc.Want)
		}
	}
	if cmT == 0 || cmF == 0 {
		t.Fatalf("commit_action oracle missing true/false balance")
	}
}

func TestRoutingPolicyParityGeneratedAndSharedConstants(t *testing.T) {
	if _, err := DecideRoutingGate(DecideRoutingGateInput{Gate: "enabled", Val: strings.Repeat("a", maxFariTextBytes+1)}); err == nil {
		t.Fatal("expected DecideRoutingGate to reject > maxFariTextBytes input")
	}
	if _, err := DecideTaperCommit(DecideTaperCommitInput{Op: "commit", Action: "\xff"}); err == nil {
		t.Fatal("expected DecideTaperCommit to reject invalid UTF-8 input")
	}
	// Verify shared Go constants referenced by callers agree with the Fari tables.
	if IsEnabledMode(ModeOff) || !IsEnabledMode(ModeShadow) || !IsEnabledMode(ModeAB) || !IsEnabledMode(ModeActive) {
		t.Fatal("Mode* constants disagree with IsEnabledMode")
	}
	if IsActuatingMode(ModeOff) || IsActuatingMode(ModeShadow) || !IsActuatingMode(ModeAB) || !IsActuatingMode(ModeActive) {
		t.Fatal("Mode* constants disagree with IsActuatingMode")
	}
	if ShouldActuate(ModeAB, ArmControl) || !ShouldActuate(ModeAB, ArmTreatment) || !ShouldActuate(ModeActive, ArmTreatment) {
		t.Fatal("Mode*/Arm* constants disagree with ShouldActuate")
	}
	if StrategyForCategory(CategoryThinkingEffort) != StrategyThinkingOnly ||
		StrategyForCategory(CategoryModelTier) != StrategyModelTier ||
		StrategyForCategory("") != StrategyAuto {
		t.Fatal("Category*/Strategy* constants disagree with StrategyForCategory")
	}
	if !IsStartEvalClaimableStatus(StatusUnclaimed) || !IsStartEvalClaimableStatus(StatusWaitingPaths) || IsStartEvalClaimableStatus(StatusAccepted) {
		t.Fatal("Status* constants disagree with IsStartEvalClaimableStatus")
	}

	rng := rand.New(rand.NewPCG(0x20a7_1c70, 0x2026_1216))
	modeCands := []string{"", ModeOff, ModeShadow, ModeAB, ModeActive, "other"}
	armCands := []string{"", ArmControl, ArmTreatment, "other"}
	catCands := []string{"", CategoryThinkingEffort, CategoryModelTier, "other"}
	statusCands := []string{"", StatusUnclaimed, StatusWaitingPaths, StatusAccepted, StatusRejected, "active", "waiting_deps"}
	actionCands := []string{"", ActionKeep, ActionTaperThinking, ActionTaperModel, ActionEscalate, "other"}

	for i := range 2500 {
		m := randomAdversarialString(rng, modeCands)
		if got, want := IsEnabledMode(m), origIsEnabledMode(m); got != want {
			t.Fatalf("IsEnabledMode gen/%04d (%q): got %t, want %t", i, m, got, want)
		}
		if got, want := IsActuatingMode(m), origIsActuatingMode(m); got != want {
			t.Fatalf("IsActuatingMode gen/%04d (%q): got %t, want %t", i, m, got, want)
		}

		a := randomAdversarialString(rng, armCands)
		if got, want := ShouldActuate(m, a), origShouldActuate(m, a); got != want {
			t.Fatalf("ShouldActuate gen/%04d (%q, %q): got %t, want %t", i, m, a, got, want)
		}

		c := randomAdversarialString(rng, catCands)
		if got, want := StrategyForCategory(c), origStrategyForCategory(c); got != want {
			t.Fatalf("StrategyForCategory gen/%04d (%q): got %q, want %q", i, c, got, want)
		}

		st := randomAdversarialString(rng, statusCands)
		if got, want := IsStartEvalClaimableStatus(st), origIsStartEvalClaimableStatus(st); got != want {
			t.Fatalf("IsStartEvalClaimableStatus gen/%04d (%q): got %t, want %t", i, st, got, want)
		}
	}

	randUint := func() uint64 {
		switch rng.IntN(5) {
		case 0:
			return uint64(rng.IntN(6))
		case 1:
			return math.MaxUint64 - uint64(rng.IntN(4))
		case 2:
			return uint64(1) << uint(rng.IntN(64))
		default:
			return rng.Uint64()
		}
	}
	for i := range 2500 {
		gen := randUint()
		blk := gen
		switch rng.IntN(4) {
		case 0:
			blk = 0
		case 1:
			if blk < math.MaxUint64 {
				blk++
			}
		case 2:
			blk = randUint()
		}
		exp := rng.IntN(2) == 1
		spill := rng.IntN(2) == 1

		if got, want := IsMidTaskTaperDownBlocked(gen, blk, exp, spill), origIsMidTaskTaperDownBlocked(gen, blk, exp, spill); got != want {
			t.Fatalf("IsMidTaskTaperDownBlocked gen/%04d (%d,%d,%t,%t): got %t, want %t", i, gen, blk, exp, spill, got, want)
		}

		act := randomAdversarialString(rng, actionCands)
		if got, want := CanCommitMidTaskAction(act, gen, blk, exp, spill), origCanCommitMidTaskAction(act, gen, blk, exp, spill); got != want {
			t.Fatalf("CanCommitMidTaskAction gen/%04d (%q,%d,%d,%t,%t): got %t, want %t", i, act, gen, blk, exp, spill, got, want)
		}
	}
}

var (
	benchRoutingBoolSink bool
	benchRoutingStrSink  string
)

func BenchmarkIsEnabledMode(b *testing.B) {
	inputs := []string{"shadow", "ab", "ACTIVE", "off", ""}
	b.Run("old", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			acc = origIsEnabledMode(inputs[i%len(inputs)])
		}
		benchRoutingBoolSink = acc
	})
	b.Run("new", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			acc = IsEnabledMode(inputs[i%len(inputs)])
		}
		benchRoutingBoolSink = acc
	})
}

func BenchmarkIsActuatingMode(b *testing.B) {
	inputs := []string{"ab", "ACTIVE", "shadow", "off", ""}
	b.Run("old", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			acc = origIsActuatingMode(inputs[i%len(inputs)])
		}
		benchRoutingBoolSink = acc
	})
	b.Run("new", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			acc = IsActuatingMode(inputs[i%len(inputs)])
		}
		benchRoutingBoolSink = acc
	})
}

func BenchmarkShouldActuate(b *testing.B) {
	modes := []string{"ab", "active", "shadow", "off"}
	arms := []string{"treatment", "control"}
	b.Run("old", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			acc = origShouldActuate(modes[i%len(modes)], arms[i%len(arms)])
		}
		benchRoutingBoolSink = acc
	})
	b.Run("new", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			acc = ShouldActuate(modes[i%len(modes)], arms[i%len(arms)])
		}
		benchRoutingBoolSink = acc
	})
}

func BenchmarkStrategyForCategory(b *testing.B) {
	cats := []string{CategoryThinkingEffort, CategoryModelTier, "other", ""}
	b.Run("old", func(b *testing.B) {
		var acc string
		for i := range b.N {
			acc = origStrategyForCategory(cats[i%len(cats)])
		}
		benchRoutingStrSink = acc
	})
	b.Run("new", func(b *testing.B) {
		var acc string
		for i := range b.N {
			acc = StrategyForCategory(cats[i%len(cats)])
		}
		benchRoutingStrSink = acc
	})
}

func BenchmarkIsStartEvalClaimableStatus(b *testing.B) {
	statuses := []string{StatusUnclaimed, "WAITING_PATHS", "active", StatusAccepted}
	b.Run("old", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			acc = origIsStartEvalClaimableStatus(statuses[i%len(statuses)])
		}
		benchRoutingBoolSink = acc
	})
	b.Run("new", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			acc = IsStartEvalClaimableStatus(statuses[i%len(statuses)])
		}
		benchRoutingBoolSink = acc
	})
}

func BenchmarkIsMidTaskTaperDownBlocked(b *testing.B) {
	gens := []uint64{1, 2, 1, 1}
	blks := []uint64{0, 0, 2, 0}
	exps := []bool{false, false, false, true}
	spills := []bool{false, false, false, false}
	b.Run("old", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			k := i % len(gens)
			acc = origIsMidTaskTaperDownBlocked(gens[k], blks[k], exps[k], spills[k])
		}
		benchRoutingBoolSink = acc
	})
	b.Run("new", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			k := i % len(gens)
			acc = IsMidTaskTaperDownBlocked(gens[k], blks[k], exps[k], spills[k])
		}
		benchRoutingBoolSink = acc
	})
}

func BenchmarkCanCommitMidTaskAction(b *testing.B) {
	acts := []string{ActionTaperModel, ActionEscalate, ActionTaperThinking, ActionKeep}
	gens := []uint64{1, 2, 1, 1}
	blks := []uint64{0, 2, 2, 0}
	exps := []bool{false, true, false, false}
	spills := []bool{false, true, false, false}
	b.Run("old", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			k := i % len(acts)
			acc = origCanCommitMidTaskAction(acts[k], gens[k], blks[k], exps[k], spills[k])
		}
		benchRoutingBoolSink = acc
	})
	b.Run("new", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			k := i % len(acts)
			acc = CanCommitMidTaskAction(acts[k], gens[k], blks[k], exps[k], spills[k])
		}
		benchRoutingBoolSink = acc
	})
}
