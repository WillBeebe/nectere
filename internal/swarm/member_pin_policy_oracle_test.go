package swarm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

const memberPinOraclePath = "testdata/member_pin_oracle.json"

type memberPinOracleFixture struct {
	Version             int                             `json:"version"`
	Profile             string                          `json:"profile"`
	Models              []string                        `json:"models"`
	Roles               []string                        `json:"roles"`
	EffectiveQCs        []string                        `json:"effective_qcs"`
	SpawnModels         []string                        `json:"spawn_models"`
	SpawnRoleQCs        []memberPinRoleQC               `json:"spawn_role_qcs"`
	PinPolicyCases      []memberPinPolicyOracleCase     `json:"pin_policy_cases"`
	SpawnSpilloverCases []spawnAllowSpilloverOracleCase `json:"spawn_spillover_cases"`
}

type memberPinRoleQC struct {
	Role        string `json:"role"`
	EffectiveQC string `json:"effective_qc"`
}

type memberPinPolicyOracleCase struct {
	RawModel             string `json:"raw_model"`
	Role                 string `json:"role"`
	EffectiveQC          string `json:"effective_qc"`
	ExplicitModelPin     bool   `json:"explicit_model_pin,omitempty"`
	AllowSpillover       bool   `json:"allow_spillover,omitempty"`
	StrictModelPin       bool   `json:"strict_model_pin,omitempty"`
	WantErr              bool   `json:"want_err"`
	ErrText              string `json:"err_text,omitempty"`
	WasEmptyModelReq     bool   `json:"was_empty_model_req,omitempty"`
	IsAutoReq            bool   `json:"is_auto_req,omitempty"`
	ExplicitPin          bool   `json:"explicit_pin,omitempty"`
	StrictPin            bool   `json:"strict_pin,omitempty"`
	SoftWorkerPin        bool   `json:"soft_worker_pin,omitempty"`
	ForceStrictNoSpill   bool   `json:"force_strict_no_spill,omitempty"`
	PolicyAllowSpillover bool   `json:"policy_allow_spillover,omitempty"`
	PersistedNonCodex    bool   `json:"persisted_non_codex,omitempty"`
	PersistedCodex       bool   `json:"persisted_codex,omitempty"`
}

type spawnAllowSpilloverOracleCase struct {
	RequestedModel           string `json:"requested_model"`
	Role                     string `json:"role"`
	EffectiveQC              string `json:"effective_qc"`
	ExplicitModelPin         bool   `json:"explicit_model_pin,omitempty"`
	AllowSpillover           bool   `json:"allow_spillover,omitempty"`
	StrictModelPin           bool   `json:"strict_model_pin,omitempty"`
	ReqExplicitModelPin      bool   `json:"req_explicit_model_pin,omitempty"`
	IsAuto                   bool   `json:"is_auto,omitempty"`
	IsFlashTrustWorker       bool   `json:"is_flash_trust_worker,omitempty"`
	AnthropicFamilyExhausted bool   `json:"anthropic_family_exhausted,omitempty"`
	RequireStrictCrossFamily bool   `json:"require_strict_cross_family,omitempty"`
	CodexCatalog             bool   `json:"codex_catalog,omitempty"`
	WantAllowSpillover       bool   `json:"want_allow_spillover"`
}

func memberPinOracleInputs() (models, roles, qcs, spawnModels []string, spawnRoleQCs []memberPinRoleQC) {
	models = []string{
		"",
		"   ",
		"auto",
		"auto:complex",
		"  AUTO:trivial  ",
		"flash-lite",
		"lite",
		"pro-next",
		"opus-high",
		"gpt-6-luna:medium",
	}
	roles = []string{
		"",
		RoleWorker,
		RolePlanner,
		RoleVerifier,
		RoleCoordinator,
		RoleBroker,
		RoleHealer,
		RoleAccordCompiler,
	}
	qcs = []string{
		"",
		QuotaClassWorker,
		QuotaClassVerifier,
		QuotaClassStandard,
		QuotaClassZeroToken,
	}
	spawnModels = []string{
		"",
		"auto",
		"flash-lite",
		"lite",
		"pro-next",
		"opus-high",
		"gpt-6-luna:medium",
	}
	// All four (IsWorkerLikeRole, UsesVerifierReserve) quadrants across Role x EffectiveQC.
	spawnRoleQCs = []memberPinRoleQC{
		{Role: RoleWorker, EffectiveQC: QuotaClassWorker},
		{Role: RoleWorker, EffectiveQC: QuotaClassVerifier},
		{Role: RoleVerifier, EffectiveQC: QuotaClassVerifier},
		{Role: RoleVerifier, EffectiveQC: QuotaClassStandard},
	}
	return models, roles, qcs, spawnModels, spawnRoleQCs
}

func buildMemberPinOracleFixtureFromCurrentCode() (memberPinOracleFixture, error) {
	models, roles, qcs, spawnModels, spawnRoleQCs := memberPinOracleInputs()
	bools := []bool{false, true}

	pinCases := make([]memberPinPolicyOracleCase, 0, len(models)*len(roles)*len(qcs)*8)
	for _, rawModel := range models {
		for _, role := range roles {
			for _, qc := range qcs {
				for _, expPin := range bools {
					for _, allowSpill := range bools {
						for _, strictPin := range bools {
							pol, err := resolveMemberPinPolicy(memberPinPolicyInput{
								RawModel:         rawModel,
								Role:             role,
								EffectiveQC:      qc,
								ExplicitModelPin: expPin,
								AllowSpillover:   allowSpill,
								StrictModelPin:   strictPin,
							})
							rec := memberPinPolicyOracleCase{
								RawModel:         rawModel,
								Role:             role,
								EffectiveQC:      qc,
								ExplicitModelPin: expPin,
								AllowSpillover:   allowSpill,
								StrictModelPin:   strictPin,
							}
							if err != nil {
								rec.WantErr = true
								rec.ErrText = err.Error()
							} else {
								rec.WasEmptyModelReq = pol.WasEmptyModelReq
								rec.IsAutoReq = pol.IsAutoReq
								rec.ExplicitPin = pol.ExplicitPin
								rec.StrictPin = pol.StrictPin
								rec.SoftWorkerPin = pol.SoftWorkerPin
								rec.ForceStrictNoSpill = pol.ForceStrictNoSpill
								rec.PolicyAllowSpillover = pol.AllowSpillover
								rec.PersistedNonCodex = pol.persistedAllowSpillover(false)
								rec.PersistedCodex = pol.persistedAllowSpillover(true)
							}
							pinCases = append(pinCases, rec)
						}
					}
				}
			}
		}
	}

	spawnCases := make([]spawnAllowSpilloverOracleCase, 0, len(spawnModels)*len(spawnRoleQCs)*6*64)
	for _, reqModel := range spawnModels {
		for _, rq := range spawnRoleQCs {
			for _, expPin := range bools {
				for _, allowSpill := range bools {
					for _, strictPin := range bools {
						pol, err := resolveMemberPinPolicy(memberPinPolicyInput{
							RawModel:         reqModel,
							Role:             rq.Role,
							EffectiveQC:      rq.EffectiveQC,
							ExplicitModelPin: expPin,
							AllowSpillover:   allowSpill,
							StrictModelPin:   strictPin,
						})
						if err != nil {
							continue
						}
						for _, reqExpPin := range bools {
							for _, isAuto := range bools {
								for _, isFlashTrust := range bools {
									for _, anthExh := range bools {
										for _, reqCrossFam := range bools {
											for _, codexCat := range bools {
												got := resolveSpawnAllowSpillover(spawnCascadeSpillInput{
													RequestedModel:           reqModel,
													Role:                     rq.Role,
													EffectiveQC:              rq.EffectiveQC,
													Policy:                   pol,
													ReqExplicitModelPin:      reqExpPin,
													IsAuto:                   isAuto,
													IsFlashTrustWorker:       isFlashTrust,
													AnthropicFamilyExhausted: anthExh,
													RequireStrictCrossFamily: reqCrossFam,
													CodexCatalog:             codexCat,
												})
												spawnCases = append(spawnCases, spawnAllowSpilloverOracleCase{
													RequestedModel:           reqModel,
													Role:                     rq.Role,
													EffectiveQC:              rq.EffectiveQC,
													ExplicitModelPin:         expPin,
													AllowSpillover:           allowSpill,
													StrictModelPin:           strictPin,
													ReqExplicitModelPin:      reqExpPin,
													IsAuto:                   isAuto,
													IsFlashTrustWorker:       isFlashTrust,
													AnthropicFamilyExhausted: anthExh,
													RequireStrictCrossFamily: reqCrossFam,
													CodexCatalog:             codexCat,
													WantAllowSpillover:       got,
												})
											}
										}
									}
								}
							}
						}
					}
				}
			}
		}
	}

	return memberPinOracleFixture{
		Version:             1,
		Profile:             modelprofile.PublicDefault().Name,
		Models:              models,
		Roles:               roles,
		EffectiveQCs:        qcs,
		SpawnModels:         spawnModels,
		SpawnRoleQCs:        spawnRoleQCs,
		PinPolicyCases:      pinCases,
		SpawnSpilloverCases: spawnCases,
	}, nil
}

func encodeMemberPinOracleJSON(f memberPinOracleFixture) ([]byte, error) {
	var buf bytes.Buffer
	writeHeaderField := func(k string, v any) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		fmt.Fprintf(&buf, "  %q: %s,\n", k, b)
		return nil
	}
	buf.WriteString("{\n")
	for _, kv := range []struct {
		k string
		v any
	}{
		{"version", f.Version},
		{"profile", f.Profile},
		{"models", f.Models},
		{"roles", f.Roles},
		{"effective_qcs", f.EffectiveQCs},
		{"spawn_models", f.SpawnModels},
		{"spawn_role_qcs", f.SpawnRoleQCs},
	} {
		if err := writeHeaderField(kv.k, kv.v); err != nil {
			return nil, err
		}
	}

	buf.WriteString("  \"pin_policy_cases\": [\n")
	for i, c := range f.PinPolicyCases {
		b, err := json.Marshal(c)
		if err != nil {
			return nil, err
		}
		buf.WriteString("    ")
		buf.Write(b)
		if i+1 < len(f.PinPolicyCases) {
			buf.WriteByte(',')
		}
		buf.WriteByte('\n')
	}
	buf.WriteString("  ],\n")

	buf.WriteString("  \"spawn_spillover_cases\": [\n")
	for i, c := range f.SpawnSpilloverCases {
		b, err := json.Marshal(c)
		if err != nil {
			return nil, err
		}
		buf.WriteString("    ")
		buf.Write(b)
		if i+1 < len(f.SpawnSpilloverCases) {
			buf.WriteByte(',')
		}
		buf.WriteByte('\n')
	}
	buf.WriteString("  ]\n}\n")
	return buf.Bytes(), nil
}

func TestMemberPinPolicyOracle(t *testing.T) {
	t.Cleanup(modelprofile.SetActiveForTest(modelprofile.PublicDefault()))

	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix, err := buildMemberPinOracleFixtureFromCurrentCode()
		if err != nil {
			t.Fatalf("buildMemberPinOracleFixtureFromCurrentCode: %v", err)
		}
		raw, err := encodeMemberPinOracleJSON(fix)
		if err != nil {
			t.Fatalf("encodeMemberPinOracleJSON: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(memberPinOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(memberPinOraclePath, raw, 0o644); err != nil {
			t.Fatalf("write oracle fixture: %v", err)
		}
		t.Logf("generated %s: %d pin cases, %d spawn cases (%d bytes)",
			memberPinOraclePath, len(fix.PinPolicyCases), len(fix.SpawnSpilloverCases), len(raw))
	}

	raw, err := os.ReadFile(memberPinOraclePath)
	if err != nil {
		t.Fatalf("read oracle fixture %s: %v", memberPinOraclePath, err)
	}
	var fix memberPinOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", memberPinOraclePath, err)
	}

	models, roles, qcs, spawnModels, spawnRoleQCs := memberPinOracleInputs()
	if wantPin := len(models) * len(roles) * len(qcs) * 8; len(fix.PinPolicyCases) != wantPin {
		t.Fatalf("pin_policy_cases count = %d, want %d", len(fix.PinPolicyCases), wantPin)
	}
	if wantSpawn := len(spawnModels) * len(spawnRoleQCs) * 6 * 64; len(fix.SpawnSpilloverCases) != wantSpawn {
		t.Fatalf("spawn_spillover_cases count = %d, want %d", len(fix.SpawnSpilloverCases), wantSpawn)
	}

	seenPinBools := make(map[[3]bool]int, 8)
	for i, tc := range fix.PinPolicyCases {
		seenPinBools[[3]bool{tc.ExplicitModelPin, tc.AllowSpillover, tc.StrictModelPin}]++
		pol, err := resolveMemberPinPolicy(memberPinPolicyInput{
			RawModel:         tc.RawModel,
			Role:             tc.Role,
			EffectiveQC:      tc.EffectiveQC,
			ExplicitModelPin: tc.ExplicitModelPin,
			AllowSpillover:   tc.AllowSpillover,
			StrictModelPin:   tc.StrictModelPin,
		})
		if tc.WantErr {
			if err == nil {
				t.Fatalf("pin case %d (%+v): expected error %q, got nil", i, tc, tc.ErrText)
			}
			if err.Error() != tc.ErrText {
				t.Fatalf("pin case %d: err=%q, want %q", i, err.Error(), tc.ErrText)
			}
			continue
		}
		if err != nil {
			t.Fatalf("pin case %d (%+v): unexpected error: %v", i, tc, err)
		}
		if pol.WasEmptyModelReq != tc.WasEmptyModelReq ||
			pol.IsAutoReq != tc.IsAutoReq ||
			pol.ExplicitPin != tc.ExplicitPin ||
			pol.StrictPin != tc.StrictPin ||
			pol.SoftWorkerPin != tc.SoftWorkerPin ||
			pol.ForceStrictNoSpill != tc.ForceStrictNoSpill ||
			pol.AllowSpillover != tc.PolicyAllowSpillover {
			t.Fatalf("pin case %d (%q, role=%q, qc=%q, exp=%v, spill=%v, strict=%v): got %+v, want {empty:%v auto:%v exp:%v strict:%v soft:%v forceStrict:%v allowSpill:%v}",
				i, tc.RawModel, tc.Role, tc.EffectiveQC, tc.ExplicitModelPin, tc.AllowSpillover, tc.StrictModelPin,
				pol, tc.WasEmptyModelReq, tc.IsAutoReq, tc.ExplicitPin, tc.StrictPin, tc.SoftWorkerPin, tc.ForceStrictNoSpill, tc.PolicyAllowSpillover)
		}
		if got := pol.persistedAllowSpillover(false); got != tc.PersistedNonCodex {
			t.Fatalf("pin case %d persistedAllowSpillover(false)=%v, want %v", i, got, tc.PersistedNonCodex)
		}
		if got := pol.persistedAllowSpillover(true); got != tc.PersistedCodex {
			t.Fatalf("pin case %d persistedAllowSpillover(true)=%v, want %v", i, got, tc.PersistedCodex)
		}
	}
	if len(seenPinBools) != 8 {
		t.Fatalf("expected all 8 pin boolean combinations, saw %d", len(seenPinBools))
	}

	seenSpawnBools := make(map[[9]bool]int, 6*64)
	for i, tc := range fix.SpawnSpilloverCases {
		seenSpawnBools[[9]bool{
			tc.ExplicitModelPin, tc.AllowSpillover, tc.StrictModelPin,
			tc.ReqExplicitModelPin, tc.IsAuto, tc.IsFlashTrustWorker,
			tc.AnthropicFamilyExhausted, tc.RequireStrictCrossFamily, tc.CodexCatalog,
		}]++
		pol, err := resolveMemberPinPolicy(memberPinPolicyInput{
			RawModel:         tc.RequestedModel,
			Role:             tc.Role,
			EffectiveQC:      tc.EffectiveQC,
			ExplicitModelPin: tc.ExplicitModelPin,
			AllowSpillover:   tc.AllowSpillover,
			StrictModelPin:   tc.StrictModelPin,
		})
		if err != nil {
			t.Fatalf("spawn case %d: resolveMemberPinPolicy unexpected error: %v", i, err)
		}
		got := resolveSpawnAllowSpillover(spawnCascadeSpillInput{
			RequestedModel:           tc.RequestedModel,
			Role:                     tc.Role,
			EffectiveQC:              tc.EffectiveQC,
			Policy:                   pol,
			ReqExplicitModelPin:      tc.ReqExplicitModelPin,
			IsAuto:                   tc.IsAuto,
			IsFlashTrustWorker:       tc.IsFlashTrustWorker,
			AnthropicFamilyExhausted: tc.AnthropicFamilyExhausted,
			RequireStrictCrossFamily: tc.RequireStrictCrossFamily,
			CodexCatalog:             tc.CodexCatalog,
		})
		if got != tc.WantAllowSpillover {
			t.Fatalf("spawn case %d (%+v): resolveSpawnAllowSpillover=%v, want %v", i, tc, got, tc.WantAllowSpillover)
		}
	}
	if len(seenSpawnBools) != 6*64 {
		t.Fatalf("expected all 384 valid spawn boolean combinations, saw %d", len(seenSpawnBools))
	}
}
