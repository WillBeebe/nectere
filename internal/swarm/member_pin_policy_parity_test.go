package swarm

import (
	"errors"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm/modelprofile"
)

// Exact pre-port Go decision logic kept as an independent oracle for Criterion 3 parity.
func oracleValidateMemberModelPinFlags(strictModelPin, allowSpillover bool) error {
	if strictModelPin && allowSpillover {
		return errStrictPinAndSpilloverConflict
	}
	return nil
}

func oracleResolveMemberPinPolicy(in memberPinPolicyInput) (memberPinPolicy, error) {
	if err := oracleValidateMemberModelPinFlags(in.StrictModelPin, in.AllowSpillover); err != nil {
		return memberPinPolicy{}, err
	}
	raw := strings.TrimSpace(in.RawModel)
	wasEmpty := raw == ""
	isAuto := strings.EqualFold(raw, "auto") || strings.HasPrefix(strings.ToLower(raw), "auto:")
	explicitPin := in.ExplicitModelPin || (raw != "" && !isAuto)
	strictPin := explicitPin && (in.StrictModelPin || (in.ExplicitModelPin && !in.AllowSpillover))
	softWorkerPin := explicitPin && !strictPin && IsWorkerLikeRole(in.Role) && !UsesVerifierReserve(in.EffectiveQC, in.Role)
	return memberPinPolicy{
		WasEmptyModelReq:   wasEmpty,
		IsAutoReq:          isAuto,
		ExplicitPin:        explicitPin,
		StrictPin:          strictPin,
		SoftWorkerPin:      softWorkerPin,
		ForceStrictNoSpill: strictPin && in.StrictModelPin,
		AllowSpillover:     in.AllowSpillover,
	}, nil
}

func oraclePersistedAllowSpillover(p memberPinPolicy, codex bool) bool {
	return p.AllowSpillover || (p.SoftWorkerPin && !codex)
}

func oracleResolveSpawnAllowSpillover(in spawnCascadeSpillInput) bool {
	if in.Policy.ForceStrictNoSpill {
		return false
	}
	allowSpill := in.Policy.AllowSpillover ||
		in.IsAuto ||
		(in.Policy.WasEmptyModelReq && !in.ReqExplicitModelPin) ||
		(IsLiteCascadeQuery(in.RequestedModel) && !in.ReqExplicitModelPin) ||
		(UsesVerifierReserve(in.EffectiveQC, in.Role) && (!in.Policy.ExplicitPin || inferModelFamily("", "", in.RequestedModel) == "anthropic")) ||
		in.IsFlashTrustWorker ||
		(in.Policy.SoftWorkerPin && !in.CodexCatalog)
	if !allowSpill && !in.ReqExplicitModelPin && inferModelFamily("", "", in.RequestedModel) == "anthropic" &&
		in.AnthropicFamilyExhausted && !in.RequireStrictCrossFamily {
		allowSpill = true
	}
	return allowSpill
}

func TestMemberPinPolicyFariParityFullSpace(t *testing.T) {
	t.Cleanup(modelprofile.SetActiveForTest(modelprofile.PublicDefault()))
	bools := []bool{false, true}

	// 1. Validate flags across all 4 boolean pairs.
	for _, strictPin := range bools {
		for _, allowSpill := range bools {
			gotErr := validateMemberModelPinFlags(strictPin, allowSpill)
			wantErr := oracleValidateMemberModelPinFlags(strictPin, allowSpill)
			if (gotErr != nil) != (wantErr != nil) {
				t.Fatalf("validateMemberModelPinFlags(%v, %v): got err=%v, want err=%v", strictPin, allowSpill, gotErr, wantErr)
			}
			if gotErr != nil && !errors.Is(gotErr, wantErr) {
				t.Fatalf("validateMemberModelPinFlags(%v, %v): got err=%v, want %v", strictPin, allowSpill, gotErr, wantErr)
			}
		}
	}

	// 2. Full enumerated (rawModel x role x effectiveQC x 8 flag combinations) space for resolveMemberPinPolicy & persistedAllowSpillover.
	models, roles, qcs, spawnModels, spawnRoleQCs := memberPinOracleInputs()
	checkedPin := 0
	for _, rawModel := range models {
		for _, role := range roles {
			for _, qc := range qcs {
				for _, expPin := range bools {
					for _, allowSpill := range bools {
						for _, strictPin := range bools {
							in := memberPinPolicyInput{
								RawModel:         rawModel,
								Role:             role,
								EffectiveQC:      qc,
								ExplicitModelPin: expPin,
								AllowSpillover:   allowSpill,
								StrictModelPin:   strictPin,
							}
							got, gotErr := resolveMemberPinPolicy(in)
							want, wantErr := oracleResolveMemberPinPolicy(in)
							if (gotErr != nil) != (wantErr != nil) {
								t.Fatalf("resolveMemberPinPolicy(%+v): err mismatch got=%v want=%v", in, gotErr, wantErr)
							}
							if gotErr != nil {
								if gotErr.Error() != wantErr.Error() {
									t.Fatalf("resolveMemberPinPolicy(%+v): err=%q want=%q", in, gotErr, wantErr)
								}
							} else {
								if got != want {
									t.Fatalf("resolveMemberPinPolicy(%+v): got %+v want %+v", in, got, want)
								}
								for _, codex := range bools {
									if gotP, wantP := got.persistedAllowSpillover(codex), oraclePersistedAllowSpillover(want, codex); gotP != wantP {
										t.Fatalf("persistedAllowSpillover(%v) on %+v: got %v want %v", codex, got, gotP, wantP)
									}
								}
							}
							checkedPin++
						}
					}
				}
			}
		}
	}
	if wantCount := len(models) * len(roles) * len(qcs) * 8; checkedPin != wantCount {
		t.Fatalf("checkedPin=%d want %d", checkedPin, wantCount)
	}

	// 3. Full enumerated spawn cascade space (10,752 combinations) against original Go oracle.
	checkedSpawn := 0
	for _, reqModel := range spawnModels {
		for _, rq := range spawnRoleQCs {
			for _, expPin := range bools {
				for _, allowSpill := range bools {
					for _, strictPin := range bools {
						pol, err := oracleResolveMemberPinPolicy(memberPinPolicyInput{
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
												in := spawnCascadeSpillInput{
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
												}
												if got, want := resolveSpawnAllowSpillover(in), oracleResolveSpawnAllowSpillover(in); got != want {
													t.Fatalf("resolveSpawnAllowSpillover(%+v): got %v want %v", in, got, want)
												}
												checkedSpawn++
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
	if wantSpawn := len(spawnModels) * len(spawnRoleQCs) * 6 * 64; checkedSpawn != wantSpawn {
		t.Fatalf("checkedSpawn=%d want %d", checkedSpawn, wantSpawn)
	}

	// 4. Exhaustive 2^14 = 16,384 boolean vector sweep directly on Fari mode="spawn"
	//    to catch any divergence even on synthetic flag combinations outside PinPolicy combinations.
	for mask := 0; mask < (1 << 14); mask++ {
		bit := func(i int) bool { return (mask & (1 << i)) != 0 }
		fForceStrict := bit(0)
		fAllowSpill := bit(1)
		fIsAuto := bit(2)
		fWasEmpty := bit(3)
		fReqExp := bit(4)
		fLite := bit(5)
		fVerRes := bit(6)
		fPolExp := bit(7)
		fIsAnth := bit(8)
		fFlashTrust := bit(9)
		fSoftWorker := bit(10)
		fCodex := bit(11)
		fAnthExh := bit(12)
		fStrictCross := bit(13)

		in := newPinPolicyBaseInput()
		in.Mode = "spawn"
		in.PolicyForceStrict = fariBoolGlyph(fForceStrict)
		in.PolicyAllowSpill = fariBoolGlyph(fAllowSpill)
		in.IsAuto = fariBoolGlyph(fIsAuto)
		in.PolicyWasEmpty = fariBoolGlyph(fWasEmpty)
		in.ReqExplicitPin = fariBoolGlyph(fReqExp)
		in.LiteCascade = fariBoolGlyph(fLite)
		in.VerifierReserve = fariBoolGlyph(fVerRes)
		in.PolicyExplicitPin = fariBoolGlyph(fPolExp)
		in.IsAnthropic = fariBoolGlyph(fIsAnth)
		in.IsFlashTrust = fariBoolGlyph(fFlashTrust)
		in.PolicySoftWorkerPin = fariBoolGlyph(fSoftWorker)
		in.CodexCatalog = fariBoolGlyph(fCodex)
		in.AnthropicExhausted = fariBoolGlyph(fAnthExh)
		in.StrictCrossFamily = fariBoolGlyph(fStrictCross)

		res, err := DecideMemberPinPolicy(in)
		if err != nil {
			t.Fatalf("DecideMemberPinPolicy(mask=%d): unexpected error %v", mask, err)
		}
		got := res.SpawnSpill == "yes"

		want := false
		if !fForceStrict {
			want = fAllowSpill ||
				fIsAuto ||
				(fWasEmpty && !fReqExp) ||
				(fLite && !fReqExp) ||
				(fVerRes && (!fPolExp || fIsAnth)) ||
				fFlashTrust ||
				(fSoftWorker && !fCodex)
			if !want && !fReqExp && fIsAnth && fAnthExh && !fStrictCross {
				want = true
			}
		}
		if got != want {
			t.Fatalf("exhaustive spawn mask=%014b: got %v want %v", mask, got, want)
		}
	}
}
