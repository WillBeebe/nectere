package execruntime

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const builtinRoleOraclePath = "testdata/builtin_role_valid_oracle.json"

type builtinRoleOracleCase struct {
	Role BuiltinRole `json:"role"`
	Want bool        `json:"want"`
}

func origBuiltinRoleValid(r BuiltinRole) bool {
	switch r {
	case RoleActuator,
		RoleBFTAuthority,
		RoleBudgetTreasurer,
		RoleCustodyGate,
		RoleEventSentinel,
		RoleLivenessDetector,
		RoleMeshBroker,
		RoleProofVerifier,
		RoleThresholdCustodian,
		RoleVerifyWorker:
		return true
	default:
		return false
	}
}

func TestBuiltinRoleValidOracleAndParity(t *testing.T) {
	boundary := []BuiltinRole{
		"", RoleActuator, RoleBFTAuthority, RoleBudgetTreasurer, RoleCustodyGate,
		RoleEventSentinel, RoleLivenessDetector, RoleMeshBroker, RoleProofVerifier,
		RoleThresholdCustodian, RoleVerifyWorker, "unknown", "actuator ", "\xff",
		BuiltinRole(strings.Repeat("a", 2050)),
	}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := make([]builtinRoleOracleCase, 0, len(boundary))
		for _, r := range boundary {
			cases = append(cases, builtinRoleOracleCase{Role: r, Want: origBuiltinRoleValid(r)})
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(builtinRoleOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(builtinRoleOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(builtinRoleOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", builtinRoleOraclePath, err)
	}
	var cases []builtinRoleOracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		if got := tc.Role.Valid(); got != tc.Want {
			t.Fatalf("oracle[%d] (%q)=%v, want %v", i, tc.Role, got, tc.Want)
		}
	}

	rng := rand.New(rand.NewPCG(0x9999, 0xaaaa))
	for i := range 2500 {
		r := boundary[rng.IntN(len(boundary))]
		if got, want := r.Valid(), origBuiltinRoleValid(r); got != want {
			t.Fatalf("parity[%d] (%q)=%v, want %v", i, r, got, want)
		}
	}
}

func BenchmarkBuiltinRoleValid_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origBuiltinRoleValid(RoleVerifyWorker)
	}
}

func BenchmarkBuiltinRoleValid_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = RoleVerifyWorker.Valid()
	}
}
