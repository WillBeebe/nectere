package swarm

import (
	"errors"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/schema"
)

func TestAuthorityFailurePreservesRestrictions(t *testing.T) {
	failure := errors.New("evaluator unavailable")
	permissive := SwarmAuthorityPermissionPolicyResult{Policy: schema.PermissionPolicyYOLO}
	if got := permissionPolicyResult(permissive, failure); got != schema.PermissionPolicyStrict {
		t.Fatalf("evaluator error selected permission %q", got)
	}
	if got := permissionPolicyResult(SwarmAuthorityPermissionPolicyResult{Policy: "unrecognized"}, nil); got != schema.PermissionPolicyStrict {
		t.Fatalf("unexpected evaluator result selected permission %q", got)
	}
	if got := normalizePolicy("unrecognized"); got != schema.PermissionPolicyYOLO {
		t.Fatalf("unknown input should preserve the compatibility default, got %q", got)
	}
	for requested, want := range map[int]int{-1: 2, 0: 2, 1: 2, 3: 3} {
		if got := witnessCountResult(requested, SwarmAuthorityWitnessMinimumResult{}, failure); got != want {
			t.Errorf("evaluator error with %d witnesses selected %d, want %d", requested, got, want)
		}
	}
}

func TestMemberQuotaConsistency(t *testing.T) {
	for _, class := range []string{"unknown", "default", "auditor", "flash-lite", "zero-token"} {
		for _, role := range []string{RoleVerifier, RoleBroker, RoleWorker, RoleAccordCompiler} {
			in := memberQuotaInput(class, role)
			q, err := DecideMemberQuota(in)
			if err != nil {
				t.Fatal(err)
			}
			if q.UsesReserve != (q.Effective == QuotaClassVerifier) || q.ZeroTokenExec != (q.Effective == QuotaClassZeroToken) {
				t.Fatalf("contradictory decisions for %+v: %+v", in, q)
			}
			in.ExecutableAgent = true
			exec, err := DecideMemberQuota(in)
			if err != nil || !exec.ZeroTokenExec || q.Effective != exec.Effective || q.UsesReserve != exec.UsesReserve {
				t.Fatalf("execution override changed class or reserve for %+v: %+v, %v", in, exec, err)
			}
		}
	}
}
