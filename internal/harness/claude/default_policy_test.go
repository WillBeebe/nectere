package claude

import (
	"os"
	"slices"
	"testing"
)

func TestUnsetApprovalPolicyDefaultsToYolo(t *testing.T) {
	want := "bypassPermissions"
	if os.Geteuid() == 0 {
		want = "acceptEdits"
	}
	if mode, _, _ := resolveEffectivePermissionMode(TurnRequest{}); mode != want {
		t.Fatalf("mode = %q, want %q", mode, want)
	}
	args := BuildCLIArgs(TurnRequest{}, nil)
	if i := slices.Index(args, "--permission-mode"); i < 0 || args[i+1] != want {
		t.Fatalf("args missing --permission-mode %s: %v", want, args)
	}
}
