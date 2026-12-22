package claude

import (
	"os"
	"slices"
	"testing"
)

func TestUnsetApprovalPolicyDefaultsToYolo(t *testing.T) {
	if mode, deny, allow := resolveEffectivePermissionMode(TurnRequest{}, 1000); mode != "bypassPermissions" || deny != "" || allow != "" {
		t.Fatalf("non-root default = (%q, %q, %q), want (bypassPermissions, \"\", \"\")", mode, deny, allow)
	}
	if mode, deny, allow := resolveEffectivePermissionMode(TurnRequest{}, 0); mode != "dontAsk" || deny != "" || allow != rootDefaultWorkerAllowedTools {
		t.Fatalf("root default = (%q, %q, %q), want (dontAsk, \"\", %q)", mode, deny, allow, rootDefaultWorkerAllowedTools)
	}
	want := "bypassPermissions"
	if os.Geteuid() == 0 {
		want = "dontAsk"
	}
	args := BuildCLIArgs(TurnRequest{}, nil)
	if i := slices.Index(args, "--permission-mode"); i < 0 || args[i+1] != want {
		t.Fatalf("args missing --permission-mode %s: %v", want, args)
	}
	rootArgs := buildCLIArgs(TurnRequest{}, nil, 0)
	if i := slices.Index(rootArgs, "--permission-mode"); i < 0 || rootArgs[i+1] != "dontAsk" {
		t.Fatalf("root args missing --permission-mode dontAsk: %v", rootArgs)
	}
	if i := slices.Index(rootArgs, "--allowedTools"); i < 0 || rootArgs[i+1] != rootDefaultWorkerAllowedTools {
		t.Fatalf("root args missing --allowedTools %q: %v", rootDefaultWorkerAllowedTools, rootArgs)
	}
}
