package notify

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func resetNotifyTestEnv(t *testing.T) {
	t.Helper()
	comlinkConnectCache.Store(nil)
	t.Cleanup(func() {
		comlinkConnectCache.Store(nil)
	})
	emptyDir := t.TempDir()
	t.Setenv("NECTERE_COMLINK_CONNECT_BIN", "")
	t.Setenv("PLUGIN_ROOT", "")
	t.Setenv("PATH", emptyDir)
	t.Setenv("HOME", emptyDir)
}

func writeFakeComlinkScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", dir, err)
	}
	path := filepath.Join(dir, name)
	content := "#!/bin/sh\n" + body
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatalf("WriteFile(%q): %v", path, err)
	}
	return path
}

func TestSendComlinkEmptyContact(t *testing.T) {
	resetNotifyTestEnv(t)
	for _, contact := range []string{"", "   ", "\t\n "} {
		if err := SendComlink(context.Background(), contact, "hello"); err != nil {
			t.Fatalf("SendComlink(%q) returned unexpected error: %v", contact, err)
		}
	}
}

func TestSendComlinkMissingBinary(t *testing.T) {
	resetNotifyTestEnv(t)
	err := SendComlink(context.Background(), "  alice  ", "hello")
	if err == nil {
		t.Fatal("expected error when comlink-connect binary is missing")
	}
	if !strings.Contains(err.Error(), "comlink-connect binary not found") {
		t.Fatalf("unexpected error message: %v", err)
	}
	if !strings.Contains(err.Error(), `"alice"`) {
		t.Fatalf("expected trimmed contact in error, got: %v", err)
	}
}

func TestSendComlinkSuccessAndArgs(t *testing.T) {
	catBin, err := exec.LookPath("cat")
	if err != nil {
		t.Fatalf("LookPath(cat): %v", err)
	}
	resetNotifyTestEnv(t)
	outDir := t.TempDir()
	argsFile := filepath.Join(outDir, "args.txt")
	stdinFile := filepath.Join(outDir, "stdin.txt")
	bin := writeFakeComlinkScript(t, outDir, "comlink-connect", `printf '%s\n' "$@" > "`+argsFile+`"`+"\n\""+catBin+"\" > \""+stdinFile+"\"\n")
	t.Setenv("NECTERE_COMLINK_CONNECT_BIN", bin)

	if err := SendComlink(context.Background(), "  alice@box  ", "build passed"); err != nil {
		t.Fatalf("SendComlink returned error: %v", err)
	}

	gotArgs, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("ReadFile(args): %v", err)
	}
	wantArgs := "send\n--to\nalice@box\n--message-stdin\n"
	if string(gotArgs) != wantArgs {
		t.Fatalf("args mismatch:\ngot:  %q\nwant: %q", string(gotArgs), wantArgs)
	}

	gotStdin, err := os.ReadFile(stdinFile)
	if err != nil {
		t.Fatalf("ReadFile(stdin): %v", err)
	}
	if string(gotStdin) != "build passed" {
		t.Fatalf("stdin mismatch: got %q, want %q", string(gotStdin), "build passed")
	}
}

func TestSendComlinkMessageTruncationBoundary(t *testing.T) {
	cases := []struct {
		name    string
		msgLen  int
		wantLen int
		suffix  string
	}{
		{
			name:    "exact_limit_not_truncated",
			msgLen:  60000,
			wantLen: 60000,
			suffix:  "aaaaa",
		},
		{
			name:    "over_limit_truncated",
			msgLen:  60001,
			wantLen: 60000 + len("\n...[truncated]"),
			suffix:  "\n...[truncated]",
		},
	}

	catBin, err := exec.LookPath("cat")
	if err != nil {
		t.Fatalf("LookPath(cat): %v", err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resetNotifyTestEnv(t)
			outDir := t.TempDir()
			stdinFile := filepath.Join(outDir, "stdin.txt")
			bin := writeFakeComlinkScript(t, outDir, "comlink-connect", `"`+catBin+`" > "`+stdinFile+`"`+"\n")
			t.Setenv("NECTERE_COMLINK_CONNECT_BIN", bin)

			msg := strings.Repeat("a", tc.msgLen)
			if err := SendComlink(context.Background(), "bob", msg); err != nil {
				t.Fatalf("SendComlink error: %v", err)
			}
			got, err := os.ReadFile(stdinFile)
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			if len(got) != tc.wantLen {
				t.Fatalf("stdin len = %d, want %d", len(got), tc.wantLen)
			}
			if !strings.HasSuffix(string(got), tc.suffix) {
				t.Fatalf("stdin suffix mismatch: got tail %q, want %q", string(got[len(got)-20:]), tc.suffix)
			}
		})
	}
}

func TestSendComlinkCommandFailureAndStderr(t *testing.T) {
	resetNotifyTestEnv(t)
	bin := writeFakeComlinkScript(t, t.TempDir(), "comlink-connect", "echo '  connection refused  ' >&2\nexit 1\n")
	t.Setenv("NECTERE_COMLINK_CONNECT_BIN", bin)

	err := SendComlink(context.Background(), "bob", "ping")
	if err == nil {
		t.Fatal("expected error on non-zero exit")
	}
	for _, want := range []string{`comlink-connect send to "bob" failed`, "exit status 1", "(connection refused)"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q missing %q", err.Error(), want)
		}
	}
}

func TestSendComlinkCancelledContext(t *testing.T) {
	resetNotifyTestEnv(t)
	bin := writeFakeComlinkScript(t, t.TempDir(), "comlink-connect", "exit 0\n")
	t.Setenv("NECTERE_COMLINK_CONNECT_BIN", bin)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := SendComlink(ctx, "bob", "ping"); err == nil {
		t.Fatal("expected error for cancelled context")
	}
}

func TestSendComlinkDeletedBinaryInvalidatesCache(t *testing.T) {
	resetNotifyTestEnv(t)
	bin := writeFakeComlinkScript(t, t.TempDir(), "comlink-connect", "exit 0\n")
	t.Setenv("NECTERE_COMLINK_CONNECT_BIN", bin)

	if got := resolveComlinkConnect(); got != bin {
		t.Fatalf("resolveComlinkConnect() = %q, want %q", got, bin)
	}
	if err := os.Remove(bin); err != nil {
		t.Fatalf("Remove(%q): %v", bin, err)
	}

	err := SendComlink(context.Background(), "bob", "ping")
	if err == nil {
		t.Fatal("expected error when cached binary was deleted")
	}
	if comlinkConnectCache.Load() != nil {
		t.Fatal("expected comlinkConnectCache to be cleared after ErrNotExist")
	}

	err2 := SendComlink(context.Background(), "bob", "ping")
	if err2 == nil || !strings.Contains(err2.Error(), "comlink-connect binary not found") {
		t.Fatalf("expected missing binary error after cache clear, got: %v", err2)
	}
}

func TestResolveComlinkConnectPriority(t *testing.T) {
	resetNotifyTestEnv(t)
	root := t.TempDir()

	homeDir := filepath.Join(root, "home")
	homeBin := writeFakeComlinkScript(t, filepath.Join(homeDir, ".local", "bin"), "comlink-connect", "exit 0\n")
	t.Setenv("HOME", homeDir)
	if got := resolveComlinkConnect(); got != homeBin {
		t.Fatalf("HOME fallback = %q, want %q", got, homeBin)
	}

	pathDir := filepath.Join(root, "path")
	pathBin := writeFakeComlinkScript(t, pathDir, "comlink-connect", "exit 0\n")
	t.Setenv("PATH", pathDir)
	if got := resolveComlinkConnect(); got != pathBin {
		t.Fatalf("PATH lookup = %q, want %q", got, pathBin)
	}

	pluginRoot := filepath.Join(root, "plugin")
	pluginBin := writeFakeComlinkScript(t, filepath.Join(pluginRoot, "bin"), "comlink-connect", "exit 0\n")
	t.Setenv("PLUGIN_ROOT", pluginRoot)
	if got := resolveComlinkConnect(); got != pluginBin {
		t.Fatalf("PLUGIN_ROOT lookup = %q, want %q", got, pluginBin)
	}

	// Directory in NECTERE_COMLINK_CONNECT_BIN must be ignored and fall through.
	t.Setenv("NECTERE_COMLINK_CONNECT_BIN", root)
	if got := resolveComlinkConnect(); got != pluginBin {
		t.Fatalf("dir envBin should fall through to PLUGIN_ROOT, got %q", got)
	}

	envBin := writeFakeComlinkScript(t, filepath.Join(root, "env"), "custom-comlink", "exit 0\n")
	t.Setenv("NECTERE_COMLINK_CONNECT_BIN", "  "+envBin+"  ")
	if got := resolveComlinkConnect(); got != envBin {
		t.Fatalf("NECTERE_COMLINK_CONNECT_BIN = %q, want %q", got, envBin)
	}
}

func TestResolveComlinkConnectCacheAndNegativeTTL(t *testing.T) {
	resetNotifyTestEnv(t)

	// Populate negative cache.
	if got := resolveComlinkConnect(); got != "" {
		t.Fatalf("expected empty resolution, got %q", got)
	}

	// Place binary in PLUGIN_ROOT without changing env; fresh negative cache should still return "".
	pluginRoot := t.TempDir()
	t.Setenv("PLUGIN_ROOT", pluginRoot)
	comlinkConnectCache.Store(nil)
	if got := resolveComlinkConnect(); got != "" {
		t.Fatalf("expected empty resolution before binary exists, got %q", got)
	}
	pluginBin := writeFakeComlinkScript(t, filepath.Join(pluginRoot, "bin"), "comlink-connect", "exit 0\n")
	if got := resolveComlinkConnect(); got != "" {
		t.Fatalf("expected negative cache hit, got %q", got)
	}

	// Expire negative cache deterministically without sleeping.
	cached := *comlinkConnectCache.Load()
	cached.checkedAt = time.Now().Add(-comlinkConnectNegativeCacheTTL - time.Second)
	comlinkConnectCache.Store(&cached)
	if got := resolveComlinkConnect(); got != pluginBin {
		t.Fatalf("expected re-resolution after negative TTL expiry, got %q, want %q", got, pluginBin)
	}

	// Positive cache remains valid even if file is removed until env changes or Run fails.
	if err := os.Remove(pluginBin); err != nil {
		t.Fatalf("Remove(%q): %v", pluginBin, err)
	}
	if got := resolveComlinkConnect(); got != pluginBin {
		t.Fatalf("expected positive cache hit %q, got %q", pluginBin, got)
	}
}

func TestResolveComlinkConnectConcurrent(t *testing.T) {
	resetNotifyTestEnv(t)
	bin := writeFakeComlinkScript(t, t.TempDir(), "comlink-connect", "exit 0\n")
	t.Setenv("NECTERE_COMLINK_CONNECT_BIN", bin)

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if got := resolveComlinkConnect(); got != bin {
				t.Errorf("concurrent resolveComlinkConnect() = %q, want %q", got, bin)
			}
		}()
	}
	wg.Wait()
}
