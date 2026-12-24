package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestSupervisorPort_EnvModeAndPrincipals(t *testing.T) {
	t.Setenv(envEventumInProcess, "")
	if !supervisorInProcessFromEnv() {
		t.Fatal("unset NECTERE_EVENTUM_INPROCESS must default to in-process=true")
	}
	t.Setenv(envEventumInProcess, "true")
	if !supervisorInProcessFromEnv() {
		t.Fatal("NECTERE_EVENTUM_INPROCESS=true must enable in-process")
	}
	t.Setenv(envEventumInProcess, "false")
	if supervisorInProcessFromEnv() {
		t.Fatal("NECTERE_EVENTUM_INPROCESS=false must disable in-process")
	}

	extPrincipals := supervisorReviewPortPrincipals(false)
	if _, ok := extPrincipals[defaultEventumReviewPrincipal]; ok {
		t.Fatal("external supervisor mode must disable in-process reconciler principal")
	}
	if _, ok := extPrincipals[server.PrincipalEventumdSupervisor]; !ok {
		t.Fatal("external supervisor mode must allow eventumd-supervisor")
	}
}

func TestSupervisorPort_SeparateTokenNoRuntimeJSONCopyAndSIGHUP(t *testing.T) {
	dir := t.TempDir()
	adminTok := "0123456789abcdef0123456789abcdef"

	t.Setenv(envEventumInProcess, "false")
	sup, inProc, principals, err := newDagRunnerSupervisor(dir, adminTok)
	if err != nil {
		t.Fatalf("newDagRunnerSupervisor: %v", err)
	}
	if inProc {
		t.Fatal("expected inProc=false when NECTERE_EVENTUM_INPROCESS=false")
	}
	if len(principals) == 0 {
		t.Fatal("expected non-empty principals")
	}
	origTok := sup.CurrentToken()
	if !swarm.IsLowerHex64(origTok) || origTok == adminTok {
		t.Fatalf("invalid supervisor token %q", origTok)
	}

	// Verify runtime.json never contains supervisor.token value.
	rt := mcp.RuntimeInfo{
		Port:      9999,
		Token:     adminTok,
		StartedAt: time.Now().UTC(),
	}
	rtBytes, _ := json.Marshal(rt)
	rtPath := filepath.Join(dir, "runtime.json")
	writeRuntimeFile(rtPath, rtBytes)
	rawRT, err := os.ReadFile(rtPath)
	if err != nil {
		t.Fatalf("read runtime.json: %v", err)
	}
	if strings.Contains(string(rawRT), origTok) {
		t.Fatal("runtime.json must NEVER contain a copy of supervisor.token")
	}

	// Rotate supervisor.token on disk and trigger SIGHUP via runComlinkSIGHUPWatcher.
	rotatedTok := strings.Repeat("f", 64)
	if err := os.WriteFile(sup.TokenPath(), []byte(rotatedTok+"\n"), 0o600); err != nil {
		t.Fatalf("write rotated supervisor.token: %v", err)
	}
	hupCh := make(chan os.Signal, 2)
	shutdownDone := make(chan struct{})
	defer close(shutdownDone)

	go runComlinkSIGHUPWatcher(hupCh, shutdownDone, nil, dagRunnerSupervisorSIGHUPCallback(sup, adminTok))
	hupCh <- fakeSIGHUP{}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sup.CurrentToken() == rotatedTok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if sup.CurrentToken() != rotatedTok {
		t.Fatalf("SIGHUP did not reload supervisor.token: got %q, want %q", sup.CurrentToken(), rotatedTok)
	}

	// Verify supervisor.url is 0600, token-free, and rejects non-loopback/userinfo/symlink.
	if err := sup.WriteURL("http://example.com:8080"); err == nil {
		t.Fatal("expected non-loopback supervisor.url to be rejected")
	}
	if err := sup.WriteURL("http://user:pass@127.0.0.1:8080"); err == nil {
		t.Fatal("expected credentialed supervisor.url to be rejected")
	}
	if err := sup.WriteURL("http://127.0.0.1:43559"); err != nil {
		t.Fatalf("WriteURL: %v", err)
	}
	st, err := os.Lstat(sup.URLPath())
	if err != nil {
		t.Fatalf("Lstat supervisor.url: %v", err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("supervisor.url mode = %04o, want 0600", st.Mode().Perm())
	}
	rawURL, err := os.ReadFile(sup.URLPath())
	if err != nil {
		t.Fatalf("read supervisor.url: %v", err)
	}
	if strings.TrimSpace(string(rawURL)) != "http://127.0.0.1:43559" || strings.Contains(string(rawURL), origTok) || strings.Contains(string(rawURL), rotatedTok) || strings.Contains(string(rawURL), adminTok) {
		t.Fatalf("unexpected supervisor.url content: %q", string(rawURL))
	}
	_ = os.Remove(sup.URLPath())
	if err := os.Symlink(rtPath, sup.URLPath()); err != nil {
		t.Fatalf("symlink supervisor.url: %v", err)
	}
	if err := sup.WriteURL("http://127.0.0.1:43560"); err == nil {
		t.Fatal("expected symlink supervisor.url to be rejected")
	}
}

type fakeSIGHUP struct{}

func (fakeSIGHUP) String() string { return "hangup" }
func (fakeSIGHUP) Signal()        {}
