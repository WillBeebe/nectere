package driver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	adaturn "github.com/WillBeebe/ada-conversation/turn"
	"github.com/WillBeebe/nectere/v2/voicecli"
	"github.com/WillBeebe/nectere/voice/driver"
	"github.com/WillBeebe/nectere/voice/internal/timingobs"
)

func resolveVoiceDemoBinary(t *testing.T) string {
	t.Helper()
	if bin := strings.TrimSpace(os.Getenv("NECTERE_VOICE_DEMO_BIN")); bin != "" {
		return bin
	}
	parentRoot := filepath.Clean(filepath.Join("..", ".."))
	if _, err := os.Stat(filepath.Join(parentRoot, "cmd", "nectere-voice-demo", "main.go")); err != nil {
		t.Fatalf("NECTERE_VOICE_DEMO_BIN must be set outside the parent nectere checkout: %v", err)
	}
	outBin := filepath.Join(t.TempDir(), "nectere-voice-demo")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", outBin, "./cmd/nectere-voice-demo")
	cmd.Dir = parentRoot
	env := make([]string, 0, len(os.Environ())+1)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "GOWORK=") {
			continue
		}
		env = append(env, kv)
	}
	cmd.Env = append(env, "GOWORK=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build cmd/nectere-voice-demo: %v\n%s", err, out)
	}
	return outBin
}

func TestEnhancedVoiceAgainstRealHostHTTP(t *testing.T) {
	const (
		demoToken = "nectere-voice-demo-local"
		convToken = "real-host-conv-token"
	)

	demoBin := resolveVoiceDemoBinary(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	dataDir := t.TempDir()
	cmd := exec.Command(demoBin, "-addr", addr, "-data-dir", dataDir)
	var hostLog bytes.Buffer
	cmd.Stdout = &hostLog
	cmd.Stderr = &hostLog
	if err := cmd.Start(); err != nil {
		t.Fatalf("start nectere-voice-demo: %v", err)
	}
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGTERM)
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			<-done
		}
	})

	baseURL := "http://" + addr
	hc := &http.Client{Timeout: 5 * time.Second}
	deadline := time.Now().Add(15 * time.Second)
	var swarmID string
	for time.Now().Before(deadline) {
		select {
		case <-done:
			t.Fatalf("nectere-voice-demo exited early:\n%s", hostLog.String())
		default:
		}
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/api/voice-demo/config", nil)
		req.Header.Set("Authorization", "Bearer "+demoToken)
		resp, reqErr := hc.Do(req)
		if reqErr == nil {
			var cfgResp struct {
				Swarms []struct {
					SwarmID string `json:"swarm_id"`
				} `json:"swarms"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&cfgResp)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK && len(cfgResp.Swarms) > 0 && cfgResp.Swarms[0].SwarmID != "" {
				swarmID = cfgResp.Swarms[0].SwarmID
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if swarmID == "" {
		t.Fatalf("nectere-voice-demo did not become ready:\n%s", hostLog.String())
	}

	readTaskStatus := func(name string) string {
		t.Helper()
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/api/swarms/"+swarmID, nil)
		req.Header.Set("Authorization", "Bearer "+demoToken)
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("GET swarm: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET swarm status=%d", resp.StatusCode)
		}
		var snap struct {
			Swarm struct {
				Tasks map[string]struct {
					Status string `json:"status"`
				} `json:"tasks"`
			} `json:"swarm"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
			t.Fatalf("decode swarm: %v", err)
		}
		return snap.Swarm.Tasks[name].Status
	}

	releaseBefore := readTaskStatus("release")

	// Start real ada-conversation Server + BearerAuthMiddleware where ASR says
	// "hold auth tests" and the LLM suggests "cancel release".
	convSrv := newConversationServer(t, convToken, "hold auth tests", "cancel release")
	wavPath := filepath.Join(t.TempDir(), "utterance.wav")
	if err := os.WriteFile(wavPath, adaturn.MakeSyntheticWAV("hold auth tests", 320), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Wrong Nectere bearer token is rejected with ExitError and zero mutations.
	var outBad, errBad bytes.Buffer
	codeBad := voicecli.Run(t.Context(), []string{
		"-nectere", baseURL,
		"-swarm", swarmID,
		"-token", "wrong-host-token",
		"-adapter", "ada-conversation",
		"-ada-conv-url", convSrv.URL,
		"-ada-conv-token", convToken,
		"-wav", wavPath,
	}, nil, &outBad, &errBad, driver.New())
	if codeBad != voicecli.ExitError {
		t.Fatalf("wrong host token exit=%d, want ExitError (stderr=%s)", codeBad, errBad.String())
	}
	if strings.Contains(errBad.String(), "wrong-host-token") || strings.Contains(errBad.String(), convToken) {
		t.Fatalf("stderr leaked token: %s", errBad.String())
	}
	if got := readTaskStatus("auth_tests"); got == "waiting_hold" {
		t.Fatalf("unauthorized request mutated auth_tests to %q", got)
	}

	// 2. Authorized request executes via voicecli.Run + driver.New() -> real /voice-frame.
	var outOK, errOK bytes.Buffer
	codeOK := voicecli.Run(t.Context(), []string{
		"-nectere", baseURL,
		"-swarm", swarmID,
		"-token", demoToken,
		"-adapter", "ada-conversation",
		"-ada-conv-url", convSrv.URL,
		"-ada-conv-token", convToken,
		"-wav", wavPath,
	}, nil, &outOK, &errOK, driver.New())
	if codeOK != voicecli.ExitOK {
		t.Fatalf("authorized voicecli.Run exit=%d, want ExitOK (stdout=%s stderr=%s)", codeOK, outOK.String(), errOK.String())
	}
	if got := readTaskStatus("auth_tests"); got != "waiting_hold" {
		t.Fatalf("auth_tests status=%q, want waiting_hold (stdout=%s)", got, outOK.String())
	}
	if got := readTaskStatus("release"); got != releaseBefore {
		t.Fatalf("LLM reply altered release status from %q to %q", releaseBefore, got)
	}

	// 3. Invalid adapter config fails with ExitUsage before contacting the host.
	var errUsage bytes.Buffer
	codeUsage := voicecli.Run(t.Context(), []string{
		"-nectere", baseURL,
		"-swarm", swarmID,
		"-token", demoToken,
		"-adapter", "ada-conversation",
		"-ada-conv-url", "http://example.invalid:8090",
		"-ada-conv-token", convToken,
		"-wav", wavPath,
	}, nil, nil, &errUsage, driver.New())
	if codeUsage != voicecli.ExitUsage {
		t.Fatalf("non-loopback URL exit=%d, want ExitUsage (stderr=%s)", codeUsage, errUsage.String())
	}

	// 4. timingobs.Forward against the real /voice-timing route rejects unauthorized
	// tokens and fails closed with HTTP 503 when TurnLoop is not active in demo mode.
	steps := []timingobs.Step{
		{Kind: "caption", Revision: 1, Text: "together"},
		{Kind: "finish"},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := timingobs.Forward(ctx, hc, baseURL, swarmID, "wrong-host-token", "release", steps, nil); err == nil || (!strings.Contains(err.Error(), "HTTP 401") && !strings.Contains(err.Error(), "HTTP 403")) {
		t.Fatalf("unauthorized timingobs.Forward err=%v, want HTTP 401/403", err)
	}
	if err := timingobs.Forward(ctx, hc, baseURL, swarmID, demoToken, "release", steps, nil); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("HTTP %d", http.StatusServiceUnavailable)) {
		t.Fatalf("demo timingobs.Forward without TurnLoop err=%v, want HTTP 503", err)
	}
}
