package mcp_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/voicecli"
)

// TestPackagedVoiceFlavorAndMissingCapability verifies an extracted stock or
// enhanced bundle: explicit missing-capability handling without side effects or
// secret leakage, manifest binding on enhanced bundles, and the prior voice UI
// and draft routes served by the packaged dag-runner.
func TestPackagedVoiceFlavorAndMissingCapability(t *testing.T) {
	root := os.Getenv("NECTERE_SMOKE_PLUGIN_ROOT")
	if root == "" {
		t.Skip("requires an extracted release bundle")
	}
	flavor := os.Getenv("NECTERE_SMOKE_VOICE_FLAVOR")
	if flavor == "" {
		flavor = "stock"
	}
	if flavor != "stock" && flavor != "enhanced" {
		t.Fatalf("unsupported NECTERE_SMOKE_VOICE_FLAVOR %q (want stock or enhanced)", flavor)
	}
	voiceBin := filepath.Join(root, "bin", "nectere-voice")

	runVoice := func(t *testing.T, extraEnv []string, args ...string) (int, string, string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), voiceBin, args...)
		cmd.Env = append([]string{"HOME=" + t.TempDir()}, extraEnv...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		if err == nil {
			return 0, stdout.String(), stderr.String()
		}
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return ee.ExitCode(), stdout.String(), stderr.String()
		}
		t.Fatalf("exec nectere-voice %v: %v", args, err)
		return -1, "", ""
	}

	t.Run("help_flavor_and_missing_capability", func(t *testing.T) {
		const envTok = "nectere-env-secret-canary"
		const acEnvTok = "ada-conv-env-secret-canary"
		code, stdout, stderr := runVoice(t,
			[]string{"NECTERE_TOKEN=" + envTok, "NECTERE_VOICE_CONVERSATION_TOKEN=" + acEnvTok},
			"-help",
		)
		if code != voicecli.ExitOK {
			t.Fatalf("-help exit=%d, want 0; stderr=%s", code, stderr)
		}
		if strings.Contains(stdout+stderr, envTok) || strings.Contains(stdout+stderr, acEnvTok) {
			t.Fatal("-help leaked secret environment variable")
		}

		var hits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			http.Error(w, "unexpected request", http.StatusInternalServerError)
		}))
		defer srv.Close()

		mfPath := filepath.Join(root, "voice-manifest.json")
		switch flavor {
		case "stock":
			if _, err := os.Stat(mfPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("stock bundle must not contain voice-manifest.json (err=%v)", err)
			}
			const argTok = "nectere-arg-secret-canary"
			code, _, stderr = runVoice(t, nil,
				"-nectere", srv.URL, "-seed", "-wav", filepath.Join(t.TempDir(), "missing.wav"),
				"-adapter=ada-conversation", "-token", argTok,
			)
			if code != voicecli.ExitUnavailable {
				t.Fatalf("stock -adapter=ada-conversation exit=%d, want %d; stderr=%s", code, voicecli.ExitUnavailable, stderr)
			}
			if hits.Load() != 0 {
				t.Fatalf("stock missing capability made %d HTTP requests, want 0", hits.Load())
			}
			for _, want := range []string{"ada-conversation", "nectere/voice", "-adapter-rollback"} {
				if !strings.Contains(stderr, want) {
					t.Errorf("stock missing-capability stderr missing %q: %s", want, stderr)
				}
			}
			if strings.Contains(stderr, argTok) {
				t.Fatal("stock missing-capability stderr leaked -token")
			}

		case "enhanced":
			rawMF, err := os.ReadFile(mfPath)
			if err != nil {
				t.Fatalf("read enhanced voice-manifest.json: %v", err)
			}
			var mf struct {
				SchemaVersion          int    `json:"schema_version"`
				Flavor                 string `json:"flavor"`
				Module                 string `json:"module"`
				Filename               string `json:"filename"`
				BinarySHA256           string `json:"binary_sha256"`
				BinaryBytes            int64  `json:"binary_bytes"`
				AdaConversationVersion string `json:"ada_conversation_version"`
			}
			if err := json.Unmarshal(rawMF, &mf); err != nil {
				t.Fatalf("parse voice-manifest.json: %v", err)
			}
			binBytes, err := os.ReadFile(voiceBin)
			if err != nil {
				t.Fatalf("read packaged nectere-voice: %v", err)
			}
			sum := sha256.Sum256(binBytes)
			if mf.SchemaVersion != 1 || mf.Flavor != "enhanced" || mf.Module != "github.com/WillBeebe/nectere/voice" ||
				mf.Filename != "nectere-voice" || mf.AdaConversationVersion == "" ||
				mf.BinarySHA256 != hex.EncodeToString(sum[:]) || mf.BinaryBytes != int64(len(binBytes)) {
				t.Fatalf("enhanced voice-manifest.json mismatch: %+v", mf)
			}

			const acArgTok = "ada-conv-arg-secret-canary"
			code, _, stderr = runVoice(t, nil,
				"-nectere", srv.URL, "-seed", "-wav", filepath.Join(t.TempDir(), "missing.wav"),
				"-adapter=ada-conversation", "-ada-conv-url", "http://example.invalid:8090", "-ada-conv-token", acArgTok,
			)
			if code != voicecli.ExitUsage {
				t.Fatalf("enhanced non-loopback -adapter=ada-conversation exit=%d, want %d; stderr=%s", code, voicecli.ExitUsage, stderr)
			}
			if hits.Load() != 0 {
				t.Fatalf("enhanced invalid config made %d HTTP requests, want 0", hits.Load())
			}
			if strings.Contains(stderr, acArgTok) {
				t.Fatal("enhanced stderr leaked -ada-conv-token")
			}

			// Explicit -adapter-rollback restores legacy mode without ExitUnavailable or HTTP calls.
			code, _, stderr = runVoice(t, nil,
				"-nectere", srv.URL, "-adapter=ada-conversation", "-adapter-rollback", "-timing", "-",
			)
			if code != voicecli.ExitUsage || hits.Load() != 0 {
				t.Fatalf("enhanced rollback -timing exit=%d hits=%d, want %d/0; stderr=%s", code, hits.Load(), voicecli.ExitUsage, stderr)
			}
		}
	})

	t.Run("prior_ui_and_voice_frame_routes", func(t *testing.T) {
		dir := t.TempDir()
		daemon, _ := launchPackagedDaemon(t, root, dir, true)
		base := fmt.Sprintf("http://127.0.0.1:%d", daemon.rt.Port)
		hc := &http.Client{Timeout: 15 * time.Second}

		do := func(method, path, tok string, body []byte) (*http.Response, []byte) {
			t.Helper()
			var r io.Reader
			if body != nil {
				r = bytes.NewReader(body)
			}
			req, err := http.NewRequestWithContext(t.Context(), method, base+path, r)
			if err != nil {
				t.Fatal(err)
			}
			if tok != "" {
				req.Header.Set("Authorization", "Bearer "+tok)
			}
			if body != nil {
				req.Header.Set("Content-Type", "application/json")
			}
			resp, err := hc.Do(req)
			if err != nil {
				t.Fatalf("%s %s: %v", method, path, err)
			}
			defer resp.Body.Close()
			raw, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("read %s %s: %v", method, path, err)
			}
			return resp, raw
		}

		for _, path := range []string{"/voice", "/voice.js", "/assets/fari/voice-hud.v2.json"} {
			resp, raw := do(http.MethodGet, path, daemon.rt.Token, nil)
			if resp.StatusCode != http.StatusOK || len(raw) == 0 {
				t.Fatalf("GET %s: status=%d len=%d", path, resp.StatusCode, len(raw))
			}
			if got := resp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
				t.Fatalf("GET %s X-Content-Type-Options=%q, want nosniff", path, got)
			}
			if got := resp.Header.Get("Referrer-Policy"); got != "no-referrer" {
				t.Fatalf("GET %s Referrer-Policy=%q, want no-referrer", path, got)
			}
		}

		unauth, _ := do(http.MethodGet, "/api/voice-demo/config", "", nil)
		if unauth.StatusCode != http.StatusUnauthorized {
			t.Fatalf("unauthenticated GET /api/voice-demo/config = %d, want 401", unauth.StatusCode)
		}
		cfgResp, cfgRaw := do(http.MethodGet, "/api/voice-demo/config", daemon.rt.Token, nil)
		if cfgResp.StatusCode != http.StatusOK || cfgResp.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("GET /api/voice-demo/config status=%d cache-control=%q", cfgResp.StatusCode, cfgResp.Header.Get("Cache-Control"))
		}
		var cfg map[string]any
		if err := json.Unmarshal(cfgRaw, &cfg); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"ada_base_url", "stt_base_url", "local_stt", "ada_audio_model", "ada_has_key", "swarms"} {
			if _, ok := cfg[key]; !ok {
				t.Fatalf("GET /api/voice-demo/config missing %q", key)
			}
		}

		var seed struct {
			Swarm *swarm.SwarmSnapshot `json:"swarm"`
		}
		daemon.request(t, http.MethodPost, "/api/voice-demo/seed", map[string]any{}, &seed)
		if seed.Swarm == nil || seed.Swarm.SwarmID == "" {
			t.Fatal("POST /api/voice-demo/seed returned empty swarm")
		}
		swID := seed.Swarm.SwarmID

		badAuth, _ := do(http.MethodPost, "/api/swarms/"+swID+"/voice-frame", "wrong-token", []byte(`{"kind":"part","transcript":"hold api build"}`))
		if badAuth.StatusCode != http.StatusUnauthorized && badAuth.StatusCode != http.StatusForbidden {
			t.Fatalf("wrong-token voice-frame = %d, want 401/403", badAuth.StatusCode)
		}

		var part struct {
			Applied bool `json:"applied"`
			Frame   struct {
				Pending          bool   `json:"pending"`
				StreamGeneration string `json:"stream_generation"`
				DraftID          string `json:"draft_id"`
			} `json:"frame"`
		}
		daemon.request(t, http.MethodPost, "/api/swarms/"+swID+"/voice-frame", map[string]any{
			"kind": "part", "transcript": "hold api build", "source": "path_a_daemon",
		}, &part)
		if part.Applied || !part.Frame.Pending || part.Frame.StreamGeneration == "" || part.Frame.DraftID == "" {
			t.Fatalf("unexpected voice-frame part response: %+v", part)
		}
		var canceled map[string]any
		daemon.request(t, http.MethodPost, "/api/swarms/"+swID+"/voice-frame", map[string]any{
			"kind":              "cancel",
			"stream_generation": part.Frame.StreamGeneration,
			"draft_id":          part.Frame.DraftID,
		}, &canceled)
	})
}
