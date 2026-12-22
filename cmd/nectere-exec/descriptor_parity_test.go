package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

var staleNexumDescriptorVersionRe = regexp.MustCompile(`\bNexum\s+v[0-9]+\.[0-9]+(?:\.[0-9]+)?\b`)

type shippedExecManifest struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	CommandSpec *struct {
		Command        string            `json:"command"`
		Binary         string            `json:"binary"`
		Args           []string          `json:"args"`
		Env            map[string]string `json:"env"`
		WorkDir        string            `json:"work_dir"`
		Protocol       string            `json:"protocol"`
		TimeoutSeconds int               `json:"timeout_seconds"`
	} `json:"command_spec"`
}

func decodeNDJSONFrames(t *testing.T, raw []byte) []execagents.OutgoingMessage {
	t.Helper()
	var frames []execagents.OutgoingMessage
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var msg execagents.OutgoingMessage
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			t.Fatalf("unmarshal NDJSON line %q: %v", line, err)
		}
		frames = append(frames, msg)
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan NDJSON output: %v", err)
	}
	return frames
}

func TestShippedDescriptors_CLIParityAndLegacyPreservation(t *testing.T) {
	t.Parallel()

	type builtinExpect struct {
		canonicalRole string
		legacyBin     string
		hasLegacyCmd  bool
		migratedNow   bool
	}
	expectedBuiltins := map[string]builtinExpect{
		"bft-authority-node":          {canonicalRole: "bft-authority", legacyBin: "nectere-bft-authority"},
		"binding-actuation-executor":  {canonicalRole: "actuator", legacyBin: "nectere-actuator", hasLegacyCmd: true, migratedNow: true},
		"brokered-verify-worker":      {canonicalRole: "verify-worker", legacyBin: "nectere-verify-worker"},
		"comlink-event-sentinel":      {canonicalRole: "event-sentinel", legacyBin: "nectere-event-sentinel", hasLegacyCmd: true, migratedNow: true},
		"comlink-mesh-broker":         {canonicalRole: "mesh-broker", legacyBin: "nectere-mesh-broker", hasLegacyCmd: true, migratedNow: true},
		"crypto-proof-verifier":       {canonicalRole: "proof-verifier", legacyBin: "nectere-proof-verifier", hasLegacyCmd: true, migratedNow: true},
		"threshold-decrypt-custodian": {canonicalRole: "threshold-custodian", legacyBin: "nectere-threshold-custodian"},
		"tree-budget-treasurer":       {canonicalRole: "budget-treasurer", legacyBin: "nectere-budget-treasurer", hasLegacyCmd: true, migratedNow: true},
	}
	expectedExtensions := map[string]string{
		"zero-token-gate-witness": "bin/nectere-gate-witness",
		"throughput-pacer-daemon": "bin/nectere-pacer",
	}

	manifests, err := filepath.Glob(filepath.Join("..", "..", "agents", "*", "agent.json"))
	if err != nil {
		t.Fatalf("glob agents/*/agent.json: %v", err)
	}
	slices.Sort(manifests)
	if len(manifests) != len(expectedBuiltins)+len(expectedExtensions) {
		t.Fatalf("found %d executable descriptors, want %d", len(manifests), len(expectedBuiltins)+len(expectedExtensions))
	}

	const handshakeInput = "{\"id\":\"p1\",\"type\":\"ping\"}\n{\"id\":\"i1\",\"type\":\"init\"}\n{\"id\":\"s1\",\"type\":\"shutdown\"}\n"

	for _, path := range manifests {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		var m shippedExecManifest
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("unmarshal %s: %v", path, err)
		}
		slug := filepath.Base(filepath.Dir(path))
		if m.Name != slug || m.CommandSpec == nil {
			t.Fatalf("%s invalid descriptor header: %+v", path, m)
		}
		spec := m.CommandSpec
		if len(spec.Env) != 0 || spec.WorkDir != "" || spec.TimeoutSeconds != 0 || spec.Binary != "" {
			t.Fatalf("%s uses unsupported override fields: %+v", path, spec)
		}

		if wantExtCmd, isExt := expectedExtensions[slug]; isExt {
			if spec.Command != wantExtCmd || len(spec.Args) != 0 || spec.Protocol != "" {
				t.Fatalf("signed extension %s command_spec = %+v, want standalone %q with no args/protocol", slug, spec, wantExtCmd)
			}
			binName := strings.TrimPrefix(wantExtCmd, "bin/")
			roleSpec, ok := execRolesByBinary[binName]
			if !ok || roleSpec.newEngine != nil {
				t.Fatalf("signed extension %s (%s) must remain external delegation only: ok=%v spec=%+v", slug, binName, ok, roleSpec)
			}
			continue
		}

		exp, ok := expectedBuiltins[slug]
		if !ok {
			t.Fatalf("unexpected executable descriptor %q", slug)
		}
		if exp.migratedNow {
			if match := staleNexumDescriptorVersionRe.FindString(string(raw)); match != "" {
				t.Fatalf("%s contains stale Nexum version claim %q", path, match)
			}
		}
		if spec.Command != "bin/nectere-exec" {
			t.Fatalf("%s command = %q, want %q", path, spec.Command, "bin/nectere-exec")
		}
		wantArgs := []string{"--role", exp.canonicalRole}
		if !slices.Equal(spec.Args, wantArgs) {
			t.Fatalf("%s args = %v, want %v", path, spec.Args, wantArgs)
		}
		if spec.Protocol != "ndjson" {
			t.Fatalf("%s protocol = %q, want %q", path, spec.Protocol, "ndjson")
		}

		// Descriptor CLI invocation must match legacy standalone binary invocation on --version and NDJSON handshake.
		t.Run("parity_"+slug, func(t *testing.T) {
			t.Parallel()

			// 1. --version parity between descriptor form and legacy packaged binary name.
			var mcVerOut, mcVerErr, legVerOut, legVerErr bytes.Buffer
			mcVerArgv := append([]string{spec.Command}, append(slices.Clone(spec.Args), "--version")...)
			if code := run(mcVerArgv, strings.NewReader(""), &mcVerOut, &mcVerErr); code != 0 || mcVerErr.Len() != 0 {
				t.Fatalf("multicall --version failed: argv=%v code=%d stderr=%q", mcVerArgv, code, mcVerErr.String())
			}
			legVerArgv := []string{"bin/" + exp.legacyBin, "--version"}
			if code := run(legVerArgv, strings.NewReader(""), &legVerOut, &legVerErr); code != 0 || legVerErr.Len() != 0 {
				t.Fatalf("legacy --version failed: argv=%v code=%d stderr=%q", legVerArgv, code, legVerErr.String())
			}
			wantVer := exp.legacyBin + " " + activeconv.BinaryVersion + "\n"
			if mcVerOut.String() != wantVer || legVerOut.String() != wantVer {
				t.Fatalf("--version mismatch: multicall=%q legacy=%q want=%q", mcVerOut.String(), legVerOut.String(), wantVer)
			}

			// 2. NDJSON ping -> init -> shutdown parity and canonical agent identity check.
			var mcOut, mcErr, legOut, legErr bytes.Buffer
			mcArgv := append([]string{spec.Command}, spec.Args...)
			if code := run(mcArgv, strings.NewReader(handshakeInput), &mcOut, &mcErr); code != 0 || mcErr.Len() != 0 {
				t.Fatalf("multicall NDJSON handshake failed: argv=%v code=%d stderr=%q", mcArgv, code, mcErr.String())
			}
			legArgv := []string{"bin/" + exp.legacyBin}
			if code := run(legArgv, strings.NewReader(handshakeInput), &legOut, &legErr); code != 0 || legErr.Len() != 0 {
				t.Fatalf("legacy NDJSON handshake failed: argv=%v code=%d stderr=%q", legArgv, code, legErr.String())
			}

			mcFrames := decodeNDJSONFrames(t, mcOut.Bytes())
			legFrames := decodeNDJSONFrames(t, legOut.Bytes())
			if len(mcFrames) != 3 || len(legFrames) != 3 {
				t.Fatalf("expected 3 handshake frames, got multicall=%d legacy=%d", len(mcFrames), len(legFrames))
			}

			for i, wantType := range []string{"pong", "init_ack", "shutdown_ack"} {
				mc, leg := mcFrames[i], legFrames[i]
				if !mc.OK || !leg.OK || !mc.ZeroLLMTokens || !leg.ZeroLLMTokens {
					t.Fatalf("frame[%d] (%s) not OK/zero-token: mc=%+v leg=%+v", i, wantType, mc, leg)
				}
				if mc.Type != wantType || leg.Type != wantType || mc.ID != leg.ID {
					t.Fatalf("frame[%d] header mismatch: mc=%+v leg=%+v", i, mc, leg)
				}
				if mc.Agent != slug || leg.Agent != slug {
					t.Fatalf("frame[%d] canonical agent mismatch: mc=%q leg=%q want=%q", i, mc.Agent, leg.Agent, slug)
				}
				if wantType != "shutdown_ack" {
					if mc.ProtocolVersion != execagents.ProtocolVersion || leg.ProtocolVersion != execagents.ProtocolVersion {
						t.Fatalf("frame[%d] protocol version mismatch: mc=%d leg=%d want=%d", i, mc.ProtocolVersion, leg.ProtocolVersion, execagents.ProtocolVersion)
					}
					if len(mc.Capabilities) == 0 || !slices.Equal(mc.Capabilities, leg.Capabilities) {
						t.Fatalf("frame[%d] capabilities mismatch: mc=%v leg=%v", i, mc.Capabilities, leg.Capabilities)
					}
				}
			}

			// 3. Preserve legacy standalone cmd/<legacyBin>/main.go entrypoint for migrated standalone binaries.
			if exp.hasLegacyCmd {
				cmdMainPath := filepath.Join("..", exp.legacyBin, "main.go")
				src, err := os.ReadFile(cmdMainPath)
				if err != nil {
					t.Fatalf("legacy standalone command missing at %s: %v", cmdMainPath, err)
				}
				if !strings.Contains(string(src), `"`+exp.legacyBin+`"`) || !strings.Contains(string(src), "execagents.RunCLI") {
					t.Fatalf("legacy standalone command %s lost expected RunCLI(%q) entrypoint", cmdMainPath, exp.legacyBin)
				}
			}
		})
	}

	// Verify hybrid liveness-detector parity between bin/nectere-exec --role liveness-detector and legacy bin/nectere-liveness-detector.
	t.Run("parity_hybrid_liveness_detector", func(t *testing.T) {
		t.Parallel()

		var mcVerOut, mcVerErr, legVerOut, legVerErr bytes.Buffer
		if code := run([]string{"bin/nectere-exec", "--role", "liveness-detector", "--version"}, strings.NewReader(""), &mcVerOut, &mcVerErr); code != 0 || mcVerErr.Len() != 0 {
			t.Fatalf("liveness-detector multicall --version failed: code=%d stderr=%q", code, mcVerErr.String())
		}
		if code := run([]string{"bin/nectere-liveness-detector", "--version"}, strings.NewReader(""), &legVerOut, &legVerErr); code != 0 || legVerErr.Len() != 0 {
			t.Fatalf("liveness-detector legacy --version failed: code=%d stderr=%q", code, legVerErr.String())
		}
		wantVer := "nectere-liveness-detector " + activeconv.BinaryVersion + "\n"
		if mcVerOut.String() != wantVer || legVerOut.String() != wantVer {
			t.Fatalf("liveness-detector --version mismatch: mc=%q leg=%q want=%q", mcVerOut.String(), legVerOut.String(), wantVer)
		}

		var mcOut, mcErr, legOut, legErr bytes.Buffer
		if code := run([]string{"bin/nectere-exec", "--role", "liveness-detector"}, strings.NewReader(handshakeInput), &mcOut, &mcErr); code != 0 || mcErr.Len() != 0 {
			t.Fatalf("liveness-detector multicall handshake failed: code=%d stderr=%q", code, mcErr.String())
		}
		if code := run([]string{"bin/nectere-liveness-detector"}, strings.NewReader(handshakeInput), &legOut, &legErr); code != 0 || legErr.Len() != 0 {
			t.Fatalf("liveness-detector legacy handshake failed: code=%d stderr=%q", code, legErr.String())
		}
		mcFrames := decodeNDJSONFrames(t, mcOut.Bytes())
		legFrames := decodeNDJSONFrames(t, legOut.Bytes())
		if len(mcFrames) != 3 || len(legFrames) != 3 {
			t.Fatalf("expected 3 liveness-detector frames, got mc=%d leg=%d", len(mcFrames), len(legFrames))
		}
		for i := range mcFrames {
			if mcFrames[i].Agent != "liveness-detector" || legFrames[i].Agent != "liveness-detector" || !slices.Equal(mcFrames[i].Capabilities, legFrames[i].Capabilities) {
				t.Fatalf("liveness-detector frame[%d] mismatch: mc=%+v leg=%+v", i, mcFrames[i], legFrames[i])
			}
		}

		cmdMainPath := filepath.Join("..", "nectere-liveness-detector", "main.go")
		src, err := os.ReadFile(cmdMainPath)
		if err != nil {
			t.Fatalf("legacy standalone liveness-detector command missing at %s: %v", cmdMainPath, err)
		}
		if !strings.Contains(string(src), `"nectere-liveness-detector"`) || !strings.Contains(string(src), "execagents.RunCLI") {
			t.Fatalf("legacy standalone command %s lost expected RunCLI entrypoint", cmdMainPath)
		}
	})
}
