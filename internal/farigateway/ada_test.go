//go:build !google3

package farigateway

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestAdaToSwarm exercises the two repos without making either a build
// dependency of the other. Only the upstream model and accounting DB are
// fixtures. The Ada handler, both handsets, sidecar and swarm are real.
func TestAdaToSwarm(t *testing.T) {
	runAdaHandler(t, "TestV1FariLiveComlink", "ADA_FARI_TEST_SOCKET", func() (Receiver, func()) {
		return liveSwarmReceiver(t, encodeText("Hello, Comlink!"))
	})
}

func TestAdaToAgent(t *testing.T) {
	runAdaHandler(t, "TestV1FariLiveAgent", "ADA_FARI_TEST_AGENT_SOCKET", func() (Receiver, func()) {
		receive, next := recordingAgent(t)
		return receive, func() {
			for _, kind := range []string{"teach", "echo", "part", "part", "end", "say", "which", "clarify", "refer", "echo", "refer", ""} {
				f := next(kind)
				if strings.Contains(f.Payload, "private input") || strings.Contains(f.Payload, "hidden calculation") {
					t.Fatal("upstream private material reached the recording")
				}
				if kind == "say" && (f.Payload != "Compute 6 times 7." || f.To != "calculator") {
					t.Fatal("calculator request differs from Ada's completion")
				}
				if (kind == "clarify" || kind == "refer") && (!slices.Equal(f.Tokens, []uint16{42}) || f.Payload != "") {
					t.Fatal("expected the exact numeric answer at each signed hop")
				}
			}
		}
	})
}

func runAdaHandler(t *testing.T, testName, socketVar string, setup func() (Receiver, func())) {
	t.Helper()
	backend := os.Getenv("NECTERE_FARI_ADA_BACKEND")
	if backend == "" {
		t.Skip("set NECTERE_FARI_ADA_BACKEND to a trusted Ada backend checkout")
	}
	receiver, verify := setup()
	socket := runPair(t, receiver, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-v", "-count=1", "-run", "^"+testName+"$", "./internal/handlers")
	cmd.Dir = backend
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		switch key {
		case "HOME", "PATH", "TMPDIR", "GOCACHE", "GOPATH", "GOMODCACHE", "GOROOT", "GOTOOLCHAIN", "LANG":
			cmd.Env = append(cmd.Env, entry)
		}
	}
	cmd.Env = append(cmd.Env, socketVar+"="+socket)
	output, err := cmd.CombinedOutput()
	if err != nil || !bytes.Contains(output, []byte("--- PASS: "+testName)) {
		t.Fatalf("Ada round trip failed (%v)", err)
	}
	verify()
}
