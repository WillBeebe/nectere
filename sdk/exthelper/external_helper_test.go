package exthelper_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/sdk/exthelper"
)

func TestExternalSampleHelper_BuildsIsolatedAndExecutes(t *testing.T) {
	sdkDir, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve sdk dir: %v", err)
	}
	if _, err := os.Stat(filepath.Join(sdkDir, "go.mod")); err != nil {
		t.Fatalf("expected sdk/go.mod at %s: %v", sdkDir, err)
	}

	sampleDir := t.TempDir()
	goMod := "module example.com/sample-helper\n\ngo 1.26.0\n\nrequire github.com/WillBeebe/nectere/sdk v0.1.0\n\nreplace github.com/WillBeebe/nectere/sdk => " + sdkDir + "\n"
	if err := os.WriteFile(filepath.Join(sampleDir, "go.mod"), []byte(goMod), 0o600); err != nil {
		t.Fatalf("write sample go.mod: %v", err)
	}

	mainGo := `package main

import (
	"context"
	"errors"
	"os"

	"github.com/WillBeebe/nectere/sdk/exthelper"
)

type sampleEngine struct{}

func (sampleEngine) Name() string           { return "sample-helper" }
func (sampleEngine) Capabilities() []string { return []string{"sample/probe"} }
func (sampleEngine) HelperVersion() string  { return "0.9.0" }
func (sampleEngine) HandleTurn(ctx context.Context, client exthelper.SidecarClient, auth exthelper.ExecAuthEnvelope, req exthelper.TurnRequest) (exthelper.TurnResponse, error) {
	var in struct {
		CallMCP bool   ` + "`json:\"call_mcp\"`" + `
		Note    string ` + "`json:\"note\"`" + `
	}
	if err := req.DecodePayload(&in); err != nil {
		return exthelper.TurnResponse{}, err
	}
	if !in.CallMCP {
		return exthelper.TurnResponse{Action: "local", Summary: in.Note}, nil
	}
	if client == nil {
		return exthelper.TurnResponse{}, errors.New("missing sidecar client")
	}
	res, err := client.CallMCP(ctx, "nex_swarm_status", map[string]any{"swarm_id": req.SwarmID})
	if err != nil {
		return exthelper.TurnResponse{}, err
	}
	return exthelper.TurnResponse{
		Action:   "probed",
		Summary:  res.FirstText(),
		Data:     map[string]any{"member": auth.MemberName},
		MCPCalls: 1,
	}, nil
}

func main() {
	os.Exit(exthelper.RunCLI("sample-helper", sampleEngine{}, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}
`
	if err := os.WriteFile(filepath.Join(sampleDir, "main.go"), []byte(mainGo), 0o600); err != nil {
		t.Fatalf("write sample main.go: %v", err)
	}

	cmdEnv := append(os.Environ(), "GOWORK=off", "GOPROXY=off")

	// 1. Verify dependency closure: strictly SDK + Go stdlib, zero parent/daemon/Fides/extensions/SQLite.
	depsCmd := exec.CommandContext(t.Context(), "go", "list", "-deps", ".")
	depsCmd.Dir = sampleDir
	depsCmd.Env = cmdEnv
	depsOut, err := depsCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps failed: %v\n%s", err, string(depsOut))
	}
	var sawSDK bool
	for line := range strings.SplitSeq(strings.TrimSpace(string(depsOut)), "\n") {
		pkg := strings.TrimSpace(line)
		if pkg == "" {
			continue
		}
		if pkg == "github.com/WillBeebe/nectere/sdk/exthelper" {
			sawSDK = true
		}
		for _, forbidden := range []string{
			"github.com/WillBeebe/nectere/v2",
			"github.com/WillBeebe/nectere-extensions",
			"/fides",
			"sqlite",
			"modernc.org",
			"internal/swarm",
			"internal/server",
			"internal/mcp",
			"cmd/dag-runner",
		} {
			if strings.Contains(pkg, forbidden) {
				t.Fatalf("sample helper pulled forbidden dependency %q (matched %q)", pkg, forbidden)
			}
		}
		firstSeg, _, _ := strings.Cut(pkg, "/")
		if strings.Contains(firstSeg, ".") &&
			pkg != "example.com/sample-helper" &&
			!strings.HasPrefix(pkg, "github.com/WillBeebe/nectere/sdk/") {
			t.Fatalf("sample helper pulled unexpected external dependency %q", pkg)
		}
	}
	if !sawSDK {
		t.Fatalf("expected github.com/WillBeebe/nectere/sdk/exthelper in deps:\n%s", string(depsOut))
	}

	// 2. Build the external helper binary with SDK alone.
	binPath := filepath.Join(sampleDir, "sample-helper")
	buildCmd := exec.CommandContext(t.Context(), "go", "build", "-o", binPath, ".")
	buildCmd.Dir = sampleDir
	buildCmd.Env = cmdEnv
	if buildOut, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build sample helper failed: %v\n%s", err, string(buildOut))
	}

	// 3. Verify --version and --version-json separation.
	verOut, err := exec.CommandContext(t.Context(), binPath, "--version").Output()
	if err != nil {
		t.Fatalf("--version: %v", err)
	}
	if fields := strings.Fields(string(verOut)); len(fields) != 2 || fields[0] != "sample-helper" || fields[1] != "0.9.0" {
		t.Fatalf("unexpected --version: %q", string(verOut))
	}
	vjOut, err := exec.CommandContext(t.Context(), binPath, "--version-json").Output()
	if err != nil {
		t.Fatalf("--version-json: %v", err)
	}
	var vj exthelper.VersionInfo
	if err := json.Unmarshal(vjOut, &vj); err != nil {
		t.Fatalf("unmarshal --version-json: %v", err)
	}
	if vj.HelperVersion != "0.9.0" || vj.SDKVersion != exthelper.EffectiveSDKVersion() || vj.HostVersion != "" || vj.ProtocolVersion != exthelper.ProtocolVersion {
		t.Fatalf("unexpected sample --version-json: %+v", vj)
	}

	// 4. Verify live NDJSON session with loopback sidecar + token rotation.
	var mu sync.Mutex
	var seenTokens []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok := r.Header.Get(exthelper.HeaderExecToken)
		mu.Lock()
		seenTokens = append(seenTokens, tok)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(exthelper.MCPCallResult{
			Content: []exthelper.MCPContentBlock{{Type: "text", Text: "sidecar-ok"}},
		})
	}))
	defer srv.Close()

	var stdinBuf bytes.Buffer
	enc := json.NewEncoder(&stdinBuf)
	for _, msg := range []exthelper.IncomingMessage{
		{ID: "p1", Type: "ping"},
		{ID: "i1", Type: "init", HostVersion: "2.6.2", ExecAuth: &exthelper.ExecAuthEnvelope{
			SidecarURL: srv.URL,
			ExecToken:  "sample-tok-1",
			SwarmID:    "swm-sample",
			MemberName: "sample-m1",
			Role:       "verifier",
			PublicID:   "pub-sample-1",
		}},
		{ID: "t1", Type: "turn", Payload: json.RawMessage(`{"call_mcp":true}`)},
		{ID: "r1", Type: "refresh_token", ExecToken: "sample-tok-2"},
		{ID: "t2", Type: "turn", Payload: json.RawMessage(`{"call_mcp":true}`)},
		{ID: "s1", Type: "shutdown"},
	} {
		if err := enc.Encode(msg); err != nil {
			t.Fatalf("encode msg: %v", err)
		}
	}

	runCmd := exec.CommandContext(t.Context(), binPath)
	runCmd.Stdin = &stdinBuf
	runCmd.Env = []string{"PATH=/usr/bin:/bin", "LANG=C"}
	runOut, err := runCmd.Output()
	if err != nil {
		t.Fatalf("run sample helper: %v", err)
	}
	if bytes.Contains(runOut, []byte("sample-tok-1")) || bytes.Contains(runOut, []byte("sample-tok-2")) {
		t.Fatalf("sample helper stdout leaked exec token: %s", string(runOut))
	}
	lines := strings.Split(strings.TrimSuffix(string(runOut), "\n"), "\n")
	if len(lines) != 6 {
		t.Fatalf("expected 6 frames, got %d:\n%s", len(lines), string(runOut))
	}
	var initAck exthelper.OutgoingMessage
	if err := json.Unmarshal([]byte(lines[1]), &initAck); err != nil || !initAck.OK ||
		initAck.HelperVersion != "0.9.0" || initAck.SDKVersion != exthelper.EffectiveSDKVersion() || initAck.HostVersion != "2.6.2" {
		t.Fatalf("unexpected sample init_ack: %+v (%v)", initAck, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seenTokens) != 2 || seenTokens[0] != "sample-tok-1" || seenTokens[1] != "sample-tok-2" {
		t.Fatalf("unexpected sidecar tokens: %v", seenTokens)
	}
}
