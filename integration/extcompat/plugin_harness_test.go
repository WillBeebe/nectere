package extcompat_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	sdkexthelper "github.com/WillBeebe/nectere/sdk/exthelper"
	"github.com/WillBeebe/nectere/v2/exthelper"
)

type extRange struct {
	Min string `json:"min"`
	Max string `json:"max_exclusive"`
}

type extFile struct {
	Path   string `json:"path"`
	Target string `json:"target,omitempty"`
	SHA256 string `json:"sha256"`
}

type extManifest struct {
	Schema       int       `json:"schema"`
	Name         string    `json:"name"`
	Version      string    `json:"version"`
	Revision     string    `json:"revision"`
	Nectere      extRange  `json:"nectere"`
	Nexum        extRange  `json:"nexum"`
	Capabilities []string  `json:"capabilities"`
	Entry        string    `json:"entry"`
	Protocol     int       `json:"protocol,omitempty"`
	Files        []extFile `json:"files"`
}

type stagedRealPlugin struct {
	baseDir     string
	root        string
	extBin      string
	pubKeyPath  string
	wrongPubKey string
	hostVersion string
}

var (
	sharedPluginOnce sync.Once
	sharedPluginVal  stagedRealPlugin
	sharedPluginErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if sharedPluginVal.baseDir != "" {
		_ = os.RemoveAll(sharedPluginVal.baseDir)
	}
	os.Exit(code)
}

func getSharedRealPlugin(t *testing.T) stagedRealPlugin {
	t.Helper()
	sharedPluginOnce.Do(func() {
		sharedPluginVal, sharedPluginErr = buildRealHelperPluginOnce()
	})
	if sharedPluginErr != nil {
		t.Fatalf("build shared real-helper plugin: %v", sharedPluginErr)
	}
	return sharedPluginVal
}

func copyTree(src, dst string) error {
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode().Perm())
	})
}

// buildRealHelperPluginOnce uses only public CLI binaries (cmd/nectere-ext,
// cmd/nectere-exec, cmd/dag-runner) and real external helpers from
// github.com/WillBeebe/nectere-extensions/cmd/* to publish, pin, stage, and
// verify a disposable signed plugin tree with an ephemeral Ed25519 trust root.
func buildRealHelperPluginOnce() (stagedRealPlugin, error) {
	baseDir, err := os.MkdirTemp("", "nectere-extcompat-*")
	if err != nil {
		return stagedRealPlugin{}, err
	}
	root := filepath.Join(baseDir, "root")
	scratch := filepath.Join(baseDir, "scratch")
	if err := os.MkdirAll(root, 0o755); err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}
	if err := os.MkdirAll(scratch, 0o755); err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}

	modDir, err := os.Getwd()
	if err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}
	repoRoot, err := filepath.Abs("../..")
	if err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}
	hostVerBytes, err := os.ReadFile(filepath.Join(repoRoot, ".runtime_version"))
	if err != nil {
		return stagedRealPlugin{baseDir: baseDir}, fmt.Errorf("read .runtime_version: %w", err)
	}
	hostVersion := strings.TrimSpace(string(hostVerBytes))

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}
	wrongPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}

	writeFile := func(path string, b []byte, mode os.FileMode) error {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		return os.WriteFile(path, b, mode)
	}

	privKeyPath := filepath.Join(scratch, "priv.key")
	pubKeyPath := filepath.Join(scratch, "pub.key")
	wrongPubPath := filepath.Join(scratch, "wrong.pub")
	if err := writeFile(privKeyPath, []byte(hex.EncodeToString(priv.Seed())+"\n"), 0o600); err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}
	if err := writeFile(pubKeyPath, []byte(hex.EncodeToString(pub)+"\n"), 0o644); err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}
	if err := writeFile(wrongPubPath, []byte(hex.EncodeToString(wrongPub)+"\n"), 0o644); err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}

	keyReplacePath := filepath.Join(scratch, "key.go")
	if err := writeFile(keyReplacePath, fmt.Appendf(nil, "package extension\nconst PublicKey = %q\n", hex.EncodeToString(pub)), 0o644); err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}
	overlayBytes, err := json.MarshalIndent(map[string]any{
		"Replace": map[string]string{
			filepath.Join(repoRoot, "internal/extension/key.go"): keyReplacePath,
		},
	}, "", "  ")
	if err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}
	overlayPath := filepath.Join(scratch, "overlay.json")
	if err := writeFile(overlayPath, append(overlayBytes, '\n'), 0o644); err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}

	goBuild := func(workDir, dest, pkg string, useOverlay bool) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		args := []string{"build"}
		if useOverlay {
			args = append(args, "-overlay", overlayPath)
		}
		args = append(args, "-o", dest, pkg)
		cmd := exec.CommandContext(ctx, "go", args...)
		cmd.Dir = workDir
		cmd.Env = withEnvOverride("GOWORK", "off")
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("go build %s (dir=%s): %v\n%s", pkg, workDir, err, out)
		}
		return os.Chmod(dest, 0o755)
	}

	extBin := filepath.Join(scratch, "bin", "nectere-ext")
	if err := goBuild(repoRoot, extBin, "./cmd/nectere-ext", true); err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}
	if err := goBuild(repoRoot, filepath.Join(root, "bin", "nectere-exec"), "./cmd/nectere-exec", true); err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}
	if err := goBuild(repoRoot, filepath.Join(root, "sidecars", "dag_runner", "dag-runner"), "./cmd/dag-runner", true); err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}

	target := runtime.GOOS + "/" + runtime.GOARCH
	var pkgDirs []string
	for _, h := range []struct {
		name    string
		cmd     string
		witness bool
	}{
		{"zero-token-gate-witness", "nectere-gate-witness", true},
		{"throughput-pacer-daemon", "nectere-pacer", false},
	} {
		dir := filepath.Join(scratch, "pkg-"+h.name)
		entry := "agents/" + h.name + "/agent.json"
		desc, err := os.ReadFile(filepath.Join(repoRoot, entry))
		if err != nil {
			return stagedRealPlugin{baseDir: baseDir}, fmt.Errorf("read %s: %w", entry, err)
		}
		if err := writeFile(filepath.Join(dir, entry), desc, 0o644); err != nil {
			return stagedRealPlugin{baseDir: baseDir}, err
		}
		if err := writeFile(filepath.Join(root, "sidecars/dag_runner/executable-agents", h.name, "agent.json"), desc, 0o644); err != nil {
			return stagedRealPlugin{baseDir: baseDir}, err
		}

		binRel := "bin/" + h.cmd
		binSrc := filepath.Join(dir, "targets", target, binRel)
		if err := os.MkdirAll(filepath.Dir(binSrc), 0o755); err != nil {
			return stagedRealPlugin{baseDir: baseDir}, err
		}
		if err := goBuild(modDir, binSrc, "github.com/WillBeebe/nectere-extensions/cmd/"+h.cmd, false); err != nil {
			return stagedRealPlugin{baseDir: baseDir}, err
		}

		caps := []string{"zero-token-helper"}
		if h.witness {
			caps = append(caps, "verifier/witness")
		}
		m := extManifest{
			Schema:       1,
			Name:         h.name,
			Version:      "1.3.0",
			Revision:     strings.Repeat("1", 40),
			Nectere:      extRange{Min: "0.0.0", Max: "999.0.0"},
			Nexum:        extRange{Min: "0.0.0", Max: "999.0.0"},
			Capabilities: caps,
			Entry:        entry,
			Protocol:     exthelper.ProtocolVersion,
			Files: []extFile{
				{Path: entry},
				{Path: binRel, Target: target},
			},
		}
		mb, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			return stagedRealPlugin{baseDir: baseDir}, err
		}
		if err := writeFile(filepath.Join(dir, "nectere-extension.json"), append(mb, '\n'), 0o644); err != nil {
			return stagedRealPlugin{baseDir: baseDir}, err
		}
		pkgDirs = append(pkgDirs, dir)
	}

	runExt := func(args ...string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, extBin, args...)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("nectere-ext %v: %v\n%s", args, err, out)
		}
		return nil
	}

	registry := filepath.Join(scratch, "registry")
	pinned := filepath.Join(scratch, "pinned")
	pubArgs := append([]string{"publish", "--registry", registry, "--key", privKeyPath, "--sequence", "1", "--pin", pinned}, pkgDirs...)
	if err := runExt(pubArgs...); err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}
	if err := runExt("stage", "--root", pinned, "--out", root, "--offline", "--cache", filepath.Join(registry, "v1", "objects")); err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}
	if err := runExt("verify", "--pub", pubKeyPath, "--plugin", root); err != nil {
		return stagedRealPlugin{baseDir: baseDir}, err
	}

	// Negative check: wrong public key must reject the signed plugin.
	badVerify := exec.Command(extBin, "verify", "--pub", wrongPubPath, "--plugin", root)
	if out, err := badVerify.CombinedOutput(); err == nil {
		return stagedRealPlugin{baseDir: baseDir}, fmt.Errorf("expected verify with wrong pubkey to fail, succeeded: %s", out)
	}

	return stagedRealPlugin{
		baseDir:     baseDir,
		root:        root,
		extBin:      extBin,
		pubKeyPath:  pubKeyPath,
		wrongPubKey: wrongPubPath,
		hostVersion: hostVersion,
	}, nil
}

// TestRealHelperMulticallDispatchAndTamperRejection exercises real signed
// nectere-gate-witness and nectere-pacer binaries through cmd/nectere-exec's
// symlink, --role, and positional dispatch paths, verifying distinct helper,
// SDK, and host versions as well as fail-closed tamper rejection.
func TestRealHelperMulticallDispatchAndTamperRejection(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping real helper binary builds under -short")
	}
	pl := getSharedRealPlugin(t)
	rootCopy := t.TempDir()
	if err := copyTree(pl.root, rootCopy); err != nil {
		t.Fatalf("clone plugin root: %v", err)
	}
	binPath := filepath.Join(rootCopy, "bin", "nectere-exec")
	linkDir := t.TempDir()

	// Built-in host role still reports host BinaryVersion via --version.
	hostOut, err := exec.Command(binPath, "--role", "actuator", "--version").CombinedOutput()
	if err != nil {
		t.Fatalf("actuator --version: %v %s", err, hostOut)
	}
	if want := "nectere-actuator " + pl.hostVersion + "\n"; string(hostOut) != want {
		t.Fatalf("in-tree actuator --version = %q, want %q", string(hostOut), want)
	}

	for _, h := range []struct {
		role  string
		short string
	}{
		{"nectere-gate-witness", "gate-witness"},
		{"nectere-pacer", "pacer"},
	} {
		directBin := filepath.Join(rootCopy, "bin", h.role)
		directVer, err := exec.Command(directBin, "--version").CombinedOutput()
		if err != nil {
			t.Fatalf("direct %s --version: %v %s", h.role, err, directVer)
		}

		// Verify --version-json separates helper, SDK, and host versions.
		verJSONOut, err := exec.Command(directBin, "--version-json").CombinedOutput()
		if err != nil {
			t.Fatalf("direct %s --version-json: %v %s", h.role, err, verJSONOut)
		}
		var vi sdkexthelper.VersionInfo
		if err := json.Unmarshal(verJSONOut, &vi); err != nil {
			t.Fatalf("decode %s --version-json: %v (%s)", h.role, err, verJSONOut)
		}
		bi, err := buildinfo.ReadFile(directBin)
		if err != nil {
			t.Fatalf("read buildinfo %s: %v", h.role, err)
		}
		wantHelperVer := strings.TrimSpace(bi.Main.Version)
		if wantHelperVer == "(devel)" {
			wantHelperVer = ""
		}
		wantHelperVer = strings.TrimPrefix(wantHelperVer, "v")
		wantSDKVer := sdkexthelper.SDKVersion
		for _, dep := range bi.Deps {
			if dep == nil || dep.Path != sdkexthelper.SDKModulePath {
				continue
			}
			v := strings.TrimSpace(dep.Version)
			if dep.Replace != nil {
				v = strings.TrimSpace(dep.Replace.Version)
			}
			if v != "" && v != "(devel)" {
				wantSDKVer = strings.TrimPrefix(v, "v")
			}
			break
		}
		impCmd := exec.Command("go", "list", "-f", "{{range .Imports}}{{println .}}{{end}}", "github.com/WillBeebe/nectere-extensions/cmd/"+h.role)
		impCmd.Env = withEnvOverride("GOWORK", "off")
		impOut, err := impCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go list imports %s: %v %s", h.role, err, impOut)
		}
		wantHostVer := ""
		if strings.Contains("\n"+string(impOut)+"\n", "\ngithub.com/WillBeebe/nectere/v2/exthelper\n") {
			wantHostVer = pl.hostVersion
		}
		wantDisplayVer := wantHelperVer
		if wantDisplayVer == "" && wantHostVer != "" {
			wantDisplayVer = wantHostVer
		}
		if wantDisplayVer == "" {
			wantDisplayVer = wantSDKVer
		}
		if vi.Binary != h.role || vi.HelperVersion != wantHelperVer || vi.SDKVersion != wantSDKVer || vi.SDKVersion == pl.hostVersion || (vi.HelperVersion != "" && vi.HelperVersion == pl.hostVersion) || vi.HostVersion != wantHostVer || vi.ProtocolVersion != exthelper.ProtocolVersion {
			t.Fatalf("unexpected %s VersionInfo: %+v (want helper=%q sdk=%q host=%q, hostRuntime=%q)", h.role, vi, wantHelperVer, wantSDKVer, wantHostVer, pl.hostVersion)
		}
		wantVer := h.role + " " + wantDisplayVer + "\n"
		if string(directVer) != wantVer {
			t.Fatalf("direct %s --version = %q, want %q", h.role, string(directVer), wantVer)
		}

		linkPath := filepath.Join(linkDir, h.role)
		if err := os.Symlink(binPath, linkPath); err != nil {
			t.Fatal(err)
		}
		for _, argv := range [][]string{
			{linkPath, "--version"},
			{binPath, "--role", h.short, "--version"},
			{binPath, h.short, "--version"},
		} {
			out, err := exec.Command(argv[0], argv[1:]...).CombinedOutput()
			if err != nil || string(out) != wantVer {
				t.Fatalf("dispatch %v = %q, %v; want %q", argv, string(out), err, wantVer)
			}
		}

		for _, argv := range [][]string{
			{linkPath, "--oneshot"},
			{binPath, "--role", h.short, "--oneshot"},
			{binPath, h.role, "--oneshot"},
		} {
			cmd := exec.Command(argv[0], argv[1:]...)
			cmd.Stdin = strings.NewReader(`{"id":"1","type":"init"}`)
			out, err := cmd.CombinedOutput()
			var resp sdkexthelper.OutgoingMessage
			if err != nil || json.Unmarshal(out, &resp) != nil || !resp.OK || !resp.ZeroLLMTokens || resp.ID != "1" || resp.ProtocolVersion != exthelper.ProtocolVersion || len(resp.Capabilities) == 0 {
				t.Fatalf("delegated %v failed: err=%v out=%s", argv, err, out)
			}
		}

		badFlag := exec.Command(linkPath, "--unknown-argument")
		if err := badFlag.Run(); err == nil || badFlag.ProcessState.ExitCode() != 2 {
			t.Fatalf("%s unknown flag expected exit 2, got %v", h.role, err)
		}
	}

	// Negative case: tamper bin/nectere-pacer and confirm fail-closed rejection.
	pacerPath := filepath.Join(rootCopy, "bin", "nectere-pacer")
	tampered := pacerPath + ".tampered"
	if err := os.WriteFile(tampered, []byte("#!/bin/sh\necho tampered\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tampered, pacerPath); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binPath, "--role", "pacer", "--version")
	if out, err := cmd.Output(); err == nil || cmd.ProcessState.ExitCode() != 1 || len(out) > 0 {
		t.Fatalf("tampered helper was not rejected cleanly: err=%v out=%q", err, out)
	}
}

// TestRealHelperConformanceAndNDJSONBinaries runs nectere-ext's full host+helper
// conformance suite against both real signed binaries and exercises direct
// interactive NDJSON turns on both compiled helpers.
func TestRealHelperConformanceAndNDJSONBinaries(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping real helper binary builds under -short")
	}
	pl := getSharedRealPlugin(t)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	chk := exec.CommandContext(ctx, pl.extBin, "check", "--json", "--pub", pl.pubKeyPath, "--plugin", pl.root)
	chkOut, err := chk.CombinedOutput()
	if err != nil {
		t.Fatalf("nectere-ext check failed: %v\n%s", err, chkOut)
	}
	var report struct {
		OK     bool     `json:"ok"`
		Checks []string `json:"checks"`
		Error  string   `json:"error"`
	}
	if err := json.Unmarshal(chkOut, &report); err != nil || !report.OK {
		t.Fatalf("unexpected check report: err=%v raw=%s", err, chkOut)
	}

	// Direct interactive NDJSON session against compiled nectere-pacer and nectere-gate-witness.
	gateWS := t.TempDir()
	gateContent := `{"soak_gate":"extcompat","status":"ok"}`
	if err := os.WriteFile(filepath.Join(gateWS, "result.json"), []byte(gateContent), 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(gateContent))

	cases := []struct {
		bin        string
		ws         string
		wantAction string
		payload    string
	}{
		{
			bin:        "nectere-pacer",
			wantAction: "increase",
			payload:    `{"now_utc":"2026-12-09T18:55:00Z","ready_tasks":18,"active_workers":6,"quota_buckets":[{"bucket_id":"google-pro","remaining_pct":82}]}`,
		},
		{
			bin:        "nectere-gate-witness",
			ws:         gateWS,
			wantAction: "approve",
			payload: fmt.Sprintf(
				`{"swarm_id":"swm-1","task_name":"t1","submit_review":false,"checks":[{"name":"sha","kind":"file_exists","path":"result.json","expected_sha256":"%x"},{"name":"json","kind":"json_valid","path":"result.json","required_keys":["soak_gate","status"]},{"name":"cmd","kind":"command","argv":["sh","-c","echo PASS"],"must_contain":["PASS"]}]}`,
				sum,
			),
		},
	}

	for _, tc := range cases {
		t.Run(tc.bin, func(t *testing.T) {
			cmd := exec.CommandContext(ctx, filepath.Join(pl.root, "bin", tc.bin))
			stdin, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			reader := bufio.NewReaderSize(stdout, 1<<20)
			sendRecv := func(line string) sdkexthelper.OutgoingMessage {
				t.Helper()
				if _, err := stdin.Write([]byte(line + "\n")); err != nil {
					t.Fatalf("write %s: %v (stderr=%s)", tc.bin, err, stderr.String())
				}
				respLine, err := reader.ReadString('\n')
				if err != nil {
					t.Fatalf("read %s: %v (stderr=%s)", tc.bin, err, stderr.String())
				}
				var m sdkexthelper.OutgoingMessage
				if err := json.Unmarshal([]byte(respLine), &m); err != nil {
					t.Fatalf("decode %s: %v (%q)", tc.bin, err, respLine)
				}
				return m
			}
			initAck := sendRecv(`{"id":"init","type":"init","exec_auth":{"version":1,"sidecar_url":"http://127.0.0.1:19999","exec_token":"tok-1","swarm_id":"swm-1","member_name":"m1","role":"operator","public_id":"pub-1"}}`)
			if !initAck.OK || initAck.Type != "init_ack" {
				t.Fatalf("init_ack failed: %+v", initAck)
			}
			turnMsg := sendRecv(fmt.Sprintf(`{"id":"t1","type":"turn","swarm_id":"swm-1","workspace_root":%q,"payload":%s}`, tc.ws, tc.payload))
			if !turnMsg.OK || turnMsg.Type != "turn_result" || turnMsg.Action != tc.wantAction || !turnMsg.ZeroLLMTokens {
				t.Fatalf("turn failed: %+v", turnMsg)
			}
			bye := sendRecv(`{"id":"bye","type":"shutdown"}`)
			_ = stdin.Close()
			if err := cmd.Wait(); err != nil || !bye.OK || bye.Type != "shutdown_ack" {
				t.Fatalf("shutdown failed: err=%v bye=%+v stderr=%s", err, bye, stderr.String())
			}
		})
	}
}

type publicDaemon struct {
	port    int
	token   string
	hmacKey string
}

func startPublicDaemon(t *testing.T, root, dataDir string) (*publicDaemon, func()) {
	t.Helper()
	cmd := exec.Command(filepath.Join(root, "sidecars", "dag_runner", "dag-runner"))
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + dataDir,
		"TMPDIR=" + os.TempDir(),
		"PLUGIN_DATA=" + dataDir,
		"PLUGIN_ROOT=" + root,
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR=" + dataDir,
		"ANTIGRAVITY_SIDECAR_WEB_PORT=0",
		"NECTERE_TURNLOOP_ENABLE=0",
	}
	logFile, err := os.CreateTemp(dataDir, "daemon-*.log")
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout, cmd.Stderr = logFile, logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		logFile.Close()
		t.Fatal(err)
	}
	done := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		_ = logFile.Close()
		close(done)
	}()
	stop := sync.OnceFunc(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
			if waitErr != nil {
				t.Errorf("dag-runner exit: %v", waitErr)
			}
		case <-time.After(10 * time.Second):
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			<-done
			t.Error("dag-runner failed to shut down")
		}
	})
	t.Cleanup(stop)

	deadline := time.After(20 * time.Second)
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			logs, _ := os.ReadFile(logFile.Name())
			t.Fatalf("dag-runner exited early: %v\n%s", waitErr, logs)
		case <-deadline:
			t.Fatal("dag-runner failed to publish runtime.json")
		case <-ticker.C:
			raw, err := os.ReadFile(filepath.Join(dataDir, "runtime.json"))
			if err != nil {
				continue
			}
			var rt struct {
				PID     int    `json:"pid"`
				Port    int    `json:"port"`
				Token   string `json:"token"`
				HMACKey string `json:"hmac_key"`
			}
			if json.Unmarshal(raw, &rt) != nil || rt.PID != cmd.Process.Pid || rt.Port <= 0 {
				continue
			}
			if rt.HMACKey != "" {
				t.Fatal("runtime.json must not publish caller-signing key")
			}
			var key string
			for _, name := range []string{"hmac.key", "hmac_key"} {
				if kb, err := os.ReadFile(filepath.Join(dataDir, name)); err == nil {
					if s := strings.TrimSpace(string(kb)); len(s) >= 32 {
						key = s
						break
					}
				}
			}
			if key == "" {
				t.Fatal("dag-runner did not persist caller-signing key")
			}
			return &publicDaemon{port: rt.Port, token: rt.Token, hmacKey: key}, stop
		}
	}
}

func (d *publicDaemon) signCaller(actor, tool string) string {
	mac := hmac.New(sha256.New, []byte(d.hmacKey))
	fmt.Fprintf(mac, "nectere-caller/v1|%s|%d|%s", actor, 1, sdkexthelper.NormalizeToolName(tool))
	return hex.EncodeToString(mac.Sum(nil))
}

func (d *publicDaemon) request(t *testing.T, method, path string, body, out any) {
	t.Helper()
	var reqBody *bytes.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reqBody = bytes.NewReader(raw)
	} else {
		reqBody = bytes.NewReader(nil)
	}
	req, err := http.NewRequest(method, fmt.Sprintf("http://127.0.0.1:%d%s", d.port, path), reqBody)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+d.token)
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 40 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s %s: HTTP %d", method, path, resp.StatusCode)
	}
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			t.Fatal(err)
		}
	}
}

func (d *publicDaemon) call(t *testing.T, actor, tool string, args map[string]any) json.RawMessage {
	t.Helper()
	args["_caller_conv_id"] = actor
	args["_caller_step_idx"] = 1
	args["_caller_sig"] = d.signCaller(actor, tool)
	var res struct {
		IsError bool `json:"isError"`
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		Structured json.RawMessage `json:"structuredContent"`
	}
	d.request(t, http.MethodPost, "/api/mcp/call", map[string]any{"name": tool, "arguments": args}, &res)
	if res.IsError {
		var msgs []string
		for _, c := range res.Content {
			msgs = append(msgs, c.Text)
		}
		t.Fatalf("%s failed: %s", tool, strings.Join(msgs, "; "))
	}
	return res.Structured
}

// TestRealHelperPackagedDaemonWitnessLifecycle exercises a real packaged
// dag-runner daemon and real external zero-token-gate-witness binary end-to-end
// through public HTTP/MCP endpoints: digest-mismatch dissent, reclaim + matching
// approval, daemon restart persistence, and proof verification.
func TestRealHelperPackagedDaemonWitnessLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping packaged daemon test under -short")
	}
	pl := getSharedRealPlugin(t)
	dataDir := t.TempDir()
	d, stop := startPublicDaemon(t, pl.root, dataDir)

	const coord = "extcompat-coordinator"
	initRaw := d.call(t, coord, "nex_swarm_init", map[string]any{
		"title":         "Real helper witness lifecycle",
		"planner":       "manual",
		"goal_purpose":  "Verify real external gate-witness dissent, approve, and restart",
		"auto_dispatch": false,
		"auto_settle":   false,
	})
	var created struct {
		SwarmID string `json:"swarm_id"`
	}
	if err := json.Unmarshal(initRaw, &created); err != nil || created.SwarmID == "" {
		t.Fatalf("missing swarm_id: err=%v raw=%s", err, initRaw)
	}
	sid := created.SwarmID

	type reviewSnap struct {
		Witness     string `json:"witness"`
		Dissent     bool   `json:"dissent"`
		ReceiptHash string `json:"receipt_hash"`
	}
	type taskSnap struct {
		Status     string       `json:"status"`
		Generation uint64       `json:"generation"`
		ReportHash string       `json:"report_hash"`
		Reviews    []reviewSnap `json:"reviews"`
	}
	type memberSnap struct {
		ConversationID string `json:"conversation_id"`
	}
	type swarmSnap struct {
		Tasks   map[string]*taskSnap   `json:"tasks"`
		Members map[string]*memberSnap `json:"members"`
	}
	getSwarm := func() swarmSnap {
		t.Helper()
		var out struct {
			Swarm swarmSnap `json:"swarm"`
		}
		d.request(t, http.MethodGet, "/api/swarms/"+sid, nil, &out)
		return out.Swarm
	}

	d.call(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id": sid,
		"members": []map[string]any{
			{"name": "worker", "role": "worker", "brief": "Produce candidate artifact", "start_parked": true},
			{"name": "witness", "role": "verifier", "agent": "zero-token-gate-witness", "brief": "Verify digest", "start_parked": true},
		},
	})
	workerConv := getSwarm().Members["worker"].ConversationID
	if workerConv == "" {
		t.Fatal("missing worker conversation ID")
	}

	goodContent := "release candidate verified\n"
	criteria := fmt.Sprintf(`{"artifact_sha256":"%x"}`, sha256.Sum256([]byte(goodContent)))
	d.call(t, coord, "nex_task_create", map[string]any{
		"swarm_id":            sid,
		"name":                "candidate",
		"purpose":             "Produce verified artifact",
		"read_only":           true,
		"acceptance_criteria": criteria,
		"witnesses":           []string{"witness"},
	})
	d.call(t, coord, "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "candidate", "assignee": "worker"})

	// Negative case: wrong content triggers real external gate-witness dissent.
	d.call(t, workerConv, "nex_work_report", map[string]any{
		"swarm_id":  sid,
		"task_name": "candidate",
		"content":   "draft mismatch\n",
		"summary":   "Wrong draft",
	})
	task1 := getSwarm().Tasks["candidate"]
	if task1 == nil || task1.Generation != 1 || len(task1.Reviews) != 1 || task1.Reviews[0].Witness != "witness" || !task1.Reviews[0].Dissent {
		t.Fatalf("expected gen 1 dissent from real gate-witness, got %+v", task1)
	}

	// Positive case: reject + auto_reclaim, report matching content -> approval.
	d.call(t, coord, "nex_task_resolve", map[string]any{
		"swarm_id":     sid,
		"task_name":    "candidate",
		"outcome":      "reject",
		"auto_reclaim": true,
		"reason":       "Digest mismatch",
	})
	d.call(t, workerConv, "nex_work_report", map[string]any{
		"swarm_id":  sid,
		"task_name": "candidate",
		"content":   goodContent,
		"summary":   "Verified release",
	})
	task2 := getSwarm().Tasks["candidate"]
	if task2 == nil || task2.Generation != 2 || len(task2.Reviews) != 1 || task2.Reviews[0].Witness != "witness" || task2.Reviews[0].Dissent || task2.Reviews[0].ReceiptHash == "" {
		t.Fatalf("expected gen 2 approval with signed receipt, got %+v", task2)
	}
	wantReceipt := task2.Reviews[0].ReceiptHash

	// Restart daemon and confirm signed review persists and verifies cleanly.
	stop()
	d, stop = startPublicDaemon(t, pl.root, dataDir)
	afterRestart := getSwarm().Tasks["candidate"]
	if afterRestart == nil || len(afterRestart.Reviews) != 1 || afterRestart.Reviews[0].ReceiptHash != wantReceipt {
		t.Fatalf("signed review changed across daemon restart: got %+v, want receipt %q", afterRestart, wantReceipt)
	}
	d.call(t, coord, "nex_task_resolve", map[string]any{
		"swarm_id":  sid,
		"task_name": "candidate",
		"outcome":   "accept",
		"reason":    "Real external gate-witness verified digest",
	})
	var proof struct {
		AllVerified bool `json:"all_verified"`
	}
	d.request(t, http.MethodPost, "/api/swarms/"+sid+"/verify", map[string]bool{"raw": false}, &proof)
	if !proof.AllVerified {
		t.Fatalf("swarm proof verification failed after restart")
	}
	stop()
}
