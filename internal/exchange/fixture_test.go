package exchange

import (
	"context"
	"debug/buildinfo"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	testHandsetEnv      = "NECTERE_COMPUTE_TEST_HANDSET"
	testHandsetModule   = "github.com/WillBeebe/comlink"
	testOfflineEndpoint = "invalid://no-network"
	testMotherPrefix    = "mother00"
)

// handsetProfile mirrors comlink/internal/handset.Config JSON serialization
// expected by handset.PublicProfile for offline paired operation.
type handsetProfile struct {
	Audience   string             `json:"audience,omitempty"`
	Identity   circuit.Identity   `json:"identity"`
	Credential circuit.Credential `json:"credential"`
	Roots      map[string]string  `json:"roots"`
}

// localPairingConfig mirrors comlink/internal/handset.LocalConfig.
type localPairingConfig struct {
	Dir   string   `json:"dir"`
	Peers []string `json:"peers"`
	Only  bool     `json:"only"`
}

type fixturePeer struct {
	label        string
	number       string
	stateDir     string
	dataDir      string
	localCfgPath string
	daemonPubID  string
}

func writePrivateJSON(t *testing.T, path string, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %s: %v", path, err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

func makePrivateDir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.Chmod(path, 0o700); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

func handsetBuildPath(module, command string) bool {
	return (module == testHandsetModule || module == "comlink") && command == module+"/cmd/comlink"
}

func TestHandsetBuildPath(t *testing.T) {
	for _, tc := range []struct {
		module, command string
		want            bool
	}{
		{"github.com/WillBeebe/comlink", "github.com/WillBeebe/comlink/cmd/comlink", true},
		{"comlink", "comlink/cmd/comlink", true},
		{"comlink", "github.com/WillBeebe/comlink/cmd/comlink", false},
		{"github.com/WillBeebe/comlink", "comlink/cmd/comlink", false},
		{"github.com/WillBeebe/comlink", "github.com/WillBeebe/comlink/cmd/comlink-exchange", false},
		{"other", "other/cmd/comlink", false},
	} {
		if got := handsetBuildPath(tc.module, tc.command); got != tc.want {
			t.Errorf("handsetBuildPath(%q, %q) = %v, want %v", tc.module, tc.command, got, tc.want)
		}
	}
}

// resolveTestHandset validates the NECTERE_COMPUTE_TEST_HANDSET path and returns
// either a usable absolute executable path or a non-empty skip reason when no
// built handset binary is available.
func resolveTestHandset(raw string) (string, string) {
	handsetBin := strings.TrimSpace(raw)
	if handsetBin == "" {
		return "", testHandsetEnv + " not set; skipping real two-handset integration test"
	}
	absPath, err := filepath.Abs(handsetBin)
	if err != nil {
		return "", testHandsetEnv + " (" + handsetBin + ") cannot be resolved (" + err.Error() + "); skipping real two-handset integration test"
	}
	st, err := os.Stat(absPath)
	if err != nil {
		return "", testHandsetEnv + " (" + absPath + ") unavailable (" + err.Error() + "); skipping real two-handset integration test"
	}
	if !st.Mode().IsRegular() || st.Mode().Perm()&0o111 == 0 {
		return "", testHandsetEnv + " (" + absPath + ") is not an executable regular file; skipping real two-handset integration test"
	}
	bi, err := buildinfo.ReadFile(absPath)
	if err != nil {
		return "", testHandsetEnv + " (" + absPath + ") is not a built Go comlink handset (" + err.Error() + "); skipping real two-handset integration test"
	}
	// The unified repository uses its public module path. Older local-only
	// client builds used "comlink". Require a matching command in either case.
	if !handsetBuildPath(bi.Main.Path, bi.Path) {
		return "", testHandsetEnv + " (" + absPath + ") has build path " + bi.Path + " (module " + bi.Main.Path + "), want " + testHandsetModule + "/cmd/comlink or comlink/cmd/comlink; skipping real two-handset integration test"
	}
	return absPath, ""
}

// pairedBridges starts two real Comlink handset-backed comlinkbridge.Bridge instances
// over local-only Unix sockets in a short /tmp directory with ephemeral offline
// circuit credentials and mutually pinned comlink_daemon.key identities.
//
// It skips unless NECTERE_COMPUTE_TEST_HANDSET points to a built executable comlink binary.
func pairedBridges(t *testing.T) (*comlinkbridge.Bridge, *comlinkbridge.Bridge) {
	t.Helper()
	handsetBin, skipReason := resolveTestHandset(os.Getenv(testHandsetEnv))
	if skipReason != "" {
		t.Skip(skipReason)
	}
	return pairedBridgesConfigured(t, false, false, handsetBin)
}

func pairedBridgesConfigured(t *testing.T, inProcA, inProcB bool, handsetBin string) (*comlinkbridge.Bridge, *comlinkbridge.Bridge) {
	t.Helper()
	if (!inProcA || !inProcB) && handsetBin == "" {
		t.Fatal("handset binary required when either peer runs in subprocess mode")
	}

	// Isolate bridges from any ambient Comlink allowlist/policy env vars so no
	// external peer is ever dialed or admitted.
	for _, envKey := range []string{
		comlinkbridge.EnvAllowedParents,
		comlinkbridge.EnvAllowedWorkers,
		comlinkbridge.EnvAllowedRootPubs,
		comlinkbridge.EnvWorkspacePeers,
		comlinkbridge.EnvOwnerPubKey,
		comlinkbridge.EnvAutoCheckpointWorkspace,
		comlinkbridge.EnvComlinkMode,
		comlinkbridge.EnvComlinkInProcess,
		"NECTERE_COMLINK_DUAL_LANE",
		"NECTERE_COMLINK_DATA_LANES",
		"COMLINK_LOCAL_CONFIG",
		"NECTERE_COMLINK_LOCAL_CONFIG",
	} {
		t.Setenv(envKey, "")
	}

	// Keep Unix domain socket directory short under /tmp so macOS sun_path (104 B)
	// never truncates "<dir>/<32-hex>.sock".
	sockDir, err := os.MkdirTemp("/tmp", "nx-cl-")
	if err != nil {
		t.Fatalf("create short /tmp socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	if err := os.Chmod(sockDir, 0o700); err != nil {
		t.Fatalf("chmod socket dir: %v", err)
	}

	// Mint ephemeral offline circuit credentials from a fresh test root identity,
	// matching comlink/internal/handset/local_test.go and enrollment.go.
	mother, err := circuit.NewIdentity()
	if err != nil {
		t.Fatalf("mint root circuit identity: %v", err)
	}
	rootPub, err := mother.Public()
	if err != nil {
		t.Fatalf("root circuit public key: %v", err)
	}
	roots := map[string]string{
		testMotherPrefix: base64.StdEncoding.EncodeToString(rootPub.Signing),
	}

	baseDir := t.TempDir()
	numA := testMotherPrefix + strings.Repeat("a", 120)
	numB := testMotherPrefix + strings.Repeat("b", 120)

	prepPeer := func(label, selfNum, peerNum string) fixturePeer {
		peerRoot := filepath.Join(baseDir, label)
		stateDir := filepath.Join(peerRoot, "state")
		dataDir := filepath.Join(peerRoot, "data")
		makePrivateDir(t, stateDir)
		makePrivateDir(t, dataDir)

		id, err := circuit.NewIdentity()
		if err != nil {
			t.Fatalf("new circuit identity (%s): %v", label, err)
		}
		pub, err := id.Public()
		if err != nil {
			t.Fatalf("circuit public key (%s): %v", label, err)
		}
		cred, err := circuit.Mint(mother, selfNum, pub)
		if err != nil {
			t.Fatalf("mint circuit credential (%s): %v", label, err)
		}
		if err := cred.Admitted(roots); err != nil {
			t.Fatalf("verify minted credential (%s): %v", label, err)
		}

		writePrivateJSON(t, filepath.Join(stateDir, "roots.json"), roots)
		writePrivateJSON(t, filepath.Join(stateDir, "handset.json"), handsetProfile{
			Audience:   testOfflineEndpoint,
			Identity:   id,
			Credential: cred,
			Roots:      roots,
		})
		localCfgPath := filepath.Join(stateDir, "local.json")
		writePrivateJSON(t, localCfgPath, localPairingConfig{
			Dir:   sockDir,
			Peers: []string{peerNum},
			Only:  true,
		})

		// Pre-generate and persist comlink_daemon.key before Start so both sides
		// pin each other's exact Ed25519 daemon public key ID.
		daemonID, err := nex.NewIdentity()
		if err != nil {
			t.Fatalf("new daemon identity (%s): %v", label, err)
		}
		daemonPub, err := daemonID.Public()
		if err != nil {
			t.Fatalf("daemon public key (%s): %v", label, err)
		}
		writePrivateJSON(t, filepath.Join(dataDir, comlinkbridge.FederationDaemonKeyFilename), daemonID)

		return fixturePeer{
			label:        label,
			number:       selfNum,
			stateDir:     stateDir,
			dataDir:      dataDir,
			localCfgPath: localCfgPath,
			daemonPubID:  daemonPub.ID(),
		}
	}

	peerA := prepPeer("a", numA, numB)
	peerB := prepPeer("b", numB, numA)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	startBridge := func(self, other fixturePeer, inProc bool) *comlinkbridge.Bridge {
		bin := handsetBin
		if inProc {
			bin = ""
		}
		cfg := comlinkbridge.Config{
			InProcess:           inProc,
			HandsetBinary:       bin,
			LocalConfig:         self.localCfgPath,
			StateDir:            self.stateDir,
			DataDir:             self.dataDir,
			Endpoint:            testOfflineEndpoint,
			AgreementUnixHeight: true,
			MaxCalls:            4,
			AllowedWorkers:      other.number + "=" + other.daemonPubID,
			HostLabel:           "fixture-" + self.label,
		}
		br, err := comlinkbridge.Start(ctx, cfg, nil)
		if err != nil {
			t.Fatalf("comlinkbridge.Start (%s): %v", self.label, err)
		}
		t.Cleanup(br.Close)
		if br.Number != self.number {
			t.Fatalf("bridge %s registered number %q, want %q", self.label, br.Number, self.number)
		}
		if gotPub := br.Federation.DaemonPublic().ID(); gotPub != self.daemonPubID {
			t.Fatalf("bridge %s loaded daemon pub %q, want pinned %q", self.label, gotPub, self.daemonPubID)
		}
		return br
	}

	bridgeA := startBridge(peerA, peerB, inProcA)
	bridgeB := startBridge(peerB, peerA, inProcB)

	circuitVerified := func(br *comlinkbridge.Bridge, peerNum, wantPubID string) (comlinkbridge.CircuitSnapshot, bool) {
		info, ok := br.Federation.CircuitInfo(peerNum)
		if !ok {
			return info, false
		}
		if info.State != comlinkbridge.CircuitOnline ||
			!info.HelloVerified ||
			info.CallID == "" ||
			info.PeerPubID != wantPubID ||
			(info.ProtoVersion != comlinkbridge.ComlinkProtoV2 && info.ProtoVersion != comlinkbridge.ComlinkProtoV3) {
			return info, false
		}
		cl, callID, err := br.ComputeCall(peerNum)
		return info, err == nil && cl != nil && callID == info.CallID
	}

	deadline := time.Now().Add(20 * time.Second)
	for {
		infoA, okA := circuitVerified(bridgeA, peerB.number, peerB.daemonPubID)
		infoB, okB := circuitVerified(bridgeB, peerA.number, peerA.daemonPubID)
		if okA && okB {
			return bridgeA, bridgeB
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for mutual verified CircuitInfo: A->B=(ok=%v state=%s verified=%v call=%q pub=%q want=%q) B->A=(ok=%v state=%s verified=%v call=%q pub=%q want=%q)",
				okA, infoA.State, infoA.HelloVerified, infoA.CallID, infoA.PeerPubID, peerB.daemonPubID,
				okB, infoB.State, infoB.HelloVerified, infoB.CallID, infoB.PeerPubID, peerA.daemonPubID)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestPairedBridgesSkipsUnavailableHandset(t *testing.T) {
	dir := t.TempDir()
	nonExec := filepath.Join(dir, "not-exec")
	if err := os.WriteFile(nonExec, []byte("not executable"), 0o600); err != nil {
		t.Fatalf("write non-exec file: %v", err)
	}
	wrongExec := filepath.Join(dir, "wrong-exec")
	if err := os.WriteFile(wrongExec, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatalf("write wrong executable: %v", err)
	}
	selfExec, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve test executable: %v", err)
	}
	stalePath := filepath.Join(dir, "missing-comlink")

	cases := []struct {
		name  string
		value string
	}{
		{name: "unset", value: ""},
		{name: "whitespace", value: "   "},
		{name: "stale_path", value: stalePath},
		{name: "directory", value: dir},
		{name: "non_executable_file", value: nonExec},
		{name: "wrong_non_go_executable", value: wrongExec},
		{name: "wrong_go_executable", value: selfExec},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if gotPath, reason := resolveTestHandset(tc.value); gotPath != "" || reason == "" {
				t.Fatalf("resolveTestHandset(%q) = (%q, %q), want empty path and skip reason", tc.value, gotPath, reason)
			}
			t.Setenv(testHandsetEnv, tc.value)
			pairedBridges(t)
			t.Fatalf("pairedBridges did not skip for %s (%q)", tc.name, tc.value)
		})
	}
}

func TestPairedBridgesSmoke(t *testing.T) {
	a, b := pairedBridges(t)

	infoA, okA := a.Federation.CircuitInfo(b.Number)
	infoB, okB := b.Federation.CircuitInfo(a.Number)
	if !okA || !infoA.HelloVerified || infoA.State != comlinkbridge.CircuitOnline {
		t.Fatalf("bridge A circuit not verified online: ok=%v info=%+v", okA, infoA)
	}
	if !okB || !infoB.HelloVerified || infoB.State != comlinkbridge.CircuitOnline {
		t.Fatalf("bridge B circuit not verified online: ok=%v info=%+v", okB, infoB)
	}

	clA, callA, err := a.ComputeCall(b.Number)
	if err != nil || clA == nil || callA == "" {
		t.Fatalf("bridge A ComputeCall failed: cl=%v call=%q err=%v", clA != nil, callA, err)
	}
	clB, callB, err := b.ComputeCall(a.Number)
	if err != nil || clB == nil || callB == "" {
		t.Fatalf("bridge B ComputeCall failed: cl=%v call=%q err=%v", clB != nil, callB, err)
	}

	if err := b.SetCompute(a.Number, func() compute.Quote {
		return compute.Quote{Expires: time.Now().UTC().Add(time.Minute)}
	}, func(_ context.Context, peer, call string, payload []byte) ([]byte, error) {
		if peer != a.Number || call != callB {
			t.Errorf("unexpected compute handler binding: peer=%q call=%q", peer, call)
		}
		return append([]byte("pong:"), payload...), nil
	}); err != nil {
		t.Fatalf("bridge B SetCompute: %v", err)
	}

	rpcCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := a.ComputeRPC(rpcCtx, b.Number, []byte("ping"))
	if err != nil {
		t.Fatalf("bridge A ComputeRPC: %v", err)
	}
	if string(resp) != "pong:ping" {
		t.Fatalf("bridge A ComputeRPC response = %q, want %q", string(resp), "pong:ping")
	}
}
