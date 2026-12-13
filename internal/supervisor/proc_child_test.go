package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestMain(m *testing.M) {
	mode := os.Getenv("NECTERE_SUP_TEST_HELPER")
	if mode != "" {
		os.Exit(runProcTestHelper(mode))
	}
	os.Exit(m.Run())
}

func runProcTestHelper(mode string) int {
	switch mode {
	case "sleep":
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
		<-sigCh
		return 0

	case "stubborn_with_grandchild":
		// Ignore SIGTERM and spawn a background grandchild in the same PGID.
		signal.Ignore(syscall.SIGTERM)
		if os.Getenv("NECTERE_SUP_IS_GRANDCHILD") != "1" {
			exe, err := os.Executable()
			if err == nil {
				cmd := exec.Command(exe)
				cmd.Env = append(os.Environ(), "NECTERE_SUP_IS_GRANDCHILD=1")
				if err := cmd.Start(); err == nil {
					if gf := os.Getenv("NECTERE_SUP_TEST_GRANDPID_FILE"); gf != "" {
						_ = os.WriteFile(gf, []byte(strconv.Itoa(cmd.Process.Pid)), 0o600)
					}
					_ = cmd.Process.Release()
				}
			}
		}
		for {
			time.Sleep(time.Second)
		}

	case "sidecar_mock":
		return runSidecarMockHelper()

	case "heartbeat_hang":
		// Write one heartbeat then stall silently without sending more heartbeats.
		if fdStr := os.Getenv(EnvSupHeartbeatFD); fdStr != "" {
			if fd, err := strconv.Atoi(fdStr); err == nil && fd >= 3 {
				f := os.NewFile(uintptr(fd), "hb")
				_, _ = f.WriteString("boot-hb\n")
				defer f.Close()
			}
		}
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
		<-sigCh
		return 0

	default:
		fmt.Fprintf(os.Stderr, "unknown helper mode %q\n", mode)
		return 2
	}
}

func runSidecarMockHelper() int {
	rtPath := os.Getenv("NECTERE_SUP_TEST_RUNTIME_FILE")
	recordPath := os.Getenv("NECTERE_SUP_TEST_RECORD_FILE")
	portStr := os.Getenv(DefaultPortEnvVar)
	port, _ := strconv.Atoi(portStr)

	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen port %d: %v\n", port, err)
		return 11
	}
	actualPort := ln.Addr().(*net.TCPAddr).Port

	// Read prior runtime.json BEFORE overwriting it to verify runtime.json preservation!
	var prevToken string
	if rtPath != "" {
		if raw, rerr := os.ReadFile(rtPath); rerr == nil {
			var prev RuntimeInfo
			if json.Unmarshal(raw, &prev) == nil {
				prevToken = prev.Token
			}
		}
	}

	myPID := os.Getpid()
	myPGID, _ := syscall.Getpgid(0)
	mySID, _ := unix.Getsid(0)
	token := fmt.Sprintf("tok-gen-%s-pid-%d", os.Getenv(EnvSupBootGen), myPID)

	if rtPath != "" {
		rt := RuntimeInfo{
			Port:          actualPort,
			Token:         token,
			PreviousToken: prevToken,
			PID:           myPID,
			StartedAt:     time.Now().UTC(),
		}
		b, _ := json.Marshal(rt)
		tmp := fmt.Sprintf("%s.tmp.%d", rtPath, myPID)
		_ = os.WriteFile(tmp, b, 0o600)
		_ = os.Rename(tmp, rtPath)
	}

	// Open heartbeat pipe FD and emit periodic heartbeats.
	var hbFile *os.File
	if fdStr := os.Getenv(EnvSupHeartbeatFD); fdStr != "" {
		if fd, ferr := strconv.Atoi(fdStr); ferr == nil && fd >= 3 {
			hbFile = os.NewFile(uintptr(fd), "heartbeat")
			_, _ = hbFile.WriteString("hb-start\n")
		}
	}

	var drained atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/api/daemon/drain", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.Header.Get("X-Sidecar-Token") != token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		drained.Store(true)
		if recordPath != "" {
			_ = os.WriteFile(recordPath+".drained", []byte("drained\n"), 0o600)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"drained":true}`))
	})

	if recordPath != "" {
		rec := map[string]any{
			"pid":          myPID,
			"pgid":         myPGID,
			"sid":          mySID,
			"port":         actualPort,
			"prev_token":   prevToken,
			"supervised":   os.Getenv(EnvSupervised),
			"sup_pid":      os.Getenv(EnvSupPID),
			"boot_gen":     os.Getenv(EnvSupBootGen),
			"heartbeat_fd": os.Getenv(EnvSupHeartbeatFD),
		}
		b, _ := json.Marshal(rec)
		line := append(b, '\n')
		f, oerr := os.OpenFile(recordPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if oerr == nil {
			_, _ = f.Write(line)
			_ = f.Close()
		}
	}

	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()

	stopHB := make(chan struct{})
	if hbFile != nil {
		go func() {
			t := time.NewTicker(30 * time.Millisecond)
			defer t.Stop()
			for {
				select {
				case <-stopHB:
					return
				case <-t.C:
					_, _ = hbFile.WriteString("hb\n")
				}
			}
		}()
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	<-sigCh
	close(stopHB)
	if hbFile != nil {
		_ = hbFile.Close()
	}
	_ = srv.Close()
	return 0
}

func TestProcChild_Setsid_PortReuseAndFallback_RuntimePreservation_DrainAndPGID(t *testing.T) {
	dir := t.TempDir()
	rtPath := filepath.Join(dir, "runtime.json")
	recordPath := filepath.Join(dir, "boots.jsonl")
	pgidDB, err := OpenPGIDStore(filepath.Join(dir, "child_procs.db"))
	if err != nil {
		t.Fatalf("OpenPGIDStore: %v", err)
	}
	defer pgidDB.Close()

	// Seed a prior runtime.json with a free port and prior token BEFORE first boot!
	probeLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	initialPort := probeLn.Addr().(*net.TCPAddr).Port
	_ = probeLn.Close()

	priorRT := RuntimeInfo{
		Port:      initialPort,
		Token:     "seed-prior-token",
		PID:       999999,
		StartedAt: time.Now().Add(-time.Minute).UTC(),
	}
	priorBytes, _ := json.Marshal(priorRT)
	if err := os.WriteFile(rtPath, priorBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	proc, err := NewProcChild(ProcConfig{
		ID:             "sidecar",
		Kind:           "sidecar",
		Command:        exe,
		Dir:            dir,
		RuntimeFile:    rtPath,
		LogFile:        filepath.Join(dir, "sidecar.log"),
		StartupTimeout: 5 * time.Second,
		DrainTimeout:   2 * time.Second,
		ShutdownGrace:  2 * time.Second,
		PGIDStore:      pgidDB,
		Env: []string{
			"NECTERE_SUP_TEST_HELPER=sidecar_mock",
			"NECTERE_SUP_TEST_RUNTIME_FILE=" + rtPath,
			"NECTERE_SUP_TEST_RECORD_FILE=" + recordPath,
		},
	})
	if err != nil {
		t.Fatalf("NewProcChild: %v", err)
	}

	// Boot 1: reuses initialPort from prior runtime.json and preserves seed-prior-token!
	inst1, err := proc.Start(context.Background())
	if err != nil {
		t.Fatalf("Start boot 1: %v", err)
	}
	meta1 := inst1.ChildMetadata()
	parentPGID, _ := syscall.Getpgid(os.Getpid())
	if meta1.PGID != meta1.PID || meta1.PGID == parentPGID {
		t.Fatalf("expected Setsid detached PGID == PID != parentPGID (%d), got %+v", parentPGID, meta1)
	}
	if meta1.Port != initialPort {
		t.Fatalf("expected pinned loopback port %d reused, got %d", initialPort, meta1.Port)
	}
	if meta1.BootGen != 1 {
		t.Fatalf("expected BootGen 1, got %d", meta1.BootGen)
	}
	waitCondition(t, 2*time.Second, "heartbeats received on NECTERE_SUP_HEARTBEAT_FD", func() bool {
		return inst1.HeartbeatCount() >= 2
	})
	if rec, ok, gerr := pgidDB.Get(context.Background(), "sidecar"); gerr != nil || !ok || rec.PGID != meta1.PGID {
		t.Fatalf("expected PGIDStore row while running, got (%+v, %v, %v)", rec, ok, gerr)
	}

	// Stop boot 1 -> calls POST /api/daemon/drain, sends SIGTERM, cleans PGIDStore, preserves runtime.json!
	if err := inst1.Stop(context.Background()); err != nil {
		t.Fatalf("Stop boot 1: %v", err)
	}
	if _, err := os.Stat(recordPath + ".drained"); err != nil {
		t.Fatalf("expected graceful HTTP drain hook called before SIGTERM: %v", err)
	}
	if _, ok, _ := pgidDB.Get(context.Background(), "sidecar"); ok {
		t.Fatal("expected PGIDStore entry removed after Stop")
	}
	rtAfterStop, err := ReadRuntimeInfo(rtPath)
	if err != nil || rtAfterStop.PID != meta1.PID {
		t.Fatalf("expected runtime.json preserved across Stop, got (%+v, %v)", rtAfterStop, err)
	}

	// Occupy initialPort externally before Boot 2 to verify automatic loopback port fallback!
	blockerLn, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", initialPort))
	if err != nil {
		t.Fatalf("bind blocker on %d: %v", initialPort, err)
	}
	defer blockerLn.Close()

	inst2, err := proc.Start(context.Background())
	if err != nil {
		t.Fatalf("Start boot 2 (port fallback): %v", err)
	}
	defer inst2.Stop(context.Background())

	meta2 := inst2.ChildMetadata()
	if meta2.Port == initialPort || meta2.Port <= 0 {
		t.Fatalf("expected fallback to different free port when %d busy, got %d", initialPort, meta2.Port)
	}
	if meta2.BootGen != 2 {
		t.Fatalf("expected BootGen 2, got %d", meta2.BootGen)
	}

	// Inspect boots.jsonl to verify env vars, session leader, and PreviousToken preservation!
	rawBoots, err := os.ReadFile(recordPath)
	if err != nil {
		t.Fatalf("read boots.jsonl: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(rawBoots)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 boot lines, got %d: %s", len(lines), rawBoots)
	}
	var b1, b2 map[string]any
	_ = json.Unmarshal([]byte(lines[0]), &b1)
	_ = json.Unmarshal([]byte(lines[1]), &b2)

	if b1["prev_token"] != "seed-prior-token" {
		t.Fatalf("boot 1 lost prior runtime.json token: %v", b1)
	}
	if b2["prev_token"] != rtAfterStop.Token {
		t.Fatalf("boot 2 did not preserve boot 1 token (%q): %v", rtAfterStop.Token, b2)
	}
	if b1["supervised"] != "1" || b1["heartbeat_fd"] != "3" || b1["sid"] != b1["pid"] {
		t.Fatalf("unexpected boot 1 supervision metadata: %v", b1)
	}
}

func TestProcChild_StubbornPGID_SIGKILL_And_HeartbeatWatchdog(t *testing.T) {
	t.Run("sigkill_pgid_kills_stubborn_leader_and_grandchild", func(t *testing.T) {
		dir := t.TempDir()
		grandFile := filepath.Join(dir, "grand.pid")
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		proc, err := NewProcChild(ProcConfig{
			ID:               "stubborn",
			Command:          exe,
			ReadyMode:        ReadyImmediate,
			DisableDrainHook: true,
			ShutdownGrace:    80 * time.Millisecond,
			Env: []string{
				"NECTERE_SUP_TEST_HELPER=stubborn_with_grandchild",
				"NECTERE_SUP_TEST_GRANDPID_FILE=" + grandFile,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		inst, err := proc.Start(context.Background())
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		var grandPID int
		waitCondition(t, 2*time.Second, "grandchild started", func() bool {
			raw, rerr := os.ReadFile(grandFile)
			if rerr != nil {
				return false
			}
			n, perr := strconv.Atoi(strings.TrimSpace(string(raw)))
			if perr != nil || n <= 1 {
				return false
			}
			grandPID = n
			return true
		})

		if err := inst.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		waitCondition(t, 2*time.Second, "grandchild killed by SIGKILL -pgid", func() bool {
			return !isProcessAliveOS(grandPID)
		})
	})

	t.Run("heartbeat_timeout_triggers_tree_restart", func(t *testing.T) {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		proc, err := NewProcChild(ProcConfig{
			ID:               "hb-hang",
			Command:          exe,
			ReadyMode:        ReadyHeartbeat,
			DisableDrainHook: true,
			StartupTimeout:   3 * time.Second,
			ShutdownGrace:    100 * time.Millisecond,
			HeartbeatTimeout: 120 * time.Millisecond,
			Env:              []string{"NECTERE_SUP_TEST_HELPER=heartbeat_hang"},
		})
		if err != nil {
			t.Fatal(err)
		}

		var exitErrMu sync.Mutex
		var seenHBErr bool
		tree, err := NewTree(TreeConfig{
			MaxRestarts: 3,
			MaxWindow:   time.Minute,
			OnEvent: func(ev TreeEvent) {
				if ev.Action == "exit" && errors.Is(ev.Err, ErrHeartbeatTimeout) {
					exitErrMu.Lock()
					seenHBErr = true
					exitErrMu.Unlock()
				}
			},
		}, proc.ChildSpec())
		if err != nil {
			t.Fatal(err)
		}
		if err := tree.Start(context.Background()); err != nil {
			t.Fatalf("Tree.Start: %v", err)
		}
		defer tree.Stop(context.Background())

		waitCondition(t, 3*time.Second, "heartbeat timeout caused restart", func() bool {
			exitErrMu.Lock()
			ok := seenHBErr
			exitErrMu.Unlock()
			return ok && proc.BootGen() >= 2
		})
	})
}
