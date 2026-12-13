package supervisor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	// EnvSupervised is injected into supervised OS child processes.
	EnvSupervised = "NECTERE_SUPERVISED"
	// EnvSupPID carries the supervisor's PID into supervised child processes.
	EnvSupPID = "NECTERE_SUP_PID"
	// EnvSupBootGen carries the monotonically incrementing boot generation for this child.
	EnvSupBootGen = "NECTERE_SUP_BOOT_GEN"
	// EnvSupHeartbeatFD carries the inherited pipe file descriptor number (via ExtraFiles).
	EnvSupHeartbeatFD = "NECTERE_SUP_HEARTBEAT_FD"
	// DefaultPortEnvVar matches the sidecar loopback listen port environment variable.
	DefaultPortEnvVar = "ANTIGRAVITY_SIDECAR_WEB_PORT"

	// DefaultHealthPath is the default HTTP readiness probe path.
	DefaultHealthPath = "/api/health"
	// DefaultDrainPath is the default graceful HTTP drain hook path.
	DefaultDrainPath = "/api/daemon/drain"

	// DefaultFleetDrainTimeout is the canonical fleet-wide graceful drain budget (180s).
	DefaultFleetDrainTimeout = 180 * time.Second
	// DefaultProcDrainTimeout is used when DrainTimeout is left unset in ProcConfig.
	DefaultProcDrainTimeout = 5 * time.Second
	// DefaultProcStartupTimeout matches NECTERE_SUP_STARTUP_TIMEOUT default (15s).
	DefaultProcStartupTimeout = 15 * time.Second
	// DefaultProcShutdownGrace is the default SIGTERM -> SIGKILL -pgid escalation delay.
	DefaultProcShutdownGrace = 5 * time.Second
	// DefaultHealthProbeTimeout bounds each HTTP /api/health probe call.
	DefaultHealthProbeTimeout = 1 * time.Second
)

var (
	// ErrHeartbeatTimeout indicates a child process failed to emit a heartbeat within HeartbeatTimeout.
	ErrHeartbeatTimeout = errors.New("supervisor: child heartbeat timeout")
	// ErrStartupTimeout indicates a child process failed readiness checks within StartupTimeout.
	ErrStartupTimeout = errors.New("supervisor: child startup readiness timeout")
)

// ProcReadyMode controls how ProcChild.Start verifies child readiness.
type ProcReadyMode string

const (
	ReadyAuto              ProcReadyMode = ""
	ReadyRuntimeHTTPHealth ProcReadyMode = "runtime_http_health"
	ReadyHTTPHealth        ProcReadyMode = "http_health"
	ReadyHeartbeat         ProcReadyMode = "heartbeat"
	ReadyImmediate         ProcReadyMode = "immediate"
)

// RuntimeInfo mirrors the JSON layout of runtime.json written by sidecars.
type RuntimeInfo struct {
	Port                   int       `json:"port"`
	Token                  string    `json:"token"`
	PreviousToken          string    `json:"previous_token,omitempty"`
	PreviousTokenExpiresAt time.Time `json:"previous_token_expires_at,omitempty"`
	HMACKey                string    `json:"hmac_key,omitempty"`
	Host                   string    `json:"host,omitempty"`
	PID                    int       `json:"pid"`
	PIDNamespaced          bool      `json:"pid_namespaced,omitempty"`
	StartedAt              time.Time `json:"started_at"`
}

// ReadRuntimeInfo loads and parses runtime.json without deleting or mutating it.
func ReadRuntimeInfo(path string) (*RuntimeInfo, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var rt RuntimeInfo
	if err := json.Unmarshal(raw, &rt); err != nil {
		return nil, fmt.Errorf("parse runtime.json %q: %w", path, err)
	}
	return &rt, nil
}

// ProcConfig configures OS child process supervision via ProcChild.
type ProcConfig struct {
	ID            string
	Kind          string
	Command       string
	ResolveBinary func(ctx context.Context) (string, error)
	Args          []string
	Dir           string
	WorkspaceDir  string
	Env           []string
	BaseEnv       []string // Optional override for os.Environ().

	RuntimeFile  string // Preserved across restarts (never deleted prior to boot).
	LogFile      string
	Port         int    // Preferred loopback port (0 = reuse runtime.json port or allocate ephemeral).
	PortEnvVar   string // Defaults to ANTIGRAVITY_SIDECAR_WEB_PORT.
	StrictPort   bool   // If true, fail instead of falling back when preferred port is busy.
	PassZeroPort bool   // If true and preferred port == 0, pass "0" instead of pre-allocating a free port.

	AuthToken        string
	HealthPath       string // Defaults to /api/health when RuntimeFile != "" or ReadyHTTPHealth.
	DrainPath        string // Defaults to /api/daemon/drain.
	DisableDrainHook bool

	ReadyMode      ProcReadyMode
	ReadyCheck     func(ctx context.Context, meta ChildRuntimeMeta) error
	StartupTimeout time.Duration
	DrainTimeout   time.Duration
	ShutdownGrace  time.Duration
	HealthTimeout  time.Duration

	HeartbeatTimeout time.Duration // 0 disables active heartbeat watchdog (pipe FD is still attached).

	ExtraFiles []*os.File
	Stdin      io.Reader
	Stdout     io.Writer
	Stderr     io.Writer

	PGIDStore *PGIDStore
	Restart   RestartPolicy
	Backoff   BackoffPolicy
}

var procLoopbackClient = &http.Client{
	Transport: &http.Transport{
		Proxy:               nil,
		MaxIdleConns:        8,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     30 * time.Second,
	},
}

// ProcChild manages repeated starts/restarts of an OS child process group,
// preserving pinned loopback ports, boot generation counters, and runtime.json
// across restarts.
type ProcChild struct {
	cfg        ProcConfig
	bootGen    atomic.Uint64
	pinnedPort atomic.Int64
}

// NewProcChild validates cfg and returns a reusable ProcChild launcher.
func NewProcChild(cfg ProcConfig) (*ProcChild, error) {
	cfg.ID = strings.TrimSpace(cfg.ID)
	if cfg.ID == "" {
		return nil, errors.New("supervisor: ProcConfig ID is required")
	}
	if strings.TrimSpace(cfg.Command) == "" && cfg.ResolveBinary == nil {
		return nil, fmt.Errorf("supervisor: ProcChild %q requires Command or ResolveBinary", cfg.ID)
	}
	if cfg.Kind == "" {
		cfg.Kind = "proc"
	}
	if strings.TrimSpace(cfg.PortEnvVar) == "" {
		cfg.PortEnvVar = DefaultPortEnvVar
	}
	if strings.TrimSpace(cfg.DrainPath) == "" {
		cfg.DrainPath = DefaultDrainPath
	}
	if cfg.StartupTimeout <= 0 {
		cfg.StartupTimeout = DefaultProcStartupTimeout
	}
	if cfg.ShutdownGrace <= 0 {
		cfg.ShutdownGrace = DefaultProcShutdownGrace
	}
	if cfg.DrainTimeout <= 0 {
		d := DefaultProcDrainTimeout
		if cfg.ShutdownGrace < d {
			d = cfg.ShutdownGrace
		}
		cfg.DrainTimeout = d
	}
	if cfg.HealthTimeout <= 0 {
		cfg.HealthTimeout = DefaultHealthProbeTimeout
	}
	if cfg.Restart == "" {
		cfg.Restart = RestartPermanent
	}
	p := &ProcChild{cfg: cfg}
	if cfg.Port > 0 {
		p.pinnedPort.Store(int64(cfg.Port))
	}
	return p, nil
}

// BootGen returns the latest boot generation launched by this ProcChild.
func (p *ProcChild) BootGen() uint64 {
	if p == nil {
		return 0
	}
	return p.bootGen.Load()
}

// PinnedPort returns the currently pinned loopback port (0 if none assigned yet).
func (p *ProcChild) PinnedPort() int {
	if p == nil {
		return 0
	}
	return int(p.pinnedPort.Load())
}

// ChildSpec returns a ChildSpec wiring this ProcChild into a supervision Tree.
func (p *ProcChild) ChildSpec() ChildSpec {
	return ChildSpec{
		ID:            p.cfg.ID,
		Type:          ChildTypeWorker,
		Restart:       p.cfg.Restart,
		ShutdownGrace: p.cfg.DrainTimeout + p.cfg.ShutdownGrace + time.Second,
		Backoff:       p.cfg.Backoff,
		Start: func(ctx context.Context) (ChildInstance, error) {
			return p.Start(ctx)
		},
	}
}

// Start resolves the target binary and loopback port (never deleting prior runtime.json),
// attaches NECTERE_SUP_HEARTBEAT_FD via ExtraFiles, starts the child in a new Setsid
// process group, persists its PGID in PGIDStore, and waits for startup readiness.
func (p *ProcChild) Start(ctx context.Context) (*ProcInstance, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	binPath := strings.TrimSpace(p.cfg.Command)
	if p.cfg.ResolveBinary != nil {
		resolved, err := p.cfg.ResolveBinary(ctx)
		if err != nil {
			return nil, fmt.Errorf("supervisor: resolve binary for %q: %w", p.cfg.ID, err)
		}
		binPath = strings.TrimSpace(resolved)
	}
	if binPath == "" {
		return nil, fmt.Errorf("supervisor: empty binary path for %q", p.cfg.ID)
	}

	// Inspect prior runtime.json WITHOUT deleting or modifying it so the child
	// preserves PreviousToken / HMAC grace across restarts.
	var priorRT *RuntimeInfo
	var priorRaw []byte
	if p.cfg.RuntimeFile != "" {
		if err := ensureNoSymlinkPath(p.cfg.RuntimeFile); err != nil {
			return nil, err
		}
		if raw, err := os.ReadFile(p.cfg.RuntimeFile); err == nil {
			priorRaw = raw
			var rt RuntimeInfo
			if json.Unmarshal(raw, &rt) == nil {
				priorRT = &rt
			}
		}
	}

	preferredPort := int(p.pinnedPort.Load())
	if preferredPort <= 0 && p.cfg.Port > 0 {
		preferredPort = p.cfg.Port
	}
	if preferredPort <= 0 && priorRT != nil && priorRT.Port > 0 {
		preferredPort = priorRT.Port
	}
	chosenPort, err := resolveLoopbackPort(preferredPort, p.cfg.StrictPort, p.cfg.PassZeroPort)
	if err != nil {
		return nil, fmt.Errorf("supervisor: select loopback port for %q: %w", p.cfg.ID, err)
	}

	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("supervisor: create heartbeat pipe for %q: %w", p.cfg.ID, err)
	}

	extraFiles := make([]*os.File, 0, len(p.cfg.ExtraFiles)+1)
	extraFiles = append(extraFiles, p.cfg.ExtraFiles...)
	hbFD := 3 + len(extraFiles)
	extraFiles = append(extraFiles, wPipe)

	bootGen := p.bootGen.Add(1)
	baseEnv := p.cfg.BaseEnv
	if baseEnv == nil {
		baseEnv = os.Environ()
	}
	overrides := []string{
		EnvSupervised + "=1",
		EnvSupPID + "=" + strconv.Itoa(os.Getpid()),
		EnvSupBootGen + "=" + strconv.FormatUint(bootGen, 10),
		EnvSupHeartbeatFD + "=" + strconv.Itoa(hbFD),
		p.cfg.PortEnvVar + "=" + strconv.Itoa(chosenPort),
	}
	overrides = append(overrides, p.cfg.Env...)

	var ownedFiles []*os.File
	closeOwned := func() {
		for _, f := range ownedFiles {
			_ = f.Close()
		}
		ownedFiles = nil
	}

	cmd := exec.Command(binPath, p.cfg.Args...)
	cmd.Env = mergeEnvSlice(baseEnv, overrides)
	if p.cfg.Dir != "" {
		cmd.Dir = p.cfg.Dir
	}
	cmd.ExtraFiles = extraFiles
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}

	if p.cfg.Stdin != nil {
		cmd.Stdin = p.cfg.Stdin
	} else if devNull, derr := os.Open(os.DevNull); derr == nil {
		cmd.Stdin = devNull
		ownedFiles = append(ownedFiles, devNull)
	}

	if p.cfg.LogFile != "" {
		if err := ensureNoSymlinkPath(p.cfg.LogFile); err != nil {
			_ = rPipe.Close()
			_ = wPipe.Close()
			closeOwned()
			return nil, err
		}
		if err := os.MkdirAll(filepath.Dir(p.cfg.LogFile), 0o700); err != nil {
			_ = rPipe.Close()
			_ = wPipe.Close()
			closeOwned()
			return nil, fmt.Errorf("supervisor: mkdir log dir for %q: %w", p.cfg.ID, err)
		}
		logF, lerr := os.OpenFile(p.cfg.LogFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if lerr != nil {
			_ = rPipe.Close()
			_ = wPipe.Close()
			closeOwned()
			return nil, fmt.Errorf("supervisor: open log %q: %w", p.cfg.LogFile, lerr)
		}
		ownedFiles = append(ownedFiles, logF)
		cmd.Stdout = logF
		cmd.Stderr = logF
	} else {
		if p.cfg.Stdout != nil {
			cmd.Stdout = p.cfg.Stdout
		} else if devNull, derr := os.OpenFile(os.DevNull, os.O_WRONLY, 0); derr == nil {
			cmd.Stdout = devNull
			ownedFiles = append(ownedFiles, devNull)
		}
		if p.cfg.Stderr != nil {
			cmd.Stderr = p.cfg.Stderr
		} else if cmd.Stdout != nil && p.cfg.Stdout == nil {
			cmd.Stderr = cmd.Stdout
		} else if devNull, derr := os.OpenFile(os.DevNull, os.O_WRONLY, 0); derr == nil {
			cmd.Stderr = devNull
			ownedFiles = append(ownedFiles, devNull)
		}
	}

	spawnStart := time.Now().UTC()
	if err := cmd.Start(); err != nil {
		_ = rPipe.Close()
		_ = wPipe.Close()
		closeOwned()
		return nil, fmt.Errorf("supervisor: start child %q (%s): %w", p.cfg.ID, binPath, err)
	}
	// Close write end and child stdio handles in parent immediately so EOF works.
	_ = wPipe.Close()
	closeOwned()

	pid := cmd.Process.Pid
	pgid, gerr := syscall.Getpgid(pid)
	if gerr != nil || pgid <= 0 {
		pgid = pid
	}
	if chosenPort > 0 {
		p.pinnedPort.Store(int64(chosenPort))
	}

	if p.cfg.PGIDStore != nil {
		wsDir := p.cfg.WorkspaceDir
		if wsDir == "" {
			wsDir = p.cfg.Dir
		}
		rec := ChildProcRecord{
			ID:           p.cfg.ID,
			Kind:         p.cfg.Kind,
			OwnerPID:     os.Getpid(),
			PGID:         pgid,
			StartTSUnix:  spawnStart.Unix(),
			WorkspaceDir: wsDir,
		}
		if uerr := p.cfg.PGIDStore.Upsert(ctx, rec); uerr != nil {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
			_ = cmd.Wait()
			_ = rPipe.Close()
			return nil, fmt.Errorf("supervisor: persist pgid for %q: %w", p.cfg.ID, uerr)
		}
	}

	inst := &ProcInstance{
		parent:      p,
		cfg:         p.cfg,
		cmd:         cmd,
		pid:         pid,
		pgid:        pgid,
		bootGen:     bootGen,
		spawnStart:  spawnStart,
		rPipe:       rPipe,
		waitDone:    make(chan struct{}),
		stopWatchCh: make(chan struct{}),
	}
	inst.port.Store(int64(chosenPort))
	if p.cfg.AuthToken != "" {
		inst.token.Store(p.cfg.AuthToken)
	}
	inst.lastHBUnixNano.Store(spawnStart.UnixNano())

	inst.pipeWG.Add(1)
	go inst.readHeartbeatLoop()

	go inst.waitProcessLoop()

	if err := inst.waitReady(ctx, priorRaw); err != nil {
		inst.terminateWithoutDrain(p.cfg.ShutdownGrace)
		return nil, err
	}

	if p.cfg.HeartbeatTimeout > 0 {
		// Initialize heartbeat clock at readiness completion if no newer heartbeat arrived.
		nowNano := time.Now().UnixNano()
		if inst.lastHBUnixNano.Load() < nowNano && inst.hbCount.Load() == 0 {
			inst.lastHBUnixNano.Store(nowNano)
		}
		inst.watchWG.Add(1)
		go inst.heartbeatWatchLoop()
	}

	return inst, nil
}

// ProcInstance represents one running OS child process group spawned by ProcChild.
type ProcInstance struct {
	parent     *ProcChild
	cfg        ProcConfig
	cmd        *exec.Cmd
	pid        int
	pgid       int
	bootGen    uint64
	spawnStart time.Time

	port           atomic.Int64
	token          atomic.Value // string
	hbCount        atomic.Uint64
	lastHBUnixNano atomic.Int64

	rPipe       *os.File
	pipeWG      sync.WaitGroup
	watchWG     sync.WaitGroup
	stopWatchCh chan struct{}
	stopWatch   sync.Once

	waitDone chan struct{}
	waitErr  error

	overrideErrMu sync.Mutex
	overrideErr   error

	stopOnce sync.Once
	stopErr  error
}

// ChildMetadata returns runtime attributes (PID, PGID, Port, BootGen).
func (i *ProcInstance) ChildMetadata() ChildRuntimeMeta {
	return ChildRuntimeMeta{
		PID:     i.pid,
		PGID:    i.pgid,
		Port:    int(i.port.Load()),
		BootGen: i.bootGen,
	}
}

// HeartbeatCount returns the number of heartbeat reads observed on NECTERE_SUP_HEARTBEAT_FD.
func (i *ProcInstance) HeartbeatCount() uint64 {
	return i.hbCount.Load()
}

// Wait blocks until the child process exits and its process group / PGIDStore entry are cleaned.
func (i *ProcInstance) Wait() error {
	<-i.waitDone
	i.closeWatchdog()
	i.watchWG.Wait()
	_ = i.rPipe.Close()
	i.pipeWG.Wait()

	i.overrideErrMu.Lock()
	ovErr := i.overrideErr
	i.overrideErrMu.Unlock()
	if ovErr != nil {
		return ovErr
	}
	return i.waitErr
}

// Stop executes graceful HTTP drain (POST /api/daemon/drain), then sends SIGTERM
// to -pgid, waits up to ShutdownGrace, and escalates to SIGKILL -pgid if needed.
// Never deletes runtime.json.
func (i *ProcInstance) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	i.stopOnce.Do(func() {
		i.closeWatchdog()

		select {
		case <-i.waitDone:
			i.stopErr = nil
			return
		default:
		}

		// 1. Graceful HTTP drain hook (POST /api/daemon/drain) if port is known and ctx alive.
		if !i.cfg.DisableDrainHook && ctx.Err() == nil {
			i.callDrainHook(ctx)
		}

		select {
		case <-i.waitDone:
			return
		default:
		}

		// 2. Send SIGTERM to the entire process group (-pgid) if ctx hasn't already expired.
		if ctx.Err() == nil {
			_ = signalProcessGroup(i.pgid, i.pid, syscall.SIGTERM)
			graceTimer := time.NewTimer(i.cfg.ShutdownGrace)
			select {
			case <-i.waitDone:
				graceTimer.Stop()
				return
			case <-graceTimer.C:
			case <-ctx.Done():
				graceTimer.Stop()
			}
		}

		// 3. Escalate to SIGKILL on -pgid.
		_ = signalProcessGroup(i.pgid, i.pid, syscall.SIGKILL)
		<-i.waitDone
	})
	<-i.waitDone
	i.watchWG.Wait()
	_ = i.rPipe.Close()
	i.pipeWG.Wait()
	return i.stopErr
}

func (i *ProcInstance) terminateWithoutDrain(grace time.Duration) {
	i.stopOnce.Do(func() {
		i.closeWatchdog()
		select {
		case <-i.waitDone:
			return
		default:
		}
		if grace > 0 {
			_ = signalProcessGroup(i.pgid, i.pid, syscall.SIGTERM)
			timer := time.NewTimer(grace)
			select {
			case <-i.waitDone:
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		_ = signalProcessGroup(i.pgid, i.pid, syscall.SIGKILL)
		<-i.waitDone
	})
	<-i.waitDone
	i.watchWG.Wait()
	_ = i.rPipe.Close()
	i.pipeWG.Wait()
}

func (i *ProcInstance) closeWatchdog() {
	i.stopWatch.Do(func() {
		close(i.stopWatchCh)
	})
}

func (i *ProcInstance) setOverrideErr(err error) {
	if err == nil {
		return
	}
	i.overrideErrMu.Lock()
	if i.overrideErr == nil {
		i.overrideErr = err
	}
	i.overrideErrMu.Unlock()
}

func (i *ProcInstance) waitProcessLoop() {
	defer close(i.waitDone)
	err := i.cmd.Wait()
	i.waitErr = err

	// Reap any lingering grandchildren in -pgid so pinned ports/FDs are freed promptly.
	if i.pgid > 1 && isPGIDAliveOS(i.pgid) {
		_ = syscall.Kill(-i.pgid, syscall.SIGKILL)
		waitPGIDExit(context.Background(), i.pgid, 300*time.Millisecond, isPGIDAliveOS)
	}

	if i.cfg.PGIDStore != nil {
		delCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = i.cfg.PGIDStore.Delete(delCtx, i.cfg.ID)
		cancel()
	}
}

func (i *ProcInstance) readHeartbeatLoop() {
	defer i.pipeWG.Done()
	buf := make([]byte, 4096)
	for {
		n, err := i.rPipe.Read(buf)
		if n > 0 {
			i.hbCount.Add(1)
			i.lastHBUnixNano.Store(time.Now().UnixNano())
		}
		if err != nil {
			return
		}
	}
}

func (i *ProcInstance) heartbeatWatchLoop() {
	defer i.watchWG.Done()
	interval := i.cfg.HeartbeatTimeout / 4
	if interval < 15*time.Millisecond {
		interval = 15 * time.Millisecond
	}
	if interval > 250*time.Millisecond {
		interval = 250 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-i.stopWatchCh:
			return
		case <-i.waitDone:
			return
		case <-ticker.C:
			last := time.Unix(0, i.lastHBUnixNano.Load())
			if time.Since(last) > i.cfg.HeartbeatTimeout {
				i.setOverrideErr(fmt.Errorf("%w: child %q missed heartbeat for %s", ErrHeartbeatTimeout, i.cfg.ID, i.cfg.HeartbeatTimeout))
				_ = signalProcessGroup(i.pgid, i.pid, syscall.SIGKILL)
				return
			}
		}
	}
}

func (i *ProcInstance) currentToken() string {
	if v := i.token.Load(); v != nil {
		if s, ok := v.(string); ok && s != "" {
			return s
		}
	}
	return i.cfg.AuthToken
}

func (i *ProcInstance) callDrainHook(parentCtx context.Context) {
	port := int(i.port.Load())
	tok := i.currentToken()
	if i.cfg.RuntimeFile != "" {
		if rt, err := ReadRuntimeInfo(i.cfg.RuntimeFile); err == nil {
			if rt.Port > 0 && (rt.PID == i.pid || rt.PIDNamespaced) {
				port = rt.Port
			}
			if rt.Token != "" && (rt.PID == i.pid || rt.PIDNamespaced) {
				tok = rt.Token
			}
		}
	}
	if port <= 0 {
		return
	}
	drainPath := i.cfg.DrainPath
	if !strings.HasPrefix(drainPath, "/") {
		drainPath = "/" + drainPath
	}

	timeout := i.cfg.DrainTimeout
	if timeout <= 0 {
		timeout = DefaultProcDrainTimeout
	}
	drainCtx, cancel := context.WithTimeout(parentCtx, timeout)
	defer cancel()

	endpoint := fmt.Sprintf("http://127.0.0.1:%d%s", port, drainPath)
	req, err := http.NewRequestWithContext(drainCtx, http.MethodPost, endpoint, nil)
	if err != nil {
		return
	}
	if tok != "" {
		req.Header.Set("X-Sidecar-Token", tok)
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := procLoopbackClient.Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()
}

func (i *ProcInstance) waitReady(ctx context.Context, priorRaw []byte) error {
	mode := i.cfg.ReadyMode
	healthPath := strings.TrimSpace(i.cfg.HealthPath)
	if mode == ReadyAuto {
		switch {
		case i.cfg.ReadyCheck != nil:
			// Custom probe below.
		case i.cfg.RuntimeFile != "":
			mode = ReadyRuntimeHTTPHealth
			if healthPath == "" {
				healthPath = DefaultHealthPath
			}
		case healthPath != "":
			mode = ReadyHTTPHealth
		default:
			mode = ReadyImmediate
		}
	} else if (mode == ReadyRuntimeHTTPHealth || mode == ReadyHTTPHealth) && healthPath == "" {
		healthPath = DefaultHealthPath
	}

	if i.cfg.ReadyCheck == nil && mode == ReadyImmediate {
		select {
		case <-i.waitDone:
			return fmt.Errorf("supervisor: child %q exited immediately (%v)%s", i.cfg.ID, i.waitErr, logTailSuffix(i.cfg.LogFile))
		default:
			return nil
		}
	}

	timeout := i.cfg.StartupTimeout
	if timeout <= 0 {
		timeout = DefaultProcStartupTimeout
	}
	deadline := time.Now().Add(timeout)
	var lastErr error

	for attempt := 0; ; attempt++ {
		select {
		case <-i.waitDone:
			return fmt.Errorf("supervisor: child %q exited before ready (%v)%s", i.cfg.ID, i.waitErr, logTailSuffix(i.cfg.LogFile))
		default:
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		if i.cfg.ReadyCheck != nil {
			probeCtx, cancel := context.WithTimeout(ctx, i.cfg.HealthTimeout)
			err := i.cfg.ReadyCheck(probeCtx, i.ChildMetadata())
			cancel()
			if err == nil {
				return nil
			}
			lastErr = err
		} else {
			switch mode {
			case ReadyHeartbeat:
				if i.hbCount.Load() > 0 {
					return nil
				}
				lastErr = errors.New("waiting for initial heartbeat")
			case ReadyHTTPHealth:
				port := int(i.port.Load())
				if port <= 0 {
					lastErr = errors.New("waiting for child port")
				} else if err := probeLoopbackHTTPHealth(ctx, port, i.currentToken(), healthPath, i.cfg.HealthTimeout); err == nil {
					return nil
				} else {
					lastErr = err
				}
			case ReadyRuntimeHTTPHealth:
				rt, raw, rerr := readFreshRuntimeForChild(i.cfg.RuntimeFile, i.pid, i.spawnStart, priorRaw)
				if rerr != nil {
					lastErr = rerr
				} else {
					if rt.Port > 0 {
						i.port.Store(int64(rt.Port))
						i.parent.pinnedPort.Store(int64(rt.Port))
					}
					if rt.Token != "" {
						i.token.Store(rt.Token)
					}
					if err := probeLoopbackHTTPHealth(ctx, rt.Port, rt.Token, healthPath, i.cfg.HealthTimeout); err == nil {
						return nil
					} else {
						lastErr = err
						_ = raw
					}
				}
			}
		}

		if time.Now().After(deadline) {
			if lastErr != nil {
				return fmt.Errorf("%w: child %q (%v)%s", ErrStartupTimeout, i.cfg.ID, lastErr, logTailSuffix(i.cfg.LogFile))
			}
			return fmt.Errorf("%w: child %q%s", ErrStartupTimeout, i.cfg.ID, logTailSuffix(i.cfg.LogFile))
		}

		delay := 20 * time.Millisecond
		if attempt >= 10 {
			delay = 40 * time.Millisecond
		}
		timer := time.NewTimer(delay)
		select {
		case <-i.waitDone:
			timer.Stop()
			return fmt.Errorf("supervisor: child %q exited before ready (%v)%s", i.cfg.ID, i.waitErr, logTailSuffix(i.cfg.LogFile))
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func readFreshRuntimeForChild(path string, pid int, spawnStart time.Time, priorRaw []byte) (*RuntimeInfo, []byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	var rt RuntimeInfo
	if err := json.Unmarshal(raw, &rt); err != nil {
		return nil, nil, fmt.Errorf("parse runtime.json: %w", err)
	}
	if rt.Port <= 0 {
		return nil, nil, errors.New("runtime.json missing port")
	}
	if rt.PID == pid {
		return &rt, raw, nil
	}
	// If PID-namespaced or written fresh by the newly started child without matching PID,
	// ensure we do not accept stale prior runtime.json bytes unchanged from before boot.
	if (rt.PIDNamespaced || rt.PID == 0) && !bytes.Equal(raw, priorRaw) && !rt.StartedAt.Before(spawnStart.Add(-1*time.Second)) {
		return &rt, raw, nil
	}
	return nil, nil, fmt.Errorf("waiting for child pid %d to refresh runtime.json (current pid=%d)", pid, rt.PID)
}

func probeLoopbackHTTPHealth(ctx context.Context, port int, token, healthPath string, timeout time.Duration) error {
	if port <= 0 {
		return errors.New("missing health port")
	}
	if healthPath == "" {
		healthPath = DefaultHealthPath
	}
	if !strings.HasPrefix(healthPath, "/") {
		healthPath = "/" + healthPath
	}
	if timeout <= 0 {
		timeout = DefaultHealthProbeTimeout
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	endpoint := fmt.Sprintf("http://127.0.0.1:%d%s", port, healthPath)
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	if token != "" {
		req.Header.Set("X-Sidecar-Token", token)
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := procLoopbackClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		var payload map[string]any
		if err := json.Unmarshal(trimmed, &payload); err == nil {
			if st, ok := payload["status"].(string); ok && st != "" && st != "ok" {
				return fmt.Errorf("unhealthy status %q", st)
			}
		}
	}
	return nil
}

func resolveLoopbackPort(preferred int, strict, passZero bool) (int, error) {
	if preferred > 0 {
		ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", preferred))
		if err == nil {
			actual := ln.Addr().(*net.TCPAddr).Port
			_ = ln.Close()
			return actual, nil
		}
		if strict {
			return 0, fmt.Errorf("preferred loopback port %d unavailable: %w", preferred, err)
		}
	} else if passZero {
		return 0, nil
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("allocate ephemeral loopback port: %w", err)
	}
	actual := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return actual, nil
}

func signalProcessGroup(pgid, pid int, sig syscall.Signal) error {
	if pgid > 1 {
		if err := syscall.Kill(-pgid, sig); err == nil || !errors.Is(err, syscall.ESRCH) {
			return err
		}
	}
	if pid > 1 {
		return syscall.Kill(pid, sig)
	}
	return nil
}

func mergeEnvSlice(base, overrides []string) []string {
	drop := make(map[string]struct{}, len(overrides))
	for _, kv := range overrides {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			drop[strings.ToUpper(kv[:idx])] = struct{}{}
		}
	}
	out := make([]string, 0, len(base)+len(overrides))
	for _, kv := range base {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			if _, blocked := drop[strings.ToUpper(kv[:idx])]; blocked {
				continue
			}
		}
		out = append(out, kv)
	}
	out = append(out, overrides...)
	return out
}

func logTailSuffix(logPath string) string {
	if strings.TrimSpace(logPath) == "" {
		return ""
	}
	raw, err := os.ReadFile(logPath)
	if err != nil || len(raw) == 0 {
		return ""
	}
	const maxBytes = 2048
	if len(raw) > maxBytes {
		raw = raw[len(raw)-maxBytes:]
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) > 6 {
		lines = lines[len(lines)-6:]
	}
	tail := strings.TrimSpace(strings.Join(lines, " | "))
	if tail == "" {
		return ""
	}
	return ": " + tail
}

var _ ChildInstance = (*ProcInstance)(nil)
var _ ChildMetadataProvider = (*ProcInstance)(nil)
