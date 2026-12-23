package workers

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/bridge"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// DefaultHelperEnvVar is the mandatory GO_WANT_* env guard activating the
	// isolated ephemeral worker helper entrypoint inside the test binary.
	DefaultHelperEnvVar = "GO_WANT_WORKER_DRILL_HELPER"

	// DefaultHelperTestName is the default Go test function name invoked in
	// ephemeral child subprocesses.
	DefaultHelperTestName = "TestWorkerDrillHelperProcess"

	maxStderrCaptureBytes = 16 << 10
)

var validTestNameRe = regexp.MustCompile(`^Test[A-Za-z0-9_]+$`)

// FaultMode names the deterministic fault injected inside an isolated child worker.
type FaultMode string

const (
	FaultNone               FaultMode = ""
	FaultCrashSIGKILL       FaultMode = "crash_sigkill"
	FaultCrashNonZeroExit   FaultMode = "crash_nonzero_exit"
	FaultSilentHang         FaultMode = "silent_hang"
	FaultPartialFrameHeader FaultMode = "partial_frame_header"
	FaultPartialEnvelope    FaultMode = "partial_envelope"
	FaultPartialMultipart   FaultMode = "partial_multipart"
	FaultSlowSurvivor       FaultMode = "slow_survivor"
)

// FaultStage controls when a fault triggers in the child lifecycle.
type FaultStage string

const (
	StageOnQuery FaultStage = "on_query"
	StageStartup FaultStage = "startup"
)

// WorkerFaultSpec configures fault injection inside an ephemeral helper child.
type WorkerFaultSpec struct {
	Mode         FaultMode     `json:"mode,omitempty"`
	Stage        FaultStage    `json:"stage,omitempty"`
	ExitCode     int           `json:"exit_code,omitempty"`
	SlowDelay    time.Duration `json:"slow_delay,omitempty"`
	HasBarrierFD bool          `json:"has_barrier_fd,omitempty"`
}

func (s WorkerFaultSpec) normalized() WorkerFaultSpec {
	if s.Stage == "" {
		s.Stage = StageOnQuery
	}
	if s.ExitCode == 0 {
		switch s.Mode {
		case FaultCrashNonZeroExit:
			s.ExitCode = 42
		case FaultPartialFrameHeader, FaultPartialEnvelope:
			s.ExitCode = 2
		case FaultPartialMultipart:
			s.ExitCode = 3
		}
	}
	return s
}

// HelperConfig controls how ephemeral child subprocesses are spawned.
// Binary path is never configurable; spawn always resolves os.Executable().
type HelperConfig struct {
	EnvGuard      string
	TestName      string
	TransportMode TransportMode
}

// Validate checks safety invariants on HelperConfig, failing closed on missing
// GO_WANT_* env guard or malformed helper test filter.
func (c HelperConfig) Validate() error {
	guard := c.EnvGuard
	if guard == "" {
		guard = DefaultHelperEnvVar
	}
	if !strings.HasPrefix(guard, "GO_WANT_") || strings.Contains(guard, "=") || strings.TrimSpace(guard) != guard {
		return fmt.Errorf("%w: env guard %q must use GO_WANT_* prefix", ErrUnsafeSpawn, guard)
	}
	testName := c.TestName
	if testName == "" {
		testName = DefaultHelperTestName
	}
	if !validTestNameRe.MatchString(testName) {
		return fmt.Errorf("%w: invalid helper test name %q", ErrUnsafeSpawn, testName)
	}
	if err := c.TransportMode.Validate(); err != nil {
		return err
	}
	return nil
}

func (c HelperConfig) normalized() HelperConfig {
	if c.EnvGuard == "" {
		c.EnvGuard = DefaultHelperEnvVar
	}
	if c.TestName == "" {
		c.TestName = DefaultHelperTestName
	}
	c.TransportMode = c.TransportMode.normalized()
	return c
}

// RegistryStats summarizes child spawn and reap accounting for zombie-free guarantees.
type RegistryStats struct {
	Spawned int   `json:"spawned"`
	Reaped  int   `json:"reaped"`
	Active  int   `json:"active"`
	PIDs    []int `json:"pids,omitempty"`
}

// ProcessRegistry tracks exclusively the child processes directly spawned by
// this drill harness. It never discovers, targets, or signals external PIDs.
type ProcessRegistry struct {
	mu      sync.Mutex
	active  map[int]*ManagedChild
	pids    []int
	spawned int
	reaped  int
}

// NewProcessRegistry creates an empty ProcessRegistry.
func NewProcessRegistry() *ProcessRegistry {
	return &ProcessRegistry{active: make(map[int]*ManagedChild)}
}

// Stats returns a snapshot of spawned, reaped, and currently active children.
func (r *ProcessRegistry) Stats() RegistryStats {
	if r == nil {
		return RegistryStats{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return RegistryStats{
		Spawned: r.spawned,
		Reaped:  r.reaped,
		Active:  len(r.active),
		PIDs:    slices.Clone(r.pids),
	}
}

// VerifyZeroZombies fails closed if any spawned child remains active or unreaped.
func (r *ProcessRegistry) VerifyZeroZombies() error {
	if r == nil {
		return nil
	}
	st := r.Stats()
	if st.Active != 0 || st.Spawned != st.Reaped {
		return fmt.Errorf("%w: spawned=%d reaped=%d active=%d", ErrUnreapedProcess, st.Spawned, st.Reaped, st.Active)
	}
	return nil
}

// CloseAll kills and reaps every still-active child directly spawned by r.
func (r *ProcessRegistry) CloseAll(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	children := make([]*ManagedChild, 0, len(r.active))
	for _, ch := range r.active {
		children = append(children, ch)
	}
	r.mu.Unlock()

	var firstErr error
	for _, ch := range children {
		if _, _, err := ch.KillAndReap(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := r.VerifyZeroZombies(); err != nil && firstErr == nil {
		return err
	}
	return firstErr
}

func (r *ProcessRegistry) register(ch *ManagedChild) {
	if r == nil || ch == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.spawned++
	r.pids = append(r.pids, ch.pid)
	r.active[ch.pid] = ch
}

func (r *ProcessRegistry) markReaped(pid int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.active[pid]; ok {
		delete(r.active, pid)
		r.reaped++
	}
}

// ManagedChild wraps one directly spawned ephemeral Go worker subprocess.
type ManagedChild struct {
	cmd         *exec.Cmd
	cancel      context.CancelFunc
	pid         int
	bridgeMu    sync.Mutex
	bridge      *fariWireBridge
	startupDone chan struct{}
	barrierW    *os.File
	stderr      *limitedBuffer
	registry    *ProcessRegistry

	barrierOnce sync.Once
	waitOnce    sync.Once
	waitErr     error
	exitCode    int
	signal      string
	reaped      atomic.Bool
}

func (m *ManagedChild) setBridge(b *fariWireBridge) {
	m.bridgeMu.Lock()
	m.bridge = b
	m.bridgeMu.Unlock()
}

func (m *ManagedChild) getBridge() *fariWireBridge {
	m.bridgeMu.Lock()
	defer m.bridgeMu.Unlock()
	return m.bridge
}

// PID returns the OS process ID of this directly spawned child.
func (m *ManagedChild) PID() int {
	if m == nil {
		return 0
	}
	return m.pid
}

// Reaped reports whether cmd.Wait() has completed for this child.
func (m *ManagedChild) Reaped() bool {
	if m == nil {
		return false
	}
	return m.reaped.Load()
}

// Stderr returns bounded stderr output captured from the child (safe to call after reaping).
func (m *ManagedChild) Stderr() string {
	if m == nil || m.stderr == nil {
		return ""
	}
	return m.stderr.String()
}

// ReleaseBarrier closes the optional deterministic barrier write pipe so a
// FaultSlowSurvivor child waiting on FD 3 can proceed with its late reply.
func (m *ManagedChild) ReleaseBarrier() {
	if m == nil {
		return
	}
	m.barrierOnce.Do(func() {
		if m.barrierW != nil {
			_ = m.barrierW.Close()
		}
	})
}

// KillAndReap terminates ONLY this directly spawned child via its own
// CommandContext cancellation / Process.Kill, drains the wire reader, and
// guarantees cmd.Wait() reaps the child with zero zombies.
func (m *ManagedChild) KillAndReap(waitCtx context.Context) (int, string, error) {
	if m == nil {
		return 0, "", nil
	}
	m.ReleaseBarrier()
	m.cancel()
	if m.cmd != nil && m.cmd.Process != nil && !m.reaped.Load() {
		_ = m.cmd.Process.Kill()
	}
	if br := m.getBridge(); br != nil {
		_ = br.Close()
		_ = br.WaitReader(waitCtx)
	}
	if m.startupDone != nil {
		select {
		case <-m.startupDone:
		case <-waitCtx.Done():
		}
	}
	m.reapLocked()
	return m.exitCode, m.signal, m.waitErr
}

// ReapClean waits for the child to exit after normal session end or crash,
// draining the reader before calling cmd.Wait(). Falls back to KillAndReap if
// waitCtx expires before the child exits.
func (m *ManagedChild) ReapClean(waitCtx context.Context) (int, string, error) {
	if m == nil {
		return 0, "", nil
	}
	m.ReleaseBarrier()
	if br := m.getBridge(); br != nil {
		_ = br.CloseSend()
		if err := br.WaitReader(waitCtx); err != nil {
			return m.KillAndReap(context.Background())
		}
		_ = br.Close()
	}
	if m.startupDone != nil {
		select {
		case <-m.startupDone:
		case <-waitCtx.Done():
			return m.KillAndReap(context.Background())
		}
	}
	m.reapLocked()
	return m.exitCode, m.signal, m.waitErr
}

func (m *ManagedChild) reapLocked() {
	m.waitOnce.Do(func() {
		if m.cmd == nil {
			m.reaped.Store(true)
			return
		}
		m.waitErr = m.cmd.Wait()
		if m.cmd.ProcessState != nil {
			if ws, ok := m.cmd.ProcessState.Sys().(syscall.WaitStatus); ok {
				if ws.Signaled() {
					m.signal = ws.Signal().String()
					m.exitCode = -1
				} else {
					m.exitCode = ws.ExitStatus()
				}
			} else {
				m.exitCode = m.cmd.ProcessState.ExitCode()
			}
		}
		m.reaped.Store(true)
		m.registry.markReaped(m.pid)
	})
}

type limitedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
	cap int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rem := b.cap - b.buf.Len()
	if rem > 0 {
		take := len(p)
		if take > rem {
			take = rem
		}
		b.buf.Write(p[:take])
	}
	return len(p), nil
}

func (b *limitedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type spawnRequest struct {
	Helper      HelperConfig
	CallID      string
	InitKey     nex.Identity
	PeerBinding fari.ControlBinding
	Now         time.Time
	Scope       string
	Grant       memread.Grant
	ModelID     string
	CardDigest  string
	Fault       WorkerFaultSpec
	OnStarted   func(*ManagedChild)
}

func spawnEphemeralWorker(
	parentCtx context.Context,
	reg *ProcessRegistry,
	req spawnRequest,
) (*ManagedChild, *fariWireBridge, nex.Public, error) {
	if err := req.Helper.Validate(); err != nil {
		return nil, nil, nex.Public{}, err
	}
	hcfg := req.Helper.normalized()
	fault := req.Fault.normalized()

	exePath, err := os.Executable()
	if err != nil {
		return nil, nil, nex.Public{}, fmt.Errorf("%w: resolve os.Executable: %v", ErrUnsafeSpawn, err)
	}
	initPub, err := req.InitKey.Public()
	if err != nil {
		return nil, nil, nex.Public{}, err
	}

	procCtx, procCancel := context.WithCancel(parentCtx)
	cmd := exec.CommandContext(procCtx, exePath, "-test.run=^"+hcfg.TestName+"$")
	cmd.Env = append(os.Environ(), hcfg.EnvGuard+"=1")
	stderrBuf := &limitedBuffer{cap: maxStderrCaptureBytes}
	cmd.Stderr = stderrBuf

	stdin, err := cmd.StdinPipe()
	if err != nil {
		procCancel()
		return nil, nil, nex.Public{}, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		procCancel()
		return nil, nil, nex.Public{}, err
	}

	var barrierR, barrierW *os.File
	if fault.HasBarrierFD {
		barrierR, barrierW, err = os.Pipe()
		if err != nil {
			_ = stdin.Close()
			procCancel()
			return nil, nil, nex.Public{}, err
		}
		cmd.ExtraFiles = []*os.File{barrierR}
	}

	var ln *net.TCPListener
	var loopAddr, loopToken string
	if hcfg.TransportMode == TransportLoopback {
		ln, loopAddr, loopToken, err = listenLoopback()
		if err != nil {
			if barrierR != nil {
				_ = barrierR.Close()
				_ = barrierW.Close()
			}
			_ = stdin.Close()
			procCancel()
			return nil, nil, nex.Public{}, err
		}
	}

	if err := cmd.Start(); err != nil {
		if ln != nil {
			_ = ln.Close()
		}
		if barrierR != nil {
			_ = barrierR.Close()
			_ = barrierW.Close()
		}
		procCancel()
		return nil, nil, nex.Public{}, err
	}
	if barrierR != nil {
		// Parent drops read side immediately after fork; only child holds FD 3.
		_ = barrierR.Close()
	}

	startupDone := make(chan struct{})
	child := &ManagedChild{
		cmd:         cmd,
		cancel:      procCancel,
		pid:         cmd.Process.Pid,
		startupDone: startupDone,
		barrierW:    barrierW,
		stderr:      stderrBuf,
		registry:    reg,
	}
	reg.register(child)

	initMsg := bootstrapInit{
		Protocol:      bootstrapProtocol,
		CallID:        req.CallID,
		TransportMode: hcfg.TransportMode,
		LoopbackAddr:  loopAddr,
		LoopbackToken: loopToken,
		InitPub:       initPub,
		Binding:       req.PeerBinding,
		Now:           req.Now.UTC(),
		Scope:         req.Scope,
		Grant:         req.Grant,
		ModelID:       req.ModelID,
		CardDigest:    req.CardDigest,
		Fault:         fault,
	}
	if _, err := writeJSONFrame(stdin, initMsg); err != nil {
		close(startupDone)
		if ln != nil {
			_ = ln.Close()
		}
		_ = stdin.Close()
		_, _, _ = child.KillAndReap(context.Background())
		return child, nil, nex.Public{}, err
	}
	if req.OnStarted != nil {
		req.OnStarted(child)
	}

	var rx io.Reader = stdout
	var tx io.Writer = stdin
	closeTx := func() error { return stdin.Close() }
	var closeStream func() error

	if hcfg.TransportMode == TransportLoopback {
		conn, err := acceptLoopbackConn(procCtx, ln, loopToken)
		_ = ln.Close()
		if err != nil {
			close(startupDone)
			_ = stdin.Close()
			_, _, _ = child.KillAndReap(context.Background())
			return child, nil, nex.Public{}, classifyChildAbort(child, err)
		}
		_ = stdin.Close()
		rx = conn
		tx = conn
		closeTx = nil
		closeStream = conn.Close
	}

	type readyOutcome struct {
		ready bootstrapReady
		err   error
	}
	readyCh := make(chan readyOutcome, 1)
	go func() {
		defer close(startupDone)
		var rdy bootstrapReady
		_, err := readJSONFrame(rx, &rdy)
		readyCh <- readyOutcome{ready: rdy, err: err}
	}()

	var ready bootstrapReady
	select {
	case res := <-readyCh:
		if res.err != nil {
			if closeStream != nil {
				_ = closeStream()
			}
			_ = closeIfNonNil(closeTx)
			_, _, _ = child.ReapClean(context.Background())
			return child, nil, nex.Public{}, classifyChildAbort(child, res.err)
		}
		ready = res.ready
	case <-procCtx.Done():
		if closeStream != nil {
			_ = closeStream()
		}
		_ = closeIfNonNil(closeTx)
		_, _, _ = child.KillAndReap(context.Background())
		<-readyCh
		return child, nil, nex.Public{}, classifyContextErr(procCtx.Err())
	}

	if ready.Protocol != bootstrapProtocol || ready.RespPub.Validate() != nil {
		if closeStream != nil {
			_ = closeStream()
		}
		_ = closeIfNonNil(closeTx)
		_, _, _ = child.KillAndReap(context.Background())
		return child, nil, nex.Public{}, fmt.Errorf("%w: invalid child bootstrap ready", ErrWireProtocol)
	}

	bridgeWire, err := newFariWireBridge(
		req.CallID,
		req.InitKey,
		ready.RespPub,
		true,
		rx,
		tx,
		closeTx,
		closeStream,
		nil,
	)
	if err != nil {
		if closeStream != nil {
			_ = closeStream()
		}
		_ = closeIfNonNil(closeTx)
		_, _, _ = child.KillAndReap(context.Background())
		return child, nil, nex.Public{}, err
	}
	child.setBridge(bridgeWire)
	return child, bridgeWire, ready.RespPub, nil
}

func closeIfNonNil(fn func() error) error {
	if fn != nil {
		return fn()
	}
	return nil
}

func classifyContextErr(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %w", ErrAttemptTimeout, err)
	}
	return err
}

func classifyChildAbort(child *ManagedChild, ioErr error) error {
	if errors.Is(ioErr, ErrPartialReply) || errors.Is(ioErr, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: %v", ErrPartialReply, ioErr)
	}
	if child != nil && child.Reaped() {
		if child.signal != "" || child.exitCode != 0 {
			return fmt.Errorf("%w: pid=%d signal=%q exit=%d (%v)", ErrWorkerCrash, child.pid, child.signal, child.exitCode, ioErr)
		}
	}
	return ioErr
}

func hasGoWantEnvGuard() bool {
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "GO_WANT_") && strings.HasSuffix(kv, "=1") {
			return true
		}
	}
	return false
}

// RunHelperProcess executes the isolated child worker lifecycle inside the
// GO_WANT_*-guarded helper test binary.
func RunHelperProcess() error {
	if !hasGoWantEnvGuard() {
		return fmt.Errorf("%w: RunHelperProcess requires an active GO_WANT_*=1 env guard", ErrUnsafeSpawn)
	}
	var initMsg bootstrapInit
	if _, err := readJSONFrame(os.Stdin, &initMsg); err != nil {
		return err
	}
	if initMsg.Protocol != bootstrapProtocol {
		return fmt.Errorf("%w: unexpected bootstrap protocol %q", ErrWireProtocol, initMsg.Protocol)
	}
	fault := initMsg.Fault.normalized()

	if fault.Stage == StageStartup {
		if err := injectStartupFault(fault); err != nil {
			return err
		}
	}

	var rx io.Reader = os.Stdin
	var tx io.Writer = os.Stdout
	var closeTx func() error
	var closeStream func() error

	if initMsg.TransportMode.normalized() == TransportLoopback {
		connCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		conn, err := dialLoopbackConn(connCtx, initMsg.LoopbackAddr, initMsg.LoopbackToken)
		cancel()
		if err != nil {
			return err
		}
		rx = conn
		tx = conn
		closeStream = conn.Close
		defer conn.Close()
	} else {
		closeTx = func() error { return os.Stdout.Close() }
	}

	respKey, err := nex.NewIdentity()
	if err != nil {
		return err
	}
	respPub, err := respKey.Public()
	if err != nil {
		return err
	}
	if _, err := writeJSONFrame(tx, bootstrapReady{
		Protocol: bootstrapProtocol,
		RespPub:  respPub,
		PID:      os.Getpid(),
	}); err != nil {
		return err
	}

	var replyPhase atomic.Bool
	var replyFrames atomic.Int32
	var sendHook sendRawHook
	switch fault.Mode {
	case FaultPartialFrameHeader:
		sendHook = func(_ int, raw []byte, w io.Writer) (bool, error) {
			if !replyPhase.Load() {
				return false, nil
			}
			// Declare full raw length, write only a truncated prefix, then crash.
			var hdr [4]byte
			binary.BigEndian.PutUint32(hdr[:], uint32(len(raw)))
			partLen := len(raw) / 3
			if partLen < 1 {
				partLen = 1
			}
			if partLen >= len(raw) {
				partLen = len(raw) - 1
			}
			_ = writeFull(w, hdr[:])
			if partLen > 0 {
				_ = writeFull(w, raw[:partLen])
			}
			os.Exit(fault.ExitCode)
			return true, nil
		}
	case FaultPartialEnvelope:
		sendHook = func(_ int, raw []byte, w io.Writer) (bool, error) {
			if !replyPhase.Load() {
				return false, nil
			}
			// Frame a valid length header around a truncated/corrupted Fari envelope, then crash.
			truncLen := len(raw) / 2
			if truncLen < 1 {
				truncLen = 1
			}
			_, _ = writeWireFrame(w, raw[:truncLen])
			os.Exit(fault.ExitCode)
			return true, nil
		}
	case FaultPartialMultipart:
		sendHook = func(_ int, raw []byte, w io.Writer) (bool, error) {
			if !replyPhase.Load() {
				return false, nil
			}
			n := replyFrames.Add(1)
			if n == 1 {
				// Let the first fragMore fragment transmit so parent advances to multipart assembly.
				return false, nil
			}
			// Crash immediately before transmitting fragFinal continuation.
			os.Exit(fault.ExitCode)
			return true, nil
		}
	}

	wire, err := newFariWireBridge(
		initMsg.CallID,
		respKey,
		initMsg.InitPub,
		false,
		rx,
		tx,
		closeTx,
		closeStream,
		sendHook,
	)
	if err != nil {
		return err
	}
	defer wire.Close()

	clock := func() time.Time { return initMsg.Now.UTC() }
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	sess, err := fari.NewSession(wire.Endpoint(), fari.RoleResponder, fari.Config{
		Binding:            initMsg.Binding,
		Clock:              clock,
		Identity:           &respKey,
		ExpectedPeerAuthor: &initMsg.InitPub,
	})
	if err != nil {
		return err
	}
	defer sess.Close()

	if err := sess.AcceptBind(ctx); err != nil {
		return err
	}

	peer, err := buildHelperMemoriaPeer(initMsg, clock)
	if err != nil {
		return err
	}

	return serveHelperSession(ctx, sess, peer, fault, &replyPhase)
}

func injectStartupFault(fault WorkerFaultSpec) error {
	switch fault.Mode {
	case FaultCrashSIGKILL:
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		return nil
	case FaultCrashNonZeroExit:
		os.Exit(fault.ExitCode)
		return nil
	case FaultSilentHang:
		// Block silently reading stdin until parent cancels/kills this child.
		_, _ = io.Copy(io.Discard, os.Stdin)
		return nil
	default:
		return fmt.Errorf("%w: unsupported startup fault %q", ErrInvalidConfig, fault.Mode)
	}
}

func buildHelperMemoriaPeer(initMsg bootstrapInit, clock func() time.Time) (*bridge.MemoriaPeer, error) {
	ruleText := "isolated-worker-verified-answer"
	if initMsg.Fault.Mode == FaultPartialMultipart {
		// Exceed single-frame Fari token limit (>4095 tokens ~= 8190 bytes) so Reply uses fragMore + fragFinal.
		ruleText = strings.Repeat("M", 10_000)
	}
	adapter, err := modeldir.NewDeterministicAdapter(modeldir.DeterministicConfig{
		ModelID:    initMsg.ModelID,
		Provider:   "isolated-worker",
		CardDigest: initMsg.CardDigest,
		Clock:      clock,
		FallbackRule: &modeldir.ScriptedRule{
			Name:         "worker-rule",
			ModelID:      initMsg.ModelID,
			ReplyText:    ruleText,
			FinishReason: "stop",
			Usage: &modeldir.TokenUsage{
				InputTokens:  12,
				OutputTokens: 8,
				TotalTokens:  20,
			},
		},
	})
	if err != nil {
		return nil, err
	}

	audited, err := modeldir.NewAuditedInvoker(adapter, nil, modeldir.AuditPolicy{
		MaxCalls:                  16,
		MaxTotalTokens:            10_000,
		RequireAdapterAttestation: true,
	}, modeldir.WithAuditClock(clock))
	if err != nil {
		return nil, err
	}

	corpus := map[string]string{
		"note-a1": "alpha quorum checkpoint protocol",
		"note-a2": "alpha backup lease fencing",
		"note-b1": "beta replay archive verification",
		"note-b2": "beta model card digest pinning",
	}
	searchFn := func(_ context.Context, req memread.Request) ([]memread.Hit, error) {
		qLower := strings.ToLower(req.Question)
		var hits []memread.Hit
		for _, id := range req.IDs {
			txt, ok := corpus[id]
			if !ok {
				continue
			}
			if strings.Contains(strings.ToLower(txt), qLower) || strings.Contains(qLower, "all") {
				hits = append(hits, memread.Hit{ID: id, Text: txt})
			}
		}
		if len(hits) == 0 && len(req.IDs) > 0 {
			id := req.IDs[0]
			hits = append(hits, memread.Hit{ID: id, Text: corpus[id]})
		}
		if len(hits) > req.Limit {
			hits = hits[:req.Limit]
		}
		return hits, nil
	}

	return bridge.NewMemoriaPeer(bridge.PeerConfig{
		Scope:    initMsg.Scope,
		Grant:    initMsg.Grant,
		Search:   searchFn,
		Model:    audited,
		ModelPin: bridge.ModelPin{ModelID: initMsg.ModelID, CardDigest: initMsg.CardDigest},
	})
}

func serveHelperSession(
	ctx context.Context,
	sess *fari.Session,
	peer *bridge.MemoriaPeer,
	fault WorkerFaultSpec,
	replyPhase *atomic.Bool,
) error {
	for {
		msg, err := sess.Receive(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, fari.ErrSessionClosed) {
				return nil
			}
			return err
		}
		switch msg.Op {
		case fari.OpQuery:
			switch fault.Mode {
			case FaultCrashSIGKILL:
				_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
				return nil
			case FaultCrashNonZeroExit:
				os.Exit(fault.ExitCode)
				return nil
			case FaultSilentHang:
				// Hold connection open silently until parent cancels/kills on deadline.
				<-ctx.Done()
				return nil
			case FaultSlowSurvivor:
				if err := waitSlowSurvivor(ctx, fault); err != nil {
					return err
				}
			}

			var req bridge.RecallRequest
			if err := json.Unmarshal(msg.Payload, &req); err != nil {
				return err
			}
			resp, err := peer.HandleQuery(ctx, req)
			if err != nil {
				return err
			}
			payload, err := json.Marshal(resp)
			if err != nil {
				return err
			}
			replyPhase.Store(true)
			if err := sess.ReplyAndWaitAck(ctx, msg, payload); err != nil {
				// If a slow survivor was fenced before ack, exit cleanly when transport closes.
				if errors.Is(err, fari.ErrAckMissing) || errors.Is(err, fari.ErrTransportDisconnected) || errors.Is(err, io.EOF) {
					return nil
				}
				return err
			}
		case fari.OpHeartbeat:
			if _, err := sess.Ack(ctx, msg); err != nil {
				return err
			}
		case fari.OpFinish:
			return sess.RespondFinished(ctx, msg)
		default:
			return fmt.Errorf("%w: unexpected opcode %v", ErrWireProtocol, msg.Op)
		}
	}
}

func waitSlowSurvivor(ctx context.Context, fault WorkerFaultSpec) error {
	if fault.HasBarrierFD {
		f := os.NewFile(3, "barrier")
		if f == nil {
			return fmt.Errorf("%w: missing barrier FD 3", ErrWireProtocol)
		}
		defer f.Close()
		var buf [1]byte
		_, err := f.Read(buf[:])
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		return ctx.Err()
	}
	if fault.SlowDelay > 0 {
		t := time.NewTimer(fault.SlowDelay)
		defer t.Stop()
		select {
		case <-t.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
