// Package execruntime manages trusted, packaged NDJSON member processes.
package execruntime

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/internal/execagents"
)

const maxFrame = 8 << 20

var ErrOutcomeUnknown = errors.New("executable delivery outcome unknown")
var ErrAlreadyRunning = errors.New("executable enrollment already running")

// Pool indexes by enrollment, so cancellation cannot reap a same-name successor.
type Pool struct {
	root   string
	mu     sync.Mutex
	closed bool
	live   map[string]*Process
}

func New(root string) (*Pool, error) {
	r, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	r, err = filepath.Abs(r)
	if err != nil {
		return nil, err
	}
	return &Pool{root: r, live: make(map[string]*Process)}, nil
}

type Process struct {
	cmd         *exec.Cmd
	stdin       io.WriteCloser
	stdout      *bufio.Scanner
	turn        chan struct{}
	ready       chan struct{}
	initialized sync.Once
	done        chan struct{}
	stop        sync.Once
	seq         uint64
}

// Start accepts only a binary in the installed plugin's bin directory.
func (p *Pool) Start(key, command, dir string) (*Process, error) {
	return p.StartVerified(key, command, dir, "")
}

// StartVerified rechecks a pinned executable at each launch, including recovery.
func (p *Pool) StartVerified(key, command, dir, digest string) (*Process, error) {
	if filepath.Dir(command) != "bin" || !filepath.IsLocal(command) {
		return nil, errors.New("executable must be packaged under bin")
	}
	target, err := filepath.EvalSymlinks(filepath.Join(p.root, command))
	if err != nil {
		return nil, err
	}
	if filepath.Dir(target) != filepath.Join(p.root, "bin") {
		return nil, errors.New("executable resolves outside plugin bin")
	}
	if digest != "" {
		if target != filepath.Join(p.root, command) {
			return nil, errors.New("extension binary must be a regular file")
		}
		f, err := os.Open(target)
		if err != nil {
			return nil, err
		}
		h := sha256.New()
		_, err = io.Copy(h, f)
		f.Close()
		if err != nil || fmt.Sprintf("%x", h.Sum(nil)) != digest {
			return nil, errors.New("extension binary digest mismatch")
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.live[key] != nil {
		return nil, ErrAlreadyRunning
	}
	if p.closed {
		return nil, errors.New("executable enrollment unavailable")
	}
	cmd := exec.Command(target)
	cmd.Dir = dir
	if cmd.Dir == "" {
		cmd.Dir = p.root
	}
	cmd.Env = []string{"PATH=/usr/bin:/bin", "LANG=C"}
	cmd.Stderr = io.Discard
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		in.Close()
		return nil, err
	}
	proc := &Process{cmd: cmd, stdin: in, stdout: bufio.NewScanner(out), done: make(chan struct{}), turn: make(chan struct{}, 1), ready: make(chan struct{})}
	proc.stdout.Buffer(make([]byte, 65536), maxFrame)
	if err := cmd.Start(); err != nil {
		in.Close()
		out.Close()
		return nil, err
	}
	p.live[key] = proc
	go func() {
		_ = cmd.Wait()
		// A member can exit while a helper is still running in its process group.
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		p.mu.Lock()
		if p.live[key] == proc {
			delete(p.live, key)
		}
		p.mu.Unlock()
		close(proc.done)
	}()
	return proc, nil
}
func (p *Pool) Get(key string) *Process { p.mu.Lock(); defer p.mu.Unlock(); return p.live[key] }
func (p *Pool) Stop(key string) {
	if v := p.Get(key); v != nil {
		v.Stop()
	}
}
func (p *Pool) StopSwarm(sid string) {
	p.mu.Lock()
	var targets []*Process
	for k, v := range p.live {
		if strings.HasPrefix(k, sid+"\x00") {
			targets = append(targets, v)
		}
	}
	p.mu.Unlock()
	for _, v := range targets {
		v.Stop()
	}
}
func (p *Pool) Close() {
	p.mu.Lock()
	p.closed = true
	processes := make([]*Process, 0, len(p.live))
	for _, v := range p.live {
		processes = append(processes, v)
	}
	p.mu.Unlock()
	for _, v := range processes {
		v.Stop()
	}
}
func (p *Process) Stop() {
	p.stop.Do(func() {
		select {
		case <-p.done:
			return
		default:
		}
		_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
		_ = p.stdin.Close()
		<-p.done
	})
}

// Exchange serializes turns. Once bytes may have been sent, loss of a reply
// leaves the outcome unknown. A later turn cannot consume the missing reply.
func (p *Process) Exchange(ctx context.Context, msg execagents.IncomingMessage, want string) (execagents.OutgoingMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if msg.Type != "ping" && msg.Type != "init" {
		select {
		case <-ctx.Done():
			return execagents.OutgoingMessage{}, ctx.Err()
		case <-p.done:
			return execagents.OutgoingMessage{}, errors.New("executable exited before delivery")
		case <-p.ready:
		}
	}
	select {
	case <-ctx.Done():
		return execagents.OutgoingMessage{}, ctx.Err()
	case p.turn <- struct{}{}:
	}
	defer func() { <-p.turn }()
	if err := ctx.Err(); err != nil {
		return execagents.OutgoingMessage{}, err
	}
	select {
	case <-p.done:
		return execagents.OutgoingMessage{}, errors.New("executable exited")
	default:
	}
	p.seq++
	if msg.ID == "" {
		msg.ID = fmt.Sprintf("message-%d", p.seq)
	}
	raw, err := json.Marshal(msg)
	if err != nil || len(raw) >= maxFrame {
		return execagents.OutgoingMessage{}, errors.New("invalid or oversized executable frame")
	}
	deadline := context.AfterFunc(ctx, p.Stop)
	defer deadline()
	if _, err = p.stdin.Write(append(raw, '\n')); err != nil || !p.stdout.Scan() {
		p.Stop()
		return execagents.OutgoingMessage{}, ErrOutcomeUnknown
	}
	var reply execagents.OutgoingMessage
	if err = json.Unmarshal(p.stdout.Bytes(), &reply); err != nil || reply.ID != msg.ID || reply.Type != want {
		p.Stop()
		return reply, fmt.Errorf("%w: invalid acknowledgement", ErrOutcomeUnknown)
	}
	if !reply.OK {
		return reply, fmt.Errorf("executable %s failed", msg.Type)
	}
	if msg.Type == "init" {
		p.initialized.Do(func() { close(p.ready) })
	}
	return reply, nil
}
