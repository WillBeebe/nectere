// Package agentlisten connects a local agent handset to a running private
// recording. Trust is limited to processes under the operator's OS account.
// The gateway sends verified observations only. It has no access to the
// recording key or history through this interface.
package agentlisten

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
)

const (
	greeting = "nectere/ada-agent-listen/v1\n"
	ack      = byte(6)
	timeout  = 200 * time.Millisecond
	maxCalls = 8

	// MaxFrameBytes bounds a line including 4096 decimal tokens and
	// their JSON-escaped UTF-8 payload.
	MaxFrameBytes = 64 << 10
)

var idleTimeout = 5 * time.Minute

var errPrivate = errors.New("agent recording requires a private local socket")
var errFrame = errors.New("invalid agent recording observation")

func owned(path string, mode os.FileMode) os.FileInfo {
	info, err := os.Lstat(path)
	if err != nil || info.Mode() != mode || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return nil
	}
	return info
}

func privateDir(path string) bool {
	return filepath.IsAbs(path) && filepath.Clean(path) == path &&
		owned(filepath.Dir(path), os.ModeDir|0700) != nil
}

func sameUser(c *net.UnixConn) bool {
	raw, err := c.SyscallConn()
	if err != nil {
		return false
	}
	ok := false
	err = raw.Control(func(fd uintptr) { ok = peerIsOwner(int(fd)) })
	return err == nil && ok
}

// Listener belongs to exactly one recording session. Its callback must be
// nonblocking. Frames on each connection arrive in gateway order.
type Listener struct {
	socket *net.UnixListener
	file   os.FileInfo
	once   sync.Once
	wg     sync.WaitGroup
	mu     sync.Mutex
	active map[*net.UnixConn]struct{}
}

// Listen never replaces a stale socket, symlink or other existing file.
func Listen(path string, receive func(farirecord.Frame)) (*Listener, error) {
	if receive == nil {
		return nil, errPrivate
	}
	return ListenChecked(path, func(f farirecord.Frame) bool {
		receive(f)
		return true
	})
}

// ListenChecked acknowledges only admitted frames. The nonblocking callback
// returns false to stop that call immediately, including on revocation.
func ListenChecked(path string, receive func(farirecord.Frame) bool) (*Listener, error) {
	if receive == nil || !privateDir(path) {
		return nil, errPrivate
	}
	s, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	s.SetUnlinkOnClose(false)
	file, err := os.Lstat(path)
	if err != nil || file.Mode().Type() != os.ModeSocket {
		s.Close()
		return nil, errPrivate
	}
	l := &Listener{socket: s, file: file, active: make(map[*net.UnixConn]struct{})}
	if os.Chmod(path, 0600) != nil || !os.SameFile(file, owned(path, os.ModeSocket|0600)) {
		l.Close()
		return nil, errPrivate
	}
	l.wg.Go(func() {
		for {
			c, err := s.AcceptUnix()
			if err != nil {
				return
			}
			l.mu.Lock()
			if l.active == nil || len(l.active) >= maxCalls || !sameUser(c) {
				l.mu.Unlock()
				c.Close()
				continue
			}
			l.active[c] = struct{}{}
			l.mu.Unlock()
			l.wg.Go(func() {
				readCall(c, receive)
				c.Close()
				l.mu.Lock()
				delete(l.active, c)
				l.mu.Unlock()
			})
		}
	})
	return l, nil
}

// Close fences late accepts, interrupts blocked reads and waits for every
// in-flight callback before allowing a new session to use the socket path.
func (l *Listener) Close() {
	l.once.Do(func() {
		path := l.socket.Addr().String()
		l.socket.Close()
		l.mu.Lock()
		for c := range l.active {
			c.Close()
		}
		l.active = nil
		l.mu.Unlock()
		l.wg.Wait()
		if current, err := os.Lstat(path); err == nil && os.SameFile(l.file, current) {
			_ = os.Remove(path)
		}
	})
}

var receiptID = regexp.MustCompile(`^[0-9a-f]{64}$`)

func valid(f farirecord.Frame) bool {
	if f.At <= 0 || f.ID == "" || f.Root == "" || f.Call == "" ||
		len(f.ID) > 128 || len(f.Root) > 128 || len(f.Call) > 128 || len(f.ReplyTo) > 128 ||
		len(f.AgentSwarm) > 128 || len(f.Tokens) > limits.FrameV1 || len(f.Payload) > limits.FrameV1 ||
		!utf8.ValidString(f.Payload) || f.Task != "" || f.Build != "" || f.Config != "" || f.Origin != "" ||
		f.State != "" || f.Policy != "" || f.Session != 0 || f.Sequence != 0 || f.Hash != "" || f.Previous != "" {
		return false
	}
	// A caller sees public SSE receipts only. Keep this provenance
	// distinct from a gateway observation of the signed conversations.
	if f.Op == "ada_stream" {
		if !receiptID.MatchString(f.Call) || !receiptID.MatchString(f.ID) || !receiptID.MatchString(f.Root) {
			return false
		}
		if f.From == "ada" && f.To == "gateway" {
			return f.AgentSwarm == "" && f.ReplyTo == "" &&
				(f.Kind == "end" || f.Kind == "part" && len(f.Tokens) > 0)
		}
		return (f.From == "reader" || f.From == "calculator") && f.To == "ada" &&
			f.Kind == "refer" && receiptID.MatchString(f.ReplyTo) && len(f.Tokens) > 0
	}
	if f.Op != "ada_agent" {
		return false
	}
	if f.AgentSwarm == "" {
		switch {
		case f.From == "ada" && f.To == "gateway":
			return f.Kind == "teach" || f.Kind == "part" || f.Kind == "end" || f.Kind == "cancel" || f.Kind == "clarify"
		case f.From == "gateway" && f.To == "ada":
			return f.Kind == "echo" || f.Kind == "which" || f.Kind == "refer"
		}
		return false
	}
	if f.From == "gateway" && (f.To == "reader" || f.To == "calculator") {
		return f.Kind == "say" || f.Kind == "part" || f.Kind == "end"
	}
	return (f.From == "reader" || f.From == "calculator") && f.To == "gateway" && f.Kind == "refer"
}

func decodeFrame(raw []byte) (farirecord.Frame, error) {
	var f farirecord.Frame
	if len(raw) >= MaxFrameBytes || json.Unmarshal(raw, &f) != nil || !valid(f) {
		return farirecord.Frame{}, errFrame
	}
	// Reject extra or duplicate fields, aliases and null token elements.
	canonical, err := json.Marshal(f)
	if err != nil || !bytes.Equal(canonical, raw) {
		return farirecord.Frame{}, errFrame
	}
	return f, nil
}

// DecodeAgentFrame accepts a single canonical gateway observation without
// the line delimiter. Caller-side SSE observations cannot enter a relay.
func DecodeAgentFrame(raw []byte) (farirecord.Frame, error) {
	f, err := decodeFrame(raw)
	if err != nil || f.Op != "ada_agent" {
		return farirecord.Frame{}, errFrame
	}
	return f, nil
}

func readCall(c *net.UnixConn, receive func(farirecord.Frame) bool) {
	if c.SetWriteDeadline(time.Now().Add(idleTimeout)) != nil {
		return
	}
	if _, err := io.WriteString(c, greeting); err != nil {
		return
	}
	scan := bufio.NewScanner(io.LimitReader(c, 8<<20))
	scan.Buffer(make([]byte, 4096), MaxFrameBytes)
	var call, op, end string
	for {
		if c.SetReadDeadline(time.Now().Add(idleTimeout)) != nil || !scan.Scan() {
			return
		}
		f, err := decodeFrame(scan.Bytes())
		if err != nil || call != "" && (call != f.Call || op != f.Op) {
			return
		}
		if f.Op == "ada_stream" {
			switch f.Kind {
			case "part":
				if end != "" {
					return
				}
			case "end":
				if call == "" || end != "" {
					return
				}
				end = f.ID
			case "refer":
				if f.ReplyTo != end {
					return
				}
			}
		}
		call, op = f.Call, f.Op
		if !receive(f) {
			return
		}
		if c.SetWriteDeadline(time.Now().Add(idleTimeout)) != nil {
			return
		}
		if _, err = c.Write([]byte{ack}); err != nil || op == "ada_stream" && f.Kind == "refer" {
			return
		}
	}
}

// Open returns nil if there is no live, same-account recorder at call start.
// One connection spans one call. A stopped or interrupted session cannot
// resume mid-call or send a buffer of prior speech into a new grant.
func Open(ctx context.Context, path, callID string) func(farirecord.Frame) {
	if callID == "" || len(callID) > 128 {
		return nil
	}
	send := open(ctx, path, "ada_agent", callID)
	if send == nil {
		return nil
	}
	return func(f farirecord.Frame) { send(f) }
}

// OpenStream connects before the first SSE event. The first valid part
// pins the call ID. A false result closes the stream permanently.
func OpenStream(ctx context.Context, path string) func(farirecord.Frame) bool {
	return open(ctx, path, "ada_stream", "")
}

func open(ctx context.Context, path, op, callID string) func(farirecord.Frame) bool {
	if ctx.Err() != nil || !privateDir(path) {
		return nil
	}
	socket := owned(path, os.ModeSocket|0600)
	if socket == nil {
		return nil
	}
	d := net.Dialer{Deadline: time.Now().Add(timeout)}
	conn, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil
	}
	c := conn.(*net.UnixConn)
	var closed atomic.Bool
	closeConn := func() {
		if closed.CompareAndSwap(false, true) {
			_ = c.Close()
		}
	}
	// Cancel deadlines and close without acquiring mu so an in-flight ReadFull
	// or Encode unblocks immediately instead of stalling up to timeout.
	stopCancel := context.AfterFunc(ctx, func() {
		_ = c.SetDeadline(time.Unix(0, 0))
		closeConn()
	})
	var hello [len(greeting)]byte
	if !sameUser(c) || !os.SameFile(socket, owned(path, os.ModeSocket|0600)) || c.SetDeadline(d.Deadline) != nil {
		stopCancel()
		closeConn()
		return nil
	}
	if _, err = io.ReadFull(c, hello[:]); err != nil || string(hello[:]) != greeting || ctx.Err() != nil {
		stopCancel()
		closeConn()
		return nil
	}
	var mu sync.Mutex
	return func(f farirecord.Frame) bool {
		mu.Lock()
		defer mu.Unlock()
		if callID == "" {
			callID = f.Call
		}
		if closed.Load() || ctx.Err() != nil || f.Op != op || f.Call != callID || !valid(f) || c.SetDeadline(time.Now().Add(timeout)) != nil || closed.Load() || ctx.Err() != nil {
			stopCancel()
			closeConn()
			return false
		}
		if err := json.NewEncoder(c).Encode(f); err == nil {
			var got [1]byte
			if _, err := io.ReadFull(c, got[:]); err == nil && got[0] == ack {
				return true
			}
		}
		stopCancel()
		closeConn()
		return false
	}
}
