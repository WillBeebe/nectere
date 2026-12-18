// Package farirecord keeps opt-in, encrypted transcripts of Fari deliveries.
// Callers supply a per-recording key. No key is written to the data directory.
package farirecord

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/hex"
	"errors"
	"os"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/recordpolicy"
)

// Frame is the actual delivered token sequence, not a reconstruction from
// board metadata. At is the observation time in Unix milliseconds.
type Frame struct {
	Session  uint64   `json:"-"` // optional capture fence, never part of a recorded frame
	Sequence int      `json:"sequence"`
	Previous string   `json:"previous"`
	Hash     string   `json:"hash,omitempty"`
	At       int64    `json:"at"`
	From     string   `json:"from,omitempty"`
	To       string   `json:"to,omitempty"`
	Op       string   `json:"op,omitempty"`
	Kind     string   `json:"kind,omitempty"`
	ID       string   `json:"id,omitempty"`
	Root     string   `json:"root,omitempty"`
	Task     string   `json:"task,omitempty"`
	Payload  string   `json:"payload,omitempty"`
	Tokens   []uint16 `json:"tokens"`
	Config   string   `json:"config,omitempty"`
	Policy   string   `json:"policy,omitempty"`
	Build    string   `json:"build,omitempty"`
	State    string   `json:"state,omitempty"`
	// Optional so earlier transcripts retain their exact JSON commitments.
	Call       string `json:"call,omitempty"`
	ReplyTo    string `json:"reply_to,omitempty"`
	AgentSwarm string `json:"agent_swarm,omitempty"`
	Origin     string `json:"origin,omitempty"` // assigned by the local recorder to remote gateway observations
}

// Status is the only information available without the key.
type Status struct {
	Exists bool   `json:"exists"`
	Active bool   `json:"active"`
	Full   bool   `json:"full"`
	Failed bool   `json:"failed"`
	Salt   []byte `json:"salt"`
	Count  int    `json:"count"`
}

var (
	ErrUnavailable = errors.New("Fari recording unavailable")
	ErrLocked      = errors.New("cannot unlock or verify Fari recording")
	ErrActive      = errors.New("Fari recording already active")
	ErrFull        = errors.New("Fari recording limit reached")
	ErrFailed      = errors.New("Fari recording interrupted")
)

const (
	maxSessions = 8
	maxFrames   = 32768
	maxBytes    = 32 << 20
	maxPending  = 4 << 20
	pageFrames  = 128
	pageBytes   = 1 << 20
)

type Recorder struct {
	dir      string
	control  sync.Mutex // serialize user operations, including Stop and Close
	closed   bool
	disk     sync.Mutex // serialize reads with the writer's commit
	mu       sync.Mutex // queue operations only, never held across disk or encoding work
	next     uint64
	sessions map[string]*session
	allow    func(string, bool) bool
}

type session struct {
	terminal *Frame
	id       uint64
	q        chan Frame
	done     chan struct{}
	pending  int
	stopped  bool
	failed   bool
}

func New(dir string) *Recorder {
	return &Recorder{dir: dir, sessions: make(map[string]*session)}
}

func keyCipher(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, ErrLocked
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ErrLocked
	}
	return cipher.NewGCMWithRandomNonce(block)
}

// Start creates a recording or resumes the verified prefix of a clean stop.
// Only the writer retains a cipher, and only until completion.
func (r *Recorder) Start(id string, key, salt []byte) error {
	return r.start(id, key, salt, nil)
}

// StartWithContext seals the policy and starting state before publishing
// the session to concurrent producers, including when resuming a recording.
func (r *Recorder) StartWithContext(id string, key, salt []byte, context Frame) error {
	context.Op = "recording_start"
	if context.At == 0 {
		context.At = time.Now().UnixMilli()
	}
	return r.start(id, key, salt, &context)
}

func (r *Recorder) start(id string, key, salt []byte, context *Frame) error {
	r.control.Lock()
	defer r.control.Unlock()
	if r.closed || id == "" || len(salt) != 16 {
		return ErrUnavailable
	}
	a, err := keyCipher(key)
	if err != nil {
		return err
	}
	r.mu.Lock()
	s, busy := r.sessions[id], len(r.sessions) >= maxSessions
	r.mu.Unlock()
	if s != nil {
		return ErrActive
	}
	if busy {
		return ErrFull
	}
	log, err := r.startLog(id, a, salt, context)
	if err != nil {
		return err
	}
	s = &session{q: make(chan Frame, 512), done: make(chan struct{})}
	if context != nil {
		s.terminal = &Frame{Op: "recording_stop"}
	}
	r.mu.Lock()
	r.next++
	s.id = r.next
	r.sessions[id] = s
	r.mu.Unlock()
	go r.write(id, s, log, a)
	return nil
}

// SetPolicy installs the host's authorization check. It must be an
// in-memory lookup and must not call back into the recorder or swarm.
func (r *Recorder) SetPolicy(allow func(swarmID string, private bool) bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.allow = allow
}

func (r *Recorder) permitted(id string, private bool) bool {
	s := r.sessions[id]
	if s == nil || s.stopped {
		return false
	}
	if r.allow == nil {
		return !private
	}
	return r.allow(id, private)
}

func (r *Recorder) Enabled(id string) bool {
	return r.Session(id, false) != 0
}

func (r *Recorder) PrivateEnabled(id string) bool {
	return r.Session(id, true) != 0
}

// Session returns a nonzero fence for an authorized capture. Passing this in
// Frame.Session prevents delayed deliveries from crossing recording sessions.
func (r *Recorder) Session(id string, private bool) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.permitted(id, private) {
		return 0
	}
	return r.sessions[id].id
}

func (s *session) stop(reason string) {
	if !s.stopped {
		if s.terminal != nil {
			s.terminal.At, s.terminal.Kind = time.Now().UnixMilli(), reason
		}
		s.stopped = true
		close(s.q)
	}
}

func (f Frame) size() int {
	return 2*len(f.Tokens) + len(f.Payload) + len(f.From) + len(f.To) + len(f.Op) + len(f.Kind) + len(f.ID) + len(f.Root) + len(f.Task) +
		len(f.Config) + len(f.Policy) + len(f.Build) + len(f.State) + len(f.Call) + len(f.ReplyTo) + len(f.AgentSwarm) + len(f.Origin)
}

// Capture takes ownership of the immutable frame. Never stall the caller
// under a swarm lock. If the queue is exhausted, seal an explicitly incomplete
// prefix rather than continuing with holes in the conversation.
func (r *Recorder) Capture(id string, f Frame) {
	r.TryCapture(id, f)
}

// TryCapture reports admission to the current session's writer queue.
// A durable checkpoint still requires reading or verifying the recording.
func (r *Recorder) TryCapture(id string, f Frame) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if f.Op == "recording_start" || f.Op == "recording_stop" {
		return false
	}
	// The standalone agent source is never part of a swarm transcript,
	// even when the swarm independently permits local private turns.
	agent := f.Op == "ada_agent" || f.Op == "ada_stream"
	if (id == recordpolicy.AdaAgents) != agent {
		return false
	}
	checkpoint := f.Op == "recording_state"
	private := f.Op == "nex_fari" || agent
	if !r.permitted(id, private) && !(checkpoint && r.permitted(id, true)) {
		return false
	}
	s := r.sessions[id]
	if f.Session != 0 && s.id != f.Session {
		return false
	}
	n := f.size()
	if n <= maxPending-s.pending && len(f.Tokens) <= 65536 {
		select {
		case s.q <- f:
			s.pending += n
			return true
		default:
		}
	}
	s.failed = true
	s.stop("overflow")
	return false
}

func (r *Recorder) write(id string, s *session, l *logFile, a cipher.AEAD) {
	flags := byte(0)
	for f := range s.q {
		r.mu.Lock()
		s.pending -= f.size()
		r.mu.Unlock()
		record, err := l.encode(a, f)
		if err == nil {
			r.disk.Lock()
			err = l.append(a, record)
			r.disk.Unlock()
		}
		if err != nil {
			flags = failed
			if errors.Is(err, ErrFull) {
				flags = full
			}
			break
		}
	}
	r.mu.Lock()
	s.stop("write failed")
	if s.failed {
		flags |= failed
	}
	r.mu.Unlock()
	r.disk.Lock()
	// Seal stop time after all deliveries accepted before revocation, even
	// when the operator has already disabled both capture scopes.
	if flags == 0 && s.terminal != nil {
		rec, err := l.encode(a, *s.terminal)
		if err == nil {
			err = l.append(a, rec)
		}
		if errors.Is(err, ErrFull) {
			flags = full
		} else if err != nil {
			flags = failed
		}
	}
	l.header.Flags = flags
	if l.save(a) == nil {
		_ = l.f.Sync()
	}
	_ = l.f.Close()
	r.mu.Lock()
	delete(r.sessions, id)
	r.mu.Unlock()
	r.disk.Unlock()
	close(s.done)
}

func (r *Recorder) Stop(id string) {
	r.StopWithReason(id, "operator")
}

func (r *Recorder) StopWithReason(id, reason string) {
	r.control.Lock()
	defer r.control.Unlock()
	r.mu.Lock()
	s := r.sessions[id]
	if s != nil {
		s.stop(reason)
	}
	r.mu.Unlock()
	if s != nil {
		<-s.done
	}
}

func (r *Recorder) Close() {
	r.control.Lock()
	defer r.control.Unlock()
	r.closed = true
	r.mu.Lock()
	var draining []*session
	for _, s := range r.sessions {
		s.stop("shutdown")
		draining = append(draining, s)
	}
	r.mu.Unlock()
	for _, s := range draining {
		<-s.done
	}
}

func (r *Recorder) Status(id string) (Status, error) {
	r.control.Lock()
	defer r.control.Unlock()
	r.disk.Lock()
	defer r.disk.Unlock()
	l, err := r.open(id, nil, false)
	if errors.Is(err, os.ErrNotExist) {
		return Status{}, nil
	}
	if err != nil {
		return Status{}, err
	}
	defer l.f.Close()
	h := l.header
	r.mu.Lock()
	s := r.sessions[id]
	active := s != nil && !s.stopped
	incomplete := s != nil && s.failed || s == nil && h.Flags&writing != 0
	r.mu.Unlock()
	return Status{Exists: true, Active: active, Full: h.Flags&full != 0, Failed: incomplete || h.Flags&failed != 0, Salt: bytes.Clone(h.Salt[:]), Count: int(h.Count)}, nil
}

// Read authenticates the key on every page, even for an active writer.
// after is the number of frames already received.
func (r *Recorder) Read(id string, key []byte, after int) ([]Frame, bool, error) {
	r.control.Lock()
	defer r.control.Unlock()
	r.disk.Lock()
	defer r.disk.Unlock()
	a, err := keyCipher(key)
	if err != nil {
		return nil, false, err
	}
	l, err := r.open(id, a, false)
	if err != nil {
		return nil, false, err
	}
	defer l.f.Close()
	return l.page(a, after)
}

// Verify validates a consistent snapshot from genesis through the sealed
// chain tip. No unverified digest or prefix count is returned on failure.
func (r *Recorder) Verify(id string, key []byte) (count int, root string, err error) {
	r.control.Lock()
	defer r.control.Unlock()
	r.disk.Lock()
	defer r.disk.Unlock()
	a, err := keyCipher(key)
	if err != nil {
		return 0, "", err
	}
	l, err := r.open(id, a, false)
	if err != nil {
		return 0, "", err
	}
	defer l.f.Close()
	if err := l.verify(a); err != nil {
		return 0, "", err
	}
	return int(l.header.Count), hex.EncodeToString(l.tip[:]), nil
}

func (r *Recorder) Delete(id string, key []byte) error {
	r.control.Lock()
	defer r.control.Unlock()
	r.mu.Lock()
	s := r.sessions[id]
	r.mu.Unlock()
	if s != nil {
		return ErrActive
	}
	a, err := keyCipher(key)
	if err != nil {
		return err
	}
	l, err := r.open(id, a, true)
	if err != nil {
		return err
	}
	defer l.f.Close()
	return r.unlink(id, l.f)
}
