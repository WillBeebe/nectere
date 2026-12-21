// Package farirecord keeps opt-in, encrypted transcripts of Fari deliveries.
// Callers supply a per-recording key. No key is written to the data directory.
package farirecord

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/recordpolicy"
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
	maxSessions      = 8
	maxFrames        = 32768
	maxBytes         = 32 << 20
	maxPending       = 4 << 20
	pageFrames       = 128
	pageBytes        = 1 << 20
	writeBatchFrames = 16
)

type idLock struct {
	control sync.Mutex   // serialize Start, StopWithReason, and Delete for one id
	disk    sync.RWMutex // RLock for readers/status/verify snapshots; Lock for writer commits and start/delete mutations
	refs    int          // guarded by Recorder.mu
}

type watcher struct {
	ch      chan struct{}
	waiters int // guarded by Recorder.mu
}

// Lock ordering: life -> idLock.control -> idLock.disk -> mu.
// Never acquire two different idLocks concurrently.
type Recorder struct {
	dir                   string
	life                  sync.RWMutex // RLock during Start/Stop; Lock in Close to drain in-flight Start/Stop
	mu                    sync.Mutex   // queue, sessions, writers, closed, starting, locks, watchers only; never held across disk or encoding
	closed                bool
	starting              int
	next                  uint64
	sessions              map[string]*session
	writers               map[*session]struct{} // live writers from start until releaseLocked + delete before close(s.done)
	locks                 map[string]*idLock
	watchers              map[string]*watcher
	allow                 func(string, bool) bool
	onBeforeWriterRelease func(id string) // test hooks; nil outside tests
	onCloseLocked         func()
	onCloseBeforeDrain    func()
	onStopBeforeWait      func(id string)
}

type session struct {
	name      string
	terminal  *Frame
	id        uint64
	q         chan Frame
	done      chan struct{}
	pending   int
	committed int
	stopped   bool
	failed    bool
}

func New(dir string) *Recorder {
	return &Recorder{
		dir:      dir,
		sessions: make(map[string]*session),
		writers:  make(map[*session]struct{}),
		locks:    make(map[string]*idLock),
		watchers: make(map[string]*watcher),
	}
}

func (r *Recorder) acquire(id string) *idLock {
	r.mu.Lock()
	if r.locks == nil {
		r.locks = make(map[string]*idLock)
	}
	lk := r.locks[id]
	if lk == nil {
		lk = &idLock{}
		r.locks[id] = lk
	}
	lk.refs++
	r.mu.Unlock()
	return lk
}

func (r *Recorder) releaseLocked(id string, lk *idLock) {
	lk.refs--
	if lk.refs == 0 && r.locks[id] == lk {
		delete(r.locks, id)
	}
}

func (r *Recorder) release(id string, lk *idLock) {
	r.mu.Lock()
	r.releaseLocked(id, lk)
	r.mu.Unlock()
}

func (r *Recorder) notifyLocked(id string) {
	if w := r.watchers[id]; w != nil {
		close(w.ch)
		delete(r.watchers, id)
	}
}

func (r *Recorder) notifyAllLocked() {
	for id, w := range r.watchers {
		close(w.ch)
		delete(r.watchers, id)
	}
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
	if id == "" || len(salt) != 16 {
		return ErrUnavailable
	}
	r.life.RLock()
	defer r.life.RUnlock()
	r.mu.Lock()
	closed := r.closed
	r.mu.Unlock()
	if closed {
		return ErrUnavailable
	}
	a, err := keyCipher(key)
	if err != nil {
		return err
	}
	lk := r.acquire(id)
	defer r.release(id, lk)
	lk.control.Lock()
	defer lk.control.Unlock()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ErrUnavailable
	}
	if r.sessions[id] != nil {
		r.mu.Unlock()
		return ErrActive
	}
	if len(r.sessions)+r.starting >= maxSessions {
		r.mu.Unlock()
		return ErrFull
	}
	r.starting++
	r.mu.Unlock()
	reserved := true
	defer func() {
		if reserved {
			r.mu.Lock()
			r.starting--
			r.mu.Unlock()
		}
	}()
	log, err := r.startLogLocked(id, lk, a, salt, context)
	if err != nil {
		return err
	}
	s := &session{name: id, q: make(chan Frame, 512), done: make(chan struct{}), committed: int(log.header.Count)}
	if context != nil {
		s.terminal = &Frame{Op: "recording_stop"}
	}
	r.mu.Lock()
	r.starting--
	reserved = false
	if r.closed {
		r.mu.Unlock()
		if s.terminal != nil {
			s.terminal.At, s.terminal.Kind = time.Now().UnixMilli(), "shutdown"
		}
		finalizeLogLocked(log, a, 0, s.terminal)
		lk.disk.Unlock()
		return ErrUnavailable
	}
	r.next++
	s.id = r.next
	lk.refs++ // transferred to r.write
	if r.writers == nil {
		r.writers = make(map[*session]struct{})
	}
	r.sessions[id] = s
	r.writers[s] = struct{}{}
	r.notifyLocked(id)
	r.mu.Unlock()
	lk.disk.Unlock()
	go r.write(id, s, log, a, lk)
	return nil
}

// IsActive reports whether id currently has an unstopped recording session.
// It inspects r.mu only and never touches disk or per-ID control locks.
func (r *Recorder) IsActive(id string) bool {
	r.mu.Lock()
	s := r.sessions[id]
	active := s != nil && !s.stopped
	r.mu.Unlock()
	return active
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

func (s *session) stop(reason string) bool {
	if s.stopped {
		return false
	}
	if s.terminal != nil {
		s.terminal.At, s.terminal.Kind = time.Now().UnixMilli(), reason
	}
	s.stopped = true
	close(s.q)
	return true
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
	if s.stop("overflow") {
		r.notifyLocked(id)
	}
	return false
}

func finalizeLogLocked(l *logFile, a cipher.AEAD, flags byte, terminal *Frame) {
	if flags == 0 && terminal != nil {
		rec, err := l.encode(a, *terminal)
		if err == nil {
			err = l.appendNoSave(rec)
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
}

func (r *Recorder) write(id string, s *session, l *logFile, a cipher.AEAD, lk *idLock) {
	// Release the per-ID lock ref and remove the writer from r.writers strictly
	// before closing s.done so completion observers (Stop/Close) never observe
	// s.done closed while lk remains in r.locks. lk.disk is always unlocked first.
	defer func() {
		if r.onBeforeWriterRelease != nil {
			r.onBeforeWriterRelease(id)
		}
		r.mu.Lock()
		r.releaseLocked(id, lk)
		delete(r.writers, s)
		r.mu.Unlock()
		close(s.done)
	}()
	flags := byte(0)
	var batch [writeBatchFrames - 1]Frame
	for {
		first, ok := <-s.q
		if !ok {
			break
		}
		r.mu.Lock()
		s.pending -= first.size()
		r.mu.Unlock()
		firstRec, err := l.encode(a, first)
		first = Frame{}
		if err != nil {
			flags = failed
			break
		}
		lk.disk.Lock()
		// Drain up to writeBatchFrames-1 additional immediately ready frames
		// after acquiring lk.disk so a stalled disk cannot drain ahead of s.q's
		// backpressure cap, while coalescing l.save(a) once per batch.
		n := 0
		drainedBytes := 0
	drain:
		for n < len(batch) {
			select {
			case f, ok := <-s.q:
				if !ok {
					break drain
				}
				batch[n] = f
				drainedBytes += f.size()
				n++
			default:
				break drain
			}
		}
		if drainedBytes > 0 {
			r.mu.Lock()
			s.pending -= drainedBytes
			r.mu.Unlock()
		}
		startCount := l.header.Count
		err = l.appendNoSave(firstRec)
		firstRec = record{}
		for i := 0; i < n && err == nil; i++ {
			var rec record
			rec, err = l.encode(a, batch[i])
			if err == nil {
				err = l.appendNoSave(rec)
			}
		}
		clear(batch[:n])
		if l.header.Count > startCount {
			if saveErr := l.save(a); saveErr != nil {
				err = saveErr
			} else {
				r.mu.Lock()
				s.committed = int(l.header.Count)
				r.notifyLocked(id)
				r.mu.Unlock()
			}
		}
		lk.disk.Unlock()
		if err != nil {
			flags = failed
			if errors.Is(err, ErrFull) {
				flags = full
			}
			break
		}
	}
	r.mu.Lock()
	if s.stop("write failed") {
		r.notifyLocked(id)
	}
	if s.failed {
		flags |= failed
	}
	r.mu.Unlock()
	lk.disk.Lock()
	// Seal stop time after all deliveries accepted before revocation, even
	// when the operator has already disabled both capture scopes.
	finalizeLogLocked(l, a, flags, s.terminal)
	r.mu.Lock()
	s.committed = int(l.header.Count)
	delete(r.sessions, id)
	r.notifyLocked(id)
	r.mu.Unlock()
	lk.disk.Unlock()
}

func (r *Recorder) Stop(id string) {
	r.StopWithReason(id, "operator")
}

func (r *Recorder) writersForIDLocked(id string, active *session) []*session {
	var wait []*session
	foundActive := false
	for s := range r.writers {
		if s.name == id {
			wait = append(wait, s)
			if s == active {
				foundActive = true
			}
		}
	}
	if active != nil && !foundActive {
		wait = append(wait, active)
	}
	return wait
}

func (r *Recorder) StopWithReason(id, reason string) {
	// Hold life.RLock before checking r.closed so Close waits for any Stop that
	// acquired lk before closing to release lk, while a Stop arriving after Close
	// sets r.closed waits on matching r.writers without acquiring lk.
	r.life.RLock()
	defer r.life.RUnlock()
	r.mu.Lock()
	if r.closed {
		wait := r.writersForIDLocked(id, r.sessions[id])
		r.mu.Unlock()
		if len(wait) > 0 {
			if r.onStopBeforeWait != nil {
				r.onStopBeforeWait(id)
			}
			for _, s := range wait {
				<-s.done
			}
		}
		return
	}
	r.mu.Unlock()

	lk := r.acquire(id)
	defer r.release(id, lk)
	lk.control.Lock()
	defer lk.control.Unlock()
	r.mu.Lock()
	s := r.sessions[id]
	if s != nil && s.stop(reason) {
		r.notifyLocked(id)
	}
	// Collect all matching r.writers (including any exiting writer already past
	// delete(r.sessions, id) or prior generation still releasing lk before
	// close(s.done)). Waiting under lk.control/life.RLock is deadlock-free
	// because write never acquires lk.control or r.life.
	wait := r.writersForIDLocked(id, s)
	r.mu.Unlock()
	if len(wait) > 0 {
		if r.onStopBeforeWait != nil {
			r.onStopBeforeWait(id)
		}
		for _, w := range wait {
			<-w.done
		}
	}
}

func (r *Recorder) Close() {
	r.mu.Lock()
	r.closed = true
	for _, s := range r.sessions {
		s.stop("shutdown")
	}
	r.notifyAllLocked()
	r.mu.Unlock()
	if r.onCloseLocked != nil {
		r.onCloseLocked()
	}

	// life.Lock drains in-flight Start (before publish) and Stop (that acquired
	// lk before r.closed became visible). Reading r.writers under r.mu captures any
	// writer already past delete(r.sessions, id) that has not yet released lk.
	r.life.Lock()
	r.mu.Lock()
	for _, s := range r.sessions {
		s.stop("shutdown")
	}
	draining := make([]*session, 0, len(r.writers))
	for s := range r.writers {
		draining = append(draining, s)
	}
	r.notifyAllLocked()
	r.mu.Unlock()
	r.life.Unlock()

	if r.onCloseBeforeDrain != nil {
		r.onCloseBeforeDrain()
	}
	for _, s := range draining {
		<-s.done
	}
}

// WaitChange waits with no locks held until id's committed frame count differs
// from afterCount, the active session stops/closes, or ctx is done. It returns
// true when woken by a state change and false when ctx ended first.
func (r *Recorder) WaitChange(ctx context.Context, id string, afterCount int) bool {
	if ctx.Err() != nil {
		return false
	}
	r.mu.Lock()
	s := r.sessions[id]
	if r.closed || s == nil || s.stopped || afterCount < 0 || s.committed != afterCount {
		r.mu.Unlock()
		return true
	}
	if r.watchers == nil {
		r.watchers = make(map[string]*watcher)
	}
	w := r.watchers[id]
	if w == nil {
		w = &watcher{ch: make(chan struct{})}
		r.watchers[id] = w
	}
	ch := w.ch
	w.waiters++
	r.mu.Unlock()

	defer func() {
		r.mu.Lock()
		w.waiters--
		if w.waiters == 0 && r.watchers[id] == w {
			delete(r.watchers, id)
		}
		r.mu.Unlock()
	}()

	select {
	case <-ch:
		return true
	case <-ctx.Done():
		select {
		case <-ch:
			return true
		default:
			return false
		}
	}
}

func (r *Recorder) statusForHeader(id string, h header) Status {
	r.mu.Lock()
	s := r.sessions[id]
	active := s != nil && !s.stopped
	incomplete := s != nil && s.failed || s == nil && h.Flags&writing != 0
	r.mu.Unlock()
	return Status{
		Exists: true,
		Active: active,
		Full:   h.Flags&full != 0,
		Failed: incomplete || h.Flags&failed != 0,
		Salt:   bytes.Clone(h.Salt[:]),
		Count:  int(h.Count),
	}
}

func (r *Recorder) Status(id string) (Status, error) {
	lk := r.acquire(id)
	defer r.release(id, lk)
	lk.disk.RLock()
	l, err := r.open(id, nil, false)
	if err != nil {
		lk.disk.RUnlock()
		if errors.Is(err, os.ErrNotExist) {
			return Status{}, nil
		}
		return Status{}, err
	}
	st := r.statusForHeader(id, l.header)
	lk.disk.RUnlock()
	_ = l.f.Close()
	return st, nil
}

// Read authenticates the key on every page, even for an active writer.
// after is the number of frames already received.
func (r *Recorder) Read(id string, key []byte, after int) ([]Frame, bool, error) {
	frames, more, _, err := r.ReadWithStatus(id, key, after, 0)
	return frames, more, err
}

// ReadWithStatus opens and authenticates id once, returning up to limit frames
// after `after` (0 defaults to pageFrames, clamped to 1..pageFrames) alongside
// a status snapshot taken from the same authenticated header.
func (r *Recorder) ReadWithStatus(id string, key []byte, after, limit int) ([]Frame, bool, Status, error) {
	a, err := keyCipher(key)
	if err != nil {
		return nil, false, Status{}, err
	}
	lk := r.acquire(id)
	defer r.release(id, lk)
	lk.disk.RLock()
	l, err := r.open(id, a, false)
	if err != nil {
		lk.disk.RUnlock()
		return nil, false, Status{}, err
	}
	st := r.statusForHeader(id, l.header)
	var batch pageBatch
	count := int(l.header.Count)
	if after < 0 || after > count {
		err = ErrLocked
	} else if after < count {
		batch, err = l.readBatch(a, after, limit, true)
	}
	lk.disk.RUnlock()
	_ = l.f.Close()
	if err != nil {
		return nil, false, Status{}, err
	}
	if batch.n == 0 {
		return nil, false, st, nil
	}
	frames, more, err := l.decodePageBatch(a, batch)
	if err != nil {
		return nil, false, Status{}, err
	}
	return frames, more, st, nil
}

// Verify validates a consistent snapshot from genesis through the sealed
// chain tip without holding the control or disk write lock, reading and
// re-checking inode/append-only consistency in batches of 64 frames so active
// writes, reads, and IsActive checks never stall.
func (r *Recorder) Verify(id string, key []byte) (count int, root string, err error) {
	a, err := keyCipher(key)
	if err != nil {
		return 0, "", err
	}
	lk := r.acquire(id)
	defer r.release(id, lk)
	lk.disk.RLock()
	l, err := r.open(id, a, false)
	if err != nil {
		lk.disk.RUnlock()
		return 0, "", err
	}
	snap, tip := l.header, l.tip
	total := int(snap.Count)
	var batch pageBatch
	if total > 0 {
		batch, err = l.readBatch(a, 0, verifyBatchFrames, false)
	}
	lk.disk.RUnlock()
	defer l.f.Close()
	if err != nil {
		return 0, "", ErrLocked
	}
	if total == 0 {
		if tip != [32]byte{} {
			return 0, "", ErrLocked
		}
		return 0, hex.EncodeToString(tip[:]), nil
	}
	buf := getJSONBuf()
	defer putJSONBuf(buf)
	h := sha256.New()
	var parent [32]byte
	var reuseTokens []uint16
	defer func() { clear(reuseTokens[:cap(reuseTokens)]) }()
	after := 0
	for {
		parent, reuseTokens, err = l.verifyBatch(a, h, buf, batch, parent, reuseTokens)
		if err != nil {
			return 0, "", ErrLocked
		}
		after += batch.n
		if after >= total {
			break
		}
		lk.disk.RLock()
		err = l.checkSnapshot(a, snap)
		if err == nil {
			batch, err = l.readBatch(a, after, verifyBatchFrames, false)
		}
		lk.disk.RUnlock()
		if err != nil {
			return 0, "", ErrLocked
		}
	}
	if parent != tip {
		return 0, "", ErrLocked
	}
	return total, hex.EncodeToString(tip[:]), nil
}

func (r *Recorder) Delete(id string, key []byte) error {
	lk := r.acquire(id)
	defer r.release(id, lk)
	lk.control.Lock()
	defer lk.control.Unlock()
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
	lk.disk.Lock()
	defer lk.disk.Unlock()
	l, err := r.open(id, a, true)
	if err != nil {
		return err
	}
	defer l.f.Close()
	err = r.unlink(id, l.f)
	if err == nil {
		r.mu.Lock()
		r.notifyLocked(id)
		r.mu.Unlock()
	}
	return err
}
