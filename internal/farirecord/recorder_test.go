package farirecord

import (
	"bytes"
	"context"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func recording(t *testing.T) (*Recorder, []byte, []byte) {
	t.Helper()
	r := New(t.TempDir())
	t.Cleanup(r.Close)
	key, salt := make([]byte, 32), make([]byte, 16)
	rand.Read(key)
	rand.Read(salt)
	return r, key, salt
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestEncryptedReplay(t *testing.T) {
	r, key, salt := recording(t)
	const id = "../not-a-filename"
	f := Frame{At: 1234, From: "coordinator", To: "builder", Kind: "say", Op: "task_dispatch", Task: "private assignment", ID: "id", Root: "root", Payload: `{"secret":"sample only"}`, Tokens: []uint16{0, 1, 4096, 65535, 100}}
	r.Capture(id, f)
	st, err := r.Status(id)
	must(t, err)
	if st.Exists || r.Enabled(id) {
		t.Fatal("recording without opt-in")
	}
	dir := filepath.Join(r.dir, privateDir)
	if _, err = os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("read-only operations created storage")
	}
	must(t, r.Start(id, key, salt))
	if !r.Enabled(id) || r.PrivateEnabled(id) {
		t.Fatal("unexpected initial permissions")
	}
	if err := r.Start(id, key, salt); !errors.Is(err, ErrActive) {
		t.Fatal(err)
	}
	if err := r.Delete(id, key); !errors.Is(err, ErrActive) {
		t.Fatal(err)
	}
	wrong := bytes.Repeat([]byte{4}, 32)
	if _, _, err := r.Read(id, wrong, 0); !errors.Is(err, ErrLocked) {
		t.Fatalf("unlocked an active empty recording: %v", err)
	}
	r.Capture(id, f)
	r.Capture(id, Frame{Op: "nex_fari", Payload: "private conversation"})
	r.Stop(id)
	r.Capture(id, Frame{Payload: "after stop"})
	if r.Enabled(id) {
		t.Fatal("still accepting frames")
	}
	r.Close()

	path := filepath.Join(dir, name(id))
	for file, mode := range map[string]os.FileMode{dir: 0700, path: 0600} {
		info, err := os.Stat(file)
		must(t, err)
		if info.Mode().Perm() != mode {
			t.Fatalf("mode %v, want %v", info.Mode(), mode)
		}
	}
	data, err := os.ReadFile(path)
	must(t, err)
	for _, plain := range [][]byte{key, []byte(f.Task), []byte(f.Payload), []byte(f.From), []byte("[0,1,4096,65535,100]")} {
		if bytes.Contains(data, plain) {
			t.Fatal("plaintext content on disk")
		}
	}

	next := New(r.dir)
	defer next.Close()
	st, err = next.Status(id)
	must(t, err)
	if !st.Exists || st.Active || st.Failed || st.Count != 1 || !bytes.Equal(st.Salt, salt) {
		t.Fatal(st)
	}
	if err := next.Start(id, key, make([]byte, 16)); !errors.Is(err, ErrLocked) {
		t.Fatal(err)
	}
	if err := next.Start(id, wrong, salt); !errors.Is(err, ErrLocked) {
		t.Fatal(err)
	}
	if err := next.Delete(id, wrong); !errors.Is(err, ErrLocked) {
		t.Fatal(err)
	}
	must(t, next.Start(id, key, salt))
	next.Capture(id, f)
	next.Stop(id)
	page, more, err := next.Read(id, key, 0)
	must(t, err)
	if more || len(page) != 2 {
		t.Fatal("expected both attempts")
	}
	for _, got := range page {
		got.Sequence, got.Previous, got.Hash = 0, "", ""
		if !reflect.DeepEqual(got, f) {
			t.Fatal("delivery changed across restart")
		}
	}
	if _, _, err := next.Read(id, key, 3); !errors.Is(err, ErrLocked) {
		t.Fatal(err)
	}
	must(t, next.Delete(id, key))
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("file remains after deletion")
	}
}

func TestContextAndChain(t *testing.T) {
	r, key, salt := recording(t)
	const id = "test"
	r.SetPolicy(func(_ string, private bool) bool { return private })
	context := Frame{At: 123, Build: "1.16", Policy: "test-digest", Config: "test policy", State: `{"status":"active"}`}
	must(t, r.StartWithContext(id, key, salt, context))
	r.Capture(id, Frame{At: 124, Op: "task_dispatch"}) // denied
	r.Capture(id, Frame{At: 125, Op: "nex_fari", Tokens: []uint16{3, 5, 8}})
	r.Capture(id, Frame{At: 126, Op: "recording_state", State: `{"status":"completed"}`})
	r.Stop(id)
	n, root, err := r.Verify(id, key)
	must(t, err)
	if n != 4 {
		t.Fatalf("expected context, private turn and two checkpoints, got %d", n)
	}
	context.Policy = "new policy"
	must(t, r.StartWithContext(id, key, salt, context))
	r.Stop(id)
	page, more, err := r.Read(id, key, 0)
	must(t, err)
	if more || len(page) != 6 || page[3].Op != "recording_stop" || page[5].Kind != "operator" || page[0].Op != "recording_start" || page[0].Config != "test policy" || page[1].Op != "nex_fari" ||
		page[2].State == "" || page[3].Hash != root || page[4].Previous != root || page[4].Policy != context.Policy {
		t.Fatal("chain discontinuity")
	}
	prev := strings.Repeat("0", 64)
	swarm := sha256.Sum256([]byte(id))
	for i, f := range page {
		if f.Sequence != i+1 || f.Previous != prev {
			t.Fatalf("wrong parent at %d", i+1)
		}
		wanted := f.Hash
		f.Hash = ""
		raw, err := json.Marshal(f)
		must(t, err)
		hash := sha256.Sum256(append(append([]byte("nectere/fari-record/v1\n"), swarm[:]...), raw...))
		prev = hex.EncodeToString(hash[:])
		if prev != wanted {
			t.Fatalf("digest mismatch at %d", i+1)
		}
	}
	n, root, err = r.Verify(id, key)
	must(t, err)
	if n != len(page) || root != prev {
		t.Fatal("unexpected final anchor")
	}

	// A correctly authenticated header with the wrong chain tip cannot
	// attest to the contents, even when all individual records are valid.
	a, err := keyCipher(key)
	must(t, err)
	l, err := r.open(id, a, true)
	must(t, err)
	l.tip[0] ^= 1
	must(t, l.save(a))
	must(t, l.f.Close())
	if n, root, err := r.Verify(id, key); n != 0 || root != "" || !errors.Is(err, ErrLocked) {
		t.Fatalf("verified inconsistent tip: %v", err)
	}
	if _, _, err := r.Read(id, key, 0); !errors.Is(err, ErrLocked) {
		t.Fatalf("read inconsistent tip: %v", err)
	}
}

func TestRecordingPolicyAndPaging(t *testing.T) {
	r, key, salt := recording(t)
	const id = "allowed"
	var private atomic.Bool
	r.SetPolicy(func(s string, p bool) bool { return s == id && (!p || private.Load()) })
	must(t, r.Start(id, key, salt))
	must(t, r.Start("other", key, salt))
	private.Store(true)
	if !r.PrivateEnabled(id) || r.PrivateEnabled("other") || r.Enabled("other") {
		t.Fatal("cross-swarm permission")
	}
	r.Capture("other", Frame{Op: "task_create"})
	r.Capture(id, Frame{Op: "nex_fari", Kind: "cancel", Tokens: []uint16{}})
	private.Store(false)
	r.Capture(id, Frame{Op: "nex_fari", Payload: "after denial"})
	for i := 1; i <= pageFrames+7; i++ {
		r.Capture(id, Frame{At: int64(i), Op: "work_report"})
	}
	r.Close()
	other, err := r.Status("other")
	must(t, err)
	if other.Count != 0 {
		t.Fatal(other)
	}
	var all []Frame
	for {
		page, more, err := r.Read(id, key, len(all))
		must(t, err)
		if len(page) > pageFrames || more && len(page) == 0 {
			t.Fatalf("unexpected page %d", len(page))
		}
		all = append(all, page...)
		if !more {
			break
		}
	}
	if len(all) != pageFrames+8 || all[0].Kind != "cancel" || all[0].Tokens == nil {
		t.Fatal("lost a terminal turn or recorded unauthorized frames")
	}
	for i, f := range all {
		if f.At != int64(i) {
			t.Fatalf("wrong order at %d", i)
		}
	}
}

func TestRecordingIntegrity(t *testing.T) {
	r, key, salt := recording(t)
	const id = "test"
	must(t, r.Start(id, key, salt))
	r.Capture(id, Frame{Payload: "one"})
	r.Capture(id, Frame{Payload: "two"})
	r.Stop(id)
	dir := filepath.Join(r.dir, privateDir)
	path := filepath.Join(dir, name(id))
	raw, err := os.ReadFile(path)
	must(t, err)
	must(t, os.WriteFile(filepath.Join(dir, name("elsewhere")), raw, 0600))
	if _, _, err := r.Read("elsewhere", key, 0); !errors.Is(err, ErrLocked) {
		t.Fatalf("copied log authenticated under another swarm: %v", err)
	}
	for _, bad := range []int{5, headerBytes, onDiskHeader + 3, dataStart, len(raw) - 1} {
		b := bytes.Clone(raw)
		b[bad] ^= 1
		must(t, os.WriteFile(path, b, 0600))
		if page, _, err := r.Read(id, key, 0); !errors.Is(err, ErrLocked) || len(page) > 0 {
			t.Fatalf("returned damaged page at byte %d", bad)
		}
		if err := r.Start(id, key, salt); !errors.Is(err, ErrLocked) {
			t.Fatalf("resumed damaged log at byte %d: %v", bad, err)
		}
	}
	mid := dataStart + (len(raw)-dataStart)/2
	swapped := bytes.Clone(raw)
	copy(swapped[dataStart:mid], raw[mid:])
	copy(swapped[mid:], raw[dataStart:mid])
	for _, bad := range [][]byte{swapped, raw[:mid]} {
		must(t, os.WriteFile(path, bad, 0600))
		if _, _, err := r.Read(id, key, 0); !errors.Is(err, ErrLocked) {
			t.Fatalf("reordered or truncated recording accepted: %v", err)
		}
	}
}

func TestRecordingFilesystem(t *testing.T) {
	r, key, salt := recording(t)
	dir := filepath.Join(r.dir, privateDir)
	must(t, os.Symlink(t.TempDir(), dir))
	if err := r.Start("s", key, salt); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	must(t, os.Remove(dir))
	must(t, r.Start("s", key, salt))
	defer r.Stop("s")
	if err := New(r.dir).Start("s", key, salt); !errors.Is(err, ErrActive) {
		t.Fatal("another writer opened file", err)
	}
	r.Stop("s")
	src := filepath.Join(dir, name("s"))
	alias := filepath.Join(dir, name("alias"))
	must(t, os.Symlink(src, alias))
	if _, err := r.Status("alias"); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	must(t, os.Remove(alias))
	must(t, os.Link(src, alias))
	if _, err := r.Status("s"); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	must(t, os.Remove(alias))
	must(t, os.Chmod(src, 0644))
	if _, err := r.Status("s"); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
}

func TestRecordingOverload(t *testing.T) {
	r, key, salt := recording(t)
	must(t, r.Start("s", key, salt))
	r.Capture("s", Frame{Payload: "preserved"})
	// Hold all commits for "s". Capture and Enabled must not wait for disk access.
	lk := r.acquire("s")
	lk.disk.Lock()
	for i := range 600 {
		r.Capture("s", Frame{At: int64(i)})
	}
	enabled := r.Enabled("s")
	lk.disk.Unlock()
	r.release("s", lk)
	if enabled {
		t.Fatal("still enabled after queue overflow")
	}
	r.Stop("s")
	st, err := New(r.dir).Status("s")
	must(t, err)
	if st.Active || !st.Failed || st.Count == 0 || st.Count > 514 {
		t.Fatal(st)
	}
	page, _, err := r.Read("s", key, 0)
	must(t, err)
	if page[0].Payload != "preserved" {
		t.Fatal("lost prefix")
	}
	if err := r.Start("s", key, salt); !errors.Is(err, ErrFailed) {
		t.Fatal(err)
	}
}

func TestConcurrentCapture(t *testing.T) {
	r, key, salt := recording(t)
	must(t, r.Start("s", key, salt))
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			for i := range 50 {
				r.Capture("s", Frame{At: int64(i), Payload: strings.Repeat("a", 128)})
			}
		})
	}
	wg.Go(func() {
		for range 10 {
			if _, _, err := r.Read("s", key, 0); err != nil {
				t.Error(err)
			}
			if _, err := r.Status("s"); err != nil {
				t.Error(err)
			}
		}
	})
	wg.Wait()
	r.Stop("s")
	st, err := r.Status("s")
	must(t, err)
	if st.Count != 250 || st.Failed {
		t.Fatal(st)
	}
}

func TestAgentScopeIsolation(t *testing.T) {
	r, key, salt := recording(t)
	r.SetPolicy(func(id string, private bool) bool { return true })
	for _, id := range []string{"swm-example", "ada-agents"} {
		must(t, r.Start(id, key, salt))
		r.Capture(id, Frame{Op: "nex_fari", Payload: "worker"})
		for _, op := range []string{"ada_agent", "ada_stream"} {
			if r.TryCapture(id, Frame{Op: op, Payload: "agent"}) != (id == "ada-agents") {
				t.Fatalf("incorrect admission for %s in %s", op, id)
			}
		}
		r.Stop(id)
		frames, _, err := r.Read(id, key, 0)
		must(t, err)
		if id == "ada-agents" {
			if len(frames) != 2 || frames[0].Op != "ada_agent" || frames[1].Op != "ada_stream" {
				t.Fatal("wrong provenance on Ada agent observations")
			}
		} else if len(frames) != 1 || frames[0].Op != "nex_fari" {
			t.Fatal("swarm and gateway capture scopes overlapped")
		}
	}
	r.SetPolicy(func(_ string, private bool) bool { return !private })
	must(t, r.Start("ada-agents", key, salt))
	for _, op := range []string{"ada_agent", "ada_stream"} {
		if r.TryCapture("ada-agents", Frame{Op: op, Payload: "private turn"}) {
			t.Fatal("instruction permission included agent turns")
		}
	}
	r.Stop("ada-agents")
	frames, _, err := r.Read("ada-agents", key, 0)
	must(t, err)
	if len(frames) != 2 {
		t.Fatal("instruction permission included agent turns")
	}
}

type countingAEAD struct {
	cipher.AEAD
	opens atomic.Int64
}

func (c *countingAEAD) Open(dst, nonce, ciphertext, additionalData []byte) ([]byte, error) {
	c.opens.Add(1)
	return c.AEAD.Open(dst, nonce, ciphertext, additionalData)
}

func waitForCount(t *testing.T, r *Recorder, id string, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		st, err := r.Status(id)
		must(t, err)
		if st.Count >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s count >= %d (got %d)", id, want, st.Count)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestEmptyPollZeroDecrypt(t *testing.T) {
	r, key, salt := recording(t)
	const id = "empty-poll"
	must(t, r.Start(id, key, salt))
	r.Capture(id, Frame{At: 1, Op: "task_create", Payload: "one", Tokens: []uint16{1, 2}})
	r.Capture(id, Frame{At: 2, Op: "task_create", Payload: "two", Tokens: []uint16{3, 4}})
	r.Stop(id)

	a, err := keyCipher(key)
	must(t, err)
	l, err := r.open(id, a, false)
	must(t, err)
	defer l.f.Close()

	ca := &countingAEAD{AEAD: a}
	frames, more, err := l.page(ca, 2, 0)
	if err != nil || more || frames != nil || ca.opens.Load() != 0 {
		t.Fatalf("expected nil,false,nil with 0 decrypts; got len=%d more=%v err=%v opens=%d", len(frames), more, err, ca.opens.Load())
	}
	if _, _, err := l.page(ca, 3, 0); !errors.Is(err, ErrLocked) || ca.opens.Load() != 0 {
		t.Fatalf("expected ErrLocked with 0 decrypts for after>count; got err=%v opens=%d", err, ca.opens.Load())
	}
	allocs := testing.AllocsPerRun(50, func() {
		f, m, e := l.page(ca, 2, 0)
		if e != nil || m || f != nil {
			t.Fatalf("unexpected result: %d %v %v", len(f), m, e)
		}
	})
	if allocs != 0 || ca.opens.Load() != 0 {
		t.Fatalf("empty poll allocated %v or decrypted %d times", allocs, ca.opens.Load())
	}
	_ = l.f.Close()

	// Wrong key still fails header authentication even when after == count.
	wrong := bytes.Repeat([]byte{9}, 32)
	if _, _, _, err := r.ReadWithStatus(id, wrong, 2, 0); !errors.Is(err, ErrLocked) {
		t.Fatalf("wrong key unlocked empty poll: %v", err)
	}

	// Corrupt the last frame's ciphertext while leaving the header intact:
	// ReadWithStatus(after==count) must not read or decrypt frame 2, whereas
	// ReadWithStatus(after==count-1) must detect the corruption.
	path := filepath.Join(r.dir, privateDir, name(id))
	raw, err := os.ReadFile(path)
	must(t, err)
	raw[len(raw)-1] ^= 1
	must(t, os.WriteFile(path, raw, 0600))
	got, more, st, err := r.ReadWithStatus(id, key, 2, 0)
	if err != nil || more || got != nil || st.Count != 2 || !st.Exists || st.Active {
		t.Fatalf("empty poll touched damaged body: len=%d more=%v st=%+v err=%v", len(got), more, st, err)
	}
	if _, _, _, err := r.ReadWithStatus(id, key, 1, 0); !errors.Is(err, ErrLocked) {
		t.Fatalf("non-empty read missed damaged body: %v", err)
	}
}

func TestDigestMatchesJSONMarshalAndBufferClear(t *testing.T) {
	l := &logFile{swarm: sha256.Sum256([]byte("swm-digest"))}
	cases := []Frame{
		{},
		{Sequence: 1, Previous: strings.Repeat("0", 64), Tokens: nil},
		{Sequence: 2, Previous: strings.Repeat("a", 64), Tokens: []uint16{}},
		{
			Session: 99, Sequence: 3, Previous: strings.Repeat("b", 64), Hash: "ignored",
			At: 1700000000, From: "ada", To: "gateway", Op: "ada_agent", Kind: "part",
			ID: "id<1>&2", Root: "root>3", Task: "t", Payload: "<script>&\"'\\ \u2028\u2029",
			Tokens: []uint16{0, 1, 42, 65535}, Config: "cfg", Policy: "pol", Build: "1.0",
			State: `{"k":"v"}`, Call: "c", ReplyTo: "r", AgentSwarm: "sw", Origin: "west",
		},
	}
	for i, f := range cases {
		got := l.digest(f)
		plain := f
		plain.Hash = ""
		raw, err := json.Marshal(plain)
		must(t, err)
		want := sha256.Sum256(append(append([]byte("nectere/fari-record/v1\n"), l.swarm[:]...), raw...))
		if got != want {
			t.Fatalf("case %d digest mismatch: got %x want %x", i, got, want)
		}
	}

	h := header{Magic: [4]byte{'N', 'F', 'R', '1'}, Count: 42, Size: 12345, Flags: writing | full}
	rand.Read(h.Salt[:])
	rand.Read(h.ID[:])
	wantHdr, err := binary.Append(nil, binary.BigEndian, h)
	must(t, err)
	gotHdr := appendHeader(nil, h)
	if !bytes.Equal(gotHdr, wantHdr) || decodeHeader(gotHdr) != h {
		t.Fatal("header encode/decode mismatch")
	}

	b := bytes.Repeat([]byte{0x5a}, 64)
	sub := b[:16]
	p := &sub
	putReadBuf(p)
	for i, v := range b {
		if v != 0 {
			t.Fatalf("readBuf byte %d not cleared: %x", i, v)
		}
	}
	jbuf := new(bytes.Buffer)
	jbuf.WriteString("top-secret-plaintext-payload")
	backing := jbuf.Bytes()[:cap(jbuf.Bytes())]
	putJSONBuf(jbuf)
	for i, v := range backing {
		if v != 0 {
			t.Fatalf("jsonBuf byte %d not cleared: %x", i, v)
		}
	}
}

func TestPerIDLockIndependence(t *testing.T) {
	r, key, salt := recording(t)
	must(t, r.Start("a", key, salt))
	must(t, r.Start("b", key, salt))
	r.Capture("a", Frame{Payload: "a1"})
	waitForCount(t, r, "a", 1)

	lkA := r.acquire("a")
	lkA.control.Lock()
	lkA.disk.Lock()
	done := make(chan error, 1)
	go func() {
		if !r.IsActive("a") {
			done <- errors.New("IsActive(a) false")
			return
		}
		r.Capture("b", Frame{Payload: "b1"})
		for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			st, err := r.Status("b")
			if err != nil {
				done <- err
				return
			}
			if st.Count == 1 {
				break
			}
			if time.Now().After(deadline) {
				done <- errors.New("b stalled while a locked")
				return
			}
		}
		if _, _, _, err := r.ReadWithStatus("b", key, 0, 1); err != nil {
			done <- err
			return
		}
		if _, _, err := r.Verify("b", key); err != nil {
			done <- err
			return
		}
		r.Stop("b")
		if err := r.Start("b", key, salt); err != nil {
			done <- err
			return
		}
		done <- nil
	}()
	select {
	case err := <-done:
		must(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("operations on b or IsActive(a) blocked on a's per-ID locks")
	}
	lkA.disk.Unlock()
	lkA.control.Unlock()
	r.release("a", lkA)

	// Concurrent Start respects maxSessions (8) without global control lock.
	var wg sync.WaitGroup
	var okCount, fullCount atomic.Int32
	for i := range maxSessions + 2 {
		id := fmt.Sprintf("conc-%d", i)
		wg.Go(func() {
			err := r.Start(id, key, salt)
			if err == nil {
				okCount.Add(1)
			} else if errors.Is(err, ErrFull) {
				fullCount.Add(1)
			} else {
				t.Errorf("unexpected error for %s: %v", id, err)
			}
		})
	}
	wg.Wait()
	// a and b are already active, so at most maxSessions-2 of conc-* succeed.
	if okCount.Load() != maxSessions-2 || fullCount.Load() != 4 {
		t.Fatalf("unexpected concurrent Start counts: ok=%d full=%d", okCount.Load(), fullCount.Load())
	}
	r.Close()
	r.mu.Lock()
	leftLocks, leftWatchers := len(r.locks), len(r.watchers)
	r.mu.Unlock()
	if leftLocks != 0 || leftWatchers != 0 {
		t.Fatalf("leaked locks=%d watchers=%d", leftLocks, leftWatchers)
	}
}

func TestReadWithStatusAndLimit(t *testing.T) {
	r, key, salt := recording(t)
	const id = "rw-limit"
	must(t, r.Start(id, key, salt))
	for i := 1; i <= 5; i++ {
		r.Capture(id, Frame{At: int64(i), Payload: fmt.Sprintf("p%d", i), Tokens: []uint16{uint16(i)}})
	}
	waitForCount(t, r, id, 5)
	frames, more, st, err := r.ReadWithStatus(id, key, 0, 2)
	must(t, err)
	if len(frames) != 2 || !more || !st.Active || !st.Exists || st.Count != 5 || frames[0].Payload != "p1" || frames[1].Payload != "p2" {
		t.Fatalf("unexpected limit=2 result: len=%d more=%v st=%+v", len(frames), more, st)
	}
	frames, more, st, err = r.ReadWithStatus(id, key, 2, 1)
	must(t, err)
	if len(frames) != 1 || !more || frames[0].Sequence != 3 || frames[0].Payload != "p3" || st.Count != 5 {
		t.Fatalf("unexpected limit=1 result: %+v more=%v st=%+v", frames, more, st)
	}
	frames, more, st, err = r.ReadWithStatus(id, key, 0, -5)
	must(t, err)
	if len(frames) != 1 || !more || frames[0].Sequence != 1 {
		t.Fatalf("negative limit not clamped to 1: len=%d more=%v", len(frames), more)
	}
	r.Stop(id)
	frames, more, st, err = r.ReadWithStatus(id, key, 3, 9999)
	must(t, err)
	if len(frames) != 2 || more || st.Active || st.Count != 5 {
		t.Fatalf("unexpected tail after stop: len=%d more=%v st=%+v", len(frames), more, st)
	}
	if _, _, _, err := r.ReadWithStatus(id, key, -1, 1); !errors.Is(err, ErrLocked) {
		t.Fatalf("expected ErrLocked for negative after, got %v", err)
	}
	if _, _, _, err := r.ReadWithStatus(id, key, 6, 1); !errors.Is(err, ErrLocked) {
		t.Fatalf("expected ErrLocked for after>count, got %v", err)
	}
}

func TestVerifyDoesNotBlockAndBatches(t *testing.T) {
	r, key, salt := recording(t)
	const id = "verify-live"
	must(t, r.Start(id, key, salt))
	// Empty active recording verifies with zero tip.
	if n, root, err := r.Verify(id, key); err != nil || n != 0 || root != strings.Repeat("0", 64) {
		t.Fatalf("empty verify failed: n=%d root=%q err=%v", n, root, err)
	}

	// Queue 200 frames while briefly holding disk.Lock to exercise write batching
	// (up to 16 frames per header save) and >3 Verify batches of 64.
	lk := r.acquire(id)
	lk.disk.Lock()
	for i := 1; i <= 200; i++ {
		if !r.TryCapture(id, Frame{At: int64(i), Op: "nex_fari_pub", Payload: fmt.Sprintf("msg-%d", i), Tokens: []uint16{uint16(i), uint16(i + 1)}}) {
			t.Fatalf("capture %d rejected", i)
		}
	}
	lk.disk.Unlock()
	r.release(id, lk)
	waitForCount(t, r, id, 200)

	// Verify, ReadWithStatus, and Status must all proceed while RLock is held.
	lk = r.acquire(id)
	lk.disk.RLock()
	readDone := make(chan error, 1)
	go func() {
		if !r.IsActive(id) {
			readDone <- errors.New("not active")
			return
		}
		if _, _, err := r.Verify(id, key); err != nil {
			readDone <- err
			return
		}
		if _, _, _, err := r.ReadWithStatus(id, key, 190, 5); err != nil {
			readDone <- err
			return
		}
		readDone <- nil
	}()
	select {
	case err := <-readDone:
		must(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("Verify/ReadWithStatus blocked behind RLock")
	}
	lk.disk.RUnlock()
	r.release(id, lk)

	// Concurrent Verify, ReadWithStatus, IsActive, and active writes.
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 201; i <= 300; i++ {
			r.Capture(id, Frame{At: int64(i), Payload: fmt.Sprintf("live-%d", i), Tokens: []uint16{uint16(i)}})
			if i%20 == 0 {
				time.Sleep(time.Millisecond)
			}
		}
	})
	for range 2 {
		wg.Go(func() {
			for range 5 {
				n, root, err := r.Verify(id, key)
				if err != nil {
					t.Errorf("concurrent Verify failed: %v", err)
					return
				}
				if n < 200 || len(root) != 64 {
					t.Errorf("unexpected Verify snapshot: n=%d root=%q", n, root)
					return
				}
				if !r.IsActive(id) {
					t.Errorf("IsActive false during active Verify")
					return
				}
			}
		})
	}
	wg.Go(func() {
		for range 10 {
			if _, _, _, err := r.ReadWithStatus(id, key, 195, 4); err != nil {
				t.Errorf("concurrent ReadWithStatus failed: %v", err)
				return
			}
		}
	})
	wg.Wait()
	r.Stop(id)

	n, root, err := r.Verify(id, key)
	must(t, err)
	if n != 300 {
		t.Fatalf("expected 300 frames, got %d", n)
	}
	tail, more, st, err := r.ReadWithStatus(id, key, 299, 1)
	must(t, err)
	if more || st.Count != 300 || len(tail) != 1 || tail[0].Hash != root {
		t.Fatalf("final root mismatch: more=%v st=%+v len=%d", more, st, len(tail))
	}

	// checkSnapshot rejects an unlinked file (Nlink == 0) between Verify batches.
	a, err := keyCipher(key)
	must(t, err)
	l, err := r.open(id, a, false)
	must(t, err)
	defer l.f.Close()
	must(t, os.Remove(filepath.Join(r.dir, privateDir, name(id))))
	if err := l.checkSnapshot(a, l.header); !errors.Is(err, ErrLocked) {
		t.Fatalf("checkSnapshot accepted unlinked inode: %v", err)
	}
}

func TestWaitChangeWakeOnAppendStopCancel(t *testing.T) {
	r, key, salt := recording(t)
	const id = "wait-change"
	if !r.WaitChange(t.Context(), id, 0) {
		t.Fatal("missing session should return true immediately")
	}
	must(t, r.Start(id, key, salt))

	// Broadcast to two concurrent waiters on append, while holding zero locks.
	w1, w2 := make(chan bool, 1), make(chan bool, 1)
	go func() { w1 <- r.WaitChange(t.Context(), id, 0) }()
	go func() { w2 <- r.WaitChange(t.Context(), id, 0) }()
	deadline := time.Now().Add(time.Second)
	for {
		r.mu.Lock()
		n := 0
		if w := r.watchers[id]; w != nil {
			n = w.waiters
		}
		r.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("waiters did not register")
		}
		time.Sleep(2 * time.Millisecond)
	}
	// Locks remain free while waiters are parked.
	lk := r.acquire(id)
	if !lk.control.TryLock() {
		t.Fatal("WaitChange held control lock")
	}
	lk.control.Unlock()
	if !lk.disk.TryLock() {
		t.Fatal("WaitChange held disk lock")
	}
	lk.disk.Unlock()
	r.release(id, lk)

	r.Capture(id, Frame{Payload: "first"})
	for i, ch := range []chan bool{w1, w2} {
		select {
		case ok := <-ch:
			if !ok {
				t.Fatalf("waiter %d returned false on append", i)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("waiter %d did not wake on append", i)
		}
	}
	if !r.WaitChange(t.Context(), id, 0) {
		t.Fatal("stale afterCount did not return immediately")
	}

	// Cancel wakes with false.
	ctx, cancel := context.WithCancel(t.Context())
	wc := make(chan bool, 1)
	go func() { wc <- r.WaitChange(ctx, id, 1) }()
	time.Sleep(15 * time.Millisecond)
	cancel()
	select {
	case ok := <-wc:
		if ok {
			t.Fatal("canceled WaitChange returned true")
		}
	case <-time.After(time.Second):
		t.Fatal("canceled WaitChange did not wake")
	}

	// Stop wakes with true.
	ws := make(chan bool, 1)
	go func() { ws <- r.WaitChange(t.Context(), id, 1) }()
	time.Sleep(15 * time.Millisecond)
	r.Stop(id)
	select {
	case ok := <-ws:
		if !ok {
			t.Fatal("stopped WaitChange returned false")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stopped WaitChange did not wake")
	}

	// Close wakes with true.
	must(t, r.Start("wait-close", key, salt))
	wcl := make(chan bool, 1)
	go func() { wcl <- r.WaitChange(t.Context(), "wait-close", 0) }()
	time.Sleep(15 * time.Millisecond)
	r.Close()
	select {
	case ok := <-wcl:
		if !ok {
			t.Fatal("closed WaitChange returned false")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("closed WaitChange did not wake")
	}
	r.mu.Lock()
	left := len(r.watchers)
	r.mu.Unlock()
	if left != 0 {
		t.Fatalf("leaked %d watcher entries", left)
	}
}
