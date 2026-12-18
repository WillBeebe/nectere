package farirecord

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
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
	// Hold all commits. Capture and Enabled must not wait for disk access.
	r.disk.Lock()
	for i := range 600 {
		r.Capture("s", Frame{At: int64(i)})
	}
	enabled := r.Enabled("s")
	r.disk.Unlock()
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
