package memoria_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/WillBeebe/memoria/pinned"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

func TestCountReaderPinnedDelegation_OldFixturesAndTie(t *testing.T) {
	root := os.DirFS("testdata")
	c := "C"
	cases := []struct {
		want   memoria.Forecast
		unseen memoria.Forecast
	}{
		{
			want: memoria.Forecast{
				Group:         "test",
				Version:       first,
				Writers:       1,
				Evidence:      12,
				Counts:        [3]int{0, 0, 12},
				Probabilities: [3]float64{1.0 / 15, 1.0 / 15, 13.0 / 15},
				Prediction:    &c,
			},
			unseen: memoria.Forecast{
				Group:         "test",
				Version:       first,
				Writers:       1,
				Evidence:      0,
				Counts:        [3]int{0, 0, 0},
				Probabilities: [3]float64{1.0 / 3, 1.0 / 3, 1.0 / 3},
				Prediction:    nil,
			},
		},
		{
			want: memoria.Forecast{
				Group:         "test",
				Version:       second,
				Writers:       2,
				Evidence:      24,
				Counts:        [3]int{0, 12, 12},
				Probabilities: [3]float64{1.0 / 27, 13.0 / 27, 13.0 / 27},
				Prediction:    nil, // tie abstention
			},
			unseen: memoria.Forecast{
				Group:         "test",
				Version:       second,
				Writers:       2,
				Evidence:      0,
				Counts:        [3]int{0, 0, 0},
				Probabilities: [3]float64{1.0 / 3, 1.0 / 3, 1.0 / 3},
				Prediction:    nil,
			},
		},
	}

	for _, tc := range cases {
		r, err := memoria.Open(root, "test", tc.want.Version)
		if err != nil {
			t.Fatalf("Open(test, %s): %v", tc.want.Version, err)
		}
		got, err := r.Query(1, 2)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("Query(1,2) = (%+v, %v), want (%+v, nil)", got, err, tc.want)
		}
		gotUnseen, err := r.Query(0, 0)
		if err != nil || !reflect.DeepEqual(gotUnseen, tc.unseen) {
			t.Fatalf("Query(0,0) = (%+v, %v), want (%+v, nil)", gotUnseen, err, tc.unseen)
		}
	}

	// Synthetic 3-way tie (4, 4, 4) also abstains cleanly.
	dir := t.TempDir()
	var events [12]memoria.Event
	for i := range events {
		events[i] = memoria.Event{A: 0, B: 1, Outcome: i % 3}
	}
	tiePin, err := memoria.Publish(dir, "tie-room", "", []memoria.Batch{{ID: "w1", Events: events}})
	if err != nil {
		t.Fatalf("Publish tie snapshot: %v", err)
	}
	tr, err := memoria.Open(os.DirFS(dir), "tie-room", tiePin)
	if err != nil {
		t.Fatalf("Open tie snapshot: %v", err)
	}
	fc, err := tr.Query(0, 1)
	if err != nil || fc.Prediction != nil || fc.Counts != [3]int{4, 4, 4} || fc.Evidence != 12 {
		t.Fatalf("3-way tie Query(0,1) = (%+v, %v), want Prediction=nil Counts=[4 4 4]", fc, err)
	}
}

func TestCountReaderPinnedDelegation_ByteCaps(t *testing.T) {
	rawFirst, err := os.ReadFile("testdata/test/" + first + ".json")
	if err != nil {
		t.Fatal(err)
	}
	const capBytes = int(pinned.DefaultMaxBytes) // 4096

	// cap-1 (4095B) and cap (4096B) pass pinned.Read byte boundary and fail canonical check (not ErrTooLarge).
	for _, size := range []int{capBytes - 1, capBytes} {
		pad := size - len(rawFirst)
		if pad <= 0 {
			t.Fatalf("unexpected fixture size %d for target %d", len(rawFirst), size)
		}
		payload := append([]byte(strings.Repeat(" ", pad)), rawFirst...)
		if len(payload) != size {
			t.Fatalf("len(payload) = %d, want %d", len(payload), size)
		}
		pin := sha256HexBytes(payload)
		mfs := fstest.MapFS{"test/" + pin + ".json": {Data: payload}}
		_, err := memoria.Open(mfs, "test", pin)
		if err == nil {
			t.Fatalf("size=%d: accepted non-canonical padded JSON", size)
		}
		if errors.Is(err, pinned.ErrTooLarge) || errors.Is(err, pinned.ErrDigestMismatch) {
			t.Fatalf("size=%d: got pinned read/digest error %v, want canonical failure past pinned.Read", size, err)
		}
		if !strings.Contains(err.Error(), "memoria: unsupported snapshot or wrong room") {
			t.Fatalf("size=%d: got %v, want unsupported snapshot or wrong room", size, err)
		}
	}

	// cap+1 (4097B) is rejected at pinned.Read with ErrTooLarge wrapped in legacy prefix, reading <= 4097B.
	overPayload := append([]byte(strings.Repeat(" ", capBytes+1-len(rawFirst))), rawFirst...)
	overPin := sha256HexBytes(overPayload)
	sfOver := &countSpyFile{name: overPin + ".json", data: overPayload}
	spyOver := &countSpyFS{openFn: func(string) (fs.File, error) { return sfOver, nil }}
	_, err = memoria.Open(spyOver, "test", overPin)
	if !errors.Is(err, pinned.ErrTooLarge) {
		t.Fatalf("4097B err = %v, want pinned.ErrTooLarge", err)
	}
	if !strings.Contains(err.Error(), "memoria: snapshot digest mismatch or excessive size") {
		t.Fatalf("4097B err = %q, missing public error prefix", err.Error())
	}
	if sfOver.bytesRead > int64(capBytes+1) || !sfOver.closed {
		t.Fatalf("4097B file read=%d closed=%v, want <=%d and closed", sfOver.bytesRead, sfOver.closed, capBytes+1)
	}

	// Unbounded stream fails early at <= 4097B with ErrTooLarge and closes file.
	inf := &countInfiniteFile{name: first + ".json"}
	spyInf := &countSpyFS{openFn: func(string) (fs.File, error) { return inf, nil }}
	_, err = memoria.Open(spyInf, "test", first)
	if !errors.Is(err, pinned.ErrTooLarge) {
		t.Fatalf("unbounded stream err = %v, want pinned.ErrTooLarge", err)
	}
	if inf.bytesRead > int64(capBytes+1) || !inf.closed {
		t.Fatalf("unbounded stream read=%d closed=%v, want <=%d and closed", inf.bytesRead, inf.closed, capBytes+1)
	}
}

func TestCountReaderPinnedDelegation_PrechecksAndRooms(t *testing.T) {
	// nil FS fails closed without panic.
	_, err := memoria.Open(nil, "test", first)
	if !errors.Is(err, pinned.ErrNilFS) {
		t.Fatalf("Open(nil) = %v, want pinned.ErrNilFS", err)
	}
	if !strings.Contains(err.Error(), "memoria: invalid room or missing version pin") {
		t.Fatalf("Open(nil) = %q, missing public error prefix", err.Error())
	}

	// Missing, current, uppercase, and malformed pins fail precheck with zero FS opens.
	for _, badPin := range []string{
		"",
		"current",
		strings.ToUpper(first),
		first[:63],
		first + "0",
		strings.Repeat("g", 64),
	} {
		spy := &countSpyFS{}
		_, err := memoria.Open(spy, "test", badPin)
		if !errors.Is(err, pinned.ErrInvalidPin) {
			t.Errorf("badPin %q: err = %v, want pinned.ErrInvalidPin", badPin, err)
		}
		if !strings.Contains(err.Error(), "memoria: invalid room or missing version pin") {
			t.Errorf("badPin %q: err = %q, missing public prefix", badPin, err.Error())
		}
		if spy.openCount() != 0 {
			t.Errorf("badPin %q triggered %d opens, want 0", badPin, spy.openCount())
		}
	}

	// Invalid room grammar fails caller RoomCheck with zero FS opens.
	for _, badRoom := range []string{
		"", "../test", "a/b", "Team.v1", "A:b_c-1", "a.b", "a:b", "_lead", "-lead", ".lead", "Upper", strings.Repeat("a", 64),
	} {
		spy := &countSpyFS{}
		_, err := memoria.Open(spy, badRoom, first)
		if !errors.Is(err, pinned.ErrInvalidRoom) {
			t.Errorf("badRoom %q: err = %v, want pinned.ErrInvalidRoom", badRoom, err)
		}
		if !strings.Contains(err.Error(), "memoria: invalid room or missing version pin") {
			t.Errorf("badRoom %q: err = %q, missing public prefix", badRoom, err.Error())
		}
		if spy.openCount() != 0 {
			t.Errorf("badRoom %q triggered %d opens, want 0", badRoom, spy.openCount())
		}
	}

	// Wrong room: valid room name "other" opening a snapshot whose JSON group is "test".
	rawFirst, err := os.ReadFile("testdata/test/" + first + ".json")
	if err != nil {
		t.Fatal(err)
	}
	wrongRoomFS := fstest.MapFS{"other/" + first + ".json": {Data: rawFirst}}
	if _, err := memoria.Open(wrongRoomFS, "other", first); err == nil || !strings.Contains(err.Error(), "unsupported snapshot or wrong room") {
		t.Fatalf("wrong room in payload = %v, want unsupported snapshot or wrong room", err)
	}
}

func TestCountReaderPinnedDelegation_CurrentFileTrap(t *testing.T) {
	rawFirst, err := os.ReadFile("testdata/test/" + first + ".json")
	if err != nil {
		t.Fatal(err)
	}
	rawSecond, err := os.ReadFile("testdata/test/" + second + ".json")
	if err != nil {
		t.Fatal(err)
	}
	backing := fstest.MapFS{
		"test/" + first + ".json": {Data: rawFirst},
		"test/current":            {Data: []byte(second)},
		"test/current.json":       {Data: rawSecond},
	}
	spy := &countSpyFS{openFn: backing.Open}
	r, err := memoria.Open(spy, "test", first)
	if err != nil {
		t.Fatalf("Open with poisoned current failed: %v", err)
	}
	fc, err := r.Query(1, 2)
	if err != nil || fc.Writers != 1 || fc.Prediction == nil || *fc.Prediction != "C" {
		t.Fatalf("unexpected forecast with current trap present: (%+v, %v)", fc, err)
	}
	for _, p := range spy.openedPaths() {
		if strings.Contains(p, "current") {
			t.Fatalf("Open touched forbidden current path %q", p)
		}
	}

	spyCur := &countSpyFS{openFn: backing.Open}
	_, err = memoria.Open(spyCur, "test", "current")
	if !errors.Is(err, pinned.ErrInvalidPin) || spyCur.openCount() != 0 {
		t.Fatalf("pin=current: err=%v opens=%d, want ErrInvalidPin and 0 opens", err, spyCur.openCount())
	}
}

func TestCountReaderPinnedDelegation_ErrorsIsPreserved(t *testing.T) {
	wrappedNotExist := fmt.Errorf("missing snapshot: %w", fs.ErrNotExist)
	customOpenErr := errors.New("synthetic open error")
	for _, tc := range []struct {
		name           string
		openErr        error
		wantSentinel   error
		wantUnderlying error
	}{
		{"not_exist", fs.ErrNotExist, pinned.ErrNotFound, fs.ErrNotExist},
		{"wrapped_not_exist", wrappedNotExist, pinned.ErrNotFound, fs.ErrNotExist},
		{"permission", fs.ErrPermission, pinned.ErrIO, fs.ErrPermission},
		{"custom_open", customOpenErr, pinned.ErrIO, customOpenErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy := &countSpyFS{openFn: func(string) (fs.File, error) { return nil, tc.openErr }}
			_, err := memoria.Open(spy, "test", first)
			if !errors.Is(err, tc.wantSentinel) {
				t.Errorf("errors.Is(err, %v) = false (err=%v)", tc.wantSentinel, err)
			}
			if !errors.Is(err, tc.wantUnderlying) {
				t.Errorf("errors.Is(err, %v) = false (err=%v)", tc.wantUnderlying, err)
			}
		})
	}

	readErr := errors.New("synthetic mid-read error")
	ef := &countErrReadFile{name: first + ".json", err: readErr}
	spyRead := &countSpyFS{openFn: func(string) (fs.File, error) { return ef, nil }}
	_, err := memoria.Open(spyRead, "test", first)
	if !errors.Is(err, pinned.ErrIO) || !errors.Is(err, readErr) || !ef.closed {
		t.Fatalf("mid-read error = %v (closed=%v), want ErrIO + readErr + closed", err, ef.closed)
	}

	rawFirst, err := os.ReadFile("testdata/test/" + first + ".json")
	if err != nil {
		t.Fatal(err)
	}
	tampered := bytes.Replace(rawFirst, []byte(",12,0,"), []byte(",0,12,"), 1)
	_, err = memoria.Open(fstest.MapFS{"test/" + first + ".json": {Data: tampered}}, "test", first)
	if !errors.Is(err, pinned.ErrDigestMismatch) || !strings.Contains(err.Error(), "memoria: snapshot digest mismatch or excessive size") {
		t.Fatalf("tampered = %v, want ErrDigestMismatch with public prefix", err)
	}
}

func TestCountReaderPinnedDelegation_PayloadValidation(t *testing.T) {
	rawFirst, err := os.ReadFile("testdata/test/" + first + ".json")
	if err != nil {
		t.Fatal(err)
	}
	base := string(rawFirst)

	for _, tc := range []struct {
		name string
		body string
	}{
		{"duplicate_field", strings.Replace(base, `"writers":1`, `"writers":1,"writers":1`, 1)},
		{"unknown_field", strings.Replace(base, `{`, `{"extra":0,`, 1)},
		{"counter_mismatch_total", strings.Replace(base, `,12,`, `,11,`, 1)},
		{"negative_counter", strings.Replace(base, `,12,0,`, `,13,-1,`, 1)},
		{"wrong_schema", strings.Replace(base, `tell-abc-v1`, `tell-abc-v2`, 1)},
		{"bad_registry", strings.Replace(base, `"registry":"7`, `"registry":"z`, 1)},
		{"null_counter", strings.Replace(base, `[0,`, `[null,`, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pin := sha256HexBytes([]byte(tc.body))
			mfs := fstest.MapFS{"test/" + pin + ".json": {Data: []byte(tc.body)}}
			if _, err := memoria.Open(mfs, "test", pin); err == nil {
				t.Fatalf("accepted %s payload under matching pin", tc.name)
			} else if errors.Is(err, pinned.ErrDigestMismatch) || errors.Is(err, pinned.ErrTooLarge) {
				t.Fatalf("%s unexpectedly failed in pinned.Read: %v", tc.name, err)
			}
		})
	}
}

func sha256HexBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

type countSpyFS struct {
	mu     sync.Mutex
	opens  []string
	openFn func(name string) (fs.File, error)
}

func (s *countSpyFS) Open(name string) (fs.File, error) {
	s.mu.Lock()
	s.opens = append(s.opens, name)
	fn := s.openFn
	s.mu.Unlock()
	if fn != nil {
		return fn(name)
	}
	return nil, fs.ErrNotExist
}

func (s *countSpyFS) openCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.opens)
}

func (s *countSpyFS) openedPaths() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.opens))
	copy(out, s.opens)
	return out
}

type countFakeInfo struct {
	name string
	size int64
}

func (i countFakeInfo) Name() string       { return i.name }
func (i countFakeInfo) Size() int64        { return i.size }
func (i countFakeInfo) Mode() fs.FileMode  { return 0o600 }
func (i countFakeInfo) ModTime() time.Time { return time.Time{} }
func (i countFakeInfo) IsDir() bool        { return false }
func (i countFakeInfo) Sys() any           { return nil }

type countSpyFile struct {
	name      string
	data      []byte
	offset    int
	bytesRead int64
	closed    bool
}

func (f *countSpyFile) Stat() (fs.FileInfo, error) {
	return countFakeInfo{name: f.name, size: int64(len(f.data))}, nil
}
func (f *countSpyFile) Close() error { f.closed = true; return nil }
func (f *countSpyFile) Read(p []byte) (int, error) {
	if f.offset >= len(f.data) {
		return 0, io.EOF
	}
	n := copy(p, f.data[f.offset:])
	f.offset += n
	f.bytesRead += int64(n)
	return n, nil
}

type countInfiniteFile struct {
	name      string
	bytesRead int64
	closed    bool
}

func (f *countInfiniteFile) Stat() (fs.FileInfo, error) { return countFakeInfo{name: f.name}, nil }
func (f *countInfiniteFile) Close() error               { f.closed = true; return nil }
func (f *countInfiniteFile) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = ' '
	}
	f.bytesRead += int64(len(p))
	return len(p), nil
}

type countErrReadFile struct {
	name   string
	err    error
	closed bool
}

func (f *countErrReadFile) Stat() (fs.FileInfo, error) { return countFakeInfo{name: f.name}, nil }
func (f *countErrReadFile) Close() error               { f.closed = true; return nil }
func (f *countErrReadFile) Read([]byte) (int, error)   { return 0, f.err }
