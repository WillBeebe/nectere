package memrouting

import (
	"encoding/json"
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
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
)

func TestRoutingReaderPinnedDelegation_RoundTripAndTie(t *testing.T) {
	cat, err := modeltaper.BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	adv, err := NewAdvisor(cat, DefaultProbeConfig())
	if err != nil {
		t.Fatal(err)
	}
	// Observe 16 tied rounds on domain "go" for m1 and m2 (16/16 each).
	for i := 0; i < 16; i++ {
		if err := adv.Domains.Observe("go", int64(i), map[string]bool{"m1": true, "m2": true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := adv.Partners.ObservePartner("go", "peer-alpha", true); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	ver, err := adv.SealSnapshot(dir, "routing-v1", "", 1)
	if err != nil {
		t.Fatalf("SealSnapshot: %v", err)
	}
	snap, err := OpenSnapshot(os.DirFS(dir), "routing-v1", ver)
	if err != nil {
		t.Fatalf("OpenSnapshot: %v", err)
	}
	if snap.Schema != SnapshotSchema || snap.Room != "routing-v1" || snap.Epoch != 1 {
		t.Fatalf("unexpected snapshot metadata: %+v", snap)
	}
	if wantReg := computeRegistryDigest(snap.Records, snap.Partners); snap.Registry != wantReg {
		t.Fatalf("registry = %s, want %s", snap.Registry, wantReg)
	}

	// OpenPinnedAdvisor preserves tie behavior (retains incumbent when lead == 0 < margin).
	loaded, err := OpenPinnedAdvisor(os.DirFS(dir), "routing-v1", ver, cat, DefaultProbeConfig())
	if err != nil || !loaded.IsPinned() || loaded.VersionPin() != ver {
		t.Fatalf("OpenPinnedAdvisor: err=%v pinned=%v", err, loaded.IsPinned())
	}
	st := modeltaper.State{
		Direction: "down", Category: "model_tier", ContextBin: "large", CacheState: "warm", RemainingBin: "short",
	}
	ch, _, err := loaded.SuggestDomain("go", []string{"m1", "m2"}, "m2", st)
	if err != nil || ch.Source != "m2" || ch.Reason != "incumbent_retained" {
		t.Fatalf("tied SuggestDomain = (%+v, %v), want incumbent_retained on m2", ch, err)
	}
	// Cold domain with unseen candidates abstains cleanly.
	coldCh, _, err := loaded.SuggestDomain("unseen", []string{"unseen-a", "unseen-b"}, "", st)
	if err != nil || !coldCh.Abstained || coldCh.Reason != "no_evidence" {
		t.Fatalf("cold SuggestDomain = (%+v, %v), want abstention", coldCh, err)
	}
	// Failed/tampered OpenPinnedAdvisor also abstains cleanly.
	tamperAdv, err := OpenPinnedAdvisor(fstest.MapFS{"routing-v1/" + ver + ".json": {Data: []byte(`{"bad":true}`)}}, "routing-v1", ver, cat, DefaultProbeConfig())
	if err == nil || tamperAdv.IsPinned() {
		t.Fatalf("expected OpenPinnedAdvisor tamper error, got err=%v pinned=%v", err, tamperAdv.IsPinned())
	}
	tamperCh, _, _ := tamperAdv.SuggestDomain("go", []string{"m1", "m2"}, "m1", st)
	if !tamperCh.Abstained {
		t.Fatalf("expected abstention on tampered advisor, got %+v", tamperCh)
	}

	// OpenTellSnapshot delegates to memoria.Open -> pinned.Read and abstains on tied counts.
	tellDir := t.TempDir()
	var events [12]memoria.Event
	for i := range events {
		events[i] = memoria.Event{A: 1, B: 2, Outcome: (i % 2) + 1} // 0, 6, 6 tie
	}
	tellPin, err := memoria.Publish(tellDir, "tell-tie", "", []memoria.Batch{{ID: "w1", Events: events}})
	if err != nil {
		t.Fatalf("memoria.Publish: %v", err)
	}
	tr, err := OpenTellSnapshot(os.DirFS(tellDir), "tell-tie", tellPin)
	if err != nil {
		t.Fatalf("OpenTellSnapshot: %v", err)
	}
	fc, err := tr.Query(1, 2)
	if err != nil || fc.Prediction != nil || fc.Counts != [3]int{0, 6, 6} {
		t.Fatalf("OpenTellSnapshot tied Query(1,2) = (%+v, %v), want nil Prediction", fc, err)
	}
}

func TestRoutingReaderPinnedDelegation_ByteCaps(t *testing.T) {
	// Exact canonical Snapshot payloads at cap-1 (65535), cap (65536), and cap+1 (65537).
	for _, tc := range []struct {
		name     string
		size     int
		wantPass bool
	}{
		{"cap_minus_1", MaxSnapshotBytes - 1, true},
		{"cap_exact", MaxSnapshotBytes, true},
		{"cap_plus_1", MaxSnapshotBytes + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantSnap, raw, pin := buildExactSizeSnapshot(t, "routing-v1", tc.size)
			if len(raw) != tc.size {
				t.Fatalf("built len=%d, want %d", len(raw), tc.size)
			}
			sf := &routingSpyFile{name: pin + ".json", data: raw}
			spy := &routingSpyFS{openFn: func(string) (fs.File, error) { return sf, nil }}
			got, err := OpenSnapshot(spy, "routing-v1", pin)
			if tc.wantPass {
				if err != nil {
					t.Fatalf("size=%d: OpenSnapshot failed: %v", tc.size, err)
				}
				if !reflect.DeepEqual(got, wantSnap) {
					t.Fatalf("size=%d: decoded Snapshot mismatch", tc.size)
				}
				if !sf.closed {
					t.Errorf("size=%d: file was not closed", tc.size)
				}
			} else {
				if !errors.Is(err, pinned.ErrTooLarge) {
					t.Fatalf("size=%d: err = %v, want pinned.ErrTooLarge", tc.size, err)
				}
				if !strings.Contains(err.Error(), "memrouting: snapshot digest mismatch or excessive size") {
					t.Fatalf("size=%d: err = %q, missing public error prefix", tc.size, err.Error())
				}
				if sf.bytesRead > int64(MaxSnapshotBytes+1) || !sf.closed {
					t.Fatalf("size=%d: read=%d closed=%v, want <=%d and closed", tc.size, sf.bytesRead, sf.closed, MaxSnapshotBytes+1)
				}
			}
		})
	}

	// Unbounded stream fails early at <= MaxSnapshotBytes+1 with ErrTooLarge.
	_, _, validPin := prepareTestSnapshot(t, "routing-v1", "", 1, nil, nil)
	inf := &routingInfiniteFile{name: validPin + ".json"}
	spyInf := &routingSpyFS{openFn: func(string) (fs.File, error) { return inf, nil }}
	_, err := OpenSnapshot(spyInf, "routing-v1", validPin)
	if !errors.Is(err, pinned.ErrTooLarge) || inf.bytesRead > int64(MaxSnapshotBytes+1) || !inf.closed {
		t.Fatalf("unbounded stream: err=%v read=%d closed=%v", err, inf.bytesRead, inf.closed)
	}
}

func TestRoutingReaderPinnedDelegation_PrechecksAndRooms(t *testing.T) {
	_, raw, validPin := prepareTestSnapshot(t, "routing-v1", "", 1, nil, nil)

	// nil FS fails closed without panic.
	_, err := OpenSnapshot(nil, "routing-v1", validPin)
	if !errors.Is(err, pinned.ErrNilFS) {
		t.Fatalf("OpenSnapshot(nil) = %v, want pinned.ErrNilFS", err)
	}
	if !strings.Contains(err.Error(), "memrouting: invalid room or missing version pin") {
		t.Fatalf("OpenSnapshot(nil) = %q, missing public prefix", err.Error())
	}

	// Missing, current, uppercase, and malformed pins fail precheck with zero FS opens.
	for _, badPin := range []string{
		"",
		"current",
		strings.ToUpper(validPin),
		validPin[:63],
		validPin + "0",
		strings.Repeat("z", 64),
	} {
		spy := &routingSpyFS{}
		_, err := OpenSnapshot(spy, "routing-v1", badPin)
		if !errors.Is(err, pinned.ErrInvalidPin) {
			t.Errorf("badPin %q: err = %v, want pinned.ErrInvalidPin", badPin, err)
		}
		if !strings.Contains(err.Error(), "memrouting: invalid room or missing version pin") {
			t.Errorf("badPin %q: err = %q, missing public prefix", badPin, err.Error())
		}
		if spy.openCount() != 0 {
			t.Errorf("badPin %q triggered %d opens, want 0", badPin, spy.openCount())
		}
	}

	// Invalid room grammar fails caller RoomCheck with zero FS opens.
	for _, badRoom := range []string{
		"", "../etc", "a/b", "Team.v1", "A:b_c-1", "a.b", "a:b", "_lead", "-lead", ".lead", "Upper", strings.Repeat("r", 64),
	} {
		spy := &routingSpyFS{}
		_, err := OpenSnapshot(spy, badRoom, validPin)
		if !errors.Is(err, pinned.ErrInvalidRoom) {
			t.Errorf("badRoom %q: err = %v, want pinned.ErrInvalidRoom", badRoom, err)
		}
		if !strings.Contains(err.Error(), "memrouting: invalid room or missing version pin") {
			t.Errorf("badRoom %q: err = %q, missing public prefix", badRoom, err.Error())
		}
		if spy.openCount() != 0 {
			t.Errorf("badRoom %q triggered %d opens, want 0", badRoom, spy.openCount())
		}
	}

	// Wrong room in payload: valid room "other" opening payload whose Room is "routing-v1".
	wrongRoomFS := fstest.MapFS{"other/" + validPin + ".json": {Data: raw}}
	if _, err := OpenSnapshot(wrongRoomFS, "other", validPin); err == nil || !strings.Contains(err.Error(), "unsupported snapshot schema or room") {
		t.Fatalf("wrong room payload = %v, want unsupported snapshot schema or room", err)
	}

	// Valid 63-byte room boundary succeeds.
	room63 := strings.Repeat("r", 63)
	snap63, raw63, pin63 := prepareTestSnapshot(t, room63, "", 1, nil, nil)
	got63, err := OpenSnapshot(fstest.MapFS{room63 + "/" + pin63 + ".json": {Data: raw63}}, room63, pin63)
	if err != nil || !reflect.DeepEqual(got63, snap63) {
		t.Fatalf("63-byte room OpenSnapshot = (%+v, %v), want %+v", got63, err, snap63)
	}
}

func TestRoutingReaderPinnedDelegation_CurrentFileTrap(t *testing.T) {
	wantSnap, raw, ver := prepareTestSnapshot(t, "routing-v1", "", 1, []DomainModelRecord{
		{Domain: "go", Model: "m1", Hits: 3, Total: 4, Tail16: 0b0111, RecentLen: 4, LastTurn: 4},
	}, nil)
	_, altRaw, altVer := prepareTestSnapshot(t, "routing-v1", ver, 2, []DomainModelRecord{
		{Domain: "go", Model: "m1", Hits: 4, Total: 5, Tail16: 0b1111, RecentLen: 5, LastTurn: 5},
	}, nil)
	backing := fstest.MapFS{
		"routing-v1/" + ver + ".json": {Data: raw},
		"routing-v1/current":          {Data: []byte(altVer)},
		"routing-v1/current.json":     {Data: altRaw},
	}
	spy := &routingSpyFS{openFn: backing.Open}
	got, err := OpenSnapshot(spy, "routing-v1", ver)
	if err != nil || !reflect.DeepEqual(got, wantSnap) {
		t.Fatalf("OpenSnapshot with poisoned current = (%+v, %v)", got, err)
	}
	for _, p := range spy.openedPaths() {
		if strings.Contains(p, "current") {
			t.Fatalf("OpenSnapshot touched forbidden current path %q", p)
		}
	}

	spyCur := &routingSpyFS{openFn: backing.Open}
	_, err = OpenSnapshot(spyCur, "routing-v1", "current")
	if !errors.Is(err, pinned.ErrInvalidPin) || spyCur.openCount() != 0 {
		t.Fatalf("pin=current: err=%v opens=%d, want ErrInvalidPin and 0 opens", err, spyCur.openCount())
	}
}

func TestRoutingReaderPinnedDelegation_ErrorsIsPreserved(t *testing.T) {
	_, _, ver := prepareTestSnapshot(t, "routing-v1", "", 1, nil, nil)
	wrappedNotExist := fmt.Errorf("missing routing snap: %w", fs.ErrNotExist)
	customOpenErr := errors.New("synthetic routing open error")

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
			spy := &routingSpyFS{openFn: func(string) (fs.File, error) { return nil, tc.openErr }}
			_, err := OpenSnapshot(spy, "routing-v1", ver)
			if !errors.Is(err, tc.wantSentinel) {
				t.Errorf("errors.Is(err, %v) = false (err=%v)", tc.wantSentinel, err)
			}
			if !errors.Is(err, tc.wantUnderlying) {
				t.Errorf("errors.Is(err, %v) = false (err=%v)", tc.wantUnderlying, err)
			}
		})
	}

	readErr := errors.New("synthetic routing read error")
	ef := &routingErrReadFile{name: ver + ".json", err: readErr}
	spyRead := &routingSpyFS{openFn: func(string) (fs.File, error) { return ef, nil }}
	_, err := OpenSnapshot(spyRead, "routing-v1", ver)
	if !errors.Is(err, pinned.ErrIO) || !errors.Is(err, readErr) || !ef.closed {
		t.Fatalf("mid-read error = %v (closed=%v), want ErrIO + readErr + closed", err, ef.closed)
	}

	tamperFS := fstest.MapFS{"routing-v1/" + ver + ".json": {Data: []byte(`{"tampered":true}`)}}
	_, err = OpenSnapshot(tamperFS, "routing-v1", ver)
	if !errors.Is(err, pinned.ErrDigestMismatch) || !strings.Contains(err.Error(), "memrouting: snapshot digest mismatch or excessive size") {
		t.Fatalf("tampered = %v, want ErrDigestMismatch with public prefix", err)
	}
}

func TestRoutingReaderPinnedDelegation_PayloadValidation(t *testing.T) {
	recs := []DomainModelRecord{
		{Domain: "go", Model: "m1", Hits: 1, Total: 2, Tail16: 0b01, RecentLen: 2, LastTurn: 2},
		{Domain: "go", Model: "m2", Hits: 2, Total: 2, Tail16: 0b11, RecentLen: 2, LastTurn: 2},
	}
	parts := []PartnerRecord{
		{Domain: "go", PeerID: "peer-a", Wins: 2, Losses: 0, EvidenceMilli: 2000},
		{Domain: "go", PeerID: "peer-b", Wins: 1, Losses: 1, EvidenceMilli: 2000},
	}
	snap, raw, _ := prepareTestSnapshot(t, "routing-v1", "", 1, recs, parts)

	mustReject := func(name string, badRaw []byte) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			pin := sha256Hex(badRaw)
			_, err := OpenSnapshot(fstest.MapFS{"routing-v1/" + pin + ".json": {Data: badRaw}}, "routing-v1", pin)
			if err == nil {
				t.Fatalf("accepted %s payload under matching pin", name)
			}
			if errors.Is(err, pinned.ErrDigestMismatch) || errors.Is(err, pinned.ErrTooLarge) {
				t.Fatalf("%s unexpectedly failed in pinned.Read: %v", name, err)
			}
		})
	}

	mustReject("duplicate_field", []byte(strings.Replace(string(raw), `"epoch":1`, `"epoch":1,"epoch":1`, 1)))
	mustReject("unknown_field", []byte(strings.Replace(string(raw), `{"schema":`, `{"extra":1,"schema":`, 1)))

	// Unsorted records (m2 before m1) even with matching registry digest.
	unsortedRecs := Snapshot{
		Schema:   SnapshotSchema,
		Room:     "routing-v1",
		Epoch:    1,
		Records:  []DomainModelRecord{recs[1], recs[0]},
		Partners: parts,
		Registry: computeRegistryDigest(recs, parts),
	}
	b, _ := json.Marshal(unsortedRecs)
	mustReject("unsorted_records", b)

	// Unsorted partners (peer-b before peer-a).
	unsortedPartners := Snapshot{
		Schema:   SnapshotSchema,
		Room:     "routing-v1",
		Epoch:    1,
		Records:  recs,
		Partners: []PartnerRecord{parts[1], parts[0]},
		Registry: computeRegistryDigest(recs, parts),
	}
	b, _ = json.Marshal(unsortedPartners)
	mustReject("unsorted_partners", b)

	// Counter mismatch: Hits > Total.
	badCounter := snap
	badCounter.Records = []DomainModelRecord{
		{Domain: "go", Model: "m1", Hits: 3, Total: 2, Tail16: 0b01, RecentLen: 2, LastTurn: 2},
	}
	badCounter.Registry = computeRegistryDigest(badCounter.Records, badCounter.Partners)
	b, _ = json.Marshal(badCounter)
	mustReject("counter_mismatch_hits_gt_total", b)

	// Registry digest mismatch.
	badReg := snap
	badReg.Registry = strings.Repeat("0", 64)
	b, _ = json.Marshal(badReg)
	mustReject("registry_mismatch", b)
}

func prepareTestSnapshot(t *testing.T, room, previous string, epoch uint64, recs []DomainModelRecord, partners []PartnerRecord) (Snapshot, []byte, string) {
	t.Helper()
	s, raw, ver, err := prepareSnapshot(room, previous, epoch, recs, partners)
	if err != nil {
		t.Fatalf("prepareSnapshot: %v", err)
	}
	return s, raw, ver
}

func buildExactSizeSnapshot(t *testing.T, room string, targetBytes int) (Snapshot, []byte, string) {
	t.Helper()
	recs := []DomainModelRecord{{Domain: "d000", Model: "m0", Hits: 1, Total: 1, Tail16: 1, RecentLen: 1, LastTurn: 1}}
	_, baseRaw, _, err := prepareSnapshot(room, "", 1, recs, nil)
	if err != nil {
		t.Fatalf("base prepareSnapshot: %v", err)
	}
	if len(baseRaw) > targetBytes {
		t.Fatalf("targetBytes %d smaller than single-record snapshot %d", targetBytes, len(baseRaw))
	}

	// Add fixed-size records until within 200 bytes of targetBytes, then tune the last record's Model length.
	for i := 1; i < MaxSnapshotRecords; i++ {
		if targetBytes-len(baseRaw) <= 220 {
			break
		}
		cand := append(recs, DomainModelRecord{
			Domain:    fmt.Sprintf("d%03d-%s", i, strings.Repeat("x", 100)),
			Model:     strings.Repeat("m", 100),
			Hits:      1,
			Total:     1,
			Tail16:    1,
			RecentLen: 1,
			LastTurn:  1,
		})
		_, nextRaw, _, err := prepareSnapshot(room, "", 1, cand, nil)
		if err != nil {
			t.Fatalf("grow prepareSnapshot: %v", err)
		}
		if len(nextRaw) > targetBytes {
			break
		}
		recs = cand
		baseRaw = nextRaw
	}

	// Append one final tuning record whose Model token length adjusts raw size byte-for-byte.
	for mLen := 1; mLen <= 128; mLen++ {
		cand := append(append([]DomainModelRecord(nil), recs...), DomainModelRecord{
			Domain:    fmt.Sprintf("z-tune-%03d", len(recs)),
			Model:     strings.Repeat("k", mLen),
			Hits:      1,
			Total:     1,
			Tail16:    1,
			RecentLen: 1,
			LastTurn:  1,
		})
		// Compute raw size manually even if > MaxSnapshotBytes so cap+1 (65537) can be built cleanly.
		s := Snapshot{
			Schema:   SnapshotSchema,
			Room:     room,
			Epoch:    1,
			Records:  cand,
			Partners: []PartnerRecord{},
			Registry: computeRegistryDigest(cand, nil),
		}
		raw, err := json.Marshal(s)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		if len(raw) == targetBytes {
			if err := validateSnapshot(s, room); err != nil {
				t.Fatalf("validateSnapshot failed for exact size %d: %v", targetBytes, err)
			}
			return s, raw, sha256Hex(raw)
		}
	}
	t.Fatalf("could not construct exact %d-byte snapshot (base=%d, recs=%d)", targetBytes, len(baseRaw), len(recs))
	return Snapshot{}, nil, ""
}

type routingSpyFS struct {
	mu     sync.Mutex
	opens  []string
	openFn func(name string) (fs.File, error)
}

func (s *routingSpyFS) Open(name string) (fs.File, error) {
	s.mu.Lock()
	s.opens = append(s.opens, name)
	fn := s.openFn
	s.mu.Unlock()
	if fn != nil {
		return fn(name)
	}
	return nil, fs.ErrNotExist
}

func (s *routingSpyFS) openCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.opens)
}

func (s *routingSpyFS) openedPaths() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.opens))
	copy(out, s.opens)
	return out
}

type routingFakeInfo struct {
	name string
	size int64
}

func (i routingFakeInfo) Name() string       { return i.name }
func (i routingFakeInfo) Size() int64        { return i.size }
func (i routingFakeInfo) Mode() fs.FileMode  { return 0o600 }
func (i routingFakeInfo) ModTime() time.Time { return time.Time{} }
func (i routingFakeInfo) IsDir() bool        { return false }
func (i routingFakeInfo) Sys() any           { return nil }

type routingSpyFile struct {
	name      string
	data      []byte
	offset    int
	bytesRead int64
	closed    bool
}

func (f *routingSpyFile) Stat() (fs.FileInfo, error) {
	return routingFakeInfo{name: f.name, size: int64(len(f.data))}, nil
}
func (f *routingSpyFile) Close() error { f.closed = true; return nil }
func (f *routingSpyFile) Read(p []byte) (int, error) {
	if f.offset >= len(f.data) {
		return 0, io.EOF
	}
	n := copy(p, f.data[f.offset:])
	f.offset += n
	f.bytesRead += int64(n)
	return n, nil
}

type routingInfiniteFile struct {
	name      string
	bytesRead int64
	closed    bool
}

func (f *routingInfiniteFile) Stat() (fs.FileInfo, error) { return routingFakeInfo{name: f.name}, nil }
func (f *routingInfiniteFile) Close() error               { f.closed = true; return nil }
func (f *routingInfiniteFile) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = ' '
	}
	f.bytesRead += int64(len(p))
	return len(p), nil
}

type routingErrReadFile struct {
	name   string
	err    error
	closed bool
}

func (f *routingErrReadFile) Stat() (fs.FileInfo, error) { return routingFakeInfo{name: f.name}, nil }
func (f *routingErrReadFile) Close() error               { f.closed = true; return nil }
func (f *routingErrReadFile) Read([]byte) (int, error)   { return 0, f.err }
