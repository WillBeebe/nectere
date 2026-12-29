package evidence

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/WillBeebe/memoria/contracttest"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestOpenPinnedOutcomeSnapshot_RoomPolicyAndCallbacks(t *testing.T) {
	contracttest.RunNectereRoomPolicy(t, func(room string) bool {
		return validateRoomName(room) == nil
	})

	now := time.Date(2026, 12, 26, 16, 0, 0, 0, time.UTC)
	safe64 := strings.Repeat("room-x-", 9) + "z"

	// Valid rooms accepted by turnloop's stricter-yet-broader-than-default RoomCheck.
	for _, room := range []string{"turnloop-outcomes", "Team.v1", safe64, "A", "room:123456"} {
		snap := makeValidTurnloopSnap(room, now, 1)
		raw, pinHex := marshalPinnedSnap(t, snap)
		mfs := fstest.MapFS{room + "/" + pinHex + ".json": {Data: raw}}
		pin := makeValidTurnloopPin(room, pinHex, now)
		got, res := OpenPinnedOutcomeSnapshot(mfs, pin, now)
		if res.Abstained || !res.Usable || res.Reason != contract.ReasonOK || got.Room != room {
			t.Fatalf("room %q: got (%+v, %+v), want usable", room, got, res)
		}
	}

	// Historical stricter rejections fail before any filesystem access.
	dummyHex := strings.Repeat("a", 64)
	for _, badRoom := range []string{
		"", "_lead", "-lead", ".lead", "a..b", "a/b", "a\\b", "a\x00b", "a b",
		strings.Repeat("z", 65),
		"swm-abc", "SWM-abc", "conv:1", "CONV:1",
		"prompt:x", "transcript:x", "secret:x", "password:x", "api_key:x",
		"room-550e8400-e29b-41d4-a716-446655440000", "deadbeefdeadbeef", "a1234567",
	} {
		spy := &evSpyFS{}
		pin := makeValidTurnloopPin(badRoom, dummyHex, now)
		_, res := OpenPinnedOutcomeSnapshot(spy, pin, now)
		if !res.Abstained || res.Usable || res.Tampered || res.Reason != contract.ReasonMissingEvidence {
			t.Errorf("badRoom %q: got %+v, want abstained untampered MissingEvidence", badRoom, res)
		}
		if spy.openCount() != 0 {
			t.Errorf("badRoom %q triggered %d Open calls, want 0", badRoom, spy.openCount())
		}
	}

	// Mismatched room inside canonical JSON is rejected as tampered.
	snap := makeValidTurnloopSnap("room-a", now, 1)
	raw, pinHex := marshalPinnedSnap(t, snap)
	mfs := fstest.MapFS{"room-b/" + pinHex + ".json": {Data: raw}}
	_, res := OpenPinnedOutcomeSnapshot(mfs, makeValidTurnloopPin("room-b", pinHex, now), now)
	if !res.Abstained || !res.Tampered || res.Reason != contract.ReasonMissingEvidence || res.Detail != "pinned memoria snapshot room mismatch" {
		t.Fatalf("room mismatch: got %+v, want tampered room mismatch", res)
	}
}

func TestOpenPinnedOutcomeSnapshot_PreIOCheckMemoriaPin(t *testing.T) {
	now := time.Date(2026, 12, 26, 16, 0, 0, 0, time.UTC)
	validHex := strings.Repeat("b", 64)

	cases := []struct {
		name       string
		pin        *contract.MemoriaPin
		wantReason contract.ReasonCode
	}{
		{"nil_pin", nil, contract.ReasonMissingEvidence},
		{"untrusted", &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: validHex, ObservedAt: now.Add(-time.Minute), MaxAge: time.Hour, Trusted: false}, contract.ReasonMissingEvidence},
		{"expired", &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: validHex, ObservedAt: now.Add(-2 * time.Hour), MaxAge: time.Hour, Trusted: true}, contract.ReasonStaleAuthority},
		{"future", &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: validHex, ObservedAt: now.Add(time.Minute), MaxAge: time.Hour, Trusted: true}, contract.ReasonStaleAuthority},
		{"tied", &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: validHex, ObservedAt: now.Add(-time.Minute), MaxAge: time.Hour, Trusted: true, Tied: true}, contract.ReasonNoChange},
		{"empty_sha", &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: "", ObservedAt: now.Add(-time.Minute), MaxAge: time.Hour, Trusted: true}, contract.ReasonMissingEvidence},
		{"current_sha", &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: "current", ObservedAt: now.Add(-time.Minute), MaxAge: time.Hour, Trusted: true}, contract.ReasonMissingEvidence},
		{"uppercase_sha", &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: strings.ToUpper(validHex), ObservedAt: now.Add(-time.Minute), MaxAge: time.Hour, Trusted: true}, contract.ReasonMissingEvidence},
		{"short_sha", &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: validHex[:63], ObservedAt: now.Add(-time.Minute), MaxAge: time.Hour, Trusted: true}, contract.ReasonMissingEvidence},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spy := &evSpyFS{}
			_, res := OpenPinnedOutcomeSnapshot(spy, tc.pin, now)
			if !res.Abstained || res.Usable || res.Tampered || res.Reason != tc.wantReason {
				t.Fatalf("case %s: got %+v, want Abstained=true Tampered=false Reason=%s", tc.name, res, tc.wantReason)
			}
			if spy.openCount() != 0 {
				t.Fatalf("case %s triggered %d Open calls before pin check", tc.name, spy.openCount())
			}
			// Also confirm CheckMemoriaPin precedence when root is nil.
			_, nilRes := OpenPinnedOutcomeSnapshot(nil, tc.pin, now)
			if nilRes.Reason != tc.wantReason || nilRes.Tampered {
				t.Fatalf("case %s (nil root): got %+v, want Reason=%s Tampered=false", tc.name, nilRes, tc.wantReason)
			}
		})
	}
}

func TestOpenPinnedOutcomeSnapshot_RecordCountBounds(t *testing.T) {
	now := time.Date(2026, 12, 26, 16, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		count    int
		wantOK   bool
		wantTamp bool
	}{
		{MaxMemoriaAggregateRecords - 1, true, false}, // 255
		{MaxMemoriaAggregateRecords, true, false},     // 256
		{MaxMemoriaAggregateRecords + 1, false, true}, // 257
	} {
		t.Run(fmt.Sprintf("records_%d", tc.count), func(t *testing.T) {
			snap := makeValidTurnloopSnap("Team.v1", now, tc.count)
			raw, pinHex := marshalPinnedSnap(t, snap)
			mfs := fstest.MapFS{"Team.v1/" + pinHex + ".json": {Data: raw}}
			got, res := OpenPinnedOutcomeSnapshot(mfs, makeValidTurnloopPin("Team.v1", pinHex, now), now)
			if tc.wantOK {
				if res.Abstained || !res.Usable || len(got.Records) != tc.count {
					t.Fatalf("count=%d: got len=%d res=%+v, want usable", tc.count, len(got.Records), res)
				}
			} else {
				if !res.Abstained || res.Tampered != tc.wantTamp || res.Reason != contract.ReasonMissingEvidence || res.Detail != "pinned memoria snapshot failed validation" {
					t.Fatalf("count=%d: got %+v, want tampered validation failure", tc.count, res)
				}
			}
		})
	}
}

func TestOpenPinnedOutcomeSnapshot_ByteCapAndCorruptPayloads(t *testing.T) {
	now := time.Date(2026, 12, 26, 16, 0, 0, 0, time.UTC)
	snap := makeValidTurnloopSnap("Team.v1", now, 1)
	canon, canonHex := marshalPinnedSnap(t, snap)

	// Trailing newline canonical snapshot succeeds.
	withNL := append(append([]byte(nil), canon...), '\n')
	nlHex := sha256HexEv(withNL)
	got, res := OpenPinnedOutcomeSnapshot(fstest.MapFS{"Team.v1/" + nlHex + ".json": {Data: withNL}}, makeValidTurnloopPin("Team.v1", nlHex, now), now)
	if res.Abstained || !res.Usable || len(got.Records) != 1 {
		t.Fatalf("trailing newline snapshot failed: (%+v, %+v)", got, res)
	}

	// Corrupt JSON, unknown field, trailing bytes, non-canonical JSON (all re-pinned), and digest mismatch.
	corruptCases := []struct {
		name       string
		data       []byte
		pinHex     string
		wantDetail string
	}{
		{"digest_mismatch", append(append([]byte(nil), canon...), ' '), canonHex, "pinned memoria snapshot sha256 mismatch"},
		{"invalid_json", []byte("{not-json"), sha256HexEv([]byte("{not-json")), "pinned memoria snapshot failed strict decode"},
		{"unknown_field", []byte(`{"extra":1}`), sha256HexEv([]byte(`{"extra":1}`)), "pinned memoria snapshot failed strict decode"},
		{"trailing_token", append(append([]byte(nil), canon...), []byte("{}")...), sha256HexEv(append(append([]byte(nil), canon...), []byte("{}")...)), "pinned memoria snapshot has trailing bytes"},
		{"non_canonical_space", append([]byte(" "), canon...), sha256HexEv(append([]byte(" "), canon...)), "pinned memoria snapshot is non-canonical"},
	}
	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			mfs := fstest.MapFS{"Team.v1/" + tc.pinHex + ".json": {Data: tc.data}}
			_, res := OpenPinnedOutcomeSnapshot(mfs, makeValidTurnloopPin("Team.v1", tc.pinHex, now), now)
			if !res.Abstained || !res.Tampered || res.Reason != contract.ReasonMissingEvidence || res.Detail != tc.wantDetail {
				t.Fatalf("%s: got %+v, want Tampered=true Detail=%q", tc.name, res, tc.wantDetail)
			}
		})
	}

	// Byte-layer cap: 4 MiB - 1 and 4 MiB pass pinned.Read (not size limit error); 4 MiB + 1 fails as exceeds size limit.
	for _, size := range []int{MaxMemoriaSnapshotBytes - 1, MaxMemoriaSnapshotBytes} {
		pad := bytes.Repeat([]byte(" "), size-len(canon))
		payload := append(pad, canon...)
		pinHex := sha256HexEv(payload)
		mfs := fstest.MapFS{"Team.v1/" + pinHex + ".json": {Data: payload}}
		_, res := OpenPinnedOutcomeSnapshot(mfs, makeValidTurnloopPin("Team.v1", pinHex, now), now)
		if !res.Abstained || !res.Tampered || res.Detail == "pinned memoria snapshot exceeds size limit" {
			t.Fatalf("size=%d: got %+v, expected failure past pinned.Read size check", size, res)
		}
	}

	over := &evInfiniteFile{name: canonHex + ".json", limit: MaxMemoriaSnapshotBytes + 1}
	spyOver := &evSpyFS{openFn: func(string) (fs.File, error) { return over, nil }}
	_, res = OpenPinnedOutcomeSnapshot(spyOver, makeValidTurnloopPin("Team.v1", canonHex, now), now)
	if !res.Abstained || !res.Tampered || res.Detail != "pinned memoria snapshot exceeds size limit" {
		t.Fatalf("4MiB+1: got %+v, want Tampered exceeds size limit", res)
	}
	if over.bytesRead > MaxMemoriaSnapshotBytes+1 || !over.closed {
		t.Fatalf("4MiB+1 file read=%d closed=%v", over.bytesRead, over.closed)
	}

	inf := &evInfiniteFile{name: canonHex + ".json"}
	spyInf := &evSpyFS{openFn: func(string) (fs.File, error) { return inf, nil }}
	_, res = OpenPinnedOutcomeSnapshot(spyInf, makeValidTurnloopPin("Team.v1", canonHex, now), now)
	if !res.Abstained || !res.Tampered || res.Detail != "pinned memoria snapshot exceeds size limit" {
		t.Fatalf("unbounded: got %+v, want Tampered exceeds size limit", res)
	}
	if inf.bytesRead > MaxMemoriaSnapshotBytes+1 || !inf.closed {
		t.Fatalf("unbounded file read=%d closed=%v", inf.bytesRead, inf.closed)
	}
}

func TestOpenPinnedOutcomeSnapshot_NilFSReadFailuresAndNoDetailLeak(t *testing.T) {
	now := time.Date(2026, 12, 26, 16, 0, 0, 0, time.UTC)
	validHex := strings.Repeat("c", 64)
	pin := makeValidTurnloopPin("Team.v1", validHex, now)

	// Valid pin + nil FS -> untampered MissingEvidence.
	_, res := OpenPinnedOutcomeSnapshot(nil, pin, now)
	if !res.Abstained || res.Tampered || res.Reason != contract.ReasonMissingEvidence || res.Detail != "memoria snapshot filesystem is nil" {
		t.Fatalf("nil FS: got %+v", res)
	}

	assertNoLeak := func(name string, got AdvisoryCheckResult) {
		t.Helper()
		for _, secret := range []string{"/private/host/path", "supersecret-token", "Team.v1", validHex} {
			if strings.Contains(got.Detail, secret) {
				t.Errorf("%s leaked %q in Detail: %q", name, secret, got.Detail)
			}
		}
	}

	// Missing file and open errors map to untampered "pinned memoria snapshot unavailable".
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"not_exist", fmt.Errorf("open /private/host/path token=supersecret-token: %w", fs.ErrNotExist)},
		{"permission", fmt.Errorf("open /private/host/path token=supersecret-token: %w", fs.ErrPermission)},
		{"custom_open", errors.New("boom /private/host/path supersecret-token")},
		{"nil_file_nil_err", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy := &evSpyFS{openFn: func(string) (fs.File, error) { return nil, tc.err }}
			_, got := OpenPinnedOutcomeSnapshot(spy, pin, now)
			if !got.Abstained || got.Tampered || got.Reason != contract.ReasonMissingEvidence || got.Detail != "pinned memoria snapshot unavailable" {
				t.Fatalf("%s: got %+v, want untampered unavailable", tc.name, got)
			}
			assertNoLeak(tc.name, got)
		})
	}

	// Mid-read I/O error maps to untampered "failed reading pinned memoria snapshot" and closes handle.
	ef := &evErrReadFile{name: validHex + ".json", err: errors.New("read /private/host/path supersecret-token")}
	spyRead := &evSpyFS{openFn: func(string) (fs.File, error) { return ef, nil }}
	_, got := OpenPinnedOutcomeSnapshot(spyRead, pin, now)
	if !got.Abstained || got.Tampered || got.Reason != contract.ReasonMissingEvidence || got.Detail != "failed reading pinned memoria snapshot" {
		t.Fatalf("read error: got %+v, want untampered failed reading", got)
	}
	if !ef.closed {
		t.Error("errored file handle was not closed")
	}
	assertNoLeak("read_error", got)
}

func TestOpenPinnedOutcomeSnapshot_CurrentTrapAndConcurrency(t *testing.T) {
	now := time.Date(2026, 12, 26, 16, 0, 0, 0, time.UTC)
	snap := makeValidTurnloopSnap("turnloop-outcomes", now, 2)
	raw, pinHex := marshalPinnedSnap(t, snap)
	altSnap := makeValidTurnloopSnap("turnloop-outcomes", now, 5)
	altRaw, altHex := marshalPinnedSnap(t, altSnap)
	tamperHex := strings.Repeat("d", 64)
	missHex := strings.Repeat("e", 64)

	backing := fstest.MapFS{
		"turnloop-outcomes/" + pinHex + ".json":    {Data: raw},
		"turnloop-outcomes/" + tamperHex + ".json": {Data: []byte(`{"tampered":true}`)},
		"turnloop-outcomes/current":                {Data: []byte(altHex + "\n")},
		"turnloop-outcomes/current.json":           {Data: altRaw},
	}
	spy := &evSpyFS{openFn: backing.Open}

	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				switch (id + i) % 3 {
				case 0:
					got, res := OpenPinnedOutcomeSnapshot(spy, makeValidTurnloopPin("turnloop-outcomes", pinHex, now), now)
					if res.Abstained || !res.Usable || len(got.Records) != 2 {
						errCh <- fmt.Errorf("valid read mismatch: len=%d res=%+v", len(got.Records), res)
						return
					}
				case 1:
					_, res := OpenPinnedOutcomeSnapshot(spy, makeValidTurnloopPin("turnloop-outcomes", tamperHex, now), now)
					if !res.Abstained || !res.Tampered || res.Detail != "pinned memoria snapshot sha256 mismatch" {
						errCh <- fmt.Errorf("tamper read mismatch: %+v", res)
						return
					}
				case 2:
					_, res := OpenPinnedOutcomeSnapshot(spy, makeValidTurnloopPin("turnloop-outcomes", missHex, now), now)
					if !res.Abstained || res.Tampered || res.Detail != "pinned memoria snapshot unavailable" {
						errCh <- fmt.Errorf("missing read mismatch: %+v", res)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	for _, p := range spy.openedPaths() {
		if strings.Contains(p, "current") {
			t.Fatalf("OpenPinnedOutcomeSnapshot touched forbidden current path %q", p)
		}
	}
}

func makeValidTurnloopSnap(room string, now time.Time, count int) MemoriaOutcomeSnapshot {
	recs := make([]MemoriaAggregateRecord, count)
	for i := 0; i < count; i++ {
		recs[i] = MemoriaAggregateRecord{
			WorkloadClass:         contract.WorkClassTest,
			PolicyVersion:         fmt.Sprintf("pol-v%03d", i),
			ObservedCount:         1,
			VerifiedProgressCount: 1,
		}
	}
	return MemoriaOutcomeSnapshot{
		Schema:         MemoriaExportSchema,
		Room:           room,
		GeneratedAtUTC: now.Add(-time.Minute),
		Records:        recs,
	}
}

func makeValidTurnloopPin(room, shaHex string, now time.Time) *contract.MemoriaPin {
	return &contract.MemoriaPin{
		Room:          room,
		VersionSHA256: shaHex,
		ObservedAt:    now.Add(-30 * time.Second),
		MaxAge:        10 * time.Minute,
		Trusted:       true,
	}
}

func marshalPinnedSnap(t *testing.T, snap MemoriaOutcomeSnapshot) ([]byte, string) {
	t.Helper()
	raw, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return raw, sha256HexEv(raw)
}

func sha256HexEv(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

type evSpyFS struct {
	mu     sync.Mutex
	opens  []string
	openFn func(string) (fs.File, error)
}

func (s *evSpyFS) Open(name string) (fs.File, error) {
	s.mu.Lock()
	s.opens = append(s.opens, name)
	fn := s.openFn
	s.mu.Unlock()
	if fn != nil {
		return fn(name)
	}
	return nil, fs.ErrNotExist
}

func (s *evSpyFS) openCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.opens)
}

func (s *evSpyFS) openedPaths() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.opens))
	copy(out, s.opens)
	return out
}

type evFakeInfo struct {
	name string
	size int64
}

func (i evFakeInfo) Name() string       { return i.name }
func (i evFakeInfo) Size() int64        { return i.size }
func (i evFakeInfo) Mode() fs.FileMode  { return 0o600 }
func (i evFakeInfo) ModTime() time.Time { return time.Time{} }
func (i evFakeInfo) IsDir() bool        { return false }
func (i evFakeInfo) Sys() any           { return nil }

type evInfiniteFile struct {
	name      string
	limit     int // 0 means unbounded
	bytesRead int64
	closed    bool
}

func (f *evInfiniteFile) Stat() (fs.FileInfo, error) { return evFakeInfo{name: f.name}, nil }
func (f *evInfiniteFile) Close() error               { f.closed = true; return nil }
func (f *evInfiniteFile) Read(p []byte) (int, error) {
	if f.limit > 0 {
		rem := int64(f.limit) - f.bytesRead
		if rem <= 0 {
			return 0, io.EOF
		}
		if int64(len(p)) > rem {
			p = p[:rem]
		}
	}
	for i := range p {
		p[i] = ' '
	}
	f.bytesRead += int64(len(p))
	return len(p), nil
}

type evErrReadFile struct {
	name   string
	err    error
	closed bool
}

func (f *evErrReadFile) Stat() (fs.FileInfo, error) { return evFakeInfo{name: f.name}, nil }
func (f *evErrReadFile) Close() error               { f.closed = true; return nil }
func (f *evErrReadFile) Read([]byte) (int, error)   { return 0, f.err }
