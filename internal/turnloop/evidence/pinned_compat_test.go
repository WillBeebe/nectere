package evidence

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/WillBeebe/memoria/contracttest"
	"github.com/WillBeebe/memoria/pinned"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func turnLoopRoomAllowed(room string) bool {
	return validateRoomName(room) == nil
}

func TestPinnedReadContract(t *testing.T) {
	contracttest.RunReadContract(t, pinned.Read)
}

func TestTurnLoopRoomPolicyContract(t *testing.T) {
	contracttest.RunNectereRoomPolicy(t, turnLoopRoomAllowed)

	// Verify pinned.Read enforces the exact same policy through opts.RoomCheck
	// (accepting Team.v1 and safe64 while rejecting leak/ID/syntax tokens before I/O).
	safe64 := strings.Repeat("room-x-", 9) + "z"
	payload := []byte(`{"ok":true}`)
	pin := contracttest.PinBytes(payload)
	opts := pinned.Options{
		MaxBytes:  MaxMemoriaSnapshotBytes,
		RoomCheck: turnLoopRoomAllowed,
	}

	for _, room := range []string{"turnloop-outcomes", "Team.v1", safe64, "A", "room:123456"} {
		mfs := fstest.MapFS{room + "/" + pin + ".json": {Data: payload}}
		got, err := pinned.Read(mfs, room, pin, opts)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("pinned.Read(%q) with turnLoopRoomAllowed = (%d bytes, %v), want payload", room, len(got), err)
		}
	}

	for _, reject := range []string{
		"", "_lead", "-lead", ".lead", "a..b", "a/b", "a\\b", "a\x00b", "a b",
		strings.Repeat("z", 65),
		"swm-abc", "SWM-abc", "conv:1", "CONV:1",
		"prompt:x", "transcript:x", "system_prompt:x", "user_message:x",
		"chain_of_thought:x", "deliberation:x", "secret:x", "password:x", "api_key:x",
		"room-550e8400-e29b-41d4-a716-446655440000", "deadbeefdeadbeef", "a1234567",
	} {
		if _, err := pinned.Read(fstest.MapFS{}, reject, pin, opts); !errors.Is(err, pinned.ErrInvalidRoom) {
			t.Errorf("pinned.Read(%q) with turnLoopRoomAllowed = %v, want ErrInvalidRoom", reject, err)
		}
	}
}

func TestTurnLoopReaderCompatibilityMatrix(t *testing.T) {
	if MaxMemoriaSnapshotBytes != 4<<20 {
		t.Fatalf("MaxMemoriaSnapshotBytes = %d, want %d", MaxMemoriaSnapshotBytes, 4<<20)
	}

	now := time.Date(2026, 12, 26, 16, 0, 0, 0, time.UTC)
	opts := pinned.Options{
		MaxBytes:  MaxMemoriaSnapshotBytes,
		RoomCheck: turnLoopRoomAllowed,
	}

	// Cap boundary: exact 4 MiB accepted; 4 MiB + 1 byte rejected with ErrTooLarge.
	exact4MiB := bytes.Repeat([]byte("m"), MaxMemoriaSnapshotBytes)
	exactPin := contracttest.PinBytes(exact4MiB)
	over4MiB := bytes.Repeat([]byte("m"), MaxMemoriaSnapshotBytes+1)
	overPin := contracttest.PinBytes(over4MiB)
	capFS := fstest.MapFS{
		"Team.v1/" + exactPin + ".json": {Data: exact4MiB},
		"Team.v1/" + overPin + ".json":  {Data: over4MiB},
	}
	got, err := pinned.Read(capFS, "Team.v1", exactPin, opts)
	if err != nil || len(got) != MaxMemoriaSnapshotBytes {
		t.Fatalf("exact 4MiB read failed: len=%d err=%v", len(got), err)
	}
	if _, err := pinned.Read(capFS, "Team.v1", overPin, opts); !errors.Is(err, pinned.ErrTooLarge) {
		t.Fatalf("4MiB+1 read = %v, want ErrTooLarge", err)
	}

	// Canonical outcome snapshot with trailing '\n':
	// pinned.Read verifies the exact hashed bytes (including '\n'), and
	// OpenPinnedOutcomeSnapshot trims trailing '\n' before canonical JSON equality.
	snap := MemoriaOutcomeSnapshot{
		Schema:         MemoriaExportSchema,
		Room:           "Team.v1",
		GeneratedAtUTC: now.Add(-time.Minute),
		Records: []MemoriaAggregateRecord{{
			WorkloadClass:         contract.WorkClassTest,
			PolicyVersion:         "deterministic-v1",
			ObservedCount:         1,
			VerifiedProgressCount: 1,
		}},
	}
	canon, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	withNewline := append(append([]byte(nil), canon...), '\n')
	nlPin := contracttest.PinBytes(withNewline)
	nlFS := fstest.MapFS{
		"Team.v1/" + nlPin + ".json": {Data: withNewline},
		"Team.v1/current":            {Data: []byte("poisoned-current")},
	}
	pinMeta := &contract.MemoriaPin{
		Room:          "Team.v1",
		VersionSHA256: nlPin,
		ObservedAt:    now.Add(-30 * time.Second),
		MaxAge:        10 * time.Minute,
		Trusted:       true,
	}
	raw, err := pinned.Read(nlFS, pinMeta.Room, pinMeta.VersionSHA256, opts)
	if err != nil || !bytes.Equal(raw, withNewline) {
		t.Fatalf("pinned.Read(Team.v1) with newline = (%d bytes, %v)", len(raw), err)
	}
	gotSnap, check := OpenPinnedOutcomeSnapshot(nlFS, pinMeta, now)
	if check.Abstained || !check.Usable || check.Reason != contract.ReasonOK || len(gotSnap.Records) != 1 {
		t.Fatalf("OpenPinnedOutcomeSnapshot(Team.v1, trailing nl) = (%+v, %+v)", gotSnap, check)
	}

	// Pre-I/O trust/age/tie precedence vs nil fs.FS:
	// CheckMemoriaPin must abstain with StaleAuthority before touching root (even nil root).
	stalePin := *pinMeta
	stalePin.ObservedAt = now.Add(-time.Hour)
	_, staleRes := OpenPinnedOutcomeSnapshot(nil, &stalePin, now)
	if !staleRes.Abstained || staleRes.Reason != contract.ReasonStaleAuthority || staleRes.Tampered {
		t.Fatalf("stale pin with nil root = %+v, want ReasonStaleAuthority Tampered=false", staleRes)
	}

	// Valid pin + nil root -> ErrNilFS maps to MissingEvidence, Tampered=false.
	if _, err := pinned.Read(nil, pinMeta.Room, pinMeta.VersionSHA256, opts); !errors.Is(err, pinned.ErrNilFS) {
		t.Fatalf("pinned.Read(nil) = %v, want ErrNilFS", err)
	}
	_, nilFSRes := OpenPinnedOutcomeSnapshot(nil, pinMeta, now)
	if !nilFSRes.Abstained || nilFSRes.Reason != contract.ReasonMissingEvidence || nilFSRes.Tampered {
		t.Fatalf("valid pin with nil root = %+v, want MissingEvidence Tampered=false", nilFSRes)
	}

	// Error -> Tampered matrix verification against current OpenPinnedOutcomeSnapshot behavior.
	if _, err := pinned.Read(fstest.MapFS{}, pinMeta.Room, pinMeta.VersionSHA256, opts); !errors.Is(err, pinned.ErrNotFound) || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing = %v, want ErrNotFound wrapping fs.ErrNotExist", err)
	}
	_, missRes := OpenPinnedOutcomeSnapshot(fstest.MapFS{}, pinMeta, now)
	if !missRes.Abstained || missRes.Reason != contract.ReasonMissingEvidence || missRes.Tampered {
		t.Fatalf("missing file res = %+v, want MissingEvidence Tampered=false", missRes)
	}

	tamperFS := fstest.MapFS{
		"Team.v1/" + nlPin + ".json": {Data: append(append([]byte(nil), withNewline...), ' ')},
	}
	if _, err := pinned.Read(tamperFS, pinMeta.Room, pinMeta.VersionSHA256, opts); !errors.Is(err, pinned.ErrDigestMismatch) {
		t.Fatalf("tampered = %v, want ErrDigestMismatch", err)
	}
	_, tamperRes := OpenPinnedOutcomeSnapshot(tamperFS, pinMeta, now)
	if !tamperRes.Abstained || tamperRes.Reason != contract.ReasonMissingEvidence || !tamperRes.Tampered {
		t.Fatalf("tampered res = %+v, want MissingEvidence Tampered=true", tamperRes)
	}

	overSnapFS := fstest.MapFS{
		"Team.v1/" + overPin + ".json": {Data: over4MiB},
	}
	overMeta := *pinMeta
	overMeta.VersionSHA256 = overPin
	_, overRes := OpenPinnedOutcomeSnapshot(overSnapFS, &overMeta, now)
	if !overRes.Abstained || overRes.Reason != contract.ReasonMissingEvidence || !overRes.Tampered {
		t.Fatalf("oversize res = %+v, want MissingEvidence Tampered=true", overRes)
	}
}
