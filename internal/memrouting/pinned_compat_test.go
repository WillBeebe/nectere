package memrouting

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/WillBeebe/memoria/contracttest"
	"github.com/WillBeebe/memoria/pinned"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
)

func TestPinnedReadContract(t *testing.T) {
	contracttest.RunReadContract(t, pinned.Read)
}

func TestRoutingReaderCompatibilityMatrix(t *testing.T) {
	if MaxSnapshotBytes != 65536 {
		t.Fatalf("MaxSnapshotBytes = %d, want 65536", MaxSnapshotBytes)
	}
	if pinned.DefaultMaxBytes != 4096 {
		t.Fatalf("pinned.DefaultMaxBytes = %d, want 4096 for OpenTellSnapshot", pinned.DefaultMaxBytes)
	}

	// Cap boundary: 65,536 bytes accepted; 65,537 bytes rejected with ErrTooLarge.
	exact64K := bytes.Repeat([]byte("r"), MaxSnapshotBytes)
	exactPin := contracttest.PinBytes(exact64K)
	over64K := bytes.Repeat([]byte("r"), MaxSnapshotBytes+1)
	overPin := contracttest.PinBytes(over64K)
	capFS := fstest.MapFS{
		"routing-v1/" + exactPin + ".json": {Data: exact64K},
		"routing-v1/" + overPin + ".json":  {Data: over64K},
	}
	got, err := pinned.Read(capFS, "routing-v1", exactPin, pinned.Options{MaxBytes: MaxSnapshotBytes})
	if err != nil || !bytes.Equal(got, exact64K) {
		t.Fatalf("exact 64KiB read failed: len=%d err=%v", len(got), err)
	}
	if _, err := pinned.Read(capFS, "routing-v1", overPin, pinned.Options{MaxBytes: MaxSnapshotBytes}); !errors.Is(err, pinned.ErrTooLarge) {
		t.Fatalf("65537B read = %v, want ErrTooLarge", err)
	}

	// Sealed snapshot interoperability: SealSnapshot -> pinned.Read(MaxSnapshotBytes) -> OpenSnapshot.
	cat, err := modeltaper.BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	adv, err := NewAdvisor(cat, DefaultProbeConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := adv.Domains.ObserveSingle("go", "m1", true); err != nil {
		t.Fatal(err)
	}
	if err := adv.Partners.ObservePartner("go", "peer-alpha", true); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	ver, err := adv.SealSnapshot(dir, "routing-v1", "", 1)
	if err != nil {
		t.Fatalf("SealSnapshot: %v", err)
	}
	root := os.DirFS(dir)
	raw, err := pinned.Read(root, "routing-v1", ver, pinned.Options{MaxBytes: MaxSnapshotBytes})
	if err != nil {
		t.Fatalf("pinned.Read sealed snapshot: %v", err)
	}
	snap, err := OpenSnapshot(root, "routing-v1", ver)
	if err != nil {
		t.Fatalf("OpenSnapshot: %v", err)
	}
	canon, err := json.Marshal(snap)
	if err != nil || !bytes.Equal(raw, canon) {
		t.Fatalf("sealed snapshot bytes mismatch between pinned.Read and OpenSnapshot: err=%v", err)
	}

	// Narrower routing room grammar ^[a-z0-9][a-z0-9_-]{0,62}$ == pinned.DefaultRoomCheck.
	// Turn-loop-only broader labels (Team.v1, 64B, colon) MUST stay rejected here.
	room63 := strings.Repeat("a", 63)
	room64 := strings.Repeat("r", 64)
	for _, room := range []string{"routing-v1", "tell-room", "a", "0", "a0_b-9", room63} {
		if !roomNameRe.MatchString(room) || !pinned.DefaultRoomCheck(room) {
			t.Errorf("room %q: roomNameRe=%v DefaultRoomCheck=%v, want both true", room, roomNameRe.MatchString(room), pinned.DefaultRoomCheck(room))
		}
		_, _, sVer, err := prepareSnapshot(room, "", 1, nil, nil)
		if err != nil {
			t.Fatalf("prepareSnapshot(%q): %v", room, err)
		}
		_, snapRaw, _, _ := prepareSnapshot(room, "", 1, nil, nil)
		mfs := fstest.MapFS{room + "/" + sVer + ".json": {Data: snapRaw}}
		if _, err := pinned.Read(mfs, room, sVer, pinned.Options{MaxBytes: MaxSnapshotBytes}); err != nil {
			t.Errorf("pinned.Read(%q) failed: %v", room, err)
		}
		if _, err := OpenSnapshot(mfs, room, sVer); err != nil {
			t.Errorf("OpenSnapshot(%q) failed: %v", room, err)
		}
	}

	for _, badRoom := range []string{
		"", "Team.v1", "A:b_c-1", room64,
		"_lead", "-lead", ".lead", "Upper", "a.b", "a:b", "a..b", "../etc", "a/b",
	} {
		if roomNameRe.MatchString(badRoom) || pinned.DefaultRoomCheck(badRoom) {
			t.Errorf("badRoom %q accepted: roomNameRe=%v DefaultRoomCheck=%v", badRoom, roomNameRe.MatchString(badRoom), pinned.DefaultRoomCheck(badRoom))
		}
		if _, err := pinned.Read(fstest.MapFS{}, badRoom, ver, pinned.Options{MaxBytes: MaxSnapshotBytes}); !errors.Is(err, pinned.ErrInvalidRoom) {
			t.Errorf("pinned.Read(%q) = %v, want ErrInvalidRoom", badRoom, err)
		}
		if _, err := OpenSnapshot(fstest.MapFS{}, badRoom, ver); err == nil {
			t.Errorf("OpenSnapshot(%q) succeeded, want error", badRoom)
		}
	}

	// Error mapping matrix for C2 migration.
	if _, err := pinned.Read(nil, "routing-v1", ver, pinned.Options{MaxBytes: MaxSnapshotBytes}); !errors.Is(err, pinned.ErrNilFS) {
		t.Fatalf("nil fs = %v, want ErrNilFS", err)
	}
	if _, err := pinned.Read(fstest.MapFS{}, "routing-v1", ver, pinned.Options{MaxBytes: MaxSnapshotBytes}); !errors.Is(err, pinned.ErrNotFound) || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing = %v, want ErrNotFound wrapping fs.ErrNotExist", err)
	}
	if _, err := pinned.Read(fstest.MapFS{}, "routing-v1", "", pinned.Options{MaxBytes: MaxSnapshotBytes}); !errors.Is(err, pinned.ErrInvalidPin) {
		t.Fatalf("empty pin = %v, want ErrInvalidPin", err)
	}
	tamperFS := fstest.MapFS{
		"routing-v1/" + ver + ".json": {Data: []byte(`{"tampered":true}`)},
		"routing-v1/current":          {Data: []byte(ver)},
	}
	if _, err := pinned.Read(tamperFS, "routing-v1", ver, pinned.Options{MaxBytes: MaxSnapshotBytes}); !errors.Is(err, pinned.ErrDigestMismatch) {
		t.Fatalf("tampered = %v, want ErrDigestMismatch", err)
	}
}
