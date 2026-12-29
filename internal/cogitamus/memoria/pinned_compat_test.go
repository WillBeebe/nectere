package memoria_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/WillBeebe/memoria/contracttest"
	"github.com/WillBeebe/memoria/pinned"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

func TestPinnedReadContract(t *testing.T) {
	contracttest.RunReadContract(t, pinned.Read)
}

func TestCountReaderCompatibilityMatrix(t *testing.T) {
	const countCap = 4096
	if pinned.DefaultMaxBytes != countCap {
		t.Fatalf("pinned.DefaultMaxBytes = %d, want %d", pinned.DefaultMaxBytes, countCap)
	}

	// Historical legal fixtures round-trip identically via pinned.Read at the 4 KiB cap.
	root := os.DirFS("testdata")
	for _, pin := range []string{first, second} {
		raw, err := pinned.Read(root, "test", pin, pinned.Options{MaxBytes: countCap})
		if err != nil {
			t.Fatalf("pinned.Read(test, %s): %v", pin, err)
		}
		disk, err := os.ReadFile("testdata/test/" + pin + ".json")
		if err != nil {
			t.Fatalf("os.ReadFile: %v", err)
		}
		if !bytes.Equal(raw, disk) {
			t.Fatalf("pinned.Read bytes mismatch for %s", pin)
		}
		if _, err := memoria.Open(root, "test", pin); err != nil {
			t.Fatalf("memoria.Open(test, %s): %v", pin, err)
		}
	}

	// Cap boundary: exact 4,096 bytes accepted by pinned.Read; 4,097 bytes rejected with ErrTooLarge.
	exact4096 := bytes.Repeat([]byte("a"), countCap)
	exactPin := contracttest.PinBytes(exact4096)
	over4097 := bytes.Repeat([]byte("a"), countCap+1)
	overPin := contracttest.PinBytes(over4097)
	capFS := fstest.MapFS{
		"test/" + exactPin + ".json": {Data: exact4096},
		"test/" + overPin + ".json":  {Data: over4097},
	}
	gotExact, err := pinned.Read(capFS, "test", exactPin, pinned.Options{MaxBytes: countCap})
	if err != nil || !bytes.Equal(gotExact, exact4096) {
		t.Fatalf("exact 4096B read failed: len=%d err=%v", len(gotExact), err)
	}
	_, err = pinned.Read(capFS, "test", overPin, pinned.Options{MaxBytes: countCap})
	var pe *pinned.Error
	if !errors.As(err, &pe) || pe.Stage != pinned.StageRead || !errors.Is(err, pinned.ErrTooLarge) {
		t.Fatalf("4097B read = %v, want StageRead ErrTooLarge", err)
	}

	// Narrower count room grammar ^[a-z0-9][a-z0-9_-]{0,62}$ == pinned.DefaultRoomCheck.
	// Turn-loop-only broader labels (uppercase/dot/colon/64B) MUST remain rejected here.
	payload, err := os.ReadFile("testdata/test/" + first + ".json")
	if err != nil {
		t.Fatal(err)
	}
	baseJSON := string(payload)
	room63 := strings.Repeat("a", 63)
	room64 := strings.Repeat("r", 64)

	for _, room := range []string{"test", "a", "0", "a0_b-9", room63} {
		rewritten := []byte(strings.Replace(baseJSON, `"group":"test"`, `"group":"`+room+`"`, 1))
		sum := sha256.Sum256(rewritten)
		pin := hex.EncodeToString(sum[:])
		mfs := fstest.MapFS{room + "/" + pin + ".json": {Data: rewritten}}

		if !pinned.DefaultRoomCheck(room) {
			t.Fatalf("DefaultRoomCheck(%q) = false, want true", room)
		}
		if _, err := pinned.Read(mfs, room, pin, pinned.Options{MaxBytes: countCap}); err != nil {
			t.Fatalf("pinned.Read(%q) failed: %v", room, err)
		}
		if _, err := memoria.Open(mfs, room, pin); err != nil {
			t.Fatalf("memoria.Open(%q) failed: %v", room, err)
		}
	}

	for _, badRoom := range []string{
		"", "Team.v1", "A:b_c-1", room64,
		"_lead", "-lead", ".lead", "Upper", "a.b", "a:b", "a..b", "../test", "a/b",
	} {
		if pinned.DefaultRoomCheck(badRoom) {
			t.Errorf("DefaultRoomCheck(%q) = true, want false for count reader", badRoom)
		}
		mfs := fstest.MapFS{}
		_, pErr := pinned.Read(mfs, badRoom, first, pinned.Options{MaxBytes: countCap})
		if !errors.Is(pErr, pinned.ErrInvalidRoom) {
			t.Errorf("pinned.Read(%q) err = %v, want ErrInvalidRoom", badRoom, pErr)
		}
		if _, oErr := memoria.Open(mfs, badRoom, first); oErr == nil {
			t.Errorf("memoria.Open(%q) succeeded, want error", badRoom)
		}
	}

	// Error parity matrix for C2 migration: nil FS, missing file, tampered bytes, and current trap.
	if _, err := pinned.Read(nil, "test", first, pinned.Options{MaxBytes: countCap}); !errors.Is(err, pinned.ErrNilFS) {
		t.Fatalf("pinned.Read(nil) = %v, want ErrNilFS", err)
	}
	if _, err := pinned.Read(fstest.MapFS{}, "test", first, pinned.Options{MaxBytes: countCap}); !errors.Is(err, pinned.ErrNotFound) || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing snapshot = %v, want ErrNotFound wrapping fs.ErrNotExist", err)
	}
	tampered := bytes.Replace(payload, []byte(",12,0,"), []byte(",0,12,"), 1)
	tamperFS := fstest.MapFS{
		"test/" + first + ".json": {Data: tampered},
		"test/current":            {Data: []byte("poisoned")},
	}
	if _, err := pinned.Read(tamperFS, "test", first, pinned.Options{MaxBytes: countCap}); !errors.Is(err, pinned.ErrDigestMismatch) {
		t.Fatalf("tampered bytes = %v, want ErrDigestMismatch", err)
	}
	if _, err := pinned.Read(tamperFS, "test", "current", pinned.Options{MaxBytes: countCap}); !errors.Is(err, pinned.ErrInvalidPin) {
		t.Fatalf("current pin = %v, want ErrInvalidPin", err)
	}
}
