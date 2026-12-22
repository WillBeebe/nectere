package swarm

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
)

func fariDrillAcked(t *testing.T, mgr *Manager, d *fariDrill, name, peer string) int {
	t.Helper()
	for _, thread := range fariDrillCall(t, mgr, d, name, FariRequest{Action: "inbox"}).Threads {
		if thread.Peer == peer {
			return thread.Acked
		}
	}
	t.Fatalf("%s lists no thread with %s", name, peer)
	return 0
}

// A read with after_seq N acknowledges frames up to N for the caller alone.
// The cursor is kept in memory, and beside the thread when it is durable.
func TestFariResumeCursor(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	for name, durable := range map[string]bool{"memory": false, "durable": true} {
		t.Run(name, func(t *testing.T) {
			daemon := startFariDaemon(t, t.TempDir(), durable)
			mgr := daemon.mgr
			d := runFariDrill(t, mgr, nil)
			_, path := fariDrillThread(t, mgr, d, "one", "two")
			// The drill left one at 2 and two at 3 of four frames.
			for _, step := range []struct{ after, want int }{{1, 2}, {0, 2}, {3, 3}, {2, 3}, {99, 4}, {4, 4}} {
				fariDrillCall(t, mgr, d, "one", FariRequest{Action: "read", Peer: "two", AfterSeq: step.after})
				if got := fariDrillAcked(t, mgr, d, "one", "two"); got != step.want {
					t.Fatalf("after_seq %d left the cursor at %d, want %d", step.after, got, step.want)
				}
				if got := fariDrillAcked(t, mgr, d, "two", "one"); got != 3 {
					t.Fatalf("one's read moved two's cursor to %d", got)
				}
			}
			// Neither sending nor receiving a frame acknowledges it.
			fariDrillSend(t, mgr, d, "two", "one", "end", "covers retries.", d.Frames[3].ID)
			if one, two := fariDrillAcked(t, mgr, d, "one", "two"), fariDrillAcked(t, mgr, d, "two", "one"); one != 4 || two != 3 {
				t.Fatalf("a new frame moved the cursors to %d and %d", one, two)
			}
			if _, err := os.Stat(fariCursorPath(path)); durable != (err == nil) {
				t.Fatalf("cursor file with durable=%v: %v", durable, err)
			}
			if !durable {
				if _, err := os.Stat(filepath.Dir(path)); !os.IsNotExist(err) {
					t.Fatalf("a thread store exists with durability off: %v", err)
				}
				return
			}
			mgr = daemon.restart(true)
			if one, two := fariDrillAcked(t, mgr, d, "one", "two"), fariDrillAcked(t, mgr, d, "two", "one"); one != 4 || two != 3 {
				t.Fatalf("restart moved the cursors to %d and %d", one, two)
			}
			rest := fariDrillCall(t, mgr, d, "one", FariRequest{Action: "read", Peer: "two", AfterSeq: 4})
			if len(rest.Frames) != 1 || rest.Frames[0].Seq != 5 {
				t.Fatalf("resume from the cursor returned %+v", rest.Frames)
			}
		})
	}
}

// The cursor only advises a reader where to resume. A cursor file that cannot
// be trusted resets it and the verified thread still loads.
func TestFariResumeCursorFileDamage(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	damage := map[string]func(t *testing.T, cursor, other string){
		"garbage": func(t *testing.T, cursor, _ string) {
			if err := os.WriteFile(cursor, []byte("not a sealed cursor, and long enough to hold a nonce"), 0o600); err != nil {
				t.Fatal(err)
			}
		},
		"copied from another thread": func(t *testing.T, cursor, other string) {
			raw, err := os.ReadFile(other)
			if err == nil {
				err = os.WriteFile(cursor, raw, 0o600)
			}
			if err != nil {
				t.Fatal(err)
			}
		},
		"missing": func(t *testing.T, cursor, _ string) {
			if err := os.Remove(cursor); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, change := range damage {
		t.Run(name, func(t *testing.T) {
			daemon, d, path, other := storedFariDrill(t)
			change(t, fariCursorPath(path), fariCursorPath(other))
			mgr := daemon.restart(true)
			read := fariDrillCall(t, mgr, d, "one", FariRequest{Action: "read", Peer: "two"})
			if read.Count != 4 || read.Root != d.Frames[3].Root {
				t.Fatalf("the thread did not load beside a damaged cursor: %+v", read)
			}
			if one, two := fariDrillAcked(t, mgr, d, "one", "two"), fariDrillAcked(t, mgr, d, "two", "one"); one != 0 || two != 0 {
				t.Fatalf("an untrusted cursor was applied: %d and %d", one, two)
			}
			// The reader acknowledges again and that cursor is stored. The
			// other thread kept its own.
			fariDrillCall(t, mgr, d, "one", FariRequest{Action: "read", Peer: "two", AfterSeq: 1})
			mgr = daemon.restart(true)
			if one, two, three := fariDrillAcked(t, mgr, d, "one", "two"), fariDrillAcked(t, mgr, d, "two", "one"), fariDrillAcked(t, mgr, d, "three", "one"); one != 1 || two != 0 || three != 1 {
				t.Fatalf("cursors after a reset: one=%d two=%d three=%d", one, two, three)
			}
		})
	}
}
