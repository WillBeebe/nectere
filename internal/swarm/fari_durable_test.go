package swarm

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nexum/v3/nex"
)

func fariDrillSend(t *testing.T, mgr *Manager, d *fariDrill, from, to, kind, text, reply string) *FariResponse {
	t.Helper()
	return fariDrillCall(t, mgr, d, from, FariRequest{Action: "send", Peer: to, Kind: kind, Text: text, ReplyTo: reply})
}

func fariCursorPath(thread string) string {
	return strings.TrimSuffix(thread, fariThreadExt) + fariCursorExt
}

func fariDrillJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// assertFariThreadStored checks what a stopped daemon left behind: one private
// sealed file for the thread, its read cursor and no key beside them.
func assertFariThreadStored(t *testing.T, dir, path string, d *fariDrill) {
	t.Helper()
	store, err := os.Stat(filepath.Dir(path))
	if err != nil || store.Mode().Perm() != 0o700 {
		t.Fatalf("thread store: %v, err=%v", store, err)
	}
	for _, name := range []string{path, fariCursorPath(path)} {
		file, err := os.Stat(name)
		if err != nil || file.Mode().Perm() != 0o600 {
			t.Fatalf("%s: %v, err=%v", filepath.Base(name), file, err)
		}
	}
	if entries, err := os.ReadDir(filepath.Dir(path)); err != nil || len(entries) != 2 {
		t.Fatalf("expected only the thread and its cursor in the store, got %d entries, err=%v", len(entries), err)
	}
	assertNoFariPlaintext(t, dir, d)
	key, err := nexumledger.ReadVaultKey(filepath.Join(dir, "vault.key"))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, key) || bytes.Contains(raw, []byte(hex.EncodeToString(key))) {
		t.Fatal("thread file contains the vault key")
	}
}

func TestFariRestartRestoresDurableThreads(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	for _, stop := range []string{"graceful", "crash"} {
		t.Run(stop, func(t *testing.T) {
			dir := t.TempDir()
			var d *fariDrill
			if stop == "crash" {
				d = crashFariDrill(t, dir, true)
			} else {
				daemon := startFariDaemon(t, dir, true)
				d = runFariDrill(t, daemon.mgr, nil)
				daemon.stop()
			}
			daemon := startFariDaemon(t, dir, true)
			mgr := daemon.mgr
			_, path := fariDrillThread(t, mgr, d, "one", "two")
			assertFariThreadStored(t, dir, path, d)

			// Both workers see the same root, count, frame IDs, tokens and
			// read cursor.
			for name, peer := range map[string]string{"one": "two", "two": "one"} {
				if got, want := fariDrillJSON(t, fariDrillCall(t, mgr, d, name, FariRequest{Action: "inbox"})), fariDrillJSON(t, d.Inbox[name]); got != want {
					t.Fatalf("%s inbox after restart: %s, want %s", name, got, want)
				}
				if got, want := fariDrillJSON(t, fariDrillCall(t, mgr, d, name, FariRequest{Action: "read", Peer: peer})), fariDrillJSON(t, d.Read[name]); got != want {
					t.Fatalf("%s read after restart: %s, want %s", name, got, want)
				}
			}
			// A client resumes from its acknowledged cursor and gets the rest.
			acked := d.Inbox["one"].Threads[0].Acked
			rest := fariDrillCall(t, mgr, d, "one", FariRequest{Action: "read", Peer: "two", AfterSeq: acked})
			if acked != 2 || d.Inbox["two"].Threads[0].Acked != 3 || len(rest.Frames) != 2 || rest.Frames[0].ID != d.Frames[2].ID {
				t.Fatalf("resume from cursor %d returned %+v", acked, rest.Frames)
			}

			// The replicas stay pinned to the stored call. The handset that
			// carries the next packet is new and has a call ID of its own.
			c, _ := fariDrillThread(t, mgr, d, "one", "two")
			replicas := c.stream
			c.mu.Lock()
			wire := c.wire
			c.mu.Unlock()
			if wire != nil || replicas[0].CallID() != d.Call || replicas[1].CallID() != d.Call {
				t.Fatalf("restored replicas use call %q, want %q without a handset", replicas[0].CallID(), d.Call)
			}
			pair, call, err := link.NewPair(fari.PrefixV1)
			if err != nil {
				t.Fatal(err)
			}
			pair.Close()
			if call == d.Call {
				t.Fatal("a fresh handset pair reused the stored call ID")
			}

			end := fariDrillSend(t, mgr, d, "two", "one", "end", "covers retries.", d.Frames[3].ID)
			if end.Count != 5 || end.Frames[0].Seq != 5 || end.Frames[0].Text != "The budget also covers retries." {
				t.Fatalf("could not finish the open message: %+v", end)
			}
			if said := fariDrillSend(t, mgr, d, "one", "two", "say", "Noted.", ""); said.Count != 6 {
				t.Fatalf("new turn did not continue the ledger: %+v", said)
			}
			asked := fariDrillSend(t, mgr, d, "two", "one", "which", "Per attempt, including the first?", d.Frames[2].ID)
			if asked.Count != 7 || asked.Frames[0].ReplyTo != d.Frames[2].ID {
				t.Fatalf("could not reply to a frame from before the restart: %+v", asked)
			}
			c.mu.Lock()
			wire = c.wire
			c.mu.Unlock()
			if wire == nil || c.stream != replicas || c.stream[0].CallID() != d.Call {
				t.Fatal("sending after a restore replaced the restored replicas")
			}

			// Turns added to a restored thread survive the next restart too,
			// and so does a cursor moved after the restore.
			fariDrillCall(t, mgr, d, "one", FariRequest{Action: "read", Peer: "two", AfterSeq: 7})
			mgr = daemon.restart(true)
			read := fariDrillCall(t, mgr, d, "one", FariRequest{Action: "read", Peer: "two"})
			if read.Count != 7 || read.Root != asked.Root || len(read.Frames) != 7 ||
				read.Frames[4].ID != end.Frames[0].ID || read.Frames[6].ID != asked.Frames[0].ID {
				t.Fatalf("second restart lost turns: %+v", read)
			}
			if in := fariDrillCall(t, mgr, d, "one", FariRequest{Action: "inbox"}); in.Threads[0].Acked != 7 {
				t.Fatalf("second restart lost the cursor: %+v", in.Threads)
			}
		})
	}
	t.Run("default unset", func(t *testing.T) {
		t.Setenv(EnvFariDurable, "0")
		if err := os.Unsetenv(EnvFariDurable); err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		mgr, err := NewManager(nil, dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		d := runFariDrill(t, mgr, nil)
		mgr.Close()
		reopened, err := NewManager(nil, dir, dir, nil)
		if err != nil {
			t.Fatalf("reopen NewManager: %v", err)
		}
		defer reopened.Close()
		if got, want := fariDrillJSON(t, fariDrillCall(t, reopened, d, "one", FariRequest{Action: "inbox"})), fariDrillJSON(t, d.Inbox["one"]); got != want {
			t.Fatalf("inbox with %s unset: %s, want %s", EnvFariDurable, got, want)
		}
		if got, want := fariDrillJSON(t, fariDrillCall(t, reopened, d, "two", FariRequest{Action: "read", Peer: "one"})), fariDrillJSON(t, d.Read["two"]); got != want {
			t.Fatalf("read with %s unset: %s, want %s", EnvFariDurable, got, want)
		}
	})
}

// storedFariDrill leaves two stored threads behind a stopped daemon: the
// drill between one and two, and a single turn between one and three.
func storedFariDrill(t *testing.T) (daemon *fariDaemon, d *fariDrill, path, other string) {
	t.Helper()
	daemon = startFariDaemon(t, t.TempDir(), true)
	d = runFariDrill(t, daemon.mgr, nil)
	fariDrillSend(t, daemon.mgr, d, "one", "three", "say", "A second thread.", "")
	fariDrillCall(t, daemon.mgr, d, "three", FariRequest{Action: "read", Peer: "one", AfterSeq: 1})
	_, path = fariDrillThread(t, daemon.mgr, d, "one", "two")
	_, other = fariDrillThread(t, daemon.mgr, d, "one", "three")
	daemon.stop()
	return daemon, d, path, other
}

// A thread that fails any check is gone as a whole and its file is moved out
// of the way. The other thread and the swarm keep working.
func assertFariThreadSetAside(t *testing.T, mgr *Manager, d *fariDrill, path string) {
	t.Helper()
	if in := fariDrillCall(t, mgr, d, "two", FariRequest{Action: "inbox"}); len(in.Threads) != 0 {
		t.Fatalf("a rejected thread is listed: %+v", in.Threads)
	}
	if read := fariDrillCall(t, mgr, d, "one", FariRequest{Action: "read", Peer: "two"}); read.Count != 0 || len(read.Frames) != 0 {
		t.Fatalf("a rejected thread is readable: %+v", read)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("rejected thread file is still in place: %v", err)
	}
	if _, err := os.Stat(path + fariThreadRejected); err != nil {
		t.Fatalf("rejected thread file was not set aside: %v", err)
	}
	if in := fariDrillCall(t, mgr, d, "three", FariRequest{Action: "inbox"}); len(in.Threads) != 1 || in.Threads[0].Peer != "one" || in.Threads[0].Count != 1 {
		t.Fatalf("the undamaged thread did not load: %+v", in.Threads)
	}
	fresh := fariDrillSend(t, mgr, d, "one", "two", "say", "start over", "")
	if fresh.Count != 1 || fresh.Root == d.Frames[0].Root {
		t.Fatalf("expected a fresh ledger beside the rejected thread: %+v", fresh)
	}
}

// storedFariThread is a thread file split into its preamble and every
// length-prefixed record.
type storedFariThread struct {
	pre []byte
	rec [][]byte
}

func readStoredFariThread(t *testing.T, path string) storedFariThread {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	n := len(fariThreadMagic) + fariThreadNonce
	if len(raw) < n {
		t.Fatalf("thread file has %d bytes", len(raw))
	}
	stored := storedFariThread{pre: raw[:n]}
	for rest := raw[n:]; len(rest) > 0; {
		size := 4 + int(binary.BigEndian.Uint32(rest))
		if size > len(rest) {
			t.Fatalf("record %d runs past the end of the file", len(stored.rec))
		}
		stored.rec, rest = append(stored.rec, rest[:size]), rest[size:]
	}
	return stored
}

func (s storedFariThread) bytes() []byte {
	return bytes.Join(append([][]byte{s.pre}, s.rec...), nil)
}

func TestFariDurableRejectsDamagedThread(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	// The stored drill holds a header and four packets.
	damage := map[string]func(mine, other storedFariThread) []byte{
		"tampered record": func(mine, _ storedFariThread) []byte {
			mine.rec[2][len(mine.rec[2])-1] ^= 1
			return mine.bytes()
		},
		"tampered header": func(mine, _ storedFariThread) []byte {
			mine.rec[0][len(mine.rec[0])-1] ^= 1
			return mine.bytes()
		},
		"garbage": func(_, _ storedFariThread) []byte {
			return bytes.Repeat([]byte{0xa5}, 300)
		},
		"garbage after the preamble": func(mine, _ storedFariThread) []byte {
			return append(mine.pre, bytes.Repeat([]byte{0, 0, 0, 40}, 80)...)
		},
		"reordered records": func(mine, _ storedFariThread) []byte {
			mine.rec[2], mine.rec[3] = mine.rec[3], mine.rec[2]
			return mine.bytes()
		},
		"missing record": func(mine, _ storedFariThread) []byte {
			mine.rec = slices.Delete(mine.rec, 2, 3)
			return mine.bytes()
		},
		"repeated record": func(mine, _ storedFariThread) []byte {
			mine.rec = append(mine.rec, mine.rec[4])
			return mine.bytes()
		},
		"copied from another thread": func(_, other storedFariThread) []byte {
			return other.bytes()
		},
		"record from another thread": func(mine, other storedFariThread) []byte {
			mine.rec[1] = other.rec[1]
			return mine.bytes()
		},
	}
	for name, change := range damage {
		t.Run(name, func(t *testing.T) {
			daemon, d, path, other := storedFariDrill(t)
			mine := readStoredFariThread(t, path)
			if len(mine.rec) != 5 {
				t.Fatalf("stored drill has %d records, want a header and four packets", len(mine.rec))
			}
			if err := os.WriteFile(path, change(mine, readStoredFariThread(t, other)), 0o600); err != nil {
				t.Fatal(err)
			}
			assertFariThreadSetAside(t, daemon.restart(true), d, path)
		})
	}
}

// resealFariThread rewrites a stored thread under valid seals, as someone
// holding the store key could. Only the signed ledger can still reject it.
func resealFariThread(t *testing.T, dir, swarmID, path string, change func(*fariThreadHeader, []fariThreadPacket) []fariThreadPacket) {
	t.Helper()
	vault, err := nexumledger.ReadVaultKey(filepath.Join(dir, "vault.key"))
	if err != nil {
		t.Fatal(err)
	}
	aead, err := fariThreadAEAD(vault, swarmID)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	pre := raw[:len(fariThreadMagic)+fariThreadNonce]
	aad := fariThreadAAD(swarmID, strings.TrimSuffix(filepath.Base(path), fariThreadExt), pre[len(fariThreadMagic):])
	r := &fariThreadReader{r: bufio.NewReader(bytes.NewReader(raw[len(pre):])), aead: aead, aad: aad}
	var head fariThreadHeader
	if err := r.next(&head); err != nil {
		t.Fatal(err)
	}
	var packets []fariThreadPacket
	for {
		var packet fariThreadPacket
		if err := r.next(&packet); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		packets = append(packets, packet)
	}
	before := fariDrillJSON(t, []any{head, packets})
	packets = change(&head, packets)
	if fariDrillJSON(t, []any{head, packets}) == before {
		t.Fatal("the forgery changed nothing")
	}
	out := slices.Clone(pre)
	for n := range len(packets) + 1 {
		var v any = head
		if n > 0 {
			v = packets[n-1]
		}
		record, err := sealFariThreadRecord(aead, aad, uint64(n), v)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, record...)
	}
	if err := os.WriteFile(path, out, 0o600); err != nil {
		t.Fatal(err)
	}
}

// Encryption alone does not decide what loads. Every packet must still verify
// against the pinned call, the enrolled keys and the ledger before it.
func TestFariDurableRejectsForgedLedger(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	forge := map[string]func(*fariThreadHeader, []fariThreadPacket) []fariThreadPacket{
		"packets out of order": func(_ *fariThreadHeader, p []fariThreadPacket) []fariThreadPacket {
			p[1], p[2] = p[2], p[1]
			return p
		},
		"missing packet": func(_ *fariThreadHeader, p []fariThreadPacket) []fariThreadPacket {
			return slices.Delete(p, 1, 2)
		},
		"wrong sender": func(_ *fariThreadHeader, p []fariThreadPacket) []fariThreadPacket {
			p[0].Sender = p[1].Sender
			return p
		},
		"altered packet": func(_ *fariThreadHeader, p []fariThreadPacket) []fariThreadPacket {
			p[3].Packet = bytes.Replace(p[3].Packet, []byte(`"part"`), []byte(`"say"`), 1)
			return p
		},
		"another call": func(head *fariThreadHeader, p []fariThreadPacket) []fariThreadPacket {
			head.Call += "-other"
			return p
		},
		"another swarm": func(head *fariThreadHeader, p []fariThreadPacket) []fariThreadPacket {
			head.Swarm += "-other"
			return p
		},
		"unknown version": func(head *fariThreadHeader, p []fariThreadPacket) []fariThreadPacket {
			head.Version++
			return p
		},
		"swapped writers": func(head *fariThreadHeader, p []fariThreadPacket) []fariThreadPacket {
			head.Names[0], head.Names[1] = head.Names[1], head.Names[0]
			return p
		},
	}
	for name, change := range forge {
		t.Run(name, func(t *testing.T) {
			daemon, d, path, _ := storedFariDrill(t)
			resealFariThread(t, daemon.dir, d.SwarmID, path, change)
			assertFariThreadSetAside(t, daemon.restart(true), d, path)
		})
	}
}

// A file cut exactly between two records looks like a daemon that stopped one
// turn earlier. Nothing stored can tell the two apart, so the shorter verified
// history loads. Both replicas agree on it and the lost turn is simply absent.
func TestFariDurableThreadCutBetweenRecordsRestoresPrefix(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	daemon, d, path, _ := storedFariDrill(t)
	stored := readStoredFariThread(t, path)
	stored.rec = stored.rec[:4]
	if err := os.WriteFile(path, stored.bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	mgr := daemon.restart(true)
	read := fariDrillCall(t, mgr, d, "two", FariRequest{Action: "read", Peer: "one"})
	if read.Count != 3 || read.Root != d.Frames[2].Root || len(read.Frames) != 3 {
		t.Fatalf("expected the three verified turns before the cut: %+v", read)
	}
	if _, err := mgr.Fari(t.Context(), d.SwarmID, d.Convs["two"], FariRequest{
		Action: "send", Peer: "one", Kind: "end", Text: "covers retries.", ReplyTo: d.Frames[3].ID,
	}); err == nil {
		t.Fatal("finished a multipart message whose first part was cut away")
	}
}

// A crash can stop the daemon inside an append. That turn was never
// acknowledged, so the thread returns at its last whole record and the next
// turn is stored right after it.
func TestFariDurableThreadCutInsideRecordRestoresPrefix(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	// Bytes kept of the fourth packet, the last record of the stored drill.
	cuts := map[string]func(last int) int{
		"inside the length prefix": func(int) int { return 2 },
		"after the length prefix":  func(int) int { return 4 },
		"inside the sealed packet": func(last int) int { return last - 7 },
		"one byte short":           func(last int) int { return last - 1 },
	}
	for name, keep := range cuts {
		t.Run(name, func(t *testing.T) {
			daemon, d, path, _ := storedFariDrill(t)
			stored := readStoredFariThread(t, path)
			whole := len(stored.bytes()) - len(stored.rec[4])
			if err := os.WriteFile(path, stored.bytes()[:whole+keep(len(stored.rec[4]))], 0o600); err != nil {
				t.Fatal(err)
			}
			mgr := daemon.restart(true)
			read := fariDrillCall(t, mgr, d, "two", FariRequest{Action: "read", Peer: "one"})
			if read.Count != 3 || read.Root != d.Frames[2].Root || len(read.Frames) != 3 {
				t.Fatalf("expected the three acknowledged turns before the cut: %+v", read)
			}
			if info, err := os.Stat(path); err != nil || info.Size() != int64(whole) {
				t.Fatalf("partial record was not cut away: %v, err=%v, want %d bytes", info, err, whole)
			}
			if _, err := os.Stat(path + fariThreadRejected); !os.IsNotExist(err) {
				t.Fatalf("a thread with a torn tail was set aside: %v", err)
			}
			// The next turn continues both the ledger and the file.
			said := fariDrillSend(t, mgr, d, "one", "two", "say", "Resending the part that was lost.", "")
			if said.Count != 4 {
				t.Fatalf("new turn did not continue the restored ledger: %+v", said)
			}
			again := fariDrillCall(t, daemon.restart(true), d, "two", FariRequest{Action: "read", Peer: "one"})
			if again.Count != 4 || again.Root != said.Root || len(again.Frames) != 4 || again.Frames[3].ID != said.Frames[0].ID {
				t.Fatalf("turn stored after the cut did not survive a restart: %+v", again)
			}
		})
	}
}

// The first write carries the preamble, the header and the first packet. A
// crash inside it leaves a file that never stored an acknowledged turn. The
// thread is absent, the file is removed and nothing is set aside.
func TestFariDurableThreadCutInsideFirstWriteIsEmpty(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	cuts := map[string]func(s storedFariThread) int{
		"inside the preamble":     func(s storedFariThread) int { return len(s.pre) - 3 },
		"inside the header":       func(s storedFariThread) int { return len(s.pre) + len(s.rec[0]) - 5 },
		"inside the first packet": func(s storedFariThread) int { return len(s.pre) + len(s.rec[0]) + len(s.rec[1]) - 5 },
	}
	for name, size := range cuts {
		t.Run(name, func(t *testing.T) {
			daemon, d, path, _ := storedFariDrill(t)
			stored := readStoredFariThread(t, path)
			if err := os.WriteFile(path, stored.bytes()[:size(stored)], 0o600); err != nil {
				t.Fatal(err)
			}
			mgr := daemon.restart(true)
			if in := fariDrillCall(t, mgr, d, "two", FariRequest{Action: "inbox"}); len(in.Threads) != 0 {
				t.Fatalf("a thread without a stored turn is listed: %+v", in.Threads)
			}
			for _, gone := range []string{path, path + fariThreadRejected, fariCursorPath(path)} {
				if _, err := os.Stat(gone); !os.IsNotExist(err) {
					t.Fatalf("%s was left behind: %v", filepath.Base(gone), err)
				}
			}
			if in := fariDrillCall(t, mgr, d, "three", FariRequest{Action: "inbox"}); len(in.Threads) != 1 || in.Threads[0].Count != 1 {
				t.Fatalf("the undamaged thread did not load: %+v", in.Threads)
			}
			if fresh := fariDrillSend(t, mgr, d, "one", "two", "say", "start over", ""); fresh.Count != 1 || fresh.Root == d.Frames[0].Root {
				t.Fatalf("expected a fresh ledger: %+v", fresh)
			}
		})
	}
}

func TestFariDurableRejectsChangedMember(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	daemon, d, path, _ := storedFariDrill(t)
	mgr := daemon.restart(true)
	ls, err := mgr.getLive(d.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	key, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	// Re-enroll two under a new key before anyone reaches the stored thread.
	ls.mu.Lock()
	pub, err := ls.vault.PutIdentity("two", key)
	if err == nil {
		mutateMemberForTest(ls, "two", func(m *MemberRecord) { m.PublicID = pub.ID() })
	}
	ls.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	assertFariThreadSetAside(t, mgr, d, path)
}

func TestFariDurableRestoreCountsTowardLimits(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	daemon, d, path, _ := storedFariDrill(t)
	mgr := daemon.restart(true)
	ls, err := mgr.getLive(d.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	// Leave room for the stored one-turn thread but not the four-turn drill.
	filler := fariScope{Writers: [2]string{"a", "b"}}
	ls.mu.Lock()
	ls.fari = map[fariScope]*conversation{filler: {wire: &link.Mesh{}, ids: make([]string, MaxFariFrames-3)}}
	ls.mu.Unlock()
	assertFariThreadSetAside(t, mgr, d, path)

	// Restored and new conversations draw their lane IDs from one sequence.
	ls.mu.Lock()
	defer ls.mu.Unlock()
	seen := map[uint64]bool{}
	for scope, c := range ls.fari {
		if scope == filler {
			continue
		}
		if c.id == 0 || seen[c.id] || c.id > ls.fariSeq {
			t.Fatalf("conversation ID %d is unset or reused (sequence at %d)", c.id, ls.fariSeq)
		}
		seen[c.id] = true
	}
	if len(seen) != 2 {
		t.Fatalf("expected the restored thread and the fresh one, got %d", len(seen))
	}
}

type fariDrillBridge struct {
	stubRemoteControlBridge
	session RemoteFariSession
}

func (b fariDrillBridge) FariSession(swarmID, member string) (RemoteFariSession, bool) {
	return b.session, swarmID == b.session.SwarmID && member == b.session.MemberName
}

func (fariDrillBridge) WakeFari(context.Context, RemoteFariSession) error { return nil }

// Only a thread between two local members outside a draft reaches the disk.
func TestFariDurableSkipsRemoteAndDraftThreads(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	daemon := startFariDaemon(t, t.TempDir(), true)
	mgr := daemon.mgr
	d := runFariDrill(t, mgr, nil)
	_, path := fariDrillThread(t, mgr, d, "one", "two")
	ls, err := mgr.getLive(d.SwarmID)
	if err != nil {
		t.Fatal(err)
	}

	// Attach three through a remote grant.
	ls.mu.Lock()
	three := mutateMemberForTest(ls, "three", func(m *MemberRecord) { m.ComlinkPeer = "5550100" })
	ls.mu.Unlock()
	mgr.SetRemoteControlBridge(fariDrillBridge{session: RemoteFariSession{
		SwarmID: d.SwarmID, Peer: "5550100", MemberName: "three", Role: three.Role,
		ConvID: "conv-remote-three", HostConvID: three.ConversationID, PublicID: three.PublicID, SessionID: "grant-1",
	}})
	if remote := fariDrillSend(t, mgr, d, "one", "three", "say", "To a remote attachment.", ""); remote.Count != 1 {
		t.Fatalf("remote thread: %+v", remote)
	}

	// Open a draft conversation between one and two beside their general one.
	task, err := mgr.CreateTask(CreateTaskRequest{SwarmID: d.SwarmID, CallerConvID: d.Convs["coordinator"], Name: "delay", Purpose: "Agree on the retry interval"})
	if err != nil {
		t.Fatal(err)
	}
	ls.mu.Lock()
	ls.scriptum = &scriptumSession{task: task.Name, taskID: task.TaskID, generation: task.Generation, draftID: "draft-1", writers: map[string]string{
		ls.aggregate.Member("one").PublicID: "one", ls.aggregate.Member("two").PublicID: "two",
	}}
	ls.mu.Unlock()
	draft, err := mgr.Fari(t.Context(), d.SwarmID, d.Convs["one"], FariRequest{Action: "send", Peer: "two", TaskName: "delay", Kind: "say", Text: "About the draft."})
	if err != nil || draft.Count != 1 {
		t.Fatalf("draft thread: %+v, err=%v", draft, err)
	}

	var stored []string
	entries, err := os.ReadDir(filepath.Dir(path))
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), fariThreadExt) {
			stored = append(stored, entry.Name())
		}
	}
	if err != nil || !slices.Equal(stored, []string{filepath.Base(path)}) {
		t.Fatalf("expected only the local thread on disk, got %v, err=%v", stored, err)
	}
	mgr = daemon.restart(true)
	in := fariDrillCall(t, mgr, d, "one", FariRequest{Action: "inbox"})
	if len(in.Threads) != 1 || in.Threads[0].Peer != "two" || in.Threads[0].TaskName != "" || in.Threads[0].Count != 4 {
		t.Fatalf("expected only the local thread after restart: %+v", in.Threads)
	}
}

func TestFariDurableRemovesClosedThreads(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	send := FariRequest{Action: "send", Peer: "two", Kind: "say", Text: "again"}
	gone := func(t *testing.T, path string) {
		t.Helper()
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("%s is still on disk: %v", filepath.Base(path), err)
		}
	}
	t.Run("uncertain delivery", func(t *testing.T) {
		daemon := startFariDaemon(t, t.TempDir(), true)
		d := runFariDrill(t, daemon.mgr, nil)
		c, path := fariDrillThread(t, daemon.mgr, d, "one", "two")
		c.mu.Lock()
		c.wire.Close()
		c.mu.Unlock()
		if _, err := daemon.mgr.Fari(t.Context(), d.SwarmID, d.Convs["one"], send); !errors.Is(err, errFariClosed) {
			t.Fatalf("expected failed delivery, got %v", err)
		}
		gone(t, path)
		gone(t, fariCursorPath(path))
		// The next call starts a new ledger and a new file under the same name.
		fresh := fariDrillCall(t, daemon.mgr, d, "one", send)
		read := fariDrillCall(t, daemon.restart(true), d, "two", FariRequest{Action: "read", Peer: "one"})
		if fresh.Count != 1 || read.Count != 1 || read.Root != fresh.Root {
			t.Fatalf("fresh call was not stored: sent %+v, restored %+v", fresh, read)
		}
	})
	t.Run("failed write", func(t *testing.T) {
		daemon := startFariDaemon(t, t.TempDir(), true)
		d := runFariDrill(t, daemon.mgr, nil)
		_, path := fariDrillThread(t, daemon.mgr, d, "one", "two")
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		// The packet was signed and opened but cannot reach the disk, so the
		// turn is not acknowledged and the call is retired.
		if _, err := daemon.mgr.Fari(t.Context(), d.SwarmID, d.Convs["one"], send); !errors.Is(err, errFariClosed) {
			t.Fatalf("expected the turn to fail, got %v", err)
		}
		gone(t, path)
		if in := fariDrillCall(t, daemon.mgr, d, "two", FariRequest{Action: "inbox"}); len(in.Threads) != 0 {
			t.Fatalf("a call with an unstored turn is still open: %+v", in.Threads)
		}
	})
	t.Run("swarm end", func(t *testing.T) {
		daemon := startFariDaemon(t, t.TempDir(), true)
		d := runFariDrill(t, daemon.mgr, nil)
		_, path := fariDrillThread(t, daemon.mgr, d, "one", "two")
		if _, err := daemon.mgr.FinishSwarmWithOptions(t.Context(), d.SwarmID, d.Convs["coordinator"], SwarmStatusCancelled, false); err != nil {
			t.Fatal(err)
		}
		gone(t, filepath.Dir(path))
	})
	t.Run("swarm end before any Fari call", func(t *testing.T) {
		daemon, d, path, _ := storedFariDrill(t)
		if err := os.WriteFile(path+fariThreadRejected, []byte("left by an earlier start"), 0o600); err != nil {
			t.Fatal(err)
		}
		mgr := daemon.restart(true)
		if _, err := mgr.FinishSwarmWithOptions(t.Context(), d.SwarmID, d.Convs["coordinator"], SwarmStatusCancelled, false); err != nil {
			t.Fatal(err)
		}
		gone(t, filepath.Dir(path))
	})
	t.Run("stopping keeps threads the run never loaded", func(t *testing.T) {
		daemon, d, _, _ := storedFariDrill(t)
		daemon.restart(true)
		mgr := daemon.restart(true)
		if in := fariDrillCall(t, mgr, d, "one", FariRequest{Action: "inbox"}); len(in.Threads) != 2 {
			t.Fatalf("an idle run lost stored threads: %+v", in.Threads)
		}
	})
}

func TestFariDurableOffRemovesStoredThreads(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	t.Run("after restart", func(t *testing.T) {
		daemon, d, path, _ := storedFariDrill(t)
		mgr := daemon.restart(false)
		// Nothing is touched until a Fari call reaches the swarm.
		if _, err := os.Stat(path); err != nil {
			t.Fatal(err)
		}
		assertFariThreadGone(t, mgr, daemon.dir, d)
		// Turning the setting back on finds nothing to restore.
		if in := fariDrillCall(t, daemon.restart(true), d, "one", FariRequest{Action: "inbox"}); len(in.Threads) != 0 {
			t.Fatalf("a removed thread came back: %+v", in.Threads)
		}
	})
	t.Run("while running", func(t *testing.T) {
		daemon := startFariDaemon(t, t.TempDir(), true)
		mgr := daemon.mgr
		d := runFariDrill(t, mgr, nil)
		_, path := fariDrillThread(t, mgr, d, "one", "two")
		mgr.SetFariDurable(false)
		// The live thread continues in memory and nothing is written again.
		end := fariDrillSend(t, mgr, d, "two", "one", "end", "covers retries.", d.Frames[3].ID)
		if end.Count != 5 {
			t.Fatalf("live thread did not continue: %+v", end)
		}
		fariDrillCall(t, mgr, d, "one", FariRequest{Action: "read", Peer: "two", AfterSeq: 5})
		if _, err := os.Stat(filepath.Dir(path)); !os.IsNotExist(err) {
			t.Fatalf("thread store survived turning durability off: %v", err)
		}
		if in := fariDrillCall(t, daemon.restart(true), d, "one", FariRequest{Action: "inbox"}); len(in.Threads) != 0 {
			t.Fatalf("an unstored thread came back: %+v", in.Threads)
		}
	})
}

func TestFariDurableSetting(t *testing.T) {
	t.Setenv(EnvFariDurable, "0")
	if err := os.Unsetenv(EnvFariDurable); err != nil {
		t.Fatal(err)
	}
	unsetDir := t.TempDir()
	unsetMgr, err := NewManager(nil, unsetDir, unsetDir, nil)
	if err != nil {
		t.Fatalf("%s unset: %v", EnvFariDurable, err)
	}
	unsetOn := unsetMgr.fariDurable.Load()
	unsetMgr.Close()
	if !unsetOn {
		t.Fatalf("%s unset should default to enabled", EnvFariDurable)
	}
	for value, want := range map[string]bool{"": true, "0": false, " 0 ": false, "1": true, " 1 ": true} {
		t.Setenv(EnvFariDurable, value)
		dir := t.TempDir()
		mgr, err := NewManager(nil, dir, dir, nil)
		if err != nil {
			t.Fatalf("%s=%q: %v", EnvFariDurable, value, err)
		}
		got := mgr.fariDurable.Load()
		mgr.Close()
		if got != want {
			t.Fatalf("%s=%q enabled=%v, want %v", EnvFariDurable, value, got, want)
		}
	}
	for _, value := range []string{"true", "on", "2"} {
		t.Setenv(EnvFariDurable, value)
		dir := t.TempDir()
		mgr, err := NewManager(nil, dir, dir, nil)
		if err == nil {
			mgr.Close()
		}
		if err == nil || !strings.Contains(err.Error(), EnvFariDurable) {
			t.Fatalf("%s=%q should stop startup, got %v", EnvFariDurable, value, err)
		}
	}
}

// Independent threads store their turns concurrently. Turns from both sides
// of one thread still reach its file in ledger order.
func TestFariDurableConcurrentThreads(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	daemon := startFariDaemon(t, t.TempDir(), true)
	mgr := daemon.mgr
	d := runFariDrill(t, mgr, nil)
	const turns = 12
	var wg sync.WaitGroup
	for _, pair := range [][2]string{{"one", "three"}, {"three", "one"}, {"two", "three"}, {"three", "two"}} {
		wg.Go(func() {
			for range turns {
				if _, err := mgr.Fari(t.Context(), d.SwarmID, d.Convs[pair[0]], FariRequest{Action: "send", Peer: pair[1], Kind: "say", Text: "from " + pair[0]}); err != nil {
					t.Errorf("%s to %s: %v", pair[0], pair[1], err)
					return
				}
			}
		})
	}
	wg.Wait()
	before := map[string]string{}
	for _, peer := range []string{"one", "two"} {
		read := fariDrillCall(t, mgr, d, "three", FariRequest{Action: "read", Peer: peer})
		if read.Count != 2*turns {
			t.Fatalf("thread with %s has %d turns, want %d", peer, read.Count, 2*turns)
		}
		before[peer] = fariDrillJSON(t, read)
	}
	mgr = daemon.restart(true)
	for _, peer := range []string{"one", "two"} {
		if got := fariDrillJSON(t, fariDrillCall(t, mgr, d, "three", FariRequest{Action: "read", Peer: peer})); got != before[peer] {
			t.Fatalf("thread with %s changed across the restart", peer)
		}
	}
}
