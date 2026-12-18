package swarm

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/scriptum/link"
)

const (
	// The parent sets the data directory. Without it the helper test skips.
	fariDrillDirEnv = "NECTERE_FARI_DRILL_DIR"
	fariDrillPrefix = "FARI-DRILL "
	fariDrillSecret = "Use a quarter-second retry interval."
)

// fariDrill is what two local workers saw before the daemon stopped.
type fariDrill struct {
	SwarmID string                   `json:"swarm_id"`
	Convs   map[string]string        `json:"convs"`
	Frames  []FariFrame              `json:"frames"`
	Inbox   map[string]*FariResponse `json:"inbox"`
	Read    map[string]*FariResponse `json:"read"`
}

func openFariDrillManager(t *testing.T, dir string) *Manager {
	t.Helper()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	return mgr
}

// runFariDrill has two workers exchange say, which and clarify, then leaves a
// multipart message open. acked runs after each turn returns to its sender.
func runFariDrill(t *testing.T, mgr *Manager, acked func(FariFrame)) *fariDrill {
	t.Helper()
	ctx := t.Context()
	coord := "conv-coord-fari-drill"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Fari restart drill", GoalPurpose: "Verify private threads across a daemon restart", CoordinatorConvID: coord,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	d := &fariDrill{SwarmID: snap.SwarmID, Convs: map[string]string{}, Inbox: map[string]*FariResponse{}, Read: map[string]*FariResponse{}}
	for _, name := range []string{"one", "two"} {
		rec, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: d.SwarmID, CallerConvID: coord, Name: name, Role: RoleWorker, Brief: "worker " + name})
		if err != nil {
			t.Fatalf("SpawnMember(%s): %v", name, err)
		}
		d.Convs[name] = rec.ConversationID
	}
	send := func(from, to, kind, text, reply string) FariFrame {
		t.Helper()
		res, err := mgr.Fari(ctx, d.SwarmID, d.Convs[from], FariRequest{Action: "send", Peer: to, Kind: kind, Text: text, ReplyTo: reply})
		if err != nil || len(res.Frames) != 1 || res.Count != len(d.Frames)+1 {
			t.Fatalf("%s from %s: %+v, err=%v", kind, from, res, err)
		}
		d.Frames = append(d.Frames, res.Frames[0])
		if acked != nil {
			acked(res.Frames[0])
		}
		return res.Frames[0]
	}
	said := send("one", "two", "say", fariDrillSecret, "")
	asked := send("two", "one", "which", "Do you mean 250 ms per attempt or for all attempts?", said.ID)
	send("one", "two", "clarify", "250 ms per attempt.", asked.ID)
	send("two", "one", "part", "The budget also ", "")
	for name, peer := range map[string]string{"one": "two", "two": "one"} {
		d.Inbox[name] = fariDrillCall(t, mgr, d, name, FariRequest{Action: "inbox"})
		d.Read[name] = fariDrillCall(t, mgr, d, name, FariRequest{Action: "read", Peer: peer})
	}
	want := FariThread{Peer: "two", Root: d.Frames[3].Root, Count: 4}
	if in := d.Inbox["one"]; len(in.Threads) != 1 || in.Threads[0] != want || len(d.Read["two"].Frames) != 4 || d.Read["two"].Root != want.Root {
		t.Fatalf("drill did not publish four turns: inbox=%+v read=%+v", in, d.Read["two"])
	}
	return d
}

func fariDrillCall(t *testing.T, mgr *Manager, d *fariDrill, name string, req FariRequest) *FariResponse {
	t.Helper()
	res, err := mgr.Fari(t.Context(), d.SwarmID, d.Convs[name], req)
	if err != nil {
		t.Fatalf("%s %s: %v", name, req.Action, err)
	}
	return res
}

// crashFariDrill runs the exchange in a second process and kills it once the
// last turn is acknowledged. The daemon gets no chance to close or flush.
func crashFariDrill(t *testing.T, dir string, env ...string) *fariDrill {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFariRestartDrillHelper$", "-test.count=1", "-test.timeout=3m")
	cmd.Env = append(os.Environ(), fariDrillDirEnv+"="+dir)
	cmd.Env = append(cmd.Env, env...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	// The helper exits when this pipe closes, so a failed parent leaves nothing behind.
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdin.Close()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var d *fariDrill
	var acked []string
	var other []string
	lines := bufio.NewScanner(stdout)
	lines.Buffer(nil, 1<<20)
	for d == nil && lines.Scan() {
		line, ok := strings.CutPrefix(lines.Text(), fariDrillPrefix)
		if !ok {
			other = append(other, lines.Text())
			continue
		}
		var msg struct {
			Acked string     `json:"acked"`
			Drill *fariDrill `json:"drill"`
		}
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			t.Fatalf("helper line %q: %v", line, err)
		}
		if msg.Acked != "" {
			acked = append(acked, msg.Acked)
		}
		d = msg.Drill
	}
	// Kill only the helper this test started.
	killErr := cmd.Process.Kill()
	waitErr := cmd.Wait()
	if d == nil {
		t.Fatalf("helper ended before the drill finished: kill=%v wait=%v\nstdout: %s\nstderr: %s", killErr, waitErr, strings.Join(other, "\n"), stderr.String())
	}
	if killErr != nil || cmd.ProcessState.ExitCode() != -1 {
		t.Fatalf("helper was not killed: kill=%v wait=%v state=%v", killErr, waitErr, cmd.ProcessState)
	}
	ids := make([]string, len(d.Frames))
	for i, f := range d.Frames {
		ids[i] = f.ID
	}
	if !slices.Equal(acked, ids) {
		t.Fatalf("helper acknowledged %v, drill recorded %v", acked, ids)
	}
	return d
}

// TestFariRestartDrillHelper is the daemon that crashFariDrill kills.
func TestFariRestartDrillHelper(t *testing.T) {
	dir := os.Getenv(fariDrillDirEnv)
	if dir == "" {
		t.Skip("helper process for the Fari crash drill")
	}
	report := func(v any) {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(os.Stdout, "%s%s\n", fariDrillPrefix, raw)
	}
	mgr := openFariDrillManager(t, dir)
	d := runFariDrill(t, mgr, func(f FariFrame) { report(map[string]string{"acked": f.ID}) })
	report(map[string]*fariDrill{"drill": d})
	// Never close the manager. Wait here for the parent's SIGKILL.
	_, _ = io.Copy(io.Discard, os.Stdin)
	os.Exit(3)
}

// assertNoFariThreadData fails if any file under the data directory holds a
// private message or the identity of one of its frames.
func assertNoFariThreadData(t *testing.T, dir string, d *fariDrill) {
	t.Helper()
	needles := [][]byte{[]byte(fariDrillSecret), []byte("250 ms per attempt")}
	for _, f := range d.Frames {
		needles = append(needles, []byte(f.ID), []byte(f.Root))
	}
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, needle := range needles {
			if bytes.Contains(raw, needle) {
				t.Errorf("%s retains private thread data %q", path, needle)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// With durability off a restart ends every private thread. Both workers are
// still enrolled and their next conversation starts a fresh ledger.
func assertFariThreadGone(t *testing.T, mgr *Manager, dir string, d *fariDrill) {
	t.Helper()
	for name, peer := range map[string]string{"one": "two", "two": "one"} {
		if in := fariDrillCall(t, mgr, d, name, FariRequest{Action: "inbox"}); len(in.Threads) != 0 {
			t.Fatalf("%s still lists a thread after restart: %+v", name, in.Threads)
		}
		if read := fariDrillCall(t, mgr, d, name, FariRequest{Action: "read", Peer: peer}); read.Count != 0 || read.Root != "" || len(read.Frames) != 0 {
			t.Fatalf("%s still reads the thread after restart: %+v", name, read)
		}
	}
	assertNoFariThreadData(t, dir, d)
	ctx := t.Context()
	if _, err := mgr.Fari(ctx, d.SwarmID, d.Convs["one"], FariRequest{
		Action: "send", Peer: "two", Kind: "which", Text: "again?", ReplyTo: d.Frames[1].ID,
	}); err == nil {
		t.Fatal("a reply to a lost frame was accepted")
	}
	fresh, err := mgr.Fari(ctx, d.SwarmID, d.Convs["one"], FariRequest{Action: "send", Peer: "two", Kind: "say", Text: "start over"})
	if err != nil || fresh.Count != 1 || fresh.Root == d.Frames[0].Root {
		t.Fatalf("expected a fresh ledger after restart: %+v, err=%v", fresh, err)
	}
}

func TestFariRestartLosesThreadsByDefault(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	t.Run("graceful", func(t *testing.T) {
		dir := t.TempDir()
		mgr := openFariDrillManager(t, dir)
		d := runFariDrill(t, mgr, nil)
		mgr.Close()
		mgr = openFariDrillManager(t, dir)
		defer mgr.Close()
		assertFariThreadGone(t, mgr, dir, d)
	})
	t.Run("crash", func(t *testing.T) {
		dir := t.TempDir()
		d := crashFariDrill(t, dir)
		mgr := openFariDrillManager(t, dir)
		defer mgr.Close()
		assertFariThreadGone(t, mgr, dir, d)
	})
}
