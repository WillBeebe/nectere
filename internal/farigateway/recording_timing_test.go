//go:build !google3 && (darwin || linux)

package farigateway

import (
	"context"
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/agentlisten"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/recordpolicy"
)

// Exercise both signed ledgers through the private socket, queue, encrypted
// log and reopen. Replaying the saved observations needs no active worker.
func TestAgentRecordingPreservesLiveGaps(t *testing.T) {
	const id = recordpolicy.AdaAgents
	dir := t.TempDir()
	r := farirecord.New(dir)
	defer r.Close()
	key, salt := make([]byte, 32), make([]byte, 16)
	rand.Read(key)
	rand.Read(salt)
	r.SetPolicy(func(name string, private bool) bool { return name == id && private })
	check(t, r.Start(id, key, salt))
	short, err := os.MkdirTemp("/tmp", "timing-")
	check(t, err)
	defer os.RemoveAll(short)
	path := filepath.Join(short, "a.sock")
	got := make(chan farirecord.Frame, 16)
	l, err := agentlisten.ListenChecked(path, func(f farirecord.Frame) bool {
		f.Origin = "test gateway"
		got <- f
		return r.TryCapture(id, f)
	})
	check(t, err)
	defer l.Close()
	const gap = 25 * time.Millisecond
	receiver := WithAgentRecording(Agents{noFallback(t)}, func(ctx context.Context, call string) func(farirecord.Frame) {
		time.Sleep(gap) // opening the sink must not retime the verified teach
		return agentlisten.Open(ctx, path, call)
	})
	c := clientAt(t, runPair(t, receiver, nil))
	_, ask := agentQuestion(t, c, agentOpen("text", "tokens"), "What is six times seven?")
	time.Sleep(gap)
	reply := c.expect(t, message{Type: "answer", Text: "<42>"}, "reply")
	var observed []farirecord.Frame
	deadline := time.After(5 * time.Second)
	for len(observed) == 0 || observed[len(observed)-1].ID != reply.ID {
		select {
		case f := <-got:
			observed = append(observed, f)
		case <-deadline:
			t.Fatal("no final reply in live recording")
		}
	}
	l.Close()
	r.Close()
	reopened := farirecord.New(dir)
	defer reopened.Close()
	frames, more, err := reopened.Read(id, key, 0)
	check(t, err)
	count, root, err := reopened.Verify(id, key)
	check(t, err)
	if more || len(frames) != 10 || len(frames) != len(observed) || count != len(frames) || root != frames[count-1].Hash {
		t.Fatal("incomplete replay after worker stopped")
	}
	for i, f := range frames {
		if f.At != observed[i].At || f.ID != observed[i].ID || f.Call != ask.Call || f.Origin != "test gateway" || i > 0 && f.At < frames[i-1].At {
			t.Fatalf("lost timing or provenance at frame %d", i)
		}
	}
	if frames[1].At-frames[0].At < gap.Milliseconds() || frames[5].ID != ask.ID ||
		frames[6].Kind != "clarify" || frames[6].At-frames[5].At < gap.Milliseconds() {
		t.Fatal("lost setup or inference gap")
	}
}
