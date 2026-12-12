package execruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/execagents"
)

func TestProcessAcknowledgementAndEnrollmentLifetime(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "bin"), 0755); err != nil {
		t.Fatal(err)
	}
	// The last frame is consumed before the process loses its reply.
	script := "#!/bin/sh\nread -r frame || exit 1\nprintf '%s\\n' '{\"type\":\"init_ack\",\"id\":\"init\",\"ok\":true}'\nread -r frame || exit 1\nexit 0\n"
	if err := os.WriteFile(filepath.Join(root, "bin", "member"), []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	pool, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	start := func(key string) *Process {
		t.Helper()
		proc, err := pool.Start(key, "bin/member", "")
		if err != nil {
			t.Fatal(err)
		}
		return proc
	}
	first := start("swarm\x00old")
	successor := start("swarm\x00new")
	if _, err := pool.Start("swarm\x00old", "bin/member", ""); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatal("expected existing enrollment", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := first.Exchange(ctx, execagents.IncomingMessage{ID: "early", Type: "wake"}, "turn_result"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("turn was sent before init", err)
	}
	if _, err := first.Exchange(context.Background(), execagents.IncomingMessage{ID: "init", Type: "init"}, "init_ack"); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Exchange(context.Background(), execagents.IncomingMessage{ID: "report-1", Type: "wake"}, "turn_result"); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatal("lost acknowledgement must be unknown", err)
	}
	pool.Stop("swarm\x00old")
	if pool.Get("swarm\x00new") != successor {
		t.Fatal("old stop affected a successor")
	}
	pool.StopSwarm("swarm")
	if pool.Get("swarm\x00new") != nil {
		t.Fatal("swarm stop returned before reap")
	}
}
