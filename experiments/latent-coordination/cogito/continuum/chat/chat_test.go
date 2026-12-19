package chat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// A child instance of this test binary implements the decoder line protocol.
func TestWorker(t *testing.T) {
	if os.Getenv("CONTINUUM_CHAT_TEST") != "1" {
		t.Skip("worker subprocess")
	}
	fmt.Println("ready")
	in := json.NewDecoder(os.Stdin)
	out := json.NewEncoder(os.Stdout)
	for {
		var m []map[string]string
		if in.Decode(&m) != nil || len(m) != 1 || m[0]["role"] != "user" {
			return
		}
		value := m[0]["content"]
		switch value {
		case "stall":
			time.Sleep(time.Minute)
		case "broken":
			out.Encode("incomplete reply")
			out.Encode(map[string]string{"error": "private diagnostic"})
		default:
			out.Encode("reply ")
			out.Encode(value)
		}
		out.Encode(nil)
	}
}

func worker(t *testing.T) *Engine {
	t.Helper()
	e := New()
	e.command = func() (*exec.Cmd, error) {
		cmd := exec.Command(os.Args[0], "-test.run=^TestWorker$")
		cmd.Env = append(os.Environ(), "CONTINUUM_CHAT_TEST=1")
		return cmd, nil
	}
	t.Cleanup(e.Close)
	return e
}

func TestLaunchOffline(t *testing.T) {
	cache := t.TempDir()
	t.Setenv("COGITO_CACHE", cache)
	cmd, err := decoder()
	if err != nil {
		t.Fatal(err)
	}
	if cmd.Path != filepath.Join(cache, "env", "bin", "python") ||
		!slices.Contains(cmd.Args, filepath.Join("..", "live", "decoder.py")) ||
		!slices.Contains(cmd.Environ(), "HF_HUB_OFFLINE=1") ||
		!slices.Contains(cmd.Environ(), "COGITO_MODEL_DIR=large") {
		t.Fatal("unexpected decoder configuration")
	}
}

func TestConcurrentIndependentRequests(t *testing.T) {
	e := worker(t)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	cmd := e.cmd
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			request := fmt.Sprintf("mind %d\n👋", i)
			got, err := e.Ask([]Message{{"user", request}})
			if err != nil || got != "reply "+request {
				t.Errorf("crossed responses or failed worker: %v", err)
			}
		})
	}
	wg.Wait()
	if cmd != e.cmd {
		t.Fatal("did not reuse resident decoder")
	}
}

func TestFailureRecovery(t *testing.T) {
	e := worker(t)
	if got, err := e.Ask([]Message{{"user", "broken"}}); got != "" || err == nil || strings.Contains(err.Error(), "private") {
		t.Fatal("failed to suppress partial response or diagnostic")
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	e.timeout = 100 * time.Millisecond
	if got, err := e.Ask([]Message{{"user", "stall"}}); got != "" || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("missing timeout", err)
	}
	e.timeout = 5 * time.Second
	if got, err := e.Ask([]Message{{"user", "fresh"}}); got != "reply fresh" || err != nil {
		t.Fatal("lost synchronization", err)
	}
	e.Close()
	if err := e.Start(); !errors.Is(err, context.Canceled) {
		t.Fatal("reopened closed engine")
	}
}

func TestInputBounds(t *testing.T) {
	e := worker(t)
	for _, messages := range [][]Message{nil, {{"other", "x"}}, {{"user", strings.Repeat("x", 65537)}}} {
		if _, err := e.Ask(messages); err == nil || e.cmd != nil {
			t.Fatal("invalid input reached worker")
		}
	}
}
