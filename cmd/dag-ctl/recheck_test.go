package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/recheck"
	"github.com/WillBeebe/vestigium"
)

func recheckFile(t *testing.T, path, content string) string {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func recheckGraph(t *testing.T, now time.Time) (string, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "claims.json")
	g := vestigium.New()
	for _, node := range []struct {
		id   string
		deps []string
	}{
		{"source", nil}, {"build", []string{"source"}}, {"release", []string{"build"}}, {"independent", nil},
	} {
		_, err := g.Add(vestigium.ClaimInput{ID: node.id, Author: "test", Dependencies: node.deps, Confidence: 1, Expiry: now.Add(time.Hour), EvidenceSHA256: vestigium.DigestString(node.id)}, now.Add(-time.Hour))
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := vestigium.Save(path, g); err != nil {
		t.Fatal(err)
	}
	config := recheckFile(t, filepath.Join(dir, "bindings.json"), `{"bindings":{
 "build":{"pipeline_path":"check.yaml","inputs":{"task":"build"},"node":"verify","ttl":"4h"},
 "release":{"pipeline_path":"check.yaml","inputs":{"task":"release"},"node":"verify","ttl":"8h"},
 "independent":{"pipeline_path":"check.yaml","inputs":{"task":"independent"},"node":"verify","ttl":"12h"}
 }}`)
	recheckFile(t, filepath.Join(dir, "check.yaml"), `name: verify-claim
inputs:
  task:
    required: true
nodes:
  - id: verify
    agent: verifier
    model: Gemini Pro
    prompt: "Verify {{inputs.task}}"
`)
	return path, config
}

func reviseSource(t *testing.T, path string, now time.Time) {
	t.Helper()
	if err := vestigium.Update(path, func(g *vestigium.Graph) error {
		digest := vestigium.DigestString("new source")
		_, err := g.Revise(vestigium.ClaimRevision{ID: "source", EvidenceSHA256: &digest}, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRecheckWatch(t *testing.T) {
	now := time.Now().UTC()
	path, config := recheckGraph(t, now)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var dispatched []string
	execute := func(_ context.Context, id string, _ recheck.Binding) (recheck.Receipt, error) {
		dispatched = append(dispatched, id)
		return recheck.Receipt{RunID: "run-" + id, Digest: vestigium.DigestString(id)}, nil
	}
	passes := 0
	clock := func() time.Time {
		passes++
		if passes == 2 {
			reviseSource(t, path, now)
		}
		if passes == 30 {
			cancel()
		}
		return now
	}
	var reports bytes.Buffer
	err := runRecheck(ctx, []string{"--graph", path, "--bindings", config, "--watch", "--interval", "1ms"}, &reports, execute, clock)
	if !errors.Is(err, context.Canceled) || !slices.Equal(dispatched, []string{"build", "release"}) {
		t.Fatalf("dispatches %q, %v, %s", dispatched, err, reports.String())
	}
}

func TestRecheckRejectsBadConfigAndConcurrentRunner(t *testing.T) {
	now := time.Now().UTC()
	path, config := recheckGraph(t, now)
	reviseSource(t, path, now)
	execute := func(context.Context, string, recheck.Binding) (recheck.Receipt, error) {
		t.Fatal("unexpected pipeline")
		return recheck.Receipt{}, nil
	}
	run := func() error {
		return runRecheck(t.Context(), []string{"--graph", path, "--bindings", config}, io.Discard, execute, time.Now)
	}
	f, err := lockRecheck(path)
	if err != nil {
		t.Fatal(err)
	}
	if run() == nil {
		t.Error("accepted second runner")
	}
	f.Close()
	for _, bad := range []string{
		`{"bindings":{"build":{"pipeline_id":"a","node":"verify","ttl":"1h"},"build":{"pipeline_id":"b","node":"verify","ttl":"1h"}}}`,
		`{"bindings":{"build":{"pipeline_id":"a","PIPELINE_ID":"b","node":"verify","ttl":"1h"}}}`,
		`{"bindings":{"build":{"pipeline_id":"a","node":"verify ","ttl":"1h"}}}`,
		`{"bindings":{"build":{"pipeline_id":"a","node":"verify","ttl":"0s"}}}`,
		`{"bindings":{"build":{"pipeline_id":"a","node":"verify","ttl":"1h","cmd":"ignored"}}}`,
		`{"bindings":{"build":{"pipeline_id":"a","pipeline_path":"b","node":"verify","ttl":"1h"}}}`,
		`{"bindings":{"nonexistent":{"pipeline_id":"a","node":"verify","ttl":"1h"}}}`,
		`{"bindings":{"build":{"pipeline_id":"a","node":"verify","ttl":"1h"}}} {}`,
	} {
		recheckFile(t, config, bad)
		if run() == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	if err := runRecheck(t.Context(), []string{"--graph", path, "--bindings", config, "--concurrency", "0"}, io.Discard, execute, time.Now); err == nil {
		t.Error("accepted --concurrency 0")
	}
	if err := runRecheck(t.Context(), []string{"--graph", path, "--bindings", config, "--backoff", "-1s"}, io.Discard, execute, time.Now); err == nil {
		t.Error("accepted negative --backoff")
	}
}

func TestRecheckWatchConcurrencyAndBackoffRecovery(t *testing.T) {
	now := time.Now().UTC()
	path, config := recheckGraph(t, now)
	// Expire both build (via source revision) and independent at the same time.
	reviseSource(t, path, now)
	if err := vestigium.Update(path, func(g *vestigium.Graph) error {
		exp := now.Add(-time.Minute)
		_, err := g.Revise(vestigium.ClaimRevision{ID: "independent", Expiry: &exp}, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var mu sync.Mutex
	attempts := map[string]int{}
	curTime := now
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		curTime = curTime.Add(10 * time.Millisecond)
		return curTime
	}
	execute := func(_ context.Context, id string, _ recheck.Binding) (recheck.Receipt, error) {
		mu.Lock()
		attempts[id]++
		n := attempts[id]
		mu.Unlock()
		if id == "build" && n == 1 {
			return recheck.Receipt{RunID: "fail-build"}, errors.New("transient failure")
		}
		if id == "release" {
			cancel()
		}
		return recheck.Receipt{RunID: "ok-" + id, Digest: vestigium.DigestString(id)}, nil
	}
	var reports bytes.Buffer
	err := runRecheck(ctx, []string{
		"--graph", path, "--bindings", config,
		"--watch", "--interval", "1ms",
		"--concurrency", "4", "--backoff", "20ms", "--max-backoff", "80ms",
	}, &reports, execute, clock)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("runRecheck watch err = %v, output=%s", err, reports.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts["independent"] != 1 || attempts["build"] != 2 || attempts["release"] != 1 {
		t.Fatalf("unexpected attempts = %+v", attempts)
	}
}
