package exchange

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/portus"
)

func TestPortusComputeUsage(t *testing.T) {
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	t.Setenv("NECTERE_USAGE_DIR", "")

	reqKeys, reqPeer := makeTestPeer(t, "usage-req", "a", "1")
	provKeys, provPeer := makeTestPeer(t, "usage-prov", "b", "2")
	reqCfg := makeMultiPeerConfig(t, "usage-req", []PeerConfig{provPeer})
	provCfg := makeMultiPeerConfig(t, "usage-prov", []PeerConfig{reqPeer})
	root := evalTempDir(t)
	provCfg.WorkspaceRoot = filepath.Join(root, "jobs")
	provCfg.ArtifactDir = filepath.Join(root, "artifacts")
	makePrivateDir(t, provCfg.WorkspaceRoot)
	makePrivateDir(t, provCfg.ArtifactDir)
	provCfg.Profiles = []compute.Profile{
		makeExtProfile(t, root, "inline", 100, 1024, 0, []string{"out/inline.txt"}, nil),
		makeExtProfile(t, root, "detached", 100, 1024, 0, []string{"out/a.bin", "out/b.bin"}, nil),
	}
	provCfg.Profile = compute.Profile{}

	factory := func(s leaseworker.Spec) (compute.Runner, error) {
		return &fakeExchangeRunner{spec: s, writeFn: func(workspace string, job compute.Job) error {
			for i, name := range job.Outputs {
				data := []byte("inline")
				if job.Profile == "detached" {
					data = bytes.Repeat([]byte{byte(i + 1)}, 32<<10)
				}
				if err := os.WriteFile(filepath.Join(workspace, name), data, 0o600); err != nil {
					return err
				}
			}
			return nil
		}}, nil
	}
	req, _, _ := setupPairedInMemory(t, time.Now().UTC().Truncate(time.Second), reqCfg, reqKeys, factory, provCfg, provKeys, factory)
	call := func(ctx context.Context, _ string, cmd Command) (Response, error) {
		return req.request(ctx, cmd)
	}
	runJob := func(profile string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		request := func(cmd Command) Response {
			t.Helper()
			resp, err := req.request(ctx, cmd)
			if err != nil {
				t.Fatalf("%s %s: %v", profile, cmd.Op, err)
			}
			return resp
		}
		job := request(Command{Op: "offer", Profile: profile}).Offer
		id := job.Request.RequestID
		decision := request(Command{Op: "reserve", Job: job}).Decision
		request(Command{Op: "start", ID: id, Fence: decision.Fence})
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			status := request(Command{Op: "status", ID: id}).Decision
			if status.State == compute.Released {
				if status.Reason != "" {
					t.Fatalf("%s job failed: %s", profile, status.Reason)
				}
				return id
			}
			select {
			case <-ticker.C:
			case <-ctx.Done():
				t.Fatalf("%s job did not settle: %v", profile, ctx.Err())
			}
		}
	}

	before := telemetry.Default().Snapshot().Usage
	assertUsage := func(ok, failed, resumes, resumedBytes, verified uint64) {
		t.Helper()
		after := telemetry.Default().Snapshot().Usage
		for event, want := range map[string]uint64{
			"portus_compute_ok": ok, "portus_compute_error": failed,
			"portus_resumed_ok": resumes, "portus_resumed_bytes": resumedBytes,
			"speculum_verified": verified,
		} {
			if got := after[event] - before[event]; got != want {
				t.Errorf("%s incremented by %d, want %d", event, got, want)
			}
		}
	}

	inline := runJob("inline")
	if paths, err := fetchJobArtifactsWithCall(t.Context(), reqCfg, "", inline, filepath.Join(root, "inline"), portus.Options{}, call); err != nil || len(paths) != 0 {
		t.Fatalf("inline fetch: %v, %v", paths, err)
	}
	assertUsage(0, 0, 0, 0, 0)

	detached := runJob("detached")
	dest := filepath.Join(root, "detached")
	const limit = 2048
	for attempt := uint64(1); attempt <= 2; attempt++ {
		_, err := fetchJobArtifactsWithCall(t.Context(), reqCfg, "", detached, dest, portus.Options{MaxBytes: limit}, call)
		if !errors.Is(err, portus.ErrInterrupted) {
			t.Fatalf("limited fetch: %v, want ErrInterrupted", err)
		}
		assertUsage(0, attempt, 0, 0, 0)
	}
	if paths, err := fetchJobArtifactsWithCall(t.Context(), reqCfg, "", detached, dest, portus.Options{}, call); err != nil || len(paths) != 2 {
		t.Fatalf("resumed fetch: %v, %v", paths, err)
	}
	assertUsage(2, 2, 1, 2*limit, 1)
}
