package reproduction

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/portus"
	"github.com/WillBeebe/speculum"
)

func TestPortusPublishUsage(t *testing.T) {
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	t.Setenv("NECTERE_USAGE_DIR", "")

	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(dir, "src")
	dst := filepath.Join(dir, "dst")
	payload := []byte("reproduced output")
	if err := os.WriteFile(src, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	approval := speculum.FileDigest{SHA256: digestBytes(payload), Size: int64(len(payload))}

	before := telemetry.Default().Snapshot().Usage
	assertUsage := func(ok, failed, resumes, resumedBytes uint64) {
		t.Helper()
		after := telemetry.Default().Snapshot().Usage
		for event, want := range map[string]uint64{
			"portus_publish_ok": ok, "portus_publish_error": failed,
			"portus_resumed_ok": resumes, "portus_resumed_bytes": resumedBytes,
		} {
			if got := after[event] - before[event]; got != want {
				t.Errorf("%s incremented by %d, want %d", event, got, want)
			}
		}
	}
	runPublish := func(opts portus.Options) error {
		return publish(t.Context(), src, dst, approval, opts)
	}

	const limit = 3
	if err := runPublish(portus.Options{MaxBytes: limit}); !errors.Is(err, portus.ErrInterrupted) {
		t.Fatalf("limited publish: %v, want ErrInterrupted", err)
	}
	assertUsage(0, 1, 0, 0)

	if err := runPublish(portus.Options{}); err != nil {
		t.Fatalf("resumed publish: %v", err)
	}
	assertUsage(1, 1, 1, limit)

	if err := runPublish(portus.Options{}); err != nil {
		t.Fatalf("idempotent publish: %v", err)
	}
	assertUsage(1, 1, 1, limit)

	if err := os.WriteFile(dst, []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := runPublish(portus.Options{}); err == nil {
		t.Fatal("publish accepted corrupt existing destination")
	}
	assertUsage(1, 2, 1, limit)
}
