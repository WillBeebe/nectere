package compute

import (
	"bytes"
	"errors"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func TestEvidenceUsageCounters(t *testing.T) {
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	t.Setenv("NECTERE_USAGE_DIR", "")
	builder, pub := testBuilderIdentity(t)

	t.Run("inline", func(t *testing.T) {
		baseline := telemetry.Default().Snapshot().Usage
		workspace := t.TempDir()
		writeTestFile(t, workspace, "a.txt", []byte("a"))
		writeTestFile(t, workspace, "b.txt", []byte("b"))
		job := testJob("a.txt", "b.txt")

		wire, err := BuildEvidenceAuto(job, workspace, &builder, t.TempDir(), 0)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]uint64{"speculum_outputs": 2, "speculum_receipts": 1, "compute_inline_ok": 1}
		assertEvidenceUsage(t, baseline, want)

		// Both requesters inspect the manifest before invoking the inline verifier.
		if refs, err := ParseDetachedFiles(job, wire, pub); err != nil || len(refs) != 0 {
			t.Fatalf("ParseDetachedFiles(inline) returned %d refs, err = %v", len(refs), err)
		}
		assertEvidenceUsage(t, baseline, want)
		if _, err := VerifyEvidence(testJob("other.txt"), wire, pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("VerifyEvidence with mismatched job = %v, want ErrInvalidEvidence", err)
		}
		assertEvidenceUsage(t, baseline, want)
		if _, err := VerifyEvidence(job, wire, pub); err != nil {
			t.Fatal(err)
		}
		want["speculum_verified"] = 1
		assertEvidenceUsage(t, baseline, want)
	})

	t.Run("detached fallback", func(t *testing.T) {
		baseline := telemetry.Default().Snapshot().Usage
		workspace := t.TempDir()
		artifactDir := t.TempDir()
		writeTestFile(t, workspace, "a.txt", []byte("a"))
		// This fits the inline raw-byte limit and exceeds the encoded wire limit.
		writeTestFile(t, workspace, "b.bin", bytes.Repeat([]byte("b"), 10<<10))
		job := testJob("a.txt", "b.bin")

		if _, err := BuildEvidence(job, workspace, &builder); !errors.Is(err, ErrEvidenceTooLarge) {
			t.Fatalf("BuildEvidence = %v, want ErrEvidenceTooLarge", err)
		}
		assertEvidenceUsage(t, baseline, nil)
		if _, err := BuildEvidenceAuto(job, workspace, &builder, artifactDir, 1); !errors.Is(err, ErrEvidenceTooLarge) {
			t.Fatalf("BuildEvidenceAuto with artifact limit = %v, want ErrEvidenceTooLarge", err)
		}
		assertEvidenceUsage(t, baseline, nil)

		wire, err := BuildEvidenceAuto(job, workspace, &builder, artifactDir, 0)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]uint64{"speculum_outputs": 2, "speculum_receipts": 1, "compute_detached_ok": 1}
		assertEvidenceUsage(t, baseline, want)

		refs, err := ParseDetachedFiles(job, wire, pub)
		if err != nil || len(refs) != 2 {
			t.Fatalf("ParseDetachedFiles(detached) returned %d refs, err = %v", len(refs), err)
		}
		assertEvidenceUsage(t, baseline, want)
		partial := t.TempDir()
		writeTestFile(t, partial, refs[0].SHA256, []byte("a"))
		if _, err := VerifyDetachedEvidence(job, wire, pub, partial); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("VerifyDetachedEvidence with second artifact missing = %v, want ErrInvalidEvidence", err)
		}
		assertEvidenceUsage(t, baseline, want)
		if _, err := VerifyDetachedEvidence(job, wire, pub, artifactDir); err != nil {
			t.Fatal(err)
		}
		want["speculum_verified"] = 1
		assertEvidenceUsage(t, baseline, want)
	})
}

func assertEvidenceUsage(t *testing.T, baseline, want map[string]uint64) {
	t.Helper()
	got := telemetry.Default().Snapshot().Usage
	for _, event := range []string{"speculum_outputs", "speculum_receipts", "compute_inline_ok", "compute_detached_ok", "speculum_verified"} {
		if delta := got[event] - baseline[event]; delta != want[event] {
			t.Errorf("%s increment = %d, want %d", event, delta, want[event])
		}
	}
}
