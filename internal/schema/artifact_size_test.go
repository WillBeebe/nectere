package schema_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// maxTrackedArtifactBytes caps tracked files in git to prevent accidental
// commits of multi-megabyte training datasets, model checkpoints, or media.
const maxTrackedArtifactBytes = 1 << 20 // 1 MiB

// oversizedArtifactAllowlist enumerates the only tracked files permitted to
// exceed maxTrackedArtifactBytes, each pinned with its upper bound in bytes.
var oversizedArtifactAllowlist = map[string]int64{
	"experiments/latent-coordination/cogito/memory/elora/shared/learned/decisions.bin.gz": 4 << 20,
	"internal/contextelastic/ce_app_fari_gen.go":                                          4 << 20,
	"internal/swarm/testdata/member_pin_oracle.json":                                      4 << 20,
}

func TestNoOversizedTrackedArtifacts(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	cmd := exec.Command("git", "-C", root, "ls-files", "-z")
	out, err := cmd.Output()
	if err != nil {
		t.Skipf("git ls-files unavailable: %v", err)
	}

	seenAllowlisted := make(map[string]bool, len(oversizedArtifactAllowlist))
	for _, raw := range bytes.Split(out, []byte{0}) {
		if len(raw) == 0 {
			continue
		}
		rel := filepath.ToSlash(string(raw))
		info, err := os.Stat(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			continue
		}
		sz := info.Size()
		if limit, ok := oversizedArtifactAllowlist[rel]; ok {
			seenAllowlisted[rel] = true
			if sz > limit {
				t.Errorf("%s: size %d bytes exceeds pinned allowlist limit %d bytes", rel, sz, limit)
			}
			continue
		}
		if sz > maxTrackedArtifactBytes {
			t.Errorf("%s: tracked file is %.2f MiB (limit %.2f MiB); archive large datasets/weights outside git or add a justified allowlist entry in internal/schema/artifact_size_test.go",
				rel, float64(sz)/(1<<20), float64(maxTrackedArtifactBytes)/(1<<20))
		}
	}

	for rel := range oversizedArtifactAllowlist {
		if !seenAllowlisted[rel] {
			if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(rel))); err != nil && strings.Contains(err.Error(), "no such file") {
				t.Errorf("stale oversizedArtifactAllowlist entry %q no longer exists", rel)
			} else if !seenAllowlisted[rel] {
				t.Errorf("stale oversizedArtifactAllowlist entry %q is not tracked by git", rel)
			}
		}
	}
}
