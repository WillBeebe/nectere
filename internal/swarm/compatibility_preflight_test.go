package swarm

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

func TestNewManagerPreflightRejectsBeforeCreatingState(t *testing.T) {
	for _, mode := range []string{"new_writer", "malformed"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			pluginDir := filepath.Join(dir, "uncreated-plugin")
			metadata := state.CompatibilityMetadata{FormatVersion: state.CompatibilityFormatVersion, MinimumReader: 1, MinimumWriter: 1, MinimumRollbackEpoch: 1, MinimumRollbackRelease: state.ReaderRelease}
			raw, err := json.Marshal(metadata)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "malformed" {
				raw = []byte("{broken")
			}
			marker := filepath.Join(dir, backend.CompatibilityFile)
			if err := os.WriteFile(marker, raw, 0600); err != nil {
				t.Fatal(err)
			}
			manager, err := NewManager(nil, dir, pluginDir, nil)
			if manager != nil {
				manager.Close()
				t.Fatal("incompatible constructor returned a live manager")
			}
			if !errors.Is(err, state.ErrIncompatibleState) {
				t.Fatalf("expected compatibility rejection, got %v", err)
			}
			for _, path := range []string{filepath.Join(dir, "swarms"), filepath.Join(dir, "vault.key"), pluginDir} {
				if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("constructor touched %s before compatibility check: %v", path, err)
				}
			}
			got, err := os.ReadFile(marker)
			if err != nil || string(got) != string(raw) {
				t.Fatal("preflight mutated compatibility metadata")
			}
		})
	}
}
