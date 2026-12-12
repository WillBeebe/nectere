package proof

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nexum/v3/nex"
)

// SyncArtifacts establishes durability of the content referenced by an opted-in
// commitment. Put retains its legacy behavior for callers without this barrier.
func (s *ArtifactStore) SyncArtifacts(refs []nex.ArtifactRef) error {
	seen := map[string]bool{}
	for _, ref := range refs {
		if seen[ref.Digest] {
			continue
		}
		seen[ref.Digest] = true
		if _, err := s.GetVerified(ref); err != nil {
			return err
		}
		file, err := os.Open(filepath.Join(s.dir, ref.Digest))
		if err != nil {
			return err
		}
		err = errors.Join(file.Sync(), file.Close())
		if err != nil {
			return fmt.Errorf("sync artifact %s: %w", ref.Digest, err)
		}
	}
	for _, path := range []string{s.dir, filepath.Dir(s.dir)} {
		dir, err := os.Open(path)
		if err != nil {
			return err
		}
		err = errors.Join(dir.Sync(), dir.Close())
		if err != nil {
			return fmt.Errorf("sync artifact directory: %w", err)
		}
	}
	return nil
}
