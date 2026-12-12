package proof

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestArtifactDurabilityVerifiesReferencedContent(t *testing.T) {
	store, err := OpenArtifactStore(filepath.Join(t.TempDir(), "artifacts"))
	if err != nil {
		t.Fatal(err)
	}
	ref, err := store.Put([]byte("durable result"), "text/plain")
	if err != nil {
		t.Fatal(err)
	}
	if err = store.SyncArtifacts([]nex.ArtifactRef{ref, ref}); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(store.Directory(), ref.Digest), []byte("changed result"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = store.SyncArtifacts([]nex.ArtifactRef{ref}); err == nil {
		t.Fatal("corrupt content accepted by commitment barrier")
	}
	if err = os.Remove(filepath.Join(store.Directory(), ref.Digest)); err != nil {
		t.Fatal(err)
	}
	if err = store.SyncArtifacts([]nex.ArtifactRef{ref}); err == nil {
		t.Fatal("missing content accepted by commitment barrier")
	}
}
