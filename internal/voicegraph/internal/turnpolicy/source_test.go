package turnpolicy

import (
	"crypto/sha256"
	"fmt"
	"os"
	"testing"
)

func TestGeneratedVoiceTurnSource(t *testing.T) {
	src, err := os.ReadFile("actor.fari")
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(src)) != SourceSHA256 {
		t.Fatal("stale voice policy, run generate.sh --write")
	}
}
