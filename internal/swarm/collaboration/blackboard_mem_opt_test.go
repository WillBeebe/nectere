package collaboration

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestBlackboardStoreDirectLoadAndVerifyChain(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "bb.jsonl")
	store, err := OpenJSONLBlackboardStore("swm-bb", path)
	if err != nil {
		t.Fatalf("OpenJSONLBlackboardStore: %v", err)
	}
	for i := range 5 {
		if _, err := store.Put(BlackboardEntry{
			ID:     fmt.Sprintf("bb-%d", i),
			Kind:   BlackboardKindFinding,
			Domain: "perf",
			Files:  []string{fmt.Sprintf("pkg/f%d.go", i), "pkg/shared.go"},
			Title:  fmt.Sprintf("Finding %d", i),
			Body:   "zero-clone jsonl decode",
			Author: "w1",
		}); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	_, _ = f.WriteString("\n   \n")
	_ = f.Close()

	reopened, err := OpenJSONLBlackboardStore("swm-bb", path)
	if err != nil {
		t.Fatalf("reopen JSONL blackboard: %v", err)
	}
	if reopened.Len() != 5 {
		t.Fatalf("reopened Len = %d, want 5", reopened.Len())
	}
	if err := reopened.VerifyChain(); err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
	got, ok := reopened.GetByID("bb-3")
	if !ok || len(got.Files) != 2 || got.Files[0] != "pkg/f3.go" {
		t.Fatalf("unexpected GetByID(bb-3): ok=%v entry=%+v", ok, got)
	}
}
