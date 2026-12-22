package flatfile

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestBlackboardJSONLDirectBytesDecode(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "bb.jsonl")
	p := NewJSONLBlackboardPersistence(path)
	for i := range 5 {
		if err := p.AppendBlackboard("swm-bb", model.BlackboardEntry{
			SwarmID: "swm-bb",
			Seq:     uint64(i + 1),
			ID:      fmt.Sprintf("bb-%d", i),
			Kind:    "finding",
			Domain:  "perf",
			Files:   []string{fmt.Sprintf("pkg/f%d.go", i), "pkg/shared.go"},
			Title:   fmt.Sprintf("Finding %d", i),
			Body:    "zero-clone jsonl decode",
			Author:  "w1",
		}); err != nil {
			t.Fatalf("AppendBlackboard %d: %v", i, err)
		}
	}
	// Inject blank and whitespace lines to verify bytes.TrimSpace(sc.Bytes()) skipping.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	_, _ = f.WriteString("\n   \t  \n")
	_ = f.Close()

	loaded, err := p.LoadBlackboard("swm-bb")
	if err != nil {
		t.Fatalf("LoadBlackboard: %v", err)
	}
	if len(loaded) != 5 {
		t.Fatalf("loaded len = %d, want 5", len(loaded))
	}
	if loaded[3].ID != "bb-3" || len(loaded[3].Files) != 2 || loaded[3].Files[0] != "pkg/f3.go" {
		t.Fatalf("unexpected entry[3]: %+v", loaded[3])
	}
}
