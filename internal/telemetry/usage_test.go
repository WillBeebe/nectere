package telemetry

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func usageDirectory(t *testing.T) string {
	t.Helper()
	d := t.TempDir()
	if err := os.Chmod(d, 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NECTERE_USAGE_DIR", d)
	t.Setenv("NECTERE_USAGE_SCOPE", "live")
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	return filepath.Join(d, "usage.jsonl")
}

func TestUsageIsBoundedAndPrivate(t *testing.T) {
	path := usageDirectory(t)
	before := Default().Snapshot().Usage["portus_resumed_bytes"]
	RecordUsage("arbitrary-identifier", 1)
	RecordUsage("portus_resumed_bytes", 0)
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("unexpected file %v", err)
	}
	var group sync.WaitGroup
	for range 32 {
		group.Go(func() { RecordUsage("portus_resumed_bytes", 17) })
	}
	group.Wait()
	snap := Default().Snapshot().Usage
	if snap["portus_resumed_bytes"]-before != 32*17 || snap["arbitrary-identifier"] != 0 {
		t.Fatal(snap)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || st.Mode().Perm() != 0600 {
		t.Fatalf("usage permissions %v %v", st, err)
	}
	sc := bufio.NewScanner(f)
	count := 0
	for sc.Scan() {
		var row map[string]any
		if err := json.Unmarshal(sc.Bytes(), &row); err != nil {
			t.Fatal(err)
		}
		if len(row) != 4 || row["scope"] != "exercise" || row["build"] == "" || row["event"] != "portus_resumed_bytes" || row["value"] != float64(17) {
			t.Fatal(row)
		}
		count++
	}
	if count != 32 || sc.Err() != nil {
		t.Fatalf("rows=%d err=%v", count, sc.Err())
	}
	for _, env := range []string{"NECTERE_TELEMETRY_DISABLED", "ANTIGRAVITY_TELEMETRY_DISABLED"} {
		t.Setenv(env, "1")
		RecordUsage("portus_resumed_bytes", 1)
		if len(Default().Snapshot().Usage) != 0 {
			t.Fatal("usage visible while disabled")
		}
		t.Setenv(env, "")
	}
	if got, _ := f.Stat(); got.Size() != st.Size() {
		t.Fatal("disabled writes")
	}
}

func TestUsageFailuresAreIsolated(t *testing.T) {
	path := usageDirectory(t)
	before := Default().Snapshot().Usage
	private := filepath.Join(filepath.Dir(path), "target")
	if err := os.WriteFile(private, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(private, path); err != nil {
		t.Fatal(err)
	}
	RecordUsage("forum_error", 1)
	if info, err := os.Stat(private); err != nil || info.Size() != 0 {
		t.Fatal("followed symlink")
	}
	path = usageDirectory(t)
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, maxUsageBytes); err != nil {
		t.Fatal(err)
	}
	RecordUsage("forum_error", 1)
	after := Default().Snapshot().Usage
	if after["usage_write_errors"]-before["usage_write_errors"] != 2 || after["forum_error"]-before["forum_error"] != 2 {
		t.Fatal(after)
	}
}
