package backend

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

const sqlBackendCacheOraclePath = "testdata/sql_backend_cache_oracle.json"

type sqlBackendCacheOracleFixture struct {
	Version int                         `json:"version"`
	Cases   []sqlBackendCacheOracleCase `json:"cases"`
}

type sqlBackendCacheOracleCase struct {
	Depth int `json:"depth"`
	Want  int `json:"want"`
}

func origSqliteCachePagesForDepth(depth int) int {
	if depth > 0 {
		return sqliteChildCachePages
	}
	return sqliteRootCachePages
}

func sqlBackendCacheBoundaries() []int {
	return []int{math.MinInt, -100, -1, 0, 1, 2, 10, math.MaxInt}
}

func TestSQLiteCachePagesForDepthOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := sqlBackendCacheOracleFixture{Version: 1}
		for _, d := range sqlBackendCacheBoundaries() {
			fix.Cases = append(fix.Cases, sqlBackendCacheOracleCase{Depth: d, Want: sqliteCachePagesForDepth(d)})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(sqlBackendCacheOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(sqlBackendCacheOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(sqlBackendCacheOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", sqlBackendCacheOraclePath, err)
	}
	var fix sqlBackendCacheOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", sqlBackendCacheOraclePath, err)
	}
	if len(fix.Cases) == 0 {
		t.Fatalf("empty oracle fixture %s", sqlBackendCacheOraclePath)
	}
	for i, tc := range fix.Cases {
		if got := sqliteCachePagesForDepth(tc.Depth); got != tc.Want {
			t.Errorf("case[%d] depth=%d: got %d, want %d", i, tc.Depth, got, tc.Want)
		}
	}
}

func TestSQLiteCachePagesForDepthParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x73716c31, 0x73716c32))
	for _, d := range sqlBackendCacheBoundaries() {
		if got, want := sqliteCachePagesForDepth(d), origSqliteCachePagesForDepth(d); got != want {
			t.Fatalf("sqliteCachePagesForDepth(%d): got %d, orig %d", d, got, want)
		}
	}
	for i := 0; i < 2200; i++ {
		d := int(rng.Int64())
		if i%5 == 0 {
			d = i%20 - 10
		}
		if got, want := sqliteCachePagesForDepth(d), origSqliteCachePagesForDepth(d); got != want {
			t.Fatalf("sqliteCachePagesForDepth(%d): got %d, orig %d", d, got, want)
		}
	}
}

func BenchmarkSqliteCachePagesForDepth(b *testing.B) {
	inputs := []int{-1, 0, 1, 5}
	for i := 0; i < b.N; i++ {
		_ = sqliteCachePagesForDepth(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigSqliteCachePagesForDepth(b *testing.B) {
	inputs := []int{-1, 0, 1, 5}
	for i := 0; i < b.N; i++ {
		_ = origSqliteCachePagesForDepth(inputs[i%len(inputs)])
	}
}
