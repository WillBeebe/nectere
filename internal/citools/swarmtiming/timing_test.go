package swarmtiming

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestParseGoTestJSONFiltersSubtestsAndCounts(t *testing.T) {
	raw := strings.Join([]string{
		`{"Action":"output","Package":"pkg/a","Test":"TestOne","Output":"=== RUN   TestOne\n"}`,
		`{"Action":"pass","Package":"pkg/a","Test":"TestOne/SubCase","Elapsed":0.10}`,
		`{"Action":"pass","Package":"pkg/a","Test":"TestOne","Elapsed":1.25}`,
		`{"Action":"fail","Package":"pkg/a","Test":"TestTwo","Elapsed":0.75}`,
		`{"Action":"skip","Package":"pkg/a","Test":"TestThree","Elapsed":0.01}`,
		`{"Action":"pass","Package":"pkg/a","Elapsed":2.10}`,
		`non json noise line`,
		`{bad json`,
	}, "\n")

	parsed := ParseGoTestJSON(raw)
	if len(parsed.TopLevelTests) != 3 {
		t.Fatalf("top level count = %d, want 3", len(parsed.TopLevelTests))
	}
	if parsed.Passed != 1 || parsed.Failed != 1 || parsed.Skipped != 1 {
		t.Fatalf("counts = %d/%d/%d, want 1/1/1", parsed.Passed, parsed.Failed, parsed.Skipped)
	}
	if parsed.NonJSONLines != 2 {
		t.Fatalf("non json = %d, want 2", parsed.NonJSONLines)
	}
	if !slices.Equal(parsed.FailedTests, []string{"pkg/a::TestTwo"}) {
		t.Fatalf("failed = %v", parsed.FailedTests)
	}
	if parsed.PackageElapsed["pkg/a"] != 2.10 {
		t.Fatalf("package elapsed = %v, want 2.10", parsed.PackageElapsed["pkg/a"])
	}
}

func TestDryRunNoShortAndPresets(t *testing.T) {
	var out, errBuf bytes.Buffer
	rc := RunCLI([]string{"--suite", "fast", "--mode", "non-race", "--runs", "2", "--no-short", "--dry-run"}, t.TempDir(), nil, nil, &out, &errBuf)
	if rc != 0 {
		t.Fatalf("rc=%d stderr=%s", rc, errBuf.String())
	}
	text := out.String()
	if !strings.Contains(text, "[dry-run] fast/non-race warm:  go test -run '^$' ./internal/swarm/model") {
		t.Errorf("missing warm command in:\n%s", text)
	}
	if !strings.Contains(text, "[dry-run] fast/non-race run 2: go test -json -count=1 -timeout 45m ./internal/swarm/model") {
		t.Errorf("expected --no-short to omit -short in:\n%s", text)
	}
}

func TestRunSummaryJSONAndBaselineCompare(t *testing.T) {
	tmp := t.TempDir()
	basePath := filepath.Join(tmp, "baseline.json")
	baseline := Report{
		Results: []SuiteResult{
			{
				Suite:       "custom",
				Mode:        "non-race",
				WallSeconds: WallStats{Median: 10.0},
			},
		},
	}
	baseBytes, _ := json.Marshal(baseline)
	if err := os.WriteFile(basePath, baseBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	outDir := filepath.Join(tmp, "out")
	runIdx := 0
	runner := func(cmd []string, dir string) (string, string, int, float64, error) {
		if slices.Contains(cmd, "^$") {
			return "", "", 0, 0.5, nil
		}
		runIdx++
		if runIdx == 1 {
			return strings.Join([]string{
				`{"Action":"pass","Package":"example/p","Test":"TestSlow","Elapsed":3.0}`,
				`{"Action":"pass","Package":"example/p","Test":"TestFast","Elapsed":0.2}`,
			}, "\n"), "", 0, 4.0, nil
		}
		return strings.Join([]string{
			`{"Action":"pass","Package":"example/p","Test":"TestSlow","Elapsed":5.0}`,
			`{"Action":"pass","Package":"example/p","Test":"TestFast","Elapsed":0.4}`,
		}, "\n"), "", 0, 6.0, nil
	}
	fakeEnv := func(string) Environment {
		return Environment{
			TimestampUTC: "2026-12-23T00:00:00Z",
			GoVersion:    "go version go1.26.0",
			GOOS:         "linux",
			GOARCH:       "amd64",
			Platform:     "linux-amd64",
			CPUs:         8,
			GitHead:      "abc1234",
		}
	}

	var out, errBuf bytes.Buffer
	rc := RunCLI([]string{"--mode", "non-race", "--runs", "2", "--out-dir", outDir, "--compare", basePath, "./example/p"}, tmp, runner, fakeEnv, &out, &errBuf)
	if rc != 0 {
		t.Fatalf("rc=%d stderr=%s", rc, errBuf.String())
	}
	md := out.String()
	for _, want := range []string{
		"# Swarm Warm-Build Timing Report",
		"median **5.00s**",
		"**Vs baseline:** 10.00s -> 5.00s (-5.00s, -50.0%)",
		"| 1 | 4.00 | 3.00 | 5.00 | pass | `TestSlow` |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("report missing %q in:\n%s", want, md)
		}
	}
	if _, err := os.Stat(filepath.Join(outDir, "summary.json")); err != nil {
		t.Errorf("expected summary.json: %v", err)
	}
	if _, err := os.Stat(filepath.Join(outDir, "custom-non-race-run-1.jsonl")); err != nil {
		t.Errorf("expected jsonl log: %v", err)
	}
}
