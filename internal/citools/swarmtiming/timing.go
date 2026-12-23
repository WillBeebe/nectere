// Package swarmtiming runs repeatable warm-build Go test timings and compares baselines.
package swarmtiming

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/citools/cipolicy"
)

var (
	FastSwarmPackages = []string{
		"./internal/swarm/model",
		"./internal/swarm/placement",
		"./internal/swarm/reviewpolicy",
		"./internal/swarm/lifecycle",
		"./internal/swarm/resources",
	}
	RootSwarmPackages = []string{"./internal/swarm"}
)

type SuiteSpec struct {
	Name     string
	Packages []string
}

func SuitesForPreset(preset string) ([]SuiteSpec, bool) {
	switch preset {
	case "swarm":
		return []SuiteSpec{{Name: "swarm", Packages: append([]string(nil), RootSwarmPackages...)}}, true
	case "fast":
		return []SuiteSpec{{Name: "fast", Packages: append([]string(nil), FastSwarmPackages...)}}, true
	case "both":
		return []SuiteSpec{
			{Name: "fast", Packages: append([]string(nil), FastSwarmPackages...)},
			{Name: "swarm", Packages: append([]string(nil), RootSwarmPackages...)},
		}, true
	default:
		return nil, false
	}
}

type TestSample struct {
	Package string
	Test    string
	Action  string
	Elapsed float64
}

type ParsedTestJSON struct {
	TopLevelTests  map[string]TestSample
	PackageElapsed map[string]float64
	Passed         int
	Failed         int
	Skipped        int
	FailedTests    []string
	NonJSONLines   int
}

type RunResult struct {
	RunIndex       int
	WallSeconds    float64
	ExitCode       int
	TopLevelTests  map[string]TestSample
	PackageElapsed map[string]float64
	Passed         int
	Failed         int
	Skipped        int
	FailedTests    []string
	NonJSONLines   int
	JSONLPath      *string
}

type TopTestSummary struct {
	Key           string    `json:"key"`
	Package       string    `json:"package"`
	Test          string    `json:"test"`
	LastAction    string    `json:"last_action"`
	MedianSeconds float64   `json:"median_seconds"`
	MinSeconds    float64   `json:"min_seconds"`
	MaxSeconds    float64   `json:"max_seconds"`
	Samples       []float64 `json:"samples"`
}

type WallStats struct {
	Median  float64   `json:"median"`
	Min     float64   `json:"min"`
	Max     float64   `json:"max"`
	Samples []float64 `json:"samples"`
}

type PerRunSummary struct {
	Run          int      `json:"run"`
	WallSeconds  float64  `json:"wall_seconds"`
	ExitCode     int      `json:"exit_code"`
	Passed       int      `json:"passed"`
	Failed       int      `json:"failed"`
	Skipped      int      `json:"skipped"`
	FailedTests  []string `json:"failed_tests"`
	NonJSONLines int      `json:"non_json_lines"`
	JSONLPath    *string  `json:"jsonl_path"`
}

type SuiteResult struct {
	Suite                string           `json:"suite"`
	Mode                 string           `json:"mode"`
	Packages             []string         `json:"packages"`
	WarmBuildSeconds     float64          `json:"warm_build_seconds"`
	Runs                 int              `json:"runs"`
	AllPassed            bool             `json:"all_passed"`
	WallSeconds          WallStats        `json:"wall_seconds"`
	PerRun               []PerRunSummary  `json:"per_run"`
	SlowestTopLevelTests []TopTestSummary `json:"slowest_top_level_tests"`
	TotalTopLevelTests   int              `json:"total_top_level_tests"`
}

type Environment struct {
	TimestampUTC string `json:"timestamp_utc"`
	GoVersion    string `json:"go_version"`
	GOOS         string `json:"goos"`
	GOARCH       string `json:"goarch"`
	Platform     string `json:"platform"`
	CPUs         int    `json:"cpus"`
	GitHead      string `json:"git_head"`
	GitDirty     bool   `json:"git_dirty"`
}

type OptionsReport struct {
	Suite   string  `json:"suite"`
	Mode    string  `json:"mode"`
	Runs    int     `json:"runs"`
	Short   bool    `json:"short"`
	Timeout string  `json:"timeout"`
	Run     *string `json:"run"`
	Top     int     `json:"top"`
}

type Report struct {
	Environment Environment   `json:"environment"`
	Options     OptionsReport `json:"options"`
	Results     []SuiteResult `json:"results"`
}

// ParseGoTestJSON parses `go test -json` output into top-level test and package timings.
func ParseGoTestJSON(rawOutput string) ParsedTestJSON {
	out := ParsedTestJSON{
		TopLevelTests:  make(map[string]TestSample),
		PackageElapsed: make(map[string]float64),
	}
	for _, line := range strings.Split(rawOutput, "\n") {
		stripped := strings.TrimSpace(line)
		if stripped == "" {
			continue
		}
		if !strings.HasPrefix(stripped, "{") {
			out.NonJSONLines++
			continue
		}
		var ev struct {
			Action  string   `json:"Action"`
			Package string   `json:"Package"`
			Test    string   `json:"Test"`
			Elapsed *float64 `json:"Elapsed"`
		}
		if err := json.Unmarshal([]byte(stripped), &ev); err != nil {
			out.NonJSONLines++
			continue
		}
		if ev.Action != "pass" && ev.Action != "fail" && ev.Action != "skip" {
			continue
		}
		if ev.Test != "" {
			if strings.Contains(ev.Test, "/") {
				continue
			}
			key := ev.Test
			if ev.Package != "" {
				key = ev.Package + "::" + ev.Test
			}
			el := 0.0
			if ev.Elapsed != nil {
				el = *ev.Elapsed
			}
			out.TopLevelTests[key] = TestSample{
				Package: ev.Package,
				Test:    ev.Test,
				Action:  ev.Action,
				Elapsed: el,
			}
			switch ev.Action {
			case "pass":
				out.Passed++
			case "fail":
				out.Failed++
				out.FailedTests = append(out.FailedTests, key)
			case "skip":
				out.Skipped++
			}
		} else if ev.Package != "" && ev.Elapsed != nil {
			out.PackageElapsed[ev.Package] = *ev.Elapsed
		}
	}
	return out
}

// BuildWarmCommand returns the go test command that warms the build cache without running tests.
func BuildWarmCommand(packages []string, race bool) []string {
	cmd := []string{"go", "test"}
	if race {
		cmd = append(cmd, "-race")
	}
	cmd = append(cmd, "-run", "^$")
	cmd = append(cmd, packages...)
	return cmd
}

// BuildTimedCommand returns the uncached `go test -json -count=1` command.
func BuildTimedCommand(packages []string, race, short bool, timeout, runFilter string) []string {
	cmd := []string{"go", "test", "-json", "-count=1"}
	if short {
		cmd = append(cmd, "-short")
	}
	if race {
		cmd = append(cmd, "-race")
	}
	if timeout != "" {
		cmd = append(cmd, "-timeout", timeout)
	}
	if runFilter != "" {
		cmd = append(cmd, "-run", runFilter)
	}
	cmd = append(cmd, packages...)
	return cmd
}

func round4(v float64) float64 {
	return math.Round(v*10000) / 10000
}

func median(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	mid := len(cp) / 2
	if len(cp)%2 == 1 {
		return cp[mid]
	}
	return (cp[mid-1] + cp[mid]) / 2.0
}

func minMax(vals []float64) (float64, float64) {
	if len(vals) == 0 {
		return 0, 0
	}
	lo, hi := vals[0], vals[0]
	for _, v := range vals[1:] {
		if v < lo {
			lo = v
		}
		if v > hi {
			hi = v
		}
	}
	return lo, hi
}

// SummarizeRuns aggregates wall-clock timings and ranks top-level tests across runs.
func SummarizeRuns(suiteName, modeName string, packages []string, warmSeconds float64, runs []RunResult, topN int) SuiteResult {
	wallTimes := make([]float64, 0, len(runs))
	byTest := make(map[string][]float64)
	meta := make(map[string]TestSample)
	allPassed := true
	perRun := make([]PerRunSummary, 0, len(runs))

	for _, r := range runs {
		wallTimes = append(wallTimes, r.WallSeconds)
		if r.ExitCode != 0 {
			allPassed = false
		}
		for k, info := range r.TopLevelTests {
			byTest[k] = append(byTest[k], info.Elapsed)
			meta[k] = info
		}
		failedTests := r.FailedTests
		if failedTests == nil {
			failedTests = []string{}
		}
		perRun = append(perRun, PerRunSummary{
			Run:          r.RunIndex,
			WallSeconds:  round4(r.WallSeconds),
			ExitCode:     r.ExitCode,
			Passed:       r.Passed,
			Failed:       r.Failed,
			Skipped:      r.Skipped,
			FailedTests:  failedTests,
			NonJSONLines: r.NonJSONLines,
			JSONLPath:    r.JSONLPath,
		})
	}

	ranked := make([]TopTestSummary, 0, len(byTest))
	for k, samples := range byTest {
		info := meta[k]
		lo, hi := minMax(samples)
		rounded := make([]float64, len(samples))
		for i, s := range samples {
			rounded[i] = round4(s)
		}
		ranked = append(ranked, TopTestSummary{
			Key:           k,
			Package:       info.Package,
			Test:          info.Test,
			LastAction:    info.Action,
			MedianSeconds: round4(median(samples)),
			MinSeconds:    round4(lo),
			MaxSeconds:    round4(hi),
			Samples:       rounded,
		})
	}
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].MedianSeconds != ranked[j].MedianSeconds {
			return ranked[i].MedianSeconds > ranked[j].MedianSeconds
		}
		return ranked[i].Key < ranked[j].Key
	})

	totalTop := len(ranked)
	if topN < len(ranked) {
		ranked = ranked[:topN]
	}
	wallLo, wallHi := minMax(wallTimes)
	roundedWalls := make([]float64, len(wallTimes))
	for i, w := range wallTimes {
		roundedWalls[i] = round4(w)
	}

	return SuiteResult{
		Suite:            suiteName,
		Mode:             modeName,
		Packages:         append([]string(nil), packages...),
		WarmBuildSeconds: round4(warmSeconds),
		Runs:             len(runs),
		AllPassed:        allPassed,
		WallSeconds: WallStats{
			Median:  round4(median(wallTimes)),
			Min:     round4(wallLo),
			Max:     round4(wallHi),
			Samples: roundedWalls,
		},
		PerRun:               perRun,
		SlowestTopLevelTests: ranked,
		TotalTopLevelTests:   totalTop,
	}
}

// FormatReport renders a readable Markdown timing summary separating race and non-race.
func FormatReport(report Report, baseline *Report) string {
	env := report.Environment
	goVer := env.GoVersion
	if goVer == "" {
		goVer = "unknown"
	}
	gitHead := env.GitHead
	if gitHead == "" {
		gitHead = "unknown"
	}
	dirtySuffix := ""
	if env.GitDirty {
		dirtySuffix = " (dirty)"
	}

	lines := []string{
		"# Swarm Warm-Build Timing Report",
		"",
		fmt.Sprintf("- **Timestamp (UTC):** %s", env.TimestampUTC),
		fmt.Sprintf("- **Toolchain:** %s (%s/%s)", goVer, env.GOOS, env.GOARCH),
		fmt.Sprintf("- **Host:** %s (%d CPUs)", env.Platform, env.CPUs),
		fmt.Sprintf("- **Revision:** `%s`%s", gitHead, dirtySuffix),
		fmt.Sprintf("- **Options:** short=%v, runs=%d, timeout=%s", report.Options.Short, report.Options.Runs, report.Options.Timeout),
		"",
	}

	baseMap := make(map[[2]string]SuiteResult)
	if baseline != nil {
		for _, res := range baseline.Results {
			baseMap[[2]string{res.Suite, res.Mode}] = res
		}
	}

	for _, res := range report.Results {
		status := "PASS"
		if !res.AllPassed {
			status = "FAIL"
		}
		lines = append(lines, fmt.Sprintf("## %s (%s) — %s", res.Suite, res.Mode, status))
		lines = append(lines, "")
		lines = append(lines, fmt.Sprintf("- **Packages:** `%s`", strings.Join(res.Packages, " ")))
		lines = append(lines, fmt.Sprintf("- **Warm build:** %.2fs", res.WarmBuildSeconds))

		sampleStrs := make([]string, len(res.WallSeconds.Samples))
		for i, s := range res.WallSeconds.Samples {
			sampleStrs[i] = fmt.Sprintf("%.2fs", s)
		}
		lines = append(lines, fmt.Sprintf("- **Uncached runs (%d):** median **%.2fs** (min %.2fs, max %.2fs; samples: %s)",
			res.Runs, res.WallSeconds.Median, res.WallSeconds.Min, res.WallSeconds.Max, strings.Join(sampleStrs, ", ")))

		if base, ok := baseMap[[2]string{res.Suite, res.Mode}]; ok && base.WallSeconds.Median > 0 {
			delta := res.WallSeconds.Median - base.WallSeconds.Median
			pct := (delta / base.WallSeconds.Median) * 100.0
			lines = append(lines, fmt.Sprintf("- **Vs baseline:** %.2fs -> %.2fs (%+.2fs, %+.1f%%)",
				base.WallSeconds.Median, res.WallSeconds.Median, delta, pct))
		}

		if !res.AllPassed {
			failedSet := make(map[string]bool)
			for _, r := range res.PerRun {
				for _, t := range r.FailedTests {
					failedSet[t] = true
				}
			}
			if len(failedSet) > 0 {
				var failed []string
				for t := range failedSet {
					failed = append(failed, t)
				}
				sort.Strings(failed)
				lines = append(lines, "- **Failed tests:** "+strings.Join(failed, ", "))
			}
		}

		if len(res.SlowestTopLevelTests) > 0 {
			lines = append(lines, "")
			lines = append(lines, "| Rank | Median (s) | Min (s) | Max (s) | Status | Top-level test |")
			lines = append(lines, "| ---: | ---: | ---: | ---: | --- | --- |")
			for idx, item := range res.SlowestTopLevelTests {
				lines = append(lines, fmt.Sprintf("| %d | %.2f | %.2f | %.2f | %s | `%s` |",
					idx+1, item.MedianSeconds, item.MinSeconds, item.MaxSeconds, item.LastAction, item.Test))
			}
		}
		lines = append(lines, "")
	}
	return strings.Join(lines, "\n")
}

// CommandRunner executes a command in dir and returns stdout, stderr, exit code, and wall time.
type CommandRunner func(cmd []string, dir string) (stdout, stderr string, exitCode int, wallSeconds float64, err error)

func defaultCommandRunner(cmd []string, dir string) (string, string, int, float64, error) {
	c := exec.Command(cmd[0], cmd[1:]...)
	c.Dir = dir
	var outBuf, errBuf bytes.Buffer
	c.Stdout = &outBuf
	c.Stderr = &errBuf
	t0 := time.Now()
	runErr := c.Run()
	wall := time.Since(t0).Seconds()
	code := 0
	if runErr != nil {
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) {
			code = exitErr.ExitCode()
			runErr = nil
		}
	}
	return outBuf.String(), errBuf.String(), code, wall, runErr
}

// CollectEnvironment captures non-mutating toolchain and host metadata.
func CollectEnvironment(repoRoot string) Environment {
	capOut := func(args ...string) string {
		c := exec.Command(args[0], args[1:]...)
		c.Dir = repoRoot
		out, err := c.Output()
		if err != nil {
			return ""
		}
		return strings.TrimSpace(string(out))
	}
	return Environment{
		TimestampUTC: time.Now().UTC().Format(time.RFC3339Nano),
		GoVersion:    capOut("go", "version"),
		GOOS:         capOut("go", "env", "GOOS"),
		GOARCH:       capOut("go", "env", "GOARCH"),
		Platform:     runtime.GOOS + "-" + runtime.GOARCH,
		CPUs:         runtime.NumCPU(),
		GitHead:      capOut("git", "rev-parse", "--short", "HEAD"),
		GitDirty:     capOut("git", "status", "--porcelain") != "",
	}
}

func shellJoin(args []string) string {
	quoted := make([]string, len(args))
	for i, a := range args {
		if a == "" || strings.ContainsAny(a, " \t\n\"'$\\|&;<>(){}*?![]`") {
			quoted[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
		} else {
			quoted[i] = a
		}
	}
	return strings.Join(quoted, " ")
}

type Config struct {
	Suite       string
	Mode        string
	Runs        int
	Short       bool
	Timeout     string
	RunFilter   string
	Top         int
	OutDir      string
	SummaryJSON string
	ComparePath string
	DryRun      bool
	Packages    []string
}

func executeSuiteMode(repoRoot string, suite SuiteSpec, race bool, cfg Config, runner CommandRunner, stdout, stderr io.Writer) (SuiteResult, error) {
	modeName := "non-race"
	if race {
		modeName = "race"
	}
	warmCmd := BuildWarmCommand(suite.Packages, race)
	timedCmd := BuildTimedCommand(suite.Packages, race, cfg.Short, cfg.Timeout, cfg.RunFilter)

	if cfg.DryRun {
		fmt.Fprintf(stdout, "[dry-run] %s/%s warm:  %s\n", suite.Name, modeName, shellJoin(warmCmd))
		for i := 1; i <= cfg.Runs; i++ {
			fmt.Fprintf(stdout, "[dry-run] %s/%s run %d: %s\n", suite.Name, modeName, i, shellJoin(timedCmd))
		}
		return SuiteResult{
			Suite:                suite.Name,
			Mode:                 modeName,
			Packages:             append([]string(nil), suite.Packages...),
			Runs:                 cfg.Runs,
			AllPassed:            true,
			WallSeconds:          WallStats{Samples: []float64{}},
			PerRun:               []PerRunSummary{},
			SlowestTopLevelTests: []TopTestSummary{},
		}, nil
	}

	fmt.Fprintf(stderr, "==> Warming build (%s, %s): %s\n", suite.Name, modeName, shellJoin(warmCmd))
	warmOut, warmErr, warmCode, warmElapsed, err := runner(warmCmd, repoRoot)
	if err != nil {
		return SuiteResult{}, err
	}
	if warmCode != 0 {
		io.WriteString(stderr, warmOut)
		io.WriteString(stderr, warmErr)
		return SuiteResult{}, fmt.Errorf("warm build failed for %s/%s with exit code %d", suite.Name, modeName, warmCode)
	}
	fmt.Fprintf(stderr, "    Warm build complete in %.2fs\n", warmElapsed)

	if cfg.OutDir != "" {
		if err := os.MkdirAll(cfg.OutDir, 0o755); err != nil {
			return SuiteResult{}, err
		}
	}

	runs := make([]RunResult, 0, cfg.Runs)
	for runIdx := 1; runIdx <= cfg.Runs; runIdx++ {
		fmt.Fprintf(stderr, "==> Run %d/%d (%s, %s): %s\n", runIdx, cfg.Runs, suite.Name, modeName, shellJoin(timedCmd))
		outStr, errStr, exitCode, wall, err := runner(timedCmd, repoRoot)
		if err != nil {
			return SuiteResult{}, err
		}
		combined := outStr
		if errStr != "" {
			if combined != "" {
				combined += "\n" + errStr
			} else {
				combined = errStr
			}
		}
		var jsonlPathPtr *string
		if cfg.OutDir != "" {
			logFile := filepath.Join(cfg.OutDir, fmt.Sprintf("%s-%s-run-%d.jsonl", suite.Name, modeName, runIdx))
			if err := os.WriteFile(logFile, []byte(combined), 0o644); err != nil {
				return SuiteResult{}, err
			}
			jsonlPathPtr = &logFile
		}
		parsed := ParseGoTestJSON(outStr)
		res := RunResult{
			RunIndex:       runIdx,
			WallSeconds:    wall,
			ExitCode:       exitCode,
			TopLevelTests:  parsed.TopLevelTests,
			PackageElapsed: parsed.PackageElapsed,
			Passed:         parsed.Passed,
			Failed:         parsed.Failed,
			Skipped:        parsed.Skipped,
			FailedTests:    parsed.FailedTests,
			NonJSONLines:   parsed.NonJSONLines,
			JSONLPath:      jsonlPathPtr,
		}
		runs = append(runs, res)
		fmt.Fprintf(stderr, "    Run %d: %.2fs (exit=%d, pass=%d, fail=%d, skip=%d)\n",
			runIdx, wall, exitCode, res.Passed, res.Failed, res.Skipped)
	}
	return SummarizeRuns(suite.Name, modeName, suite.Packages, warmElapsed, runs, cfg.Top), nil
}

// Run executes the timing session with the supplied Config and runner hooks.
func Run(repoRoot string, cfg Config, runner CommandRunner, collectEnv func(string) Environment, stdout, stderr io.Writer) int {
	if runner == nil {
		runner = defaultCommandRunner
	}
	if collectEnv == nil {
		collectEnv = CollectEnvironment
	}
	var suites []SuiteSpec
	if len(cfg.Packages) > 0 {
		suites = []SuiteSpec{{Name: "custom", Packages: append([]string(nil), cfg.Packages...)}}
	} else {
		var ok bool
		suites, ok = SuitesForPreset(cfg.Suite)
		if !ok {
			fmt.Fprintf(stderr, "error: invalid --suite %q\n", cfg.Suite)
			return 2
		}
	}

	var modeChoice cipolicy.TimingMode
	switch cfg.Mode {
	case "both":
		modeChoice = cipolicy.TimingModeTimingBoth
	case "non-race":
		modeChoice = cipolicy.TimingModeTimingNonRace
	case "race":
		modeChoice = cipolicy.TimingModeTimingRace
	default:
		fmt.Fprintf(stderr, "error: invalid --mode %q\n", cfg.Mode)
		return 2
	}
	plan, err := cipolicy.ResolveTimingMode(modeChoice)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	var modes []bool
	if plan.RunNonRace() {
		modes = append(modes, false)
	}
	if plan.RunRace() {
		modes = append(modes, true)
	}

	var baseline *Report
	if cfg.ComparePath != "" {
		raw, err := os.ReadFile(cfg.ComparePath)
		if err != nil {
			fmt.Fprintf(stderr, "error: read compare baseline: %v\n", err)
			return 1
		}
		var b Report
		if err := json.Unmarshal(raw, &b); err != nil {
			fmt.Fprintf(stderr, "error: parse compare baseline: %v\n", err)
			return 1
		}
		baseline = &b
	}

	var results []SuiteResult
	anyFailed := false
	for _, suite := range suites {
		for _, race := range modes {
			res, err := executeSuiteMode(repoRoot, suite, race, cfg, runner, stdout, stderr)
			if err != nil {
				fmt.Fprintf(stderr, "error: %v\n", err)
				return 1
			}
			results = append(results, res)
			if !res.AllPassed {
				anyFailed = true
			}
		}
	}
	if cfg.DryRun {
		return 0
	}

	suiteName := cfg.Suite
	if len(cfg.Packages) > 0 {
		suiteName = "custom"
	}
	var runPtr *string
	if cfg.RunFilter != "" {
		runCopy := cfg.RunFilter
		runPtr = &runCopy
	}
	report := Report{
		Environment: collectEnv(repoRoot),
		Options: OptionsReport{
			Suite:   suiteName,
			Mode:    cfg.Mode,
			Runs:    cfg.Runs,
			Short:   cfg.Short,
			Timeout: cfg.Timeout,
			Run:     runPtr,
			Top:     cfg.Top,
		},
		Results: results,
	}

	var targets []string
	if cfg.OutDir != "" {
		targets = append(targets, filepath.Join(cfg.OutDir, "summary.json"))
	}
	if cfg.SummaryJSON != "" {
		targets = append(targets, cfg.SummaryJSON)
	}
	if len(targets) > 0 {
		encoded, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintf(stderr, "error: marshal summary: %v\n", err)
			return 1
		}
		encoded = append(encoded, '\n')
		for _, target := range targets {
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				fmt.Fprintf(stderr, "error: %v\n", err)
				return 1
			}
			if err := os.WriteFile(target, encoded, 0o644); err != nil {
				fmt.Fprintf(stderr, "error: %v\n", err)
				return 1
			}
		}
	}

	fmt.Fprintln(stdout, FormatReport(report, baseline))
	if anyFailed {
		return 1
	}
	return 0
}

// RunCLI parses CLI flags/arguments (supporting --no-short too) and executes Run.
func RunCLI(args []string, repoRoot string, runner CommandRunner, collectEnv func(string) Environment, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("swarm-timing", flag.ContinueOnError)
	fs.SetOutput(stderr)

	cfg := Config{
		Suite:   "swarm",
		Mode:    "both",
		Runs:    3,
		Short:   true,
		Timeout: "45m",
		Top:     20,
	}
	var noShort bool
	fs.StringVar(&cfg.Suite, "suite", "swarm", "Target suite preset (swarm|fast|both)")
	fs.StringVar(&cfg.Mode, "mode", "both", "Timing mode (both|non-race|race)")
	fs.IntVar(&cfg.Runs, "runs", 3, "Number of uncached (-count=1) timed runs per mode")
	fs.BoolVar(&cfg.Short, "short", true, "Pass -short to timed go test runs")
	fs.BoolVar(&noShort, "no-short", false, "Disable -short for full runs")
	fs.StringVar(&cfg.Timeout, "timeout", "45m", "Per-package go test timeout")
	fs.StringVar(&cfg.RunFilter, "run", "", "Optional -run regex filter forwarded to timed go test runs")
	fs.IntVar(&cfg.Top, "top", 20, "Number of slowest top-level tests to display per mode")
	fs.StringVar(&cfg.OutDir, "out-dir", "", "Optional directory for raw JSONL logs and summary.json")
	fs.StringVar(&cfg.SummaryJSON, "summary-json", "", "Optional path to write structured JSON summary")
	fs.StringVar(&cfg.ComparePath, "compare", "", "Optional baseline summary.json path")
	fs.BoolVar(&cfg.DryRun, "dry-run", false, "Print warm-build and timed go test commands without running")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if noShort {
		cfg.Short = false
	}
	if cfg.Runs < 1 {
		fmt.Fprintln(stderr, "swarm-timing: --runs must be >= 1")
		return 2
	}
	if cfg.Top < 1 {
		fmt.Fprintln(stderr, "swarm-timing: --top must be >= 1")
		return 2
	}
	cfg.Packages = fs.Args()
	return Run(repoRoot, cfg, runner, collectEnv, stdout, stderr)
}
