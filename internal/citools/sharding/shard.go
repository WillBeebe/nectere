// Package sharding provides deterministic, self-verifying Go test and package sharding.
package sharding

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os/exec"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const (
	DefaultTestListPattern = "^(Test|Fuzz|Example)"
	MaxRegexBytes          = 120_000
)

var (
	testNameRe    = regexp.MustCompile(`^(?:Test|Fuzz|Example)\w*$`)
	summaryLineRe = regexp.MustCompile(`^(?:ok|\?)\s+\S+(?:\s+.*)?$`)
)

// ShardError represents fail-closed validation or discovery errors during sharding.
type ShardError struct {
	Msg string
}

func (e *ShardError) Error() string { return e.Msg }

func shardErrorf(format string, args ...any) error {
	return &ShardError{Msg: fmt.Sprintf(format, args...)}
}

// PackageInfo holds a Go package import path and total test file count.
type PackageInfo struct {
	ImportPath string
	TestFiles  int
}

// Weight returns the compile+test weight used for balanced LPT packing.
func (p PackageInfo) Weight() int {
	return 1 + (10 * p.TestFiles)
}

// GoRunner executes `go <args...>` in cwd and returns stdout.
type GoRunner func(args []string, cwd string) (string, error)

// DefaultGoRunner executes the system `go` binary.
func DefaultGoRunner(args []string, cwd string) (string, error) {
	cmd := exec.Command("go", args...)
	if cwd != "" {
		cmd.Dir = cwd
	}
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = strings.TrimSpace(stdout.String())
		}
		return "", shardErrorf("`go %s` failed (%v): %s", strings.Join(args, " "), err, detail)
	}
	return stdout.String(), nil
}

// ValidateShardArgs ensures 1 <= total and 0 <= shard < total.
func ValidateShardArgs(shard, total int) error {
	if total < 1 {
		return shardErrorf("--total must be >= 1, got %d", total)
	}
	if shard < 0 || shard >= total {
		return shardErrorf("--shard must satisfy 0 <= shard < total (%d), got %d", total, shard)
	}
	return nil
}

// ParseTestList parses `go test -list` stdout strictly, failing closed on unexpected lines or duplicates.
func ParseTestList(output string) ([]string, error) {
	var names []string
	seen := make(map[string]bool)
	for _, rawLine := range strings.Split(output, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		if summaryLineRe.MatchString(line) {
			continue
		}
		if !testNameRe.MatchString(line) {
			return nil, shardErrorf("unexpected line from `go test -list`: %q", rawLine)
		}
		if seen[line] {
			return nil, shardErrorf("duplicate test name from `go test -list`: %q", line)
		}
		seen[line] = true
		names = append(names, line)
	}
	if len(names) == 0 {
		return nil, shardErrorf("`go test -list` returned zero tests")
	}
	return names, nil
}

func stableTestKey(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:])
}

// BuildTestRegex returns an exact full-match -run regex for names within MaxRegexBytes.
func BuildTestRegex(names []string) (string, error) {
	if len(names) == 0 {
		return "", shardErrorf("cannot build regex for an empty test shard")
	}
	ordered := append([]string(nil), names...)
	sort.Strings(ordered)
	escaped := make([]string, len(ordered))
	for i, n := range ordered {
		escaped[i] = regexp.QuoteMeta(n)
	}
	pattern := "^(" + strings.Join(escaped, "|") + ")$"
	if len(pattern) > MaxRegexBytes {
		return "", shardErrorf("generated -run regex is %d bytes (limit %d); increase --total", len(pattern), MaxRegexBytes)
	}
	return pattern, nil
}

// PartitionTests deterministically partitions test names into total balanced, disjoint shards.
func PartitionTests(names []string, total int) ([][]string, error) {
	if err := ValidateShardArgs(0, total); err != nil {
		return nil, err
	}
	if len(names) == 0 {
		return nil, shardErrorf("cannot shard zero tests")
	}
	seen := make(map[string]bool, len(names))
	for _, n := range names {
		if seen[n] {
			return nil, shardErrorf("duplicate test names in input")
		}
		seen[n] = true
	}
	if len(names) < total {
		return nil, shardErrorf("cannot create %d non-empty shards from only %d test(s)", total, len(names))
	}

	type keyedName struct {
		hash string
		name string
	}
	permuted := make([]keyedName, len(names))
	for i, n := range names {
		permuted[i] = keyedName{hash: stableTestKey(n), name: n}
	}
	sort.Slice(permuted, func(i, j int) bool {
		if permuted[i].hash != permuted[j].hash {
			return permuted[i].hash < permuted[j].hash
		}
		return permuted[i].name < permuted[j].name
	})

	shards := make([][]string, total)
	for idx, item := range permuted {
		shards[idx%total] = append(shards[idx%total], item.name)
	}
	for i := range shards {
		sort.Strings(shards[i])
	}
	if err := VerifyTestPartition(names, shards); err != nil {
		return nil, err
	}
	return shards, nil
}

// VerifyTestPartition fails closed unless shards is an exact, non-empty, regex-complete partition.
func VerifyTestPartition(allNames []string, shards [][]string) error {
	expected := make(map[string]bool, len(allNames))
	for _, n := range allNames {
		if expected[n] {
			return shardErrorf("duplicate entries in test universe")
		}
		expected[n] = true
	}
	if len(expected) == 0 {
		return shardErrorf("empty test universe")
	}

	seen := make(map[string]bool, len(allNames))
	compiled := make([]*regexp.Regexp, 0, len(shards))
	for idx, shard := range shards {
		if len(shard) == 0 {
			return shardErrorf("test shard %d is empty", idx)
		}
		shardSet := make(map[string]bool, len(shard))
		for _, n := range shard {
			if shardSet[n] {
				return shardErrorf("test shard %d contains duplicate test names", idx)
			}
			shardSet[n] = true
			if seen[n] {
				return shardErrorf("test shard %d overlaps earlier shards: [%q]", idx, n)
			}
			seen[n] = true
		}
		rxText, err := BuildTestRegex(shard)
		if err != nil {
			return err
		}
		rx, err := regexp.Compile(rxText)
		if err != nil {
			return shardErrorf("compile shard regex %d: %v", idx, err)
		}
		compiled = append(compiled, rx)
	}

	if len(seen) != len(expected) {
		return shardErrorf("test partition incomplete: expected %d tests, covered %d", len(expected), len(seen))
	}
	for n := range expected {
		if !seen[n] {
			return shardErrorf("test partition missing %q", n)
		}
		matches := 0
		for _, rx := range compiled {
			if rx.MatchString(n) {
				matches++
			}
		}
		if matches != 1 {
			return shardErrorf("test %q matched %d shard regexes (expected exactly 1)", n, matches)
		}
	}
	return nil
}

// ParsePackageList parses `go list -f '{{.ImportPath}}\t{{len .TestGoFiles}}\t{{len .XTestGoFiles}}' ./...`.
func ParsePackageList(output string) ([]PackageInfo, error) {
	var pkgs []PackageInfo
	seen := make(map[string]bool)
	for _, rawLine := range strings.Split(output, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) != 3 {
			return nil, shardErrorf("unexpected line from `go list`: %q", rawLine)
		}
		importPath := strings.TrimSpace(parts[0])
		if importPath == "" || strings.ContainsAny(importPath, " \t\n\r") {
			return nil, shardErrorf("invalid import path from `go list`: %q", rawLine)
		}
		t1, err1 := strconv.Atoi(strings.TrimSpace(parts[1]))
		t2, err2 := strconv.Atoi(strings.TrimSpace(parts[2]))
		if err1 != nil || err2 != nil {
			return nil, shardErrorf("invalid test file counts in `go list`: %q", rawLine)
		}
		testCount := t1 + t2
		if testCount < 0 {
			return nil, shardErrorf("negative test file count in `go list`: %q", rawLine)
		}
		if seen[importPath] {
			return nil, shardErrorf("duplicate package from `go list`: %q", importPath)
		}
		seen[importPath] = true
		pkgs = append(pkgs, PackageInfo{ImportPath: importPath, TestFiles: testCount})
	}
	if len(pkgs) == 0 {
		return nil, shardErrorf("`go list` returned zero packages")
	}
	return pkgs, nil
}

// PartitionPackages deterministically packs non-excluded packages into total balanced shards via LPT.
func PartitionPackages(allPackages []PackageInfo, excluded []string, total int) ([][]string, error) {
	if err := ValidateShardArgs(0, total); err != nil {
		return nil, err
	}
	byPath := make(map[string]PackageInfo, len(allPackages))
	for _, pkg := range allPackages {
		if _, dup := byPath[pkg.ImportPath]; dup {
			return nil, shardErrorf("duplicate package %q", pkg.ImportPath)
		}
		byPath[pkg.ImportPath] = pkg
	}
	excludedSet := make(map[string]bool, len(excluded))
	var unknown []string
	for _, ex := range excluded {
		excludedSet[ex] = true
		if _, ok := byPath[ex]; !ok {
			unknown = append(unknown, ex)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return nil, shardErrorf("excluded package(s) not found in `go list ./...`: %s", strings.Join(unknown, ", "))
	}

	var remaining []PackageInfo
	for _, pkg := range allPackages {
		if !excludedSet[pkg.ImportPath] {
			remaining = append(remaining, pkg)
		}
	}
	if len(remaining) < total {
		return nil, shardErrorf("cannot create %d non-empty shards from only %d remaining package(s)", total, len(remaining))
	}

	ordered := append([]PackageInfo(nil), remaining...)
	sort.Slice(ordered, func(i, j int) bool {
		wi, wj := ordered[i].Weight(), ordered[j].Weight()
		if wi != wj {
			return wi > wj
		}
		if ordered[i].TestFiles != ordered[j].TestFiles {
			return ordered[i].TestFiles > ordered[j].TestFiles
		}
		return ordered[i].ImportPath < ordered[j].ImportPath
	})

	weights := make([]int, total)
	shards := make([][]string, total)
	for _, pkg := range ordered {
		target := 0
		for i := 1; i < total; i++ {
			if weights[i] < weights[target] || (weights[i] == weights[target] && len(shards[i]) < len(shards[target])) {
				target = i
			}
		}
		shards[target] = append(shards[target], pkg.ImportPath)
		weights[target] += pkg.Weight()
	}

	for i := range shards {
		sort.Strings(shards[i])
	}
	if err := VerifyPackagePartition(allPackages, excludedSet, shards); err != nil {
		return nil, err
	}
	return shards, nil
}

// VerifyPackagePartition fails closed unless shards + excludedSet is an exact partition of allPackages.
func VerifyPackagePartition(allPackages []PackageInfo, excludedSet map[string]bool, shards [][]string) error {
	byPath := make(map[string]PackageInfo, len(allPackages))
	expectedRemaining := make(map[string]bool, len(allPackages))
	for _, pkg := range allPackages {
		byPath[pkg.ImportPath] = pkg
		if !excludedSet[pkg.ImportPath] {
			expectedRemaining[pkg.ImportPath] = true
		}
	}
	if len(expectedRemaining) == 0 {
		return shardErrorf("no remaining packages after exclusions")
	}

	testPkgCount := 0
	for p := range expectedRemaining {
		if byPath[p].TestFiles > 0 {
			testPkgCount++
		}
	}

	seen := make(map[string]bool, len(expectedRemaining))
	for idx, shard := range shards {
		if len(shard) == 0 {
			return shardErrorf("package shard %d is empty", idx)
		}
		shardSet := make(map[string]bool, len(shard))
		hasTests := false
		for _, p := range shard {
			if shardSet[p] {
				return shardErrorf("package shard %d contains duplicate packages", idx)
			}
			shardSet[p] = true
			if seen[p] {
				return shardErrorf("package shard %d overlaps earlier shards: [%q]", idx, p)
			}
			if excludedSet[p] {
				return shardErrorf("package shard %d includes excluded package %q", idx, p)
			}
			seen[p] = true
			if byPath[p].TestFiles > 0 {
				hasTests = true
			}
		}
		if testPkgCount >= len(shards) && !hasTests {
			return shardErrorf("package shard %d has zero packages with tests", idx)
		}
	}

	if len(seen) != len(expectedRemaining) {
		return shardErrorf("package partition incomplete: expected %d packages, covered %d", len(expectedRemaining), len(seen))
	}
	for p := range expectedRemaining {
		if !seen[p] {
			return shardErrorf("package partition missing %q", p)
		}
	}
	return nil
}

// DiscoverTests runs `go test [-race] -list <pattern> <pkg>` and parses the output strictly.
func DiscoverTests(pkg, listPattern, cwd string, race bool, runner GoRunner) ([]string, error) {
	if runner == nil {
		runner = DefaultGoRunner
	}
	args := []string{"test"}
	if race {
		args = append(args, "-race")
	}
	args = append(args, "-list", listPattern, pkg)
	out, err := runner(args, cwd)
	if err != nil {
		return nil, err
	}
	return ParseTestList(out)
}

// DiscoverPackages runs `go list [-race] -f ... <pattern>`.
func DiscoverPackages(pattern, cwd string, race bool, runner GoRunner) ([]PackageInfo, error) {
	if runner == nil {
		runner = DefaultGoRunner
	}
	args := []string{"list"}
	if race {
		args = append(args, "-race")
	}
	args = append(args, "-f", "{{.ImportPath}}\t{{len .TestGoFiles}}\t{{len .XTestGoFiles}}", pattern)
	out, err := runner(args, cwd)
	if err != nil {
		return nil, err
	}
	return ParsePackageList(out)
}

// ResolvePackages resolves package specs via `go list [-race] <specs...>`.
func ResolvePackages(specs []string, cwd string, race bool, runner GoRunner) ([]string, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	if runner == nil {
		runner = DefaultGoRunner
	}
	args := []string{"list"}
	if race {
		args = append(args, "-race")
	}
	args = append(args, specs...)
	out, err := runner(args, cwd)
	if err != nil {
		return nil, err
	}
	var resolved []string
	for _, ln := range strings.Split(out, "\n") {
		if s := strings.TrimSpace(ln); s != "" {
			resolved = append(resolved, s)
		}
	}
	if len(resolved) == 0 {
		return nil, shardErrorf("could not resolve package spec(s): %s", strings.Join(specs, ", "))
	}
	return resolved, nil
}

type stringListFlag []string

func (s *stringListFlag) String() string     { return strings.Join(*s, ",") }
func (s *stringListFlag) Set(v string) error { *s = append(*s, v); return nil }

// RunCLI runs the deterministic sharder CLI (modes: tests, packages) returning process exit code.
func RunCLI(args []string, runner GoRunner, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "shard_go_tests: subcommand 'tests' or 'packages' is required")
		return 2
	}
	mode := args[0]
	subArgs := args[1:]

	fs := flag.NewFlagSet("shard "+mode, flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		pkg         string
		listPattern string
		pattern     string
		excludes    stringListFlag
		shard       int
		total       int
		race        bool
		cwd         string
	)
	switch mode {
	case "tests":
		fs.StringVar(&pkg, "pkg", "", "Go package spec (e.g. ./internal/swarm)")
		fs.IntVar(&shard, "shard", -1, "0-indexed shard number")
		fs.IntVar(&total, "total", 0, "Total number of shards")
		fs.StringVar(&listPattern, "list-pattern", DefaultTestListPattern, "Regex passed to `go test -list`")
		fs.BoolVar(&race, "race", false, "Pass -race during `go test -list` discovery")
		fs.StringVar(&cwd, "cwd", "", "Working directory for Go commands")
	case "packages":
		fs.StringVar(&pattern, "pattern", "./...", "Package pattern (default: ./...)")
		fs.Var(&excludes, "exclude", "Package spec to exclude (repeatable)")
		fs.IntVar(&shard, "shard", -1, "0-indexed shard number")
		fs.IntVar(&total, "total", 0, "Total number of shards")
		fs.BoolVar(&race, "race", false, "Pass -race during `go list` discovery")
		fs.StringVar(&cwd, "cwd", "", "Working directory for Go commands")
	default:
		fmt.Fprintf(stderr, "shard_go_tests: unsupported mode: %s\n", mode)
		return 2
	}

	if err := fs.Parse(subArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if err := ValidateShardArgs(shard, total); err != nil {
		fmt.Fprintf(stderr, "shard_go_tests: %v\n", err)
		return 2
	}

	switch mode {
	case "tests":
		if pkg == "" {
			fmt.Fprintln(stderr, "shard_go_tests: --pkg is required for tests mode")
			return 2
		}
		names, err := DiscoverTests(pkg, listPattern, cwd, race, runner)
		if err != nil {
			fmt.Fprintf(stderr, "shard_go_tests: %v\n", err)
			return 2
		}
		shards, err := PartitionTests(names, total)
		if err != nil {
			fmt.Fprintf(stderr, "shard_go_tests: %v\n", err)
			return 2
		}
		patternStr, err := BuildTestRegex(shards[shard])
		if err != nil {
			fmt.Fprintf(stderr, "shard_go_tests: %v\n", err)
			return 2
		}
		fmt.Fprintln(stdout, patternStr)
		return 0

	case "packages":
		allPkgs, err := DiscoverPackages(pattern, cwd, race, runner)
		if err != nil {
			fmt.Fprintf(stderr, "shard_go_tests: %v\n", err)
			return 2
		}
		excluded, err := ResolvePackages(excludes, cwd, race, runner)
		if err != nil {
			fmt.Fprintf(stderr, "shard_go_tests: %v\n", err)
			return 2
		}
		shards, err := PartitionPackages(allPkgs, excluded, total)
		if err != nil {
			fmt.Fprintf(stderr, "shard_go_tests: %v\n", err)
			return 2
		}
		for _, imp := range shards[shard] {
			fmt.Fprintln(stdout, imp)
		}
		return 0
	}
	return 2
}
