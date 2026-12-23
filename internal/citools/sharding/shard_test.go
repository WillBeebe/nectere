package sharding

import (
	"bytes"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
)

func TestParseTestList(t *testing.T) {
	t.Run("parses tests fuzz examples and ignores ok summary", func(t *testing.T) {
		raw := strings.Join([]string{
			"TestAlpha",
			"TestBeta_Sub",
			"FuzzTruncateTextV3Purpose",
			"ExampleUsage",
			"ok  \tgithub.com/WillBeebe/nectere/v2/internal/swarm\t0.250s",
		}, "\n")
		got, err := ParseTestList(raw)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []string{"TestAlpha", "TestBeta_Sub", "FuzzTruncateTextV3Purpose", "ExampleUsage"}
		if !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	t.Run("rejects unexpected line fail closed", func(t *testing.T) {
		raw := "TestAlpha\nBenchmarkFoo\nok  \texample.com/pkg\t0.1s\n"
		if _, err := ParseTestList(raw); err == nil {
			t.Fatal("expected error for unexpected BenchmarkFoo line")
		}
	})

	t.Run("rejects duplicate tests", func(t *testing.T) {
		if _, err := ParseTestList("TestAlpha\nTestAlpha\n"); err == nil {
			t.Fatal("expected error for duplicate test")
		}
	})

	t.Run("rejects empty output", func(t *testing.T) {
		if _, err := ParseTestList("?\texample.com/pkg\t[no test files]\n"); err == nil {
			t.Fatal("expected error for empty output")
		}
	})
}

func TestPartitionTests(t *testing.T) {
	t.Run("100 percent partition completeness and regex uniqueness", func(t *testing.T) {
		var names []string
		for i := range 103 {
			names = append(names, fmt.Sprintf("TestCase_%03d", i))
		}
		names = append(names, "TestCase", "FuzzSeed", "ExampleBasic")

		shards, err := PartitionTests(names, 6)
		if err != nil {
			t.Fatalf("PartitionTests: %v", err)
		}
		if len(shards) != 6 {
			t.Fatalf("len(shards) = %d, want 6", len(shards))
		}

		minLen, maxLen, total := len(shards[0]), len(shards[0]), 0
		regexes := make([]*regexp.Regexp, len(shards))
		for i, s := range shards {
			total += len(s)
			if len(s) < minLen {
				minLen = len(s)
			}
			if len(s) > maxLen {
				maxLen = len(s)
			}
			rxStr, err := BuildTestRegex(s)
			if err != nil {
				t.Fatal(err)
			}
			regexes[i] = regexp.MustCompile(rxStr)
		}
		if maxLen-minLen > 1 {
			t.Fatalf("unbalanced shard sizes: min=%d max=%d", minLen, maxLen)
		}
		if total != len(names) {
			t.Fatalf("total = %d, want %d", total, len(names))
		}

		for _, name := range names {
			hits := 0
			for _, rx := range regexes {
				if rx.MatchString(name) {
					hits++
				}
			}
			if hits != 1 {
				t.Errorf("%q matched %d shards, want 1", name, hits)
			}
		}
		for _, nonMember := range []string{"TestCase_000_Extra", "TestCas", "BenchmarkCase"} {
			for _, rx := range regexes {
				if rx.MatchString(nonMember) {
					t.Errorf("non-member %q matched shard regex", nonMember)
				}
			}
		}
	})

	t.Run("deterministic across input orderings", func(t *testing.T) {
		var names []string
		for i := range 40 {
			names = append(names, fmt.Sprintf("TestItem_%d", i))
		}
		rev := append([]string(nil), names...)
		slices.Reverse(rev)
		a, err := PartitionTests(names, 4)
		if err != nil {
			t.Fatal(err)
		}
		b, err := PartitionTests(rev, 4)
		if err != nil {
			t.Fatal(err)
		}
		for i := range a {
			if !slices.Equal(a[i], b[i]) {
				t.Fatalf("shard %d differs across orderings", i)
			}
		}
	})

	t.Run("fails closed when fewer tests than shards", func(t *testing.T) {
		if _, err := PartitionTests([]string{"TestA", "TestB"}, 4); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("verify test partition catches drop overlap and empty", func(t *testing.T) {
		allNames := []string{"TestA", "TestB", "TestC", "TestD"}
		if err := VerifyTestPartition(allNames, [][]string{{"TestA", "TestB"}, {"TestC"}}); err == nil {
			t.Error("expected missing test error")
		}
		if err := VerifyTestPartition(allNames, [][]string{{"TestA", "TestB"}, {"TestB", "TestC", "TestD"}}); err == nil {
			t.Error("expected overlap error")
		}
		if err := VerifyTestPartition(allNames, [][]string{{"TestA", "TestB", "TestC", "TestD"}, {}}); err == nil {
			t.Error("expected empty shard error")
		}
	})

	t.Run("regex byte limit enforced", func(t *testing.T) {
		var huge []string
		pad := strings.Repeat("X", 100)
		for i := range 1500 {
			huge = append(huge, fmt.Sprintf("TestVeryLongFunctionName_%06d_%s", i, pad))
		}
		if _, err := BuildTestRegex(huge); err == nil {
			t.Fatal("expected regex byte limit error")
		}
	})
}

func TestPartitionPackages(t *testing.T) {
	t.Run("parses go list output", func(t *testing.T) {
		raw := "example.com/mod/a\t5\t2\nexample.com/mod/b\t0\t0\nexample.com/mod/c\t1\t0"
		got, err := ParsePackageList(raw)
		if err != nil {
			t.Fatal(err)
		}
		want := []PackageInfo{
			{"example.com/mod/a", 7},
			{"example.com/mod/b", 0},
			{"example.com/mod/c", 1},
		}
		if !slices.Equal(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	t.Run("balanced LPT partition separates heavy packages and covers all", func(t *testing.T) {
		pkgs := []PackageInfo{
			{"example.com/mod/internal/swarm", 269},
			{"example.com/mod/internal/comlinkbridge", 101},
			{"example.com/mod/internal/server", 96},
			{"example.com/mod/internal/mcp", 63},
			{"example.com/mod/internal/lifecycle", 25},
			{"example.com/mod/internal/decisions", 22},
			{"example.com/mod/cmd/dag-ctl", 20},
		}
		for i := range 30 {
			pkgs = append(pkgs, PackageInfo{fmt.Sprintf("example.com/mod/pkg%d", i), i % 4})
		}
		excluded := []string{"example.com/mod/internal/swarm"}
		shards, err := PartitionPackages(pkgs, excluded, 4)
		if err != nil {
			t.Fatalf("PartitionPackages: %v", err)
		}
		heavy := []string{
			"example.com/mod/internal/comlinkbridge",
			"example.com/mod/internal/server",
			"example.com/mod/internal/mcp",
		}
		heavyShards := make(map[int]bool)
		var flattened []string
		for idx, shard := range shards {
			for _, name := range shard {
				flattened = append(flattened, name)
				if slices.Contains(heavy, name) {
					heavyShards[idx] = true
				}
			}
		}
		if len(heavyShards) != 3 {
			t.Fatalf("heavy packages landed in %d distinct shards, want 3", len(heavyShards))
		}
		if len(flattened) != len(pkgs)-1 {
			t.Fatalf("flattened len = %d, want %d", len(flattened), len(pkgs)-1)
		}
		if slices.Contains(flattened, excluded[0]) {
			t.Fatalf("excluded package present in shard output")
		}
	})

	t.Run("new package automatically assigned to a shard", func(t *testing.T) {
		var pkgs []PackageInfo
		for i := range 8 {
			pkgs = append(pkgs, PackageInfo{fmt.Sprintf("example.com/mod/p%d", i), 2})
		}
		pkgs = append(pkgs, PackageInfo{"example.com/mod/brand_new_pkg", 1})
		shards, err := PartitionPackages(pkgs, nil, 4)
		if err != nil {
			t.Fatal(err)
		}
		hits := 0
		for _, s := range shards {
			if slices.Contains(s, "example.com/mod/brand_new_pkg") {
				hits++
			}
		}
		if hits != 1 {
			t.Fatalf("brand_new_pkg hits = %d, want 1", hits)
		}
	})

	t.Run("fails closed on unknown excluded package", func(t *testing.T) {
		var pkgs []PackageInfo
		for i := range 5 {
			pkgs = append(pkgs, PackageInfo{fmt.Sprintf("example.com/mod/p%d", i), 1})
		}
		if _, err := PartitionPackages(pkgs, []string{"example.com/mod/does-not-exist"}, 4); err == nil {
			t.Fatal("expected error for unknown excluded package")
		}
	})

	t.Run("fails closed when fewer packages than shards", func(t *testing.T) {
		var pkgs []PackageInfo
		for i := range 3 {
			pkgs = append(pkgs, PackageInfo{fmt.Sprintf("example.com/mod/p%d", i), 1})
		}
		if _, err := PartitionPackages(pkgs, nil, 4); err == nil {
			t.Fatal("expected error when fewer packages than shards")
		}
	})
}

func TestCLI(t *testing.T) {
	t.Run("cli tests mode", func(t *testing.T) {
		var lines []string
		for i := range 12 {
			lines = append(lines, fmt.Sprintf("TestFn%d", i))
		}
		fakeOut := strings.Join(append(lines, "ok  \texample.com/pkg\t0.1s"), "\n")
		var seenArgs [][]string
		runner := func(args []string, cwd string) (string, error) {
			seenArgs = append(seenArgs, append([]string(nil), args...))
			return fakeOut, nil
		}
		var out, errBuf bytes.Buffer
		rc := RunCLI([]string{"tests", "--pkg", "./pkg", "--shard", "2", "--total", "4"}, runner, &out, &errBuf)
		if rc != 0 {
			t.Fatalf("rc = %d, stderr=%s", rc, errBuf.String())
		}
		if len(seenArgs) != 1 || !slices.Equal(seenArgs[0], []string{"test", "-list", DefaultTestListPattern, "./pkg"}) {
			t.Fatalf("seenArgs = %v", seenArgs)
		}
		rx := regexp.MustCompile(strings.TrimSpace(out.String()))
		matched := 0
		for i := range 12 {
			if rx.MatchString(fmt.Sprintf("TestFn%d", i)) {
				matched++
			}
		}
		if matched != 3 {
			t.Fatalf("matched = %d, want 3", matched)
		}
	})

	t.Run("cli tests mode with race discovers race tests", func(t *testing.T) {
		var seenArgs [][]string
		runner := func(args []string, cwd string) (string, error) {
			seenArgs = append(seenArgs, append([]string(nil), args...))
			names := []string{"TestRegularA", "TestRegularB"}
			if slices.Contains(args, "-race") {
				names = append(names, "TestRaceOnlyA", "TestRaceOnlyB")
			}
			return strings.Join(append(names, "ok  \texample.com/pkg\t0.1s"), "\n"), nil
		}
		var matched []string
		for shard := range 2 {
			var out, errBuf bytes.Buffer
			rc := RunCLI([]string{"tests", "--pkg", "./pkg", "--race", "--shard", fmt.Sprint(shard), "--total", "2"}, runner, &out, &errBuf)
			if rc != 0 {
				t.Fatalf("rc = %d, stderr=%s", rc, errBuf.String())
			}
			rx := regexp.MustCompile(strings.TrimSpace(out.String()))
			for _, name := range []string{"TestRegularA", "TestRegularB", "TestRaceOnlyA", "TestRaceOnlyB"} {
				if rx.MatchString(name) {
					matched = append(matched, name)
				}
			}
		}
		wantCalls := [][]string{
			{"test", "-race", "-list", DefaultTestListPattern, "./pkg"},
			{"test", "-race", "-list", DefaultTestListPattern, "./pkg"},
		}
		for i := range wantCalls {
			if !slices.Equal(seenArgs[i], wantCalls[i]) {
				t.Fatalf("call %d = %v, want %v", i, seenArgs[i], wantCalls[i])
			}
		}
		sort.Strings(matched)
		if !slices.Equal(matched, []string{"TestRaceOnlyA", "TestRaceOnlyB", "TestRegularA", "TestRegularB"}) {
			t.Fatalf("matched = %v", matched)
		}
	})

	t.Run("cli packages mode", func(t *testing.T) {
		pkgList := "example.com/m/swarm\t50\t0\nexample.com/m/a\t10\t0\nexample.com/m/b\t10\t0\nexample.com/m/c\t10\t0\nexample.com/m/d\t10\t0"
		runner := func(args []string, cwd string) (string, error) {
			if len(args) >= 2 && args[0] == "list" && args[1] == "-f" {
				return pkgList, nil
			}
			if slices.Equal(args, []string{"list", "./swarm"}) {
				return "example.com/m/swarm\n", nil
			}
			t.Fatalf("unexpected go args: %v", args)
			return "", nil
		}
		var seen []string
		for shard := range 4 {
			var out, errBuf bytes.Buffer
			rc := RunCLI([]string{"packages", "--exclude", "./swarm", "--shard", fmt.Sprint(shard), "--total", "4"}, runner, &out, &errBuf)
			if rc != 0 {
				t.Fatalf("rc = %d, stderr=%s", rc, errBuf.String())
			}
			var lines []string
			for _, ln := range strings.Split(out.String(), "\n") {
				if strings.TrimSpace(ln) != "" {
					lines = append(lines, ln)
				}
			}
			if len(lines) != 1 {
				t.Fatalf("shard %d len = %d, want 1", shard, len(lines))
			}
			seen = append(seen, lines...)
		}
		sort.Strings(seen)
		if !slices.Equal(seen, []string{"example.com/m/a", "example.com/m/b", "example.com/m/c", "example.com/m/d"}) {
			t.Fatalf("seen = %v", seen)
		}
	})

	t.Run("cli packages mode with race propagates to both go list calls", func(t *testing.T) {
		var seenCalls [][]string
		runner := func(args []string, cwd string) (string, error) {
			seenCalls = append(seenCalls, append([]string(nil), args...))
			if len(args) >= 3 && slices.Equal(args[:3], []string{"list", "-race", "-f"}) {
				return "example.com/m/swarm\t50\t0\nexample.com/m/a\t10\t0\nexample.com/m/b\t10\t0\nexample.com/m/c\t10\t0\nexample.com/m/raceonly\t3\t0", nil
			}
			if slices.Equal(args, []string{"list", "-race", "./swarm"}) {
				return "example.com/m/swarm\n", nil
			}
			t.Fatalf("unexpected go args: %v", args)
			return "", nil
		}
		var seenPkgs []string
		for shard := range 4 {
			var out, errBuf bytes.Buffer
			rc := RunCLI([]string{"packages", "--exclude", "./swarm", "--race", "--shard", fmt.Sprint(shard), "--total", "4"}, runner, &out, &errBuf)
			if rc != 0 {
				t.Fatalf("rc = %d, stderr=%s", rc, errBuf.String())
			}
			for _, ln := range strings.Split(out.String(), "\n") {
				if strings.TrimSpace(ln) != "" {
					seenPkgs = append(seenPkgs, ln)
				}
			}
		}
		if !slices.Equal(seenCalls[0], []string{"list", "-race", "-f", "{{.ImportPath}}\t{{len .TestGoFiles}}\t{{len .XTestGoFiles}}", "./..."}) ||
			!slices.Equal(seenCalls[1], []string{"list", "-race", "./swarm"}) {
			t.Fatalf("unexpected race calls: %v", seenCalls[:2])
		}
		sort.Strings(seenPkgs)
		if !slices.Equal(seenPkgs, []string{"example.com/m/a", "example.com/m/b", "example.com/m/c", "example.com/m/raceonly"}) {
			t.Fatalf("seenPkgs = %v", seenPkgs)
		}
	})

	t.Run("cli invalid shard returns 2", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		rc := RunCLI([]string{"tests", "--pkg", "./pkg", "--shard", "4", "--total", "4"}, nil, &out, &errBuf)
		if rc != 2 {
			t.Fatalf("rc = %d, want 2", rc)
		}
		if !strings.Contains(errBuf.String(), "--shard") {
			t.Fatalf("expected --shard in stderr, got %q", errBuf.String())
		}
	})
}
