// Command depcheck verifies Go module pins, schedule alignment, signed extensions,
// and offline/clean-cache test suites for github.com/WillBeebe/nectere/v2.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/WillBeebe/nectere/v2/internal/scripttools/depcheck"
)

func run(args []string) int {
	fs := flag.NewFlagSet("depcheck", flag.ContinueOnError)
	repoRoot := fs.String("repo-root", "", "Path to nectere repository root (auto-discovered if omitted)")
	mode := fs.String("mode", depcheck.ModeStatic, "Verification mode: static, offline, or clean-cache")
	compareBase := fs.String("compare-base", "", "Git ref for base module graph comparison")
	compareManifest := fs.String("compare-manifest", "", "Path to prior dependencies-manifest.json")
	outDir := fs.String("out-dir", "", "Directory to write manifest, Markdown report, module lists, and SHA256SUMS")
	modCache := fs.String("modcache", "", "Optional GOMODCACHE directory")
	keepCache := fs.Bool("keep-cache", false, "Retain temporary clean-cache GOMODCACHE")
	skipTests := fs.Bool("skip-tests", false, "Skip go test suites in offline/clean-cache mode")
	dryRun := fs.Bool("dry-run", false, "Report planned checks without running go build/test or writing artifacts")
	isTag := fs.Bool("tag", false, "Treat run as release tag verification")
	extensionsMode := fs.String("extensions", "compat", "Extension compatibility mode: compat or off")
	jsonOut := fs.Bool("json", false, "Emit structured JSON manifest to stdout")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	switch *mode {
	case depcheck.ModeStatic, depcheck.ModeOffline, depcheck.ModeCleanCache:
	default:
		fmt.Fprintf(os.Stderr, "depcheck: unsupported --mode %q (expected static, offline, or clean-cache)\n", *mode)
		return 2
	}

	report, err := depcheck.Run(depcheck.Options{
		RepoRoot:        *repoRoot,
		Mode:            *mode,
		CompareBase:     *compareBase,
		CompareManifest: *compareManifest,
		OutDir:          *outDir,
		ModCache:        *modCache,
		KeepCache:       *keepCache,
		SkipTests:       *skipTests,
		DryRun:          *dryRun,
		IsTag:           *isTag,
		ExtensionsMode:  *extensionsMode,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "depcheck: %v\n", err)
		return 1
	}
	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
	} else {
		fmt.Print(depcheck.FormatMarkdownReport(report))
	}
	if !report.OK {
		return 1
	}
	return 0
}

func main() {
	os.Exit(run(os.Args[1:]))
}
