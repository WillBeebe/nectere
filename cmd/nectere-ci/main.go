// Command nectere-ci provides pure-Go CI, release, and developer workflow utilities.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/internal/citools/bundles"
	"github.com/WillBeebe/nectere/v2/internal/citools/codexinstall"
	"github.com/WillBeebe/nectere/v2/internal/citools/sharding"
	"github.com/WillBeebe/nectere/v2/internal/citools/sitebuild"
	"github.com/WillBeebe/nectere/v2/internal/citools/swarmtiming"
	"github.com/WillBeebe/nectere/v2/internal/citools/version"
)

func findRepoRoot(start string) string {
	dir, err := filepath.Abs(start)
	if err != nil {
		return start
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "plugin.json")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return start
		}
		dir = parent
	}
}

func runMain(args []string, wd string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: nectere-ci <shard|verify-bundles|voice-manifest|assemble-enhanced|bump-version|install-codex|swarm-timing|check-public-site> [args...]")
		return 2
	}
	sub := args[0]
	rest := args[1:]
	repoRoot := findRepoRoot(wd)

	switch sub {
	case "shard":
		return sharding.RunCLI(rest, nil, stdout, stderr)
	case "verify-bundles":
		return bundles.RunCLI(rest, repoRoot, bundles.Deps{}, stdout, stderr)
	case "voice-manifest":
		return bundles.RunVoiceManifestCLI(rest, repoRoot, bundles.Deps{}, stdout, stderr)
	case "assemble-enhanced":
		return bundles.RunAssembleEnhancedCLI(rest, bundles.Deps{}, stdout, stderr)
	case "bump-version":
		return version.RunCLI(rest, repoRoot, stdout, stderr)
	case "install-codex":
		return codexinstall.RunCLI(rest, repoRoot, nil, stdout, stderr)
	case "swarm-timing":
		return swarmtiming.RunCLI(rest, repoRoot, nil, nil, stdout, stderr)
	case "check-public-site":
		fs := flag.NewFlagSet("check-public-site", flag.ContinueOnError)
		fs.SetOutput(stderr)
		repo := fs.String("repo", repoRoot, "Checkout with public README and assets")
		if err := fs.Parse(rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return 0
			}
			return 2
		}
		if fs.NArg() != 1 {
			fmt.Fprintln(stderr, "usage: nectere-ci check-public-site [--repo DIR] <built_site_root>")
			return 2
		}
		errs, err := sitebuild.AuditPublicSite(fs.Arg(0), *repo)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		if len(errs) > 0 {
			for _, e := range errs {
				fmt.Fprintln(stderr, e)
			}
			return 1
		}
		fmt.Fprintln(stdout, "Checked public pages, links and README plates.")
		return 0
	default:
		fmt.Fprintf(stderr, "nectere-ci: unknown subcommand %q\n", sub)
		return 2
	}
}

func main() {
	wd, err := os.Getwd()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(runMain(os.Args[1:], wd, os.Stdout, os.Stderr))
}
