// Command nectere-site builds, verifies, and audits Nectere's public websites.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/citools/sitebuild"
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
	sub := "build"
	rest := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		sub = args[0]
		rest = args[1:]
	}

	defaultRepo := findRepoRoot(wd)

	switch sub {
	case "build":
		fs := flag.NewFlagSet("nectere-site build", flag.ContinueOnError)
		fs.SetOutput(stderr)
		defaultRef := os.Getenv("VERCEL_GIT_COMMIT_SHA")
		if defaultRef == "" {
			defaultRef = "main"
		}
		repo := fs.String("repo", defaultRepo, "Repository root directory")
		outDir := fs.String("out", "", "Output directory (default: <repo>/site/dist)")
		ref := fs.String("ref", defaultRef, "Git ref or 40-char commit SHA for source links")
		if err := fs.Parse(rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return 0
			}
			return 2
		}
		absRepo, err := filepath.Abs(*repo)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		targetOut := *outDir
		if targetOut == "" {
			targetOut = filepath.Join(absRepo, "site", "dist")
		}
		if err := sitebuild.Build(absRepo, targetOut, *ref); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		fmt.Fprintf(stdout, "Built %s\n", targetOut)
		return 0

	case "fides":
		fs := flag.NewFlagSet("nectere-site fides", flag.ContinueOnError)
		fs.SetOutput(stderr)
		check := fs.Bool("check", false, "Verify the Fides site files without writing dist/")
		sync := fs.Bool("sync", false, "Rewrite each inline setup brief from its agents.md")
		fidesRoot := fs.String("root", filepath.Join(defaultRepo, "site", "fides"), "Fides site root directory")
		if err := fs.Parse(rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return 0
			}
			return 2
		}
		if err := sitebuild.RunFides(*fidesRoot, *check, *sync, stdout); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		return 0

	case "audit", "check":
		fs := flag.NewFlagSet("nectere-site audit", flag.ContinueOnError)
		fs.SetOutput(stderr)
		repo := fs.String("repo", defaultRepo, "Repository root with README and assets")
		if err := fs.Parse(rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return 0
			}
			return 2
		}
		outDir := filepath.Join(*repo, "site", "dist")
		if fs.NArg() > 1 {
			fmt.Fprintln(stderr, "usage: nectere-site audit [--repo DIR] [output_dir]")
			return 2
		}
		if fs.NArg() == 1 {
			outDir = fs.Arg(0)
		}
		errs, err := sitebuild.AuditPublicSite(outDir, *repo)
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
		fmt.Fprintf(stderr, "nectere-site: unknown subcommand %q (expected build, fides, or audit)\n", sub)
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
