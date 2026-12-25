// Command nectere-modelpack resolves models.lock.json artifacts into a local
// SHA-256-verified cache (.cache/models/) and merges them with schedgen's
// go build -overlay manifest, with offline synthetic bootstrap fallback.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/modelpack"
)

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	sub := "resolve"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		sub = args[0]
		args = args[1:]
	}

	switch sub {
	case "resolve":
		return runResolve(ctx, args, stdout, stderr)
	case "verify":
		return runVerify(args, stdout, stderr)
	default:
		fmt.Fprintf(stderr, "nectere-modelpack: unknown subcommand %q (want resolve or verify)\n", sub)
		return 2
	}
}

func runResolve(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("resolve", flag.ContinueOnError)
	fs.SetOutput(stderr)

	lockPath := fs.String("lock", "models.lock.json", "path to models.lock.json")
	repoRoot := fs.String("root", ".", "repository root containing embedded bootstrap .f32 files")
	cacheDir := fs.String("cache", ".cache/models", "local cache directory for fetched .f32 artifacts")
	baseOverlay := fs.String("base-overlay", "internal/mcp/schedgen/overlay.json", "base go build -overlay JSON to merge")
	outOverlay := fs.String("out", ".cache/models/overlay.json", "output merged go build -overlay JSON path")
	offlineEnv := strings.TrimSpace(os.Getenv("NECTERE_MODELPACK_OFFLINE"))
	offlineDefault := offlineEnv == "1" || strings.EqualFold(offlineEnv, "true")
	offline := fs.Bool("offline", offlineDefault, "skip network fetches and use cache or verified bootstrap")
	allowFallback := fs.Bool("allow-offline-fallback", true, "fall back to verified bootstrap on network failure")
	jsonOut := fs.Bool("json", false, "emit JSON resolution summary")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "nectere-modelpack resolve: unexpected arguments: %v\n", fs.Args())
		return 2
	}

	lf, err := modelpack.LoadLockfile(*lockPath)
	if err != nil {
		fmt.Fprintf(stderr, "nectere-modelpack: %v\n", err)
		return 1
	}

	res, err := modelpack.Resolve(ctx, lf, modelpack.ResolveOptions{
		RepoRoot:             *repoRoot,
		CacheDir:             *cacheDir,
		BaseOverlayPath:      *baseOverlay,
		OutOverlayPath:       *outOverlay,
		Offline:              *offline,
		AllowOfflineFallback: *allowFallback,
	})
	if err != nil {
		fmt.Fprintf(stderr, "nectere-modelpack: %v\n", err)
		return 1
	}

	if *jsonOut {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(res); err != nil {
			fmt.Fprintf(stderr, "nectere-modelpack: encode json: %v\n", err)
			return 1
		}
		return 0
	}

	for _, e := range res.Entries {
		if e.Warning != "" {
			fmt.Fprintf(stderr, "nectere-modelpack: %s: %s\n", e.EmbedPath, e.Warning)
		}
	}
	fmt.Fprintf(stdout, "nectere-modelpack: resolved %d models -> %s (%d overlay entries)\n",
		len(res.Entries), res.OverlayPath, len(res.Replace))
	return 0
}

func runVerify(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	fs.SetOutput(stderr)

	lockPath := fs.String("lock", "models.lock.json", "path to models.lock.json")
	repoRoot := fs.String("root", ".", "repository root containing embedded bootstrap .f32 files")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "nectere-modelpack verify: unexpected arguments: %v\n", fs.Args())
		return 2
	}

	lf, err := modelpack.LoadLockfile(*lockPath)
	if err != nil {
		fmt.Fprintf(stderr, "nectere-modelpack: %v\n", err)
		return 1
	}
	if err := modelpack.VerifyBootstrap(*repoRoot, lf); err != nil {
		fmt.Fprintf(stderr, "nectere-modelpack: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "nectere-modelpack: verified %d bootstrap models in %s\n", len(lf.Models), *lockPath)
	return 0
}
