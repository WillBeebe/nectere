// Command nectere-gocache implements Go 1.24+'s GOCACHEPROG protocol (local L1
// disk cache + optional shared remote L2 HTTP cache) as well as the `serve`
// subcommand to host a bounded RAM-LRU + disk artifact cache for a build-worker fleet.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/gocacheprog"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "serve" {
		runServe(os.Args[2:])
		return
	}
	runClient(os.Args[1:])
}

func defaultCacheDir(name string) string {
	if xdg := strings.TrimSpace(os.Getenv("XDG_CACHE_HOME")); xdg != "" {
		return filepath.Join(xdg, name)
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, ".cache", name)
	}
	return filepath.Join(os.TempDir(), name)
}

func readTokenFile(path string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return ""
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func runServe(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:7449", "HTTP listen address")
	dir := fs.String("dir", defaultCacheDir("nectere-gocache-server"), "Disk backing directory")
	maxRAMMB := fs.Int64("max-ram-mb", 2048, "Max hot in-memory LRU cache size in MiB")
	tokenFile := fs.String("token-file", os.Getenv("NECTERE_GOCACHE_TOKEN_FILE"), "Path to 0600 bearer token file")
	_ = fs.Parse(args)

	token := strings.TrimSpace(os.Getenv("NECTERE_GOCACHE_TOKEN"))
	if token == "" {
		token = readTokenFile(*tokenFile)
	}
	srv, err := gocacheprog.NewServer(gocacheprog.ServerConfig{
		Dir:         *dir,
		BearerToken: token,
		MaxRAMBytes: *maxRAMMB << 20,
	})
	if err != nil {
		log.Fatalf("nectere-gocache serve: %v", err)
	}
	httpSrv := &http.Server{
		Addr:              *listen,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shCtx)
	}()
	log.Printf("[nectere-gocache] listening on %s dir=%s max_ram=%dMiB auth=%v", *listen, *dir, *maxRAMMB, token != "")
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("nectere-gocache serve: %v", err)
	}
}

func runClient(args []string) {
	fs := flag.NewFlagSet("nectere-gocache", flag.ExitOnError)
	localDir := fs.String("dir", defaultCacheDir("nectere-gocache"), "Local L1 disk cache directory")
	remoteURL := fs.String("remote", os.Getenv("NECTERE_GOCACHE_URL"), "Optional shared L2 HTTP cache URL")
	tokenFile := fs.String("token-file", os.Getenv("NECTERE_GOCACHE_TOKEN_FILE"), "Path to 0600 bearer token file")
	timeout := fs.Duration("timeout", 3*time.Second, "Remote L2 HTTP timeout (fail-open)")
	_ = fs.Parse(args)

	token := strings.TrimSpace(os.Getenv("NECTERE_GOCACHE_TOKEN"))
	if token == "" {
		token = readTokenFile(*tokenFile)
	}
	cli, err := gocacheprog.NewClient(gocacheprog.ClientConfig{
		LocalDir:      *localDir,
		RemoteURL:     *remoteURL,
		BearerToken:   token,
		RemoteTimeout: *timeout,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "nectere-gocache: %v\n", err)
		os.Exit(1)
	}
	if err := cli.ServeStdio(context.Background(), os.Stdin, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "nectere-gocache: %v\n", err)
		os.Exit(1)
	}
}
