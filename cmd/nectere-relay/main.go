package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/cmd/nectere-relay/decisions"
	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/relay"
)

type stringListFlag []string

func (s *stringListFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringListFlag) Set(val string) error {
	for _, part := range strings.Split(val, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			*s = append(*s, trimmed)
		}
	}
	return nil
}

type cliOptions struct {
	ConfigPath          string
	StateDB             string
	ListenAddr          string
	TLSCertFile         string
	TLSKeyFile          string
	TrustProxy          []string
	UpstreamURL         string
	UpstreamTokenFile   string
	UpstreamHMACKeyFile string
	ComlinkBin          string
	ComlinkStateDir     string
	ComlinkEndpoint     string
	InsecureDevLoopback bool
	CheckConfig         bool
	Version             bool
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := runCLI(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "nectere-relay: %v\n", err)
		os.Exit(1)
	}
}

func parseCLIOptions(args []string, stderr io.Writer) (cliOptions, error) {
	var opts cliOptions
	var trustProxies stringListFlag

	fs := flag.NewFlagSet("nectere-relay", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&opts.ConfigPath, "config", "", "Path to relay YAML configuration file")
	fs.StringVar(&opts.StateDB, "state-db", "", "Path to SQLite relay state database")
	fs.StringVar(&opts.ListenAddr, "listen", "", "HTTP(S) listen address (default from config or 127.0.0.1:8787)")
	fs.StringVar(&opts.TLSCertFile, "tls-cert", "", "Path to PEM TLS certificate for native TLS 1.2+")
	fs.StringVar(&opts.TLSKeyFile, "tls-key", "", "Path to PEM TLS private key")
	fs.Var(&trustProxies, "trust-proxy", "Trusted reverse-proxy CIDR or IP (repeatable or comma-separated)")
	fs.StringVar(&opts.UpstreamURL, "upstream", "", "Direct HTTP Nectere sidecar base URL")
	fs.StringVar(&opts.UpstreamTokenFile, "upstream-token-file", "", "File containing upstream X-Sidecar-Token")
	fs.StringVar(&opts.UpstreamHMACKeyFile, "upstream-hmac-key-file", "", "File containing upstream conversation HMAC key")
	fs.StringVar(&opts.ComlinkBin, "comlink-bin", "", "Path to handset / comlink binary for Comlink v3 upstream")
	fs.StringVar(&opts.ComlinkStateDir, "comlink-state-dir", "", "Directory for Comlink bridge state")
	fs.StringVar(&opts.ComlinkEndpoint, "comlink-endpoint", "", "Comlink v3 MCP endpoint override")
	fs.BoolVar(&opts.InsecureDevLoopback, "insecure-dev-loopback", false, "Allow non-TLS loopback development mode")
	fs.BoolVar(&opts.CheckConfig, "check-config", false, "Validate configuration, TLS keypair, and upstream flags then exit")
	fs.BoolVar(&opts.Version, "version", false, "Print nectere-relay version and exit")

	if err := fs.Parse(args); err != nil {
		return cliOptions{}, err
	}
	if fs.NArg() > 0 {
		return cliOptions{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(fs.Args(), " "))
	}
	opts.TrustProxy = []string(trustProxies)
	return opts, nil
}

func runCLI(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	opts, err := parseCLIOptions(args, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if opts.Version {
		_, err := fmt.Fprintf(stdout, "nectere-relay %s\n", activeconv.BinaryVersion)
		return err
	}
	if strings.TrimSpace(opts.ConfigPath) == "" {
		return fmt.Errorf("--config is required")
	}

	policy, warnings, err := relay.NewPolicyStoreWithOptions(opts.ConfigPath, relay.PolicyLoadOptions{
		InsecureDevLoopback: opts.InsecureDevLoopback,
	})
	if err != nil {
		return fmt.Errorf("load config %q: %w", opts.ConfigPath, err)
	}
	cfg := policy.Config()

	if _, err := relay.ParseTrustedProxies(opts.TrustProxy); err != nil {
		return err
	}
	if cfg != nil {
		if _, err := relay.ParseTrustedProxies(cfg.TrustedProxies); err != nil {
			return err
		}
	}
	if _, err := relay.NewCertReloader(opts.TLSCertFile, opts.TLSKeyFile); err != nil {
		return err
	}

	hasComlinkFlags := strings.TrimSpace(opts.ComlinkBin) != "" ||
		strings.TrimSpace(opts.ComlinkStateDir) != "" ||
		strings.TrimSpace(opts.ComlinkEndpoint) != ""
	directURL := firstNonEmptyStr(opts.UpstreamURL, cfgSidecarURL(cfg))
	if strings.TrimSpace(opts.UpstreamURL) != "" && hasComlinkFlags {
		return fmt.Errorf("--upstream cannot be combined with --comlink-* flags")
	}

	listenAddr := resolveListenAddr(opts, cfg)
	if err := validateTransportSecurity(listenAddr, opts, cfg); err != nil {
		return err
	}

	var directUpstream *relay.DirectHTTPUpstream
	if directURL != "" && !hasComlinkFlags {
		directUpstream, err = relay.NewDirectHTTPUpstream(relay.DirectHTTPConfig{
			UpstreamURL: directURL,
			Token:       cfgSidecarToken(cfg),
			TokenFile:   opts.UpstreamTokenFile,
			HMACKeyFile: opts.UpstreamHMACKeyFile,
		})
		if err != nil {
			return fmt.Errorf("configure direct HTTP upstream: %w", err)
		}
	}

	if opts.CheckConfig {
		if directUpstream != nil {
			_ = directUpstream.Close()
		}
		summary := map[string]any{
			"ok":                    true,
			"public_url":            cfg.PublicURL,
			"listen_addr":           listenAddr,
			"tls":                   opts.TLSCertFile != "",
			"insecure_dev_loopback": cfg.InsecureDevLoopback,
			"upstream":              upstreamModeLabel(directURL != "" && !hasComlinkFlags),
			"users":                 len(cfg.Users),
			"warnings":              warnings,
		}
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(summary)
	}

	audit := relay.NewAuditLogger(stderr)
	for _, w := range warnings {
		audit.Log(relay.AuditEvent{
			Event:  "config_warning",
			Status: "warn",
			Detail: w,
		})
	}

	dbPath := resolveStateDBPath(opts, cfg)
	if dbDir := filepath.Dir(dbPath); dbDir != "" && dbDir != "." {
		if err := os.MkdirAll(dbDir, 0o700); err != nil {
			if directUpstream != nil {
				_ = directUpstream.Close()
			}
			return fmt.Errorf("create state-db parent dir: %w", err)
		}
	}
	store, err := relay.OpenStore(dbPath)
	if err != nil {
		if directUpstream != nil {
			_ = directUpstream.Close()
		}
		return fmt.Errorf("open state db %q: %w", dbPath, err)
	}
	defer store.Close()

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	go store.StartPruner(runCtx, 5*time.Minute)

	var (
		upstream        relay.Upstream
		comlinkUpstream *relay.ComlinkUpstream
	)
	if directUpstream != nil {
		upstream = directUpstream
		defer directUpstream.Close()
	} else {
		stateDir := resolveComlinkStateDir(opts, dbPath)
		comlinkUpstream, err = relay.StartComlinkUpstream(runCtx, relay.ComlinkUpstreamConfig{
			HandsetBinary: opts.ComlinkBin,
			StateDir:      stateDir,
			DataDir:       filepath.Join(stateDir, "data"),
			Endpoint:      opts.ComlinkEndpoint,
			AllowedPeers:  collectConfiguredPeers(cfg),
			Store:         store,
			Logger:        audit,
		})
		if err != nil {
			return fmt.Errorf("start comlink upstream: %w", err)
		}
		upstream = comlinkUpstream
		defer comlinkUpstream.Close()
	}

	oauthHandler, err := relay.NewOAuthHandler(relay.OAuthHandlerConfig{
		Policy: policy,
		Store:  store,
	})
	if err != nil {
		return fmt.Errorf("initialize OAuth handler: %w", err)
	}

	srv, err := relay.NewServer(relay.ServerConfig{
		ListenAddr:     listenAddr,
		TLSCertFile:    opts.TLSCertFile,
		TLSKeyFile:     opts.TLSKeyFile,
		TrustedProxies: opts.TrustProxy,
		Policy:         policy,
		Store:          store,
		OAuth:          oauthHandler,
		Upstream:       upstream,
		Logger:         audit,
	})
	if err != nil {
		return fmt.Errorf("initialize relay server: %w", err)
	}

	policyOpts := relay.PolicyLoadOptions{
		InsecureDevLoopback: opts.InsecureDevLoopback,
	}
	sighupCh := make(chan os.Signal, 4)
	signal.Notify(sighupCh, syscall.SIGHUP)
	defer signal.Stop(sighupCh)
	go func() {
		for {
			select {
			case <-runCtx.Done():
				return
			case <-sighupCh:
				reloadWarnings, reloadErr := policy.ReloadWithOptions(policyOpts)
				if reloadErr != nil {
					audit.Log(relay.AuditEvent{
						Event:     "sighup_reload",
						Status:    "error",
						ErrorCode: "config_reload_failed",
						Detail:    reloadErr.Error(),
					})
					continue
				}
				if tlsErr := srv.ReloadTLS(); tlsErr != nil {
					audit.Log(relay.AuditEvent{
						Event:     "sighup_reload",
						Status:    "error",
						ErrorCode: "tls_reload_failed",
						Detail:    tlsErr.Error(),
					})
				}
				if comlinkUpstream != nil {
					if peerErr := comlinkUpstream.SetAllowedPeers(collectConfiguredPeers(policy.Config())); peerErr != nil {
						audit.Log(relay.AuditEvent{
							Event:     "sighup_reload",
							Status:    "error",
							ErrorCode: "peer_reload_failed",
							Detail:    peerErr.Error(),
						})
					}
				}
				audit.Log(relay.AuditEvent{
					Event:  "sighup_reload",
					Status: "ok",
					Extra:  map[string]any{"warnings": len(reloadWarnings)},
				})
			}
		}
	}()

	boundAddr, errCh, err := srv.Start(runCtx)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "nectere-relay listening on %s\n", boundAddr)

	select {
	case <-runCtx.Done():
		shutCtx, cancelShut := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelShut()
		return srv.Shutdown(shutCtx)
	case serveErr := <-errCh:
		return serveErr
	}
}

func resolveListenAddr(opts cliOptions, cfg *relay.Config) string {
	if addr := strings.TrimSpace(opts.ListenAddr); addr != "" {
		return addr
	}
	if cfg != nil && strings.TrimSpace(cfg.ListenAddr) != "" {
		return strings.TrimSpace(cfg.ListenAddr)
	}
	return "127.0.0.1:8787"
}

func resolveStateDBPath(opts cliOptions, cfg *relay.Config) string {
	if p := strings.TrimSpace(opts.StateDB); p != "" {
		return p
	}
	if cfg != nil && strings.TrimSpace(cfg.DBPath) != "" {
		return strings.TrimSpace(cfg.DBPath)
	}
	return filepath.Join(filepath.Dir(opts.ConfigPath), "nectere-relay.db")
}

func resolveComlinkStateDir(opts cliOptions, dbPath string) string {
	if d := strings.TrimSpace(opts.ComlinkStateDir); d != "" {
		return d
	}
	return filepath.Join(filepath.Dir(dbPath), "comlink-state")
}

func validateTransportSecurity(listenAddr string, opts cliOptions, cfg *relay.Config) error {
	if opts.TLSCertFile != "" {
		return nil
	}
	if len(opts.TrustProxy) > 0 || (cfg != nil && len(cfg.TrustedProxies) > 0) {
		return nil
	}
	host, _, err := net.SplitHostPort(listenAddr)
	if err != nil {
		host = listenAddr
	}
	if activeconv.IsLoopbackURL("http://" + net.JoinHostPort(host, "80")) {
		return nil
	}
	return fmt.Errorf("non-loopback --listen %q requires --tls-cert/--tls-key or --trust-proxy", listenAddr)
}

func collectConfiguredPeers(cfg *relay.Config) []string {
	if cfg == nil {
		return nil
	}
	set := make(map[string]struct{})
	for _, user := range cfg.Users {
		for _, peer := range user.Peers {
			if p := strings.TrimSpace(peer); p != "" {
				set[p] = struct{}{}
			}
		}
	}
	out := make([]string, 0, len(set))
	for p := range set {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

func cfgSidecarURL(cfg *relay.Config) string {
	if cfg == nil {
		return ""
	}
	return strings.TrimSpace(cfg.SidecarURL)
}

func cfgSidecarToken(cfg *relay.Config) string {
	if cfg == nil {
		return ""
	}
	return strings.TrimSpace(cfg.SidecarToken)
}

func upstreamModeLabel(isDirectHTTP bool) string {
	in := decisions.DefaultDecideUpstreamModeLabelInput()
	if isDirectHTTP {
		in.IsDirectHttp = []uint16{1}
	}
	res, err := decisions.DecideUpstreamModeLabel(in)
	if err != nil {
		return "comlink_v3"
	}
	return res
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
