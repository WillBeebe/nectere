package comlinkbridge

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestConfigFromEnvProxyAuth(t *testing.T) {
	t.Setenv("NECTERE_COMLINK_HANDSET", "/usr/local/bin/comlink")
	t.Setenv("NECTERE_COMLINK_STATE", "/var/lib/nectere/comlink")

	// Empty / unset env leaves all proxy auth fields empty.
	for _, envName := range []string{
		EnvComlinkCA,
		EnvComlinkClientCert,
		EnvComlinkClientKey,
		EnvComlinkAuthHeaderCmd,
		EnvComlinkAuthHeaderFile,
	} {
		t.Setenv(envName, "")
	}
	cfg, ok := ConfigFromEnv()
	if !ok {
		t.Fatal("ConfigFromEnv returned ok=false when handset and state are set")
	}
	if cfg.CACert != "" || cfg.ClientCert != "" || cfg.ClientKey != "" || cfg.AuthHeaderCmd != "" || cfg.AuthHeaderFile != "" {
		t.Fatalf("expected empty proxy auth fields when env unset, got %+v", cfg)
	}

	// Whitespace-only values trim to empty.
	t.Setenv(EnvComlinkCA, "   \t  ")
	t.Setenv(EnvComlinkClientCert, "  ")
	t.Setenv(EnvComlinkClientKey, "\n")
	t.Setenv(EnvComlinkAuthHeaderCmd, " ")
	t.Setenv(EnvComlinkAuthHeaderFile, "\t")
	cfg, ok = ConfigFromEnv()
	if !ok {
		t.Fatal("ConfigFromEnv returned ok=false")
	}
	if cfg.CACert != "" || cfg.ClientCert != "" || cfg.ClientKey != "" || cfg.AuthHeaderCmd != "" || cfg.AuthHeaderFile != "" {
		t.Fatalf("expected whitespace-only proxy auth env vars to trim to empty, got %+v", cfg)
	}

	// Populated values are trimmed and populated accurately.
	t.Setenv(EnvComlinkCA, " /etc/ssl/proxy-ca.pem ")
	t.Setenv(EnvComlinkClientCert, " /etc/ssl/client.crt ")
	t.Setenv(EnvComlinkClientKey, " /etc/ssl/client.key ")
	t.Setenv(EnvComlinkAuthHeaderCmd, " auth-token-helper --audience proxy ")
	t.Setenv(EnvComlinkAuthHeaderFile, " /var/run/secrets/proxy-headers.txt ")

	cfg, ok = ConfigFromEnv()
	if !ok {
		t.Fatal("ConfigFromEnv returned ok=false")
	}
	if cfg.CACert != "/etc/ssl/proxy-ca.pem" {
		t.Fatalf("CACert = %q, want /etc/ssl/proxy-ca.pem", cfg.CACert)
	}
	if cfg.ClientCert != "/etc/ssl/client.crt" {
		t.Fatalf("ClientCert = %q, want /etc/ssl/client.crt", cfg.ClientCert)
	}
	if cfg.ClientKey != "/etc/ssl/client.key" {
		t.Fatalf("ClientKey = %q, want /etc/ssl/client.key", cfg.ClientKey)
	}
	if cfg.AuthHeaderCmd != "auth-token-helper --audience proxy" {
		t.Fatalf("AuthHeaderCmd = %q, want %q", cfg.AuthHeaderCmd, "auth-token-helper --audience proxy")
	}
	if cfg.AuthHeaderFile != "/var/run/secrets/proxy-headers.txt" {
		t.Fatalf("AuthHeaderFile = %q, want /var/run/secrets/proxy-headers.txt", cfg.AuthHeaderFile)
	}
}

func TestClientSubprocessMCPArgsConditionalFlags(t *testing.T) {
	base := Config{
		HandsetBinary: "/usr/local/bin/comlink",
		StateDir:      "/tmp/comlink-state",
		Endpoint:      "https://relay.example.invalid/mcp",
		MaxCalls:      128,
	}

	t.Run("omits all proxy auth flags when unset", func(t *testing.T) {
		args, err := mcpArgs(base)
		if err != nil {
			t.Fatalf("mcpArgs failed: %v", err)
		}
		want := []string{
			"mcp", "--enroll",
			"--file", "/tmp/comlink-state/handset.json",
			"--roots", "/tmp/comlink-state/roots.json",
			"--endpoint", "https://relay.example.invalid/mcp",
			"--max-calls", "128",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("args = %v, want %v", args, want)
		}
		for _, forbidden := range []string{"--ca", "--client-cert", "--client-key", "--auth-header-cmd", "--auth-header-file"} {
			if slices.Contains(args, forbidden) {
				t.Fatalf("unexpected flag %q in args %v", forbidden, args)
			}
		}
	})

	t.Run("emits only configured flags", func(t *testing.T) {
		cfg := base
		cfg.CACert = "/etc/ssl/proxy-ca.pem"
		cfg.AuthHeaderFile = "/var/run/secrets/proxy-headers.txt"
		cfg.Audience = "https://relay.example/mcp"
		args, err := mcpArgs(cfg)
		if err != nil {
			t.Fatalf("mcpArgs failed: %v", err)
		}
		want := []string{
			"mcp", "--enroll",
			"--file", "/tmp/comlink-state/handset.json",
			"--roots", "/tmp/comlink-state/roots.json",
			"--endpoint", "https://relay.example.invalid/mcp",
			"--max-calls", "128",
			"--ca", "/etc/ssl/proxy-ca.pem",
			"--auth-header-file", "/var/run/secrets/proxy-headers.txt",
			"--audience", "https://relay.example/mcp",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("args = %v, want %v", args, want)
		}
		for _, omitted := range []string{"--client-cert", "--client-key", "--auth-header-cmd"} {
			if slices.Contains(args, omitted) {
				t.Fatalf("unexpected flag %q in args %v", omitted, args)
			}
		}
	})

	t.Run("emits all proxy auth flags when all populated", func(t *testing.T) {
		cfg := base
		cfg.CACert = " /etc/ssl/proxy-ca.pem "
		cfg.ClientCert = " /etc/ssl/client.crt "
		cfg.ClientKey = " /etc/ssl/client.key "
		cfg.AuthHeaderCmd = " auth-token-helper --audience proxy "
		cfg.AuthHeaderFile = " /var/run/secrets/proxy-headers.txt "
		cfg.Audience = " https://relay.example/mcp "

		args, err := mcpArgs(cfg)
		if err != nil {
			t.Fatalf("mcpArgs failed: %v", err)
		}
		want := []string{
			"mcp", "--enroll",
			"--file", "/tmp/comlink-state/handset.json",
			"--roots", "/tmp/comlink-state/roots.json",
			"--endpoint", "https://relay.example.invalid/mcp",
			"--max-calls", "128",
			"--ca", "/etc/ssl/proxy-ca.pem",
			"--client-cert", "/etc/ssl/client.crt",
			"--client-key", "/etc/ssl/client.key",
			"--auth-header-cmd", "auth-token-helper --audience proxy",
			"--auth-header-file", "/var/run/secrets/proxy-headers.txt",
			"--audience", "https://relay.example/mcp",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("args = %v, want %v", args, want)
		}
	})
}

func TestClientSubprocessCertKeyMismatchRejected(t *testing.T) {
	tmp := t.TempDir()
	marker := filepath.Join(tmp, "spawned.marker")
	fakeBin := filepath.Join(tmp, "fake-comlink")
	script := fmt.Sprintf("#!/bin/sh\ntouch %q\nexit 1\n", marker)
	if err := os.WriteFile(fakeBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake binary: %v", err)
	}

	cases := []struct {
		name       string
		clientCert string
		clientKey  string
	}{
		{
			name:       "client cert without client key",
			clientCert: "/etc/ssl/client.crt",
			clientKey:  "",
		},
		{
			name:       "client key without client cert",
			clientCert: "",
			clientKey:  "/etc/ssl/client.key",
		},
		{
			name:       "client cert with whitespace-only client key",
			clientCert: "/etc/ssl/client.crt",
			clientKey:  "   ",
		},
		{
			name:       "whitespace-only client cert with client key",
			clientCert: " \t ",
			clientKey:  "/etc/ssl/client.key",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{
				HandsetBinary: fakeBin,
				StateDir:      tmp,
				ClientCert:    tc.clientCert,
				ClientKey:     tc.clientKey,
			}
			if _, err := mcpArgs(cfg); err == nil {
				t.Fatal("mcpArgs unexpectedly succeeded for mismatched client cert/key")
			}
			cli, err := ConnectSubprocess(context.Background(), cfg, ClientOptions{})
			if err == nil {
				cli.Close()
				t.Fatal("ConnectSubprocess unexpectedly succeeded for mismatched client cert/key")
			}
			if !strings.Contains(err.Error(), "ClientCert") || !strings.Contains(err.Error(), "ClientKey") {
				t.Fatalf("expected clear error naming ClientCert and ClientKey, got %v", err)
			}
			if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
				t.Fatalf("subprocess was spawned despite cert/key mismatch (marker stat err=%v)", statErr)
			}
		})
	}
}

func TestClientSubprocessAuthFlagsPassthrough(t *testing.T) {
	writeFakeHandset := func(t *testing.T, argsOut string) string {
		t.Helper()
		bin := filepath.Join(t.TempDir(), "fake-comlink")
		// Record every CLI argument one-per-line, respond to JSON-RPC initialize,
		// then wait on stdin until the client closes.
		script := fmt.Sprintf(`#!/bin/sh
printf '%%s\n' "$@" > %q
IFS= read -r _init_line
printf '{"jsonrpc":"2.0","id":1,"result":{"capabilities":{"experimental":{"comlink.fyi/events":{"version":1}}}}}\n'
while IFS= read -r _; do :; done
`, argsOut)
		if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
			t.Fatalf("write fake handset: %v", err)
		}
		return bin
	}

	t.Run("unset auth env omits proxy auth flags in spawned subprocess", func(t *testing.T) {
		tmp := t.TempDir()
		argsOut := filepath.Join(tmp, "args.txt")
		bin := writeFakeHandset(t, argsOut)

		t.Setenv("NECTERE_COMLINK_HANDSET", bin)
		t.Setenv("NECTERE_COMLINK_STATE", tmp)
		t.Setenv(EnvComlinkCA, "")
		t.Setenv(EnvComlinkClientCert, "")
		t.Setenv(EnvComlinkClientKey, "")
		t.Setenv(EnvComlinkAuthHeaderCmd, "")
		t.Setenv(EnvComlinkAuthHeaderFile, "")

		cfg, ok := ConfigFromEnv()
		if !ok {
			t.Fatal("ConfigFromEnv returned false")
		}
		cli, err := ConnectSubprocess(context.Background(), cfg, ClientOptions{})
		if err != nil {
			t.Fatalf("ConnectSubprocess failed: %v", err)
		}
		cli.Close()

		raw, err := os.ReadFile(argsOut)
		if err != nil {
			t.Fatalf("read recorded args: %v", err)
		}
		got := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
		for _, flag := range []string{"--ca", "--client-cert", "--client-key", "--auth-header-cmd", "--auth-header-file"} {
			if slices.Contains(got, flag) {
				t.Fatalf("expected %q to be omitted when unset, got args %v", flag, got)
			}
		}
	})

	t.Run("populated auth env forwards exact proxy auth flags to subprocess", func(t *testing.T) {
		tmp := t.TempDir()
		argsOut := filepath.Join(tmp, "args.txt")
		bin := writeFakeHandset(t, argsOut)

		t.Setenv("NECTERE_COMLINK_HANDSET", bin)
		t.Setenv("NECTERE_COMLINK_STATE", tmp)
		t.Setenv(EnvComlinkCA, "/etc/ssl/proxy-ca.pem")
		t.Setenv(EnvComlinkClientCert, "/etc/ssl/client.crt")
		t.Setenv(EnvComlinkClientKey, "/etc/ssl/client.key")
		t.Setenv(EnvComlinkAuthHeaderCmd, "auth-token-helper --audience proxy")
		t.Setenv(EnvComlinkAuthHeaderFile, "/var/run/secrets/proxy-headers.txt")
		t.Setenv(EnvComlinkAudience, "https://relay.example/mcp")

		cfg, ok := ConfigFromEnv()
		if !ok {
			t.Fatal("ConfigFromEnv returned false")
		}
		cli, err := ConnectSubprocess(context.Background(), cfg, ClientOptions{})
		if err != nil {
			t.Fatalf("ConnectSubprocess failed: %v", err)
		}
		cli.Close()

		raw, err := os.ReadFile(argsOut)
		if err != nil {
			t.Fatalf("read recorded args: %v", err)
		}
		got := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
		wantTail := []string{
			"--ca", "/etc/ssl/proxy-ca.pem",
			"--client-cert", "/etc/ssl/client.crt",
			"--client-key", "/etc/ssl/client.key",
			"--auth-header-cmd", "auth-token-helper --audience proxy",
			"--auth-header-file", "/var/run/secrets/proxy-headers.txt",
			"--audience", "https://relay.example/mcp",
		}
		if len(got) < len(wantTail) || !slices.Equal(got[len(got)-len(wantTail):], wantTail) {
			t.Fatalf("recorded args = %v, want tail %v", got, wantTail)
		}
	})
}
