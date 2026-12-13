package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func writeTestRelayYAML(t *testing.T, dir, publicURL, dbPath string) string {
	t.Helper()
	return writeTestRelayYAMLWithLoopback(t, dir, publicURL, dbPath, true)
}

func writeTestRelayYAMLWithLoopback(t *testing.T, dir, publicURL, dbPath string, insecureLoopback bool) string {
	t.Helper()
	cfgPath := filepath.Join(dir, "relay.yaml")
	lines := []string{
		"public_url: " + publicURL,
		"db_path: " + dbPath,
	}
	if insecureLoopback {
		lines = append(lines, "insecure_dev_loopback: true")
	}
	lines = append(lines,
		"providers:",
		"  github:",
		"    client_id: gh-client",
		"    client_secret: gh-secret",
		"users:",
		"  - id: alice",
		"    provider: github",
		"    sub: \"12345\"",
		"    scopes: [mcp:read, mcp:coord]",
		"    peers: [alpha]",
	)
	yamlBody := strings.Join(lines, "\n") + "\n"
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatal(err)
	}
	return cfgPath
}

func writeSelfSignedPair(t *testing.T, dir string) (string, string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath
}

func TestCLIVersionAndFlagValidation(t *testing.T) {
	var out, errBuf bytes.Buffer
	if err := runCLI(context.Background(), []string{"--version"}, &out, &errBuf); err != nil {
		t.Fatalf("--version returned error: %v", err)
	}
	if !strings.HasPrefix(out.String(), "nectere-relay ") {
		t.Fatalf("unexpected --version output: %q", out.String())
	}

	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "relay.db")
	cfgPath := writeTestRelayYAML(t, tmpDir, "http://127.0.0.1:8787", dbPath)
	certPath, keyPath := writeSelfSignedPair(t, tmpDir)
	tokFile := filepath.Join(tmpDir, "tok")
	hmacFile := filepath.Join(tmpDir, "hmac")
	if err := os.WriteFile(tokFile, []byte("tok1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hmacFile, []byte("hmac1"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Valid --check-config exercising all config/TLS/upstream/proxy validation flags.
	out.Reset()
	errBuf.Reset()
	if err := runCLI(context.Background(), []string{
		"--config", cfgPath,
		"--state-db", dbPath,
		"--listen", "127.0.0.1:0",
		"--tls-cert", certPath,
		"--tls-key", keyPath,
		"--trust-proxy", "127.0.0.1/32,10.0.0.0/8",
		"--upstream", "http://127.0.0.1:18080",
		"--upstream-token-file", tokFile,
		"--upstream-hmac-key-file", hmacFile,
		"--check-config",
	}, &out, &errBuf); err != nil {
		t.Fatalf("--check-config valid failed: %v", err)
	}
	var summary map[string]any
	if err := json.Unmarshal(out.Bytes(), &summary); err != nil || summary["ok"] != true {
		t.Fatalf("expected ok JSON summary, got %q (err=%v)", out.String(), err)
	}

	badCases := []struct {
		name string
		args []string
	}{
		{name: "missing config", args: []string{"--check-config"}},
		{name: "bad trust proxy", args: []string{"--config", cfgPath, "--trust-proxy", "not-a-cidr"}},
		{name: "mismatched tls flags", args: []string{"--config", cfgPath, "--tls-cert", certPath}},
		{name: "non-loopback http upstream", args: []string{"--config", cfgPath, "--upstream", "http://remote.example.com:8787"}},
		{name: "upstream and comlink conflict", args: []string{"--config", cfgPath, "--upstream", "http://127.0.0.1:8080", "--comlink-bin", "/bin/true"}},
		{name: "non-loopback listen without tls or proxy", args: []string{"--config", cfgPath, "--listen", "0.0.0.0:8787"}},
		{name: "non-loopback listen with insecure-dev-loopback still requires tls or proxy", args: []string{"--config", cfgPath, "--listen", "0.0.0.0:8787", "--insecure-dev-loopback"}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			out.Reset()
			errBuf.Reset()
			if err := runCLI(context.Background(), tc.args, &out, &errBuf); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}

	// CLI --insecure-dev-loopback must propagate before Config.Validate() even when
	// YAML omits insecure_dev_loopback: true for an http://127.0.0.1 public_url.
	noFlagDir := t.TempDir()
	noFlagCfg := writeTestRelayYAMLWithLoopback(t, noFlagDir, "http://127.0.0.1:8787", filepath.Join(noFlagDir, "relay.db"), false)
	out.Reset()
	errBuf.Reset()
	if err := runCLI(context.Background(), []string{"--config", noFlagCfg, "--check-config"}, &out, &errBuf); err == nil {
		t.Fatalf("expected http://127.0.0.1 public_url without YAML or CLI insecure-dev-loopback to fail")
	}
	out.Reset()
	errBuf.Reset()
	if err := runCLI(context.Background(), []string{
		"--config", noFlagCfg,
		"--insecure-dev-loopback",
		"--upstream", "http://127.0.0.1:18080",
		"--upstream-token-file", tokFile,
		"--check-config",
	}, &out, &errBuf); err != nil {
		t.Fatalf("expected CLI --insecure-dev-loopback to enable http://127.0.0.1 public_url, got: %v", err)
	}
	summary = nil
	if err := json.Unmarshal(out.Bytes(), &summary); err != nil || summary["insecure_dev_loopback"] != true {
		t.Fatalf("expected insecure_dev_loopback=true in summary, got %q (err=%v)", out.String(), err)
	}
}

func TestCLIRunDirectHTTPShutdownAndSIGHUP(t *testing.T) {
	upstreamTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstreamTS.Close()

	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "relay.db")
	cfgPath := writeTestRelayYAML(t, tmpDir, "http://127.0.0.1:8787", dbPath)
	certPath, keyPath := writeSelfSignedPair(t, tmpDir)
	tokFile := filepath.Join(tmpDir, "sidecar.token")
	if err := os.WriteFile(tokFile, []byte("secret-sidecar-token"), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var stdout, stderr syncBuffer
	errCh := make(chan error, 1)
	go func() {
		errCh <- runCLI(ctx, []string{
			"--config", cfgPath,
			"--state-db", dbPath,
			"--listen", "127.0.0.1:0",
			"--tls-cert", certPath,
			"--tls-key", keyPath,
			"--trust-proxy", "127.0.0.1/32",
			"--upstream", upstreamTS.URL,
			"--upstream-token-file", tokFile,
			"--insecure-dev-loopback",
		}, &stdout, &stderr)
	}()

	var boundAddr string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		outStr := stdout.String()
		if idx := strings.Index(outStr, "listening on "); idx >= 0 {
			rest := strings.TrimSpace(outStr[idx+len("listening on "):])
			boundAddr = strings.Fields(rest)[0]
			break
		}
		select {
		case runErr := <-errCh:
			t.Fatalf("runCLI exited unexpectedly: %v (stderr=%s)", runErr, stderr.String())
		default:
		}
		time.Sleep(15 * time.Millisecond)
	}
	if boundAddr == "" {
		t.Fatalf("timed out waiting for relay listen address (stdout=%q stderr=%q)", stdout.String(), stderr.String())
	}

	certPEM, err := os.ReadFile(certPath)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(certPEM)

	// Verify TLS 1.1 is rejected and TLS 1.2+ succeeds on GET /healthz.
	client11 := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    roots,
				ServerName: "localhost",
				MaxVersion: tls.VersionTLS11,
			},
		},
	}
	if _, tlsErr := client11.Get("https://" + boundAddr + "/healthz"); tlsErr == nil {
		t.Fatalf("expected TLS 1.1 handshake to be rejected")
	}

	client12 := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    roots,
				ServerName: "localhost",
				MinVersion: tls.VersionTLS12,
			},
		},
	}
	resp, err := client12.Get("https://" + boundAddr + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz over TLS 1.2+ failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"ok":true`) {
		t.Fatalf("unexpected /healthz response: status=%d body=%s", resp.StatusCode, string(body))
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("send SIGHUP: %v", err)
	}

	reloadDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(reloadDeadline) {
		if strings.Contains(stderr.String(), `"event":"sighup_reload"`) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !strings.Contains(stderr.String(), `"event":"sighup_reload"`) {
		t.Fatalf("expected sighup_reload audit log, got stderr:\n%s", stderr.String())
	}
	if strings.Contains(stderr.String(), "secret-sidecar-token") || strings.Contains(stderr.String(), "gh-secret") {
		t.Fatalf("raw secret leaked in stderr logs:\n%s", stderr.String())
	}

	cancel()
	select {
	case runErr := <-errCh:
		if runErr != nil {
			t.Fatalf("graceful shutdown returned error: %v", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for graceful shutdown")
	}
	_ = io.Discard
}

func TestCLIInsecureDevLoopbackCookiesAndSIGHUP(t *testing.T) {
	upstreamTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstreamTS.Close()

	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "relay.db")
	// YAML intentionally omits insecure_dev_loopback: true!
	cfgPath := writeTestRelayYAMLWithLoopback(t, tmpDir, "http://127.0.0.1:8787", dbPath, false)
	tokFile := filepath.Join(tmpDir, "sidecar.token")
	if err := os.WriteFile(tokFile, []byte("secret-sidecar-token"), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var stdout, stderr syncBuffer
	errCh := make(chan error, 1)
	go func() {
		errCh <- runCLI(ctx, []string{
			"--config", cfgPath,
			"--state-db", dbPath,
			"--listen", "127.0.0.1:0",
			"--upstream", upstreamTS.URL,
			"--upstream-token-file", tokFile,
			"--insecure-dev-loopback",
		}, &stdout, &stderr)
	}()

	var boundAddr string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		outStr := stdout.String()
		if idx := strings.Index(outStr, "listening on "); idx >= 0 {
			rest := strings.TrimSpace(outStr[idx+len("listening on "):])
			boundAddr = strings.Fields(rest)[0]
			break
		}
		select {
		case runErr := <-errCh:
			t.Fatalf("runCLI exited unexpectedly: %v (stderr=%s)", runErr, stderr.String())
		default:
		}
		time.Sleep(15 * time.Millisecond)
	}
	if boundAddr == "" {
		t.Fatalf("timed out waiting for listen addr (stdout=%q stderr=%q)", stdout.String(), stderr.String())
	}

	baseURL := "http://" + boundAddr
	regBody, _ := json.Marshal(map[string]any{
		"client_name":                "dev-loopback-test",
		"redirect_uris":              []string{"https://claude.ai/api/mcp/auth_callback"},
		"token_endpoint_auth_method": "none",
	})
	regResp, err := http.Post(baseURL+"/oauth/register", "application/json", bytes.NewReader(regBody))
	if err != nil {
		t.Fatalf("POST /oauth/register: %v", err)
	}
	var regOut struct {
		ClientID string `json:"client_id"`
	}
	if err := json.NewDecoder(regResp.Body).Decode(&regOut); err != nil {
		regResp.Body.Close()
		t.Fatalf("decode /oauth/register: %v", err)
	}
	regResp.Body.Close()

	assertDevCookie := func(tag string) {
		t.Helper()
		sum := sha256.Sum256([]byte("test-pkce-verifier-with-sufficient-entropy-0123456789abcdef"))
		challenge := base64.RawURLEncoding.EncodeToString(sum[:])
		q := url.Values{
			"response_type":         {"code"},
			"client_id":             {regOut.ClientID},
			"redirect_uri":          {"https://claude.ai/api/mcp/auth_callback"},
			"scope":                 {"mcp:read"},
			"state":                 {"s1"},
			"code_challenge":        {challenge},
			"code_challenge_method": {"S256"},
		}
		noRedir := &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
		resp, err := noRedir.Get(baseURL + "/oauth/authorize?" + q.Encode())
		if err != nil {
			t.Fatalf("[%s] GET /oauth/authorize: %v", tag, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("[%s] expected 200 on /oauth/authorize, got %d", tag, resp.StatusCode)
		}
		var txCookie *http.Cookie
		for _, c := range resp.Cookies() {
			if c.Name == "nectere_tx" || c.Name == "__Host-nectere_tx" {
				txCookie = c
				break
			}
		}
		if txCookie == nil {
			t.Fatalf("[%s] missing transaction cookie in /oauth/authorize response", tag)
		}
		if txCookie.Name != "nectere_tx" || txCookie.Secure {
			t.Fatalf("[%s] expected non-Secure nectere_tx cookie in --insecure-dev-loopback mode, got name=%q secure=%v", tag, txCookie.Name, txCookie.Secure)
		}
	}

	assertDevCookie("initial")

	// Trigger SIGHUP (YAML still has http://127.0.0.1 without insecure_dev_loopback: true).
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("send SIGHUP: %v", err)
	}
	reloadDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(reloadDeadline) {
		if strings.Contains(stderr.String(), `"event":"sighup_reload"`) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !strings.Contains(stderr.String(), `"event":"sighup_reload","status":"ok"`) {
		t.Fatalf("expected sighup_reload ok (preserving --insecure-dev-loopback), got stderr:\n%s", stderr.String())
	}

	assertDevCookie("post-sighup")

	cancel()
	select {
	case runErr := <-errCh:
		if runErr != nil {
			t.Fatalf("graceful shutdown returned error: %v", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for graceful shutdown")
	}
}
