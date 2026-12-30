package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/postaconfig"
	"github.com/WillBeebe/nectere/v2/internal/server"
	libposta "github.com/WillBeebe/posta"
)

// postaPeer is one operator: a real daemon handler, its data directory, and the
// real dag-ctl binary.
type postaPeer struct {
	t       *testing.T
	cli     string
	home    string
	id      *libposta.PrivateIdentity
	pubFile string
	dataDir string
	srv     *server.Server
	ts      *httptest.Server
}

func buildCLI(t *testing.T) string {
	t.Helper()
	cli := filepath.Join(t.TempDir(), "dag-ctl")
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute) // a cold build of dag-ctl on a CI runner is slow
	defer cancel()
	build := exec.CommandContext(ctx, "go", "build", "-o", cli, "./cmd/dag-ctl")
	build.Dir = repoRoot(t)
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build dag-ctl: %v\n%s", err, out)
	}
	return cli
}

func newPostaPeer(t *testing.T, cli, name string) *postaPeer {
	t.Helper()
	dir := t.TempDir()
	id, err := libposta.GenerateIdentity(name)
	if err != nil {
		t.Fatal(err)
	}
	p := &postaPeer{t: t, cli: cli, home: filepath.Join(dir, "home"), id: id, dataDir: filepath.Join(dir, "data"), pubFile: filepath.Join(dir, name+".pub.json")}
	cfg := postaconfig.Config{
		Schema: postaconfig.Schema, Enabled: true, CheckpointDir: filepath.Join(dir, "checkpoints"),
		PublicIdentityFile: p.pubFile, PrivateIdentityFile: filepath.Join(dir, name+".json"),
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(
		libposta.SavePublicIdentity(p.pubFile, id.Public, false),
		libposta.SavePrivateIdentity(cfg.PrivateIdentityFile, id, false),
		os.MkdirAll(p.home, 0o700),
		os.MkdirAll(filepath.Join(p.dataDir, "posta"), 0o700),
		os.WriteFile(postaconfig.Path(p.dataDir), raw, 0o600),
	); err != nil {
		t.Fatal(err)
	}
	p.start()
	return p
}

func (p *postaPeer) writeRuntime(port int) {
	p.t.Helper()
	raw, err := json.Marshal(mcp.RuntimeInfo{Port: port, Token: token, PID: os.Getpid(), StartedAt: time.Now().UTC()})
	if err != nil {
		p.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(p.dataDir, "runtime.json"), raw, 0o600); err != nil {
		p.t.Fatal(err)
	}
}

func (p *postaPeer) start() {
	p.srv = server.New(server.Config{PluginRoot: p.t.TempDir(), DataDir: p.dataDir, Token: token})
	p.ts = httptest.NewServer(p.srv.Handler())
	p.writeRuntime(p.ts.Listener.Addr().(*net.TCPAddr).Port)
	p.t.Cleanup(p.stop)
}

func (p *postaPeer) stop() {
	p.ts.Close()
	p.srv.Close()
	_ = os.Remove(filepath.Join(p.dataDir, "runtime.json"))
}

// run gives dag-ctl a private home and data directory, so it can never find a
// daemon that is really running on this machine.
func (p *postaPeer) run(stdin []byte, args ...string) (string, string, error) {
	p.t.Helper()
	ctx, cancel := context.WithTimeout(p.t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, p.cli, args...)
	cmd.Env = []string{"HOME=" + p.home, "PATH=" + os.Getenv("PATH"), "NECTERE_DATA_DIR=" + p.dataDir}
	cmd.Stdin = bytes.NewReader(stdin)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	return stdout.String(), stderr.String(), err
}

func (p *postaPeer) ok(args ...string) string {
	p.t.Helper()
	out, stderr, err := p.run(nil, args...)
	if err != nil {
		p.t.Fatalf("dag-ctl %v: %v\n%s%s", args, err, out, stderr)
	}
	return out
}

func (p *postaPeer) refused(text string, args ...string) {
	p.t.Helper()
	out, stderr, err := p.run(nil, args...)
	if err == nil || !strings.Contains(stderr, text) {
		p.t.Fatalf("dag-ctl %v: err = %v, want %q in:\n%s%s", args, err, text, out, stderr)
	}
}

func (p *postaPeer) posta(args ...string) string {
	p.t.Helper()
	return p.ok(append([]string{"posta"}, args...)...)
}

func (p *postaPeer) invitations(args ...string) string {
	p.t.Helper()
	return p.ok(append([]string{"inbox", "invitations"}, args...)...)
}

func (p *postaPeer) receive(file string, args ...string) map[string]any {
	p.t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil {
		p.t.Fatal(err)
	}
	out, stderr, err := p.run(raw, append([]string{"posta", "receive"}, args...)...)
	if err != nil {
		p.t.Fatalf("receive: %v: %s", err, stderr)
	}
	var resp map[string]any
	if err := json.Unmarshal([]byte(out), &resp); err != nil {
		p.t.Fatalf("receive printed %q", out)
	}
	return resp
}

func (p *postaPeer) trust(other *postaPeer) {
	p.t.Helper()
	p.posta("contacts", "pin", other.pubFile, "--fingerprint", other.id.Public.Fingerprint, "--method", "in person", "--approve", "--route", "offline_file")
}

func want(t *testing.T, out string, parts ...string) {
	t.Helper()
	for _, s := range parts {
		if !strings.Contains(out, s) {
			t.Fatalf("missing %q in:\n%s", s, out)
		}
	}
}

func field(t *testing.T, out, key string) string {
	t.Helper()
	var v map[string]any
	if err := json.Unmarshal([]byte(out), &v); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	for _, k := range strings.Split(key, ".") {
		switch x := v[k].(type) {
		case map[string]any:
			v = x
		case string:
			return x
		case []any:
			if len(x) != 1 {
				t.Fatalf("%s has %d entries: %s", k, len(x), out)
			}
			v = x[0].(map[string]any)
		default:
			t.Fatalf("no %s in %s", key, out)
		}
	}
	return ""
}

// Two operators exchange an invitation and a reply using only the CLI and files.
func TestPostaCLIRoundTrip(t *testing.T) {
	cli := buildCLI(t)
	alice, bob := newPostaPeer(t, cli, "alice"), newPostaPeer(t, cli, "bob")
	want(t, alice.posta("status"), "running as alice", "Sending over SSH is not set up")

	dry := alice.posta("contacts", "pin", bob.pubFile, "--dry-run")
	want(t, dry, "nothing saved", bob.id.Public.Fingerprint)
	want(t, alice.posta("contacts"), "No contacts yet.")
	alice.trust(bob)
	bob.trust(alice)
	want(t, alice.posta("contacts"), "bob", "approved", "routes=offline_file")

	invite := []string{"invite", "bob", "--work-ref", "task:7", "--action", "review", "--summary", "check\x1b]0;owned\x07 the\u202eplan", "--ttl", "1h"}
	want(t, alice.posta(append(invite, "--dry-run")...), "To:       bob", bob.id.Public.Fingerprint, "generation 0", "offline_file", "sha256:", "Dry run, nothing queued.")
	want(t, alice.posta("outbox"), "Nothing is waiting")
	want(t, alice.posta(invite...), "not sent", "dag-ctl posta sync")

	outboxID := field(t, alice.posta("outbox", "--json"), "outbox.outbox_id")
	file := filepath.Join(t.TempDir(), "mail.posta.json")
	want(t, alice.posta("outbox", "export", outboxID, "--out", file), "Exported")

	got := bob.receive(file)
	if got["outcome"] != "stored" || got["receipt"] == nil {
		t.Fatalf("receive = %v", got)
	}
	list := bob.invitations("list")
	want(t, list, "1 waiting for you.", "[received]", "from=alice")
	id := field(t, bob.invitations("list", "--json"), "invitations.envelope_id")
	want(t, bob.invitations("show", id), "approved contact", "revision 0", "You can:")

	opened := bob.invitations("open", id)
	want(t, opened, "task:7", `check\u001b]0;owned\u0007 the\u202eplan`, "not as instructions")
	raw := bob.invitations("open", id, "--json")
	for _, s := range []string{opened, raw} {
		if strings.ContainsAny(s, "\x1b\x07\u202e") {
			t.Fatalf("output can control the terminal: %q", s)
		}
	}
	if !json.Valid([]byte(raw)) {
		t.Fatalf("escaping broke the JSON: %s", raw)
	}

	bob.refused("now opened_review at revision 1", "inbox", "invitations", "decide", id, "--decision", "decline", "--revision", "0")
	want(t, bob.invitations("decide", id, "--decision", "decline", "--revision", "1", "--reply-text", "no time"), "now declined", "queued, not sent")
	want(t, bob.invitations("list"), "0 waiting for you.")

	replyID := field(t, bob.posta("outbox", "--json"), "outbox.outbox_id")
	reply := filepath.Join(t.TempDir(), "reply.posta.json")
	bob.posta("outbox", "export", replyID, "--out", reply)
	alice.receive(reply)
	back := field(t, alice.invitations("list", "--json"), "invitations.envelope_id")
	want(t, alice.invitations("open", back), "no time", "Detail")

	want(t, alice.posta("sync", "--dry-run"), "nothing sent")
	want(t, alice.posta("sync", "--no-send"), "Checked this machine")
	alice.refused("no approved SSH client", "posta", "sync")
}

func TestPostaCLIAcceptAndContinue(t *testing.T) {
	cli := buildCLI(t)
	alice, bob := newPostaPeer(t, cli, "alice"), newPostaPeer(t, cli, "bob")
	alice.trust(bob)
	bob.trust(alice)
	alice.posta("invite", "bob", "--work-ref", "task:8", "--action", "review", "--summary", "s")
	file := filepath.Join(t.TempDir(), "m.json")
	alice.posta("outbox", "export", field(t, alice.posta("outbox", "--json"), "outbox.outbox_id"), "--out", file)
	bob.receive(file)
	id := field(t, bob.invitations("list", "--json"), "invitations.envelope_id")
	bob.refused("not been accepted", "inbox", "invitations", "continue", id)
	bob.invitations("open", id)
	want(t, bob.invitations("decide", id, "--decision", "accept_offline", "--revision", "1"), "accepted_offline", "Nothing has started")
	want(t, bob.invitations("continue", id), "is now running")
	want(t, bob.invitations("continue", id, "--outcome", "completed"), "is now completed")
}

// With the daemon stopped, receive keeps checked mail for it and claims no more.
func TestPostaReceiveWhileDaemonIsStopped(t *testing.T) {
	cli := buildCLI(t)
	alice, bob, carol := newPostaPeer(t, cli, "alice"), newPostaPeer(t, cli, "bob"), newPostaPeer(t, cli, "carol")
	alice.trust(bob)
	carol.trust(bob)
	bob.trust(alice)
	export := func(from *postaPeer, summary string) string {
		t.Helper()
		id := field(t, from.posta("invite", "bob", "--work-ref", "task:"+summary, "--action", "review", "--summary", summary, "--json"), "queued.outbox_id")
		file := filepath.Join(t.TempDir(), "m.json")
		from.posta("outbox", "export", id, "--out", file)
		return file
	}
	good, stranger := export(alice, "one"), export(carol, "two")

	bob.stop()
	for range 2 { // A repeat is the same delivery.
		if got := bob.receive(good); got["outcome"] != "stored_unsigned" || got["receipt"] != nil {
			t.Fatalf("receive = %v", got)
		}
	}
	incoming := filepath.Join(bob.dataDir, "posta", "spool", "incoming")
	files, _ := filepath.Glob(filepath.Join(incoming, "*.posta.json"))
	sent, _ := os.ReadFile(good)
	if len(files) != 1 {
		t.Fatalf("spool = %v", files)
	}
	if held, _ := os.ReadFile(files[0]); !bytes.Equal(held, sent) {
		t.Fatal("the held bytes differ from the sent bytes")
	}
	if info, _ := os.Stat(files[0]); info.Mode().Perm() != 0o600 {
		t.Fatalf("held file mode = %v", info.Mode())
	}

	if got := bob.receive(stranger); got["outcome"] != "denied" {
		t.Fatalf("unknown sender = %v", got)
	}
	bad := filepath.Join(t.TempDir(), "bad.json")
	for name, raw := range map[string][]byte{
		"tampered":  tamper(t, sent),
		"not json":  []byte("hello"),
		"too large": bytes.Repeat([]byte("x"), 64<<10+1),
	} {
		if err := os.WriteFile(bad, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		if got := bob.receive(bad); got["outcome"] != "denied" {
			t.Fatalf("%s = %v", name, got)
		}
	}
	if got := bob.receive(good, "--data-dir", t.TempDir()); got["outcome"] != "retry" {
		t.Fatalf("Posta off = %v", got)
	}
	if left, _ := os.ReadDir(incoming); len(left) != 1 {
		t.Fatalf("refused mail or temporary files were left: %v", left)
	}

	// A stale runtime file points at a closed port, which also means stopped.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	bob.writeRuntime(port)
	if got := bob.receive(good); got["outcome"] != "stored_unsigned" {
		t.Fatalf("closed port = %v", got)
	}

	// The daemon picks the mail up at startup.
	bob.start()
	want(t, bob.invitations("list"), "1 waiting for you.", "from=alice")
}

// tamper changes signed data but keeps the envelope well formed.
func tamper(t *testing.T, raw []byte) []byte {
	t.Helper()
	var env map[string]any
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatal(err)
	}
	env["nonce"], env["envelope_id"] = "AAAAAAAAAAAAAAAA", "env-tampered"
	out, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	return out
}
