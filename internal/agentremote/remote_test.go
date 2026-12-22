//go:build unix

package agentremote

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/agentlisten"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
)

func TestHostAndFixedCommand(t *testing.T) {
	host := Host{Destination: "operator@192.0.2.12", Alias: "west"}
	if !host.Valid() || !(Host{Destination: "gateway-2.tail.example"}).Valid() {
		t.Fatal("rejected operator address")
	}
	for _, bad := range []Host{
		{}, {Destination: "@host"}, {Destination: "a@b@c"}, {Destination: "-oLocalCommand=x"},
		{Destination: "host."}, {Destination: "a..b"}, {Destination: strings.Repeat("x", 64)},
		{Destination: "a@-host"}, {Destination: "a@host:22"}, {Destination: "a b@host"},
		{Destination: "a@host\n"}, {Destination: "user;who@host"}, {Destination: "host", Alias: "-R"},
		{Destination: "host", Alias: "alias xyz"}, {Destination: "host", Alias: "%h"},
	} {
		if bad.Valid() {
			t.Errorf("accepted host %+v", bad)
		}
	}
	digest := strings.Repeat("a", 64)
	args := host.args(digest)
	for _, opt := range []string{
		"BatchMode=yes", "RequestTTY=no", "HostKeyAlias=west", "StrictHostKeyChecking=yes",
		"ForwardAgent=no", "ForwardX11=no", "ClearAllForwardings=yes", "PermitLocalCommand=no",
		"StdinNull=no", "ControlPath=none", "ProxyCommand=none",
	} {
		if !slices.Contains(args, "-o"+opt) {
			t.Errorf("missing SSH option %s", opt)
		}
	}
	want := "sudo -n -u '#65532' env XDG_CONFIG_HOME=/var/lib/ada-fari/config /usr/local/bin/nectere-fari-gateway forward -policy " + digest
	if !slices.Equal(args[len(args)-3:], []string{"--", host.Destination, want}) {
		t.Fatal("unexpected SSH command")
	}
	for _, bad := range []string{"", digest[1:], strings.ToUpper(digest), digest + "\n", digest + " --extra"} {
		if policy.MatchString(bad) {
			t.Errorf("accepted invalid digest %q", bad)
		}
	}
}

func observation(t *testing.T) (farirecord.Frame, string) {
	t.Helper()
	f := farirecord.Frame{Op: "ada_agent", At: 1797550199123, Call: "call", ID: "frame", Root: "root",
		From: "gateway", To: "reader", AgentSwarm: "swm-agent", Kind: "say", Tokens: []uint16{0, 65535}}
	b, err := json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	return f, string(b) + "\n"
}

func TestForwardRequiresGreetingAndCanonicalFrame(t *testing.T) {
	want, line := observation(t)
	for _, tc := range []struct {
		name, input string
		wantReady   bool
		count       int
	}{
		{"valid", greeting + line + line, true, 2},
		{"missing greeting", line, false, 0},
		{"wrong version", "nectere/ada-forward/v2\n" + line, false, 0},
		{"truncated", greeting + strings.TrimSuffix(line, "\n"), true, 0},
		{"oversized", greeting + strings.Repeat("x", agentlisten.MaxFrameBytes) + "\n" + line, true, 0},
		{"noncanonical", greeting + " " + line, true, 0},
		{"interrupted", greeting + line + "{}\n" + line, true, 1},
		{"origin", greeting + strings.Replace(line, "}", `,"origin":"other"}`, 1), true, 0},
		{"caller", greeting + strings.Replace(line, "ada_agent", "ada_stream", 1), true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ready, count := false, 0
			read(t.Context(), strings.NewReader(tc.input), func() { ready = true }, func(f farirecord.Frame) bool {
				if !ready || !reflect.DeepEqual(f, want) {
					t.Fatal("unexpected observation")
				}
				count++
				return true
			})
			if ready != tc.wantReady || count != tc.count {
				t.Fatalf("ready=%v count=%d", ready, count)
			}
		})
	}
}

func TestSessionStopsOnRejection(t *testing.T) {
	_, line := observation(t)
	var states []bool
	var attempts int
	err := session(t.Context(), func(up bool) { states = append(states, up) }, func(f farirecord.Frame) bool {
		attempts++
		return false
	}, func(ctx context.Context) *exec.Cmd {
		return exec.CommandContext(ctx, "/bin/sh", "-c", `printf '%s' "$1"; printf 'private' >&2; while read -r line; do :; done`, "fixture", greeting+line+line)
	})
	if !errors.Is(err, errLink) || !slices.Equal(states, []bool{true, false}) || attempts != 1 {
		t.Fatalf("err=%v states=%v attempts=%d", err, states, attempts)
	}
}

func TestSessionCancellationClosesStdin(t *testing.T) {
	t.Parallel()
	_, line := observation(t)
	marker := filepath.Join(t.TempDir(), "eof")
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var states []bool
	err := session(ctx, func(up bool) { states = append(states, up) }, func(f farirecord.Frame) bool {
		cancel()
		return true
	}, func(ctx context.Context) *exec.Cmd {
		// Require a renewal before the greeting, one more while idle, and
		// an actual hangup after cancellation. Reject any nonempty input.
		const receiver = `
			IFS= read -r first && [ -z "$first" ] || exit 1
			printf '%s' "$1"
			IFS= read -r second && [ -z "$second" ] || exit 2
			printf '%s' "$2"
			IFS= read -r extra || printf eof > "$3"
		`
		return exec.CommandContext(ctx, "/bin/sh", "-c", receiver, "fixture", greeting, line, marker)
	})
	got, fileErr := os.ReadFile(marker)
	if !errors.Is(err, context.Canceled) || !slices.Equal(states, []bool{true, false}) || fileErr != nil || string(got) != "eof" {
		t.Fatalf("err=%v states=%v marker=%q %v", err, states, got, fileErr)
	}
}

func TestSessionCancellationKillsStuckChild(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var child *exec.Cmd
	var states []bool
	err := session(ctx, func(up bool) {
		states = append(states, up)
		if up {
			cancel()
		}
	}, func(f farirecord.Frame) bool { t.Fatal("unexpected frame"); return false }, func(ctx context.Context) *exec.Cmd {
		// This child deliberately ignores EOF. It will exit successfully if
		// the bounded kill path regresses.
		child = exec.CommandContext(ctx, "/bin/sh", "-c", `printf '%s' "$1"; exec /bin/sleep 8`, "fixture", greeting)
		return child
	})
	if !errors.Is(err, context.Canceled) || !slices.Equal(states, []bool{true, false}) || child.ProcessState == nil || child.ProcessState.ExitCode() != -1 {
		t.Fatalf("err=%v states=%v child=%v", err, states, child.ProcessState)
	}
}
