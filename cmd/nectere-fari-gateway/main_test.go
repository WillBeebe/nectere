//go:build unix && !google3

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
)

func pairDir(t *testing.T) string {
	t.Helper()
	// Keep Comlink's Unix socket paths short even on macOS.
	base, err := os.MkdirTemp("/tmp", "fg-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	return filepath.Join(base, "pair")
}

func TestLocalProfiles(t *testing.T) {
	var seen = map[string]bool{}
	for range 2 {
		dir := pairDir(t)
		args := []string{"init-local", "-dir", dir}
		if err := run(t.Context(), args); err != nil {
			t.Fatal(err)
		}
		if err := run(t.Context(), args); !errors.Is(err, os.ErrExist) {
			t.Fatal("existing credentials must not be replaced", err)
		}
		for _, role := range []string{"ada", "nectere"} {
			path := filepath.Join(dir, role+".json")
			cfg, err := readProfile(path, role)
			if err != nil {
				t.Fatal(err)
			}
			phone := cfg.Comlink.Phone
			if err := phone.Credential.Admitted(phone.Roots); err != nil {
				t.Fatal(err)
			}
			local := cfg.Comlink.Local
			if local == nil || local.Dir != dir || !local.Only || !slices.Equal(local.Peers, []string{cfg.Comlink.PeerNumber}) {
				t.Fatal("local pairing did not pin exactly one peer")
			}
			for _, id := range []string{cfg.Comlink.PeerAuthor.ID(), cfg.Comlink.PeerPhone.ID(), cfg.Comlink.PeerNumber} {
				if seen[id] {
					t.Fatal("local pairs must use distinct identities and numbers")
				}
				seen[id] = true
			}
		}
	}
}

func TestRejectUnsafeProfiles(t *testing.T) {
	dir := pairDir(t)
	if run(t.Context(), []string{"init-local", "-dir", dir, "-peer", "worker"}) == nil {
		t.Fatal("accepted incomplete swarm destination")
	}
	if err := run(t.Context(), []string{"init-local", "-dir", dir}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "ada.json")
	if _, err := readProfile(path, "nectere"); err == nil {
		t.Fatal("used sender as receiver")
	}
	link := path + ".link"
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if _, err := readProfile(link, "ada"); err == nil {
		t.Fatal("followed a profile symlink")
	}
	for _, input := range []string{
		`{"role":"ada","socket":"/a","private-value":true}`,
		`{"role":"ada","socket":"relative"}`,
		`{"role":"ada","socket":"/a"}{}`,
	} {
		if err := os.WriteFile(path, []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := readProfile(path, "ada"); err == nil || strings.Contains(err.Error(), "private-value") {
			t.Fatal("profile must be rejected without disclosing its contents", err)
		}
	}
	if err := os.WriteFile(path, []byte(`{"role":"ada","socket":"/a"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := readProfile(path, "ada"); err == nil {
		t.Fatal("accepted a world-readable profile")
	}
}

// Both command roles and the Comlink handsets are real. Only the enrolled
// member's local MCP server is replaced with a scripted conversation.
func TestLocalCommands(t *testing.T) {
	const token = "nexexec1.local-fixture"
	t.Setenv("NECTERE_EXEC_TOKEN", token)
	sidecar := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Name      string
			Arguments struct {
				Swarm              string `json:"swarm_id"`
				Peer, Kind, Action string
				Tokens             []uint16
			}
		}
		if r.URL.Path != "/api/mcp/call" || r.Header.Get("Authorization") != "Bearer "+token ||
			json.NewDecoder(r.Body).Decode(&req) != nil || req.Name != "nex_fari" ||
			req.Arguments.Swarm != "swm-local" || req.Arguments.Peer != "reviewer" {
			t.Error("unexpected MCP request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		id := strings.Repeat("a", 64)
		frame := fari.Frame{ID: id, Root: strings.Repeat("b", 64), Seq: 1, Sender: "sender", Kind: "say", Tokens: req.Arguments.Tokens}
		switch req.Arguments.Action {
		case "send":
			if req.Arguments.Kind != "say" || !slices.Equal(frame.Tokens, []uint16{0, 65535}) {
				t.Error("Fari tokens changed in transit")
			}
		case "read":
			frame = fari.Frame{ID: strings.Repeat("c", 64), Root: strings.Repeat("d", 64), Seq: 2, Sender: "reviewer", Kind: "refer", ReplyTo: id, Tokens: []uint16{0xfd4f, 0xfd4b}}
		default:
			t.Error("unexpected Fari operation")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"structuredContent": map[string]any{
			"peer": "reviewer", "root": frame.Root, "count": frame.Seq, "frames": []fari.Frame{frame},
		}})
	}))
	defer sidecar.Close()

	dir := pairDir(t)
	if err := run(t.Context(), []string{"init-local", "-dir", dir, "-sidecar-url", sidecar.URL, "-swarm-id", "swm-local", "-peer", "reviewer"}); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), []string{"receipt", "-config", filepath.Join(dir, "nectere.json")}); err == nil {
		t.Fatal("receipt mode silently replaced a swarm")
	}
	checkExchange(t, dir, "nectere", "OK")
}

func TestLocalReceipt(t *testing.T) {
	t.Setenv("NECTERE_EXEC_TOKEN", "")
	dir := pairDir(t)
	if err := run(t.Context(), []string{"init-local", "-dir", dir}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "nectere.json")
	if err := run(t.Context(), []string{"nectere", "-config", path}); err == nil {
		t.Fatal("unconfigured member fell back to a receipt")
	}
	checkExchange(t, dir, "receipt", "Received 2 Fari tokens. SHA-256 b7d1b3a1104cc86b1cea310793cf777002db0517281d135a02de079b0ea87c23")
}

func connectedPair(t *testing.T, dir, receiver string, extra ...string) net.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	done := make(chan error, 2)
	started := 0
	t.Cleanup(func() {
		cancel()
		for range started {
			select {
			case err := <-done:
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Error("gateway exit", err)
				}
			case <-time.After(3 * time.Second):
				t.Error("gateway failed to stop")
			}
		}
	})
	waitForSocket := func(path string) {
		t.Helper()
		for {
			matches, err := filepath.Glob(filepath.Join(dir, path))
			if err != nil {
				t.Fatal(err)
			}
			if len(matches) != 0 {
				return
			}
			select {
			case err := <-done:
				started--
				t.Fatal("early server exit", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	for _, role := range []string{"nectere", "ada"} {
		mode := role
		if role == "nectere" {
			mode = receiver
		}
		args := []string{mode, "-config", filepath.Join(dir, role+".json")}
		if role == "nectere" {
			args = append(args, extra...)
		}
		started++
		go func() { done <- run(ctx, args) }()
		if role == "nectere" {
			waitForSocket("*.sock")
		} else {
			waitForSocket("ada.sock")
		}
	}
	deadline, _ := ctx.Deadline()
	dialer := net.Dialer{Deadline: time.Now().Add(time.Second)}
	for {
		conn, err := dialer.DialContext(ctx, "unix", filepath.Join(dir, "ada.sock"))
		if errors.Is(err, syscall.ECONNREFUSED) && time.Now().Before(dialer.Deadline) {
			time.Sleep(time.Millisecond)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		conn.SetDeadline(deadline)
		return conn
	}
}

func checkExchange(t *testing.T, dir, receiver, expected string) {
	t.Helper()
	conn := connectedPair(t, dir, receiver)
	dec := json.NewDecoder(conn)
	exchange := func(line, want string) {
		t.Helper()
		if line != "" {
			if _, err := conn.Write([]byte(line + "\n")); err != nil {
				t.Fatal(err)
			}
		}
		var ev struct{ Type, Text, Code string }
		if err := dec.Decode(&ev); err != nil || ev.Type != want || want == "reply" && ev.Text != expected {
			t.Fatalf("want %s, got %q (%s), err %v", want, ev.Type, ev.Code, err)
		}
	}
	exchange(`{"type":"open","protocol":"fari/stream/v1","model":"example","format":"tokens"}`, "ready")
	exchange(`{"type":"part","text":"<0><65"}`, "part")
	exchange(`{"type":"part","text":"535>"}`, "part")
	exchange(`{"type":"end"}`, "end")
	exchange("", "reply")
}
