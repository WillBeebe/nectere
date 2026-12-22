package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	cb "github.com/WillBeebe/nectere/v2/internal/comlinkconfig"
)

func setupHistoryPreview(t *testing.T) string {
	t.Helper()
	for _, key := range []string{cb.EnvHistoryEnabled, cb.EnvHistoryRole, cb.EnvHistoryRegistry, cb.EnvHistoryPeers,
		cb.EnvWorkspacePeers, cb.EnvAllowedParents, cb.EnvAllowedWorkers, cb.EnvAllowedOperators, cb.EnvOperatorsInheritParents,
		cb.EnvHistoryDetailPeers, cb.EnvHistoryRelayPeers} {
		t.Setenv(key, "")
	}
	t.Setenv(cb.EnvComlinkMode, "inproc")
	state := filepath.Join(t.TempDir(), "unused-state")
	t.Setenv("NECTERE_COMLINK_STATE", state)
	return state
}

func readHistoryPreview(t *testing.T, args ...string) cb.HistoryAccessPreview {
	t.Helper()
	var out bytes.Buffer
	if err := runHygiene(t.Context(), append([]string{"doctor", "--history", "--json"}, args...), &out); err != nil {
		t.Fatal(err)
	}
	var p cb.HistoryAccessPreview
	if err := json.Unmarshal(out.Bytes(), &p); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "unused-state") || strings.Contains(out.String(), strings.Repeat("f", 64)) {
		t.Fatalf("private settings in output %q", out.String())
	}
	for _, row := range p.Peers {
		if len(row.Peer) >= 128 || !strings.Contains(row.Peer, "…") {
			t.Fatalf("peer number was not masked")
		}
	}
	return p
}

func TestHygieneDoctorHistory(t *testing.T) {
	state := setupHistoryPreview(t)
	a, b, c := strings.Repeat("a", 128), strings.Repeat("b", 128), strings.Repeat("c", 128)
	pin := strings.Repeat("f", 64)
	t.Setenv(cb.EnvHistoryRole, "registry")
	t.Setenv(cb.EnvHistoryPeers, a+"="+pin+","+b)
	t.Setenv(cb.EnvHistoryRegistry, b+"="+pin)
	t.Setenv(cb.EnvWorkspacePeers, c)
	t.Setenv(cb.EnvHistoryDetailPeers, a+","+c)
	t.Setenv(cb.EnvHistoryRelayPeers, a+","+b+","+c)

	p := readHistoryPreview(t, "--origin", b)
	if p.Role != "registry" || p.Origin == b || p.Origin == "" || len(p.Peers) != 3 || p.DetailPolicy != "allowlist" {
		t.Fatalf("unexpected preview %+v", p)
	}
	recipient, registry, excluded := p.Peers[0], p.Peers[1], p.Peers[2]
	if recipient.Source != "history" || !recipient.Pinned || !recipient.Summary || !recipient.Detail || !recipient.RelaySummary || !recipient.RelayDetail {
		t.Fatalf("missing grant %+v", recipient)
	}
	if registry.Source != "registry" || !registry.Pinned || !registry.Summary || registry.Detail || registry.RelaySummary || registry.RelayDetail {
		t.Fatalf("registry did not take precedence or received its own history %+v", registry)
	}
	if excluded.Source != "none" || excluded.Summary || excluded.Detail || excluded.RelaySummary || excluded.RelayDetail {
		t.Fatalf("export filter enrolled an excluded peer %+v", excluded)
	}
	t.Setenv(cb.EnvHistoryRelayPeers, a)
	p = readHistoryPreview(t, "--peer", a, "--origin", b)
	if len(p.Peers) != 1 || !p.Peers[0].Detail || p.Peers[0].RelaySummary || p.Peers[0].RelayDetail {
		t.Fatalf("disallowed origin relayed %+v", p)
	}
	var out bytes.Buffer
	if err := runHygiene(t.Context(), []string{"doctor", "--history", "--peer", a}, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "recipient only") || !strings.Contains(out.String(), recipient.Peer) || strings.Contains(out.String(), a) || strings.Contains(out.String(), pin) {
		t.Fatalf("unexpected table %q", out.String())
	}
	if _, err := os.Stat(state); !os.IsNotExist(err) {
		t.Fatalf("preview touched bridge state: %v", err)
	}
}

func TestHygieneDoctorHistoryDefaults(t *testing.T) {
	setupHistoryPreview(t)
	a, b := strings.Repeat("a", 128), strings.Repeat("b", 128)
	t.Setenv(cb.EnvWorkspacePeers, a)
	t.Setenv(cb.EnvAllowedParents, b)
	t.Setenv(cb.EnvAllowedOperators, a)
	t.Setenv(cb.EnvOperatorsInheritParents, "1")
	p := readHistoryPreview(t)
	if len(p.Peers) != 2 || p.Peers[0].Source != "workspace" || p.Peers[1].Source != "operator" ||
		!p.Peers[1].Summary || p.Peers[0].Detail || p.DetailPolicy != "none" || p.RelayPolicy != "none" {
		t.Fatalf("incorrect fallback or explicit blank settings %+v", p)
	}
	for _, key := range []string{cb.EnvHistoryDetailPeers, cb.EnvHistoryRelayPeers} {
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	p = readHistoryPreview(t)
	if p.DetailPolicy != "all" || p.RelayPolicy != "all" || !p.Peers[0].Detail || p.Peers[0].RelaySummary {
		t.Fatalf("incorrect leaf grants %+v", p)
	}
	t.Setenv("NECTERE_COMLINK_STATE", "")
	if p := readHistoryPreview(t); p.ComlinkConfigured || p.Peers[0].Summary {
		t.Fatalf("unconfigured bridge showed access %+v", p)
	}
	t.Setenv("NECTERE_COMLINK_STATE", "unused-state")
	t.Setenv(cb.EnvHistoryEnabled, "false")
	if p := readHistoryPreview(t); p.HistoryEnabled || p.Peers[0].Summary {
		t.Fatalf("disabled history showed access %+v", p)
	}
	t.Setenv(cb.EnvHistoryEnabled, "true")
	t.Setenv(cb.EnvAllowedOperators, "")
	t.Setenv(cb.EnvWorkspacePeers, "")
	t.Setenv(cb.EnvHistoryDetailPeers, b)
	if p := readHistoryPreview(t); p.MeshConfigured || p.Peers[0].Summary {
		t.Fatalf("filters alone enabled sync %+v", p)
	}
}

func TestHygieneDoctorHistoryInvalid(t *testing.T) {
	setupHistoryPreview(t)
	a := strings.Repeat("a", 128)
	checkError := func(args ...string) {
		t.Helper()
		var out bytes.Buffer
		err := runHygiene(t.Context(), append([]string{"doctor"}, args...), &out)
		if err == nil || out.Len() > 0 || strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), a) {
			t.Fatalf("expected sanitized error, got %v, output %q", err, out.String())
		}
	}
	checkError("--peer", a)
	checkError("--history", "--peer", "private")
	checkError("--history", "--origin", "private")
	for _, key := range []string{cb.EnvHistoryPeers, cb.EnvHistoryRegistry, cb.EnvHistoryDetailPeers, cb.EnvHistoryRelayPeers, cb.EnvWorkspacePeers, cb.EnvAllowedOperators} {
		t.Setenv(key, a+"=private")
		checkError("--history", "--json")
		t.Setenv(key, "")
	}
	t.Setenv(cb.EnvWorkspacePeers, a+"="+strings.Repeat("f", 64))
	t.Setenv(cb.EnvAllowedWorkers, a+"="+strings.Repeat("c", 64))
	checkError("--history", "--json")
}
