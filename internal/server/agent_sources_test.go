package server

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/agentremote"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/recordpolicy"
)

func TestAgentPlanValidation(t *testing.T) {
	digest := strings.Repeat("c", 64)
	target := `{"label":"West 1","destination":"alice@one.example","host_key_alias":"one-key"}`
	config := func(hosts string) string {
		return `{"policy":"` + digest + `","hosts":[` + hosts + `]}`
	}
	var hosts []string
	for i := range 9 {
		hosts = append(hosts, fmt.Sprintf(`{"label":"region-%d","destination":"host%d.example"}`, i, i))
	}
	if p, err := parseAgentPlan(digest, []byte(config(strings.Join(hosts[:8], ",")))); err != nil || len(p.Hosts) != 8 {
		t.Fatalf("eight valid hosts rejected: %v", err)
	}
	for name, raw := range map[string]string{
		"malformed":           "{",
		"trailing object":     config(target) + "{}",
		"unknown field":       strings.Replace(config(target), `"policy"`, `"key":true,"policy"`, 1),
		"unknown host field":  config(`{"label":"East","destination":"one.example","command":"observe"}`),
		"stale policy":        strings.Replace(config(target), digest, strings.Repeat("a", 64), 1),
		"missing policy":      `{"hosts":[` + target + `]}`,
		"empty list":          config(""),
		"too many hosts":      config(strings.Join(hosts, ",")),
		"duplicate label":     config(target + `,{"label":"West 1","destination":"two.example"}`),
		"duplicate host":      config(target + `,{"label":"West 2","destination":"alice@one.example"}`),
		"repeated field":      config(`{"label":"West","destination":"one.example","destination":"two.example"}`),
		"field alias":         config(`{"label":"West","Destination":"two.example"}`),
		"repeated hosts":      strings.Replace(config(target), `"hosts":`, `"hosts":[],"hosts":`, 1),
		"invalid label":       config(strings.Replace(target, "West 1", "West/1", 1)),
		"long label":          config(strings.Replace(target, "West 1", strings.Repeat("a", 33), 1)),
		"invalid destination": config(strings.Replace(target, "alice@one.example", "-invalid", 1)),
		"invalid alias":       config(strings.Replace(target, "one-key", "two words", 1)),
	} {
		if p, err := parseAgentPlan(digest, []byte(raw)); err != errAgentHosts || p.grant != "" || len(p.Hosts) != 0 {
			t.Errorf("%s: expected a generic failure and no usable plan", name)
		}
	}
}

func TestRecordingPlanPinsLocalHostFile(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", home)
	const id = recordpolicy.AdaAgents
	path, err := recordpolicy.Create(id, filepath.Join(home, "key"), false, true)
	if err != nil {
		t.Fatal(err)
	}
	p, err := recordpolicy.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	local, err := recordingPlan(id, p)
	if err != nil || local.grant != p.Digest() || local.connect(nil, nil) != nil {
		t.Fatal("missing host file changed local-only recording")
	}
	file := filepath.Join(filepath.Dir(path), "ada-agents.hosts.json")
	raw := []byte(fmt.Sprintf(`{"policy":%q,"hosts":[{"label":"West","destination":"user@relay.example","host_key_alias":"relay-key"}]}`, p.Digest()))
	var previous string
	for _, body := range [][]byte{raw, append(raw, '\n')} {
		if err := os.WriteFile(file, body, 0600); err != nil {
			t.Fatal(err)
		}
		plan, err := recordingPlan(id, p)
		if err != nil || plan.Policy != p.Digest() || plan.grant != fmt.Sprintf("%x", sha256.Sum256(body)) || plan.grant == previous {
			t.Fatal("grant did not bind the exact host file to the active policy")
		}
		previous = plan.grant
		status, err := json.Marshal(plan.status(nil))
		if err != nil || string(status) != `[{"label":"West","ready":false}]` {
			t.Fatal("dashboard should expose only the operator's label and readiness")
		}
	}
	if err := os.Chmod(file, 0644); err != nil {
		t.Fatal(err)
	}
	if plan, err := recordingPlan(id, p); err != errAgentHosts || plan.grant != "" {
		t.Fatal("untrusted hosts must block starting instead of silently reducing scope")
	}
	for _, tc := range []struct {
		id string
		p  recordpolicy.Policy
	}{{"swarm", p}, {id, recordpolicy.Policy{}}} {
		if plan, err := recordingPlan(tc.id, tc.p); err != nil || len(plan.Hosts) != 0 || plan.grant != tc.p.Digest() {
			t.Fatal("consulted the Ada hosts file outside authorized private capture")
		}
	}
}

func TestAgentSourceLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := agentPlan{Policy: strings.Repeat("b", 64), Hosts: []agentTarget{
			{Label: "West", Host: agentremote.Host{Destination: "first.example", Alias: "west"}},
			{Label: "East", Host: agentremote.Host{Destination: "second.example"}},
		}}
		type connection struct {
			host   agentremote.Host
			policy string
			send   func(farirecord.Frame) bool
			drop   chan struct{}
		}
		opened := make(chan connection, 2)
		run := func(ctx context.Context, host agentremote.Host, policy string, ready func(bool), send func(farirecord.Frame) bool) error {
			drop := make(chan struct{})
			ready(true)
			opened <- connection{host, policy, send, drop}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-drop:
				return nil
			}
		}
		var received []farirecord.Frame
		s := p.connect(func(f farirecord.Frame) bool {
			received = append(received, f)
			return f.ID != "declined"
		}, run)
		defer s.close()
		check := func(west, east bool) {
			t.Helper()
			synctest.Wait()
			want := []agentStatus{{"West", west}, {"East", east}}
			if got := p.status(s); !slices.Equal(got, want) {
				t.Fatalf("status %v, want %v", got, want)
			}
		}
		check(true, true)
		west, east := <-opened, <-opened
		if west.host != p.Hosts[0].Host {
			west, east = east, west
		}
		if west.host != p.Hosts[0].Host || east.host != p.Hosts[1].Host || west.policy != p.Policy || east.policy != p.Policy {
			t.Fatal("connector did not receive the pinned destinations and policy")
		}
		f := farirecord.Frame{Op: "ada_agent", ID: "reply", At: 417, Origin: "other", Tokens: []uint16{0, 65535}}
		if west.send(farirecord.Frame{Op: "recording_stop"}) || !west.send(f) || !east.send(f) || len(received) != 2 {
			t.Fatal("source admitted an unrelated operation or dropped an agent observation")
		}
		if received[0].Origin != "West" || received[1].Origin != "East" || received[0].At != f.At || !slices.Equal(received[0].Tokens, f.Tokens) {
			t.Fatal("source must assign local labels and preserve original timestamp and tokens")
		}
		if west.send(farirecord.Frame{Op: "ada_agent", ID: "declined"}) {
			t.Fatal("recording rejection did not propagate to the relay")
		}
		close(west.drop)
		check(false, true)
		time.Sleep(time.Second)
		check(true, true)
		reconnected := <-opened
		if reconnected.host != west.host || reconnected.policy != p.Policy {
			t.Fatal("reconnected to a different source")
		}
		close(reconnected.drop)
		check(false, true)
		s.close()
		check(false, false)
		time.Sleep(time.Minute)
		if len(opened) != 0 || reconnected.send(f) || east.send(f) || len(received) != 3 {
			t.Fatal("pending retry or old callback outlived the recording")
		}
	})
}
