package main

import (
	"bytes"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/recordpolicy"
)

func TestRecordingCommand(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "config"))
	key := filepath.Join(dir, "my.key")
	var out bytes.Buffer
	for _, args := range [][]string{
		{"--swarm", "a", "--key-out", key},
		{"--swarm", "a", "--instructions"},
		{"--swarm", "a", "--private", "--off"},
		{"--swarm", "a", "--off", "--key-out", key},
		{"--key-out", key, "--private"},
	} {
		if err := cmdRecording(args, &out); err == nil {
			t.Fatalf("accepted invalid flags %v", args)
		}
	}
	if err := cmdRecording([]string{"--swarm", "a", "--key-out", key, "--instructions", "--private"}, &out); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(key)
	if err != nil {
		t.Fatal(err)
	}
	data, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(b)))
	if err != nil || len(data) != 32 {
		t.Fatal("bad key format")
	}
	p, err := recordpolicy.Load("a")
	if err != nil || !p.Matches(data) || !p.Allows(true) || !p.Allows(false) {
		t.Fatal("policy does not authorize requested scopes")
	}
	if err := cmdRecording([]string{"--swarm", "a", "--off"}, &out); err != nil {
		t.Fatal(err)
	}
	p, err = recordpolicy.Load("a")
	if err != nil || p.Allows(true) || p.Allows(false) {
		t.Fatal("recording remains on")
	}
	after, err := os.ReadFile(key)
	if err != nil || !bytes.Equal(after, b) {
		t.Fatal("changed owner key")
	}
	if !strings.Contains(out.String(), key) || !strings.Contains(out.String(), "a.fari") || bytes.Contains(out.Bytes(), bytes.TrimSpace(b)) {
		t.Fatal("missing paths or key exposed")
	}
}

func TestAdaRecordingCommand(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("XDG_CONFIG_HOME", dir)
	key := filepath.Join(dir, "agent.key")
	var out bytes.Buffer
	for _, args := range [][]string{
		{"--ada-agents", "--instructions"},
		{"--ada-agents", "--private", "--instructions"},
		{"--ada-agents", "--swarm", "other", "--private"},
		{"--swarm", recordpolicy.AdaAgents, "--private"},
	} {
		if cmdRecording(append(args, "--key-out", key), &out) == nil {
			t.Fatal("invalid agent scope", args)
		}
	}
	if err := cmdRecording([]string{"--ada-agents", "--private", "--key-out", key}, &out); err != nil {
		t.Fatal(err)
	}
	p, err := recordpolicy.Load(recordpolicy.AdaAgents)
	if err != nil || p.Allows(false) || !p.Allows(true) || !strings.Contains(p.Source(), "# source ada-agents\n") {
		t.Fatal("did not bind a dedicated agent policy")
	}
	if _, err := recordpolicy.AgentSocket(p); err != nil {
		t.Fatal(err)
	}
	if err := cmdRecording([]string{"--ada-agents", "--off"}, &out); err != nil {
		t.Fatal(err)
	}
	p, err = recordpolicy.Load(recordpolicy.AdaAgents)
	if err != nil || p.Allows(true) {
		t.Fatal("agent policy remained active")
	}
	if _, err := recordpolicy.AgentSocket(p); err == nil {
		t.Fatal("disabled agent policy yielded a capture destination")
	}
}
