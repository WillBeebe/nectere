//go:build unix && !google3

package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/recordpolicy"
	"github.com/WillBeebe/nectere/v2/internal/server"
)

// Both CLI roles, the isolated worker, private local listener, encrypted
// recording and dashboard API are real. Only Ada's model output is scripted.
func TestAgentListenAndReplay(t *testing.T) {
	dir := pairDir(t)
	home := filepath.Dir(dir)
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", home)
	t.Setenv("NECTERE_MODEL_GUIDES", "builtin")
	if err := run(t.Context(), []string{"init-local", "-dir", dir}); err != nil {
		t.Fatal(err)
	}
	keyFile := filepath.Join(home, "agent.key")
	if _, err := recordpolicy.Create(recordpolicy.AdaAgents, keyFile, false, true); err != nil {
		t.Fatal(err)
	}
	key, err := os.ReadFile(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	const token = "local-dashboard-test"
	s := server.New(server.Config{DataDir: t.TempDir(), Token: token})
	t.Cleanup(s.Close)
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	var digest string
	type playback struct {
		Policy string
		Frames []farirecord.Frame
		Status farirecord.Status
		Root   string
		Count  int
	}
	api := func(action string, unlock bool, want int) playback {
		t.Helper()
		body := map[string]string{"action": action, "policy": digest}
		if unlock {
			body["key"] = strings.TrimSpace(string(key))
		}
		data, _ := json.Marshal(body)
		req, err := http.NewRequest("POST", ts.URL+"/api/playback/recordings/ada-agents", bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Sidecar-Token", token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != want || resp.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("%s status %d", action, resp.StatusCode)
		}
		var out playback
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	digest = api("status", false, 200).Policy
	if digest == "" || openAgentRecording(t.Context(), "idle") != nil {
		t.Fatal("a policy alone must not start a recording")
	}
	api("start", false, 403)
	if !api("start", true, 200).Status.Active {
		t.Fatal("listener not active")
	}
	// A call without -listen stays private even during an active recording.
	for _, enabled := range []bool{false, true} {
		pair := pairDir(t)
		if err := run(t.Context(), []string{"init-local", "-dir", pair}); err != nil {
			t.Fatal(err)
		}
		var flags []string
		if enabled {
			flags = []string{"-listen"}
		}
		conn := connectedPair(t, pair, "agents", flags...)
		dec := json.NewDecoder(conn)
		type event struct {
			Type, Call, ID, Root, Text string
			Agent                      struct {
				Swarm   string `json:"swarm_id"`
				Request string `json:"request_id"`
				Reply   string `json:"reply_id"`
				Root    string
			}
		}
		next := func(send, want string) event {
			t.Helper()
			if send != "" {
				if _, err := conn.Write([]byte(send + "\n")); err != nil {
					t.Fatal(err)
				}
			}
			var ev event
			if err := dec.Decode(&ev); err != nil || ev.Type != want {
				t.Fatalf("expected %s, received %s (%v)", want, ev.Type, err)
			}
			return ev
		}
		next(`{"type":"open","model":"glm-5.3-flash","protocol":"fari/stream/v1","format":"text","reply":"tokens"}`, "ready")
		part := next(`{"type":"part","text":"What is six times seven?"}`, "part")
		end := next(`{"type":"end"}`, "end")
		ask := next("", "infer")
		// Inspect before an answer is available to distinguish live playback
		// from a reconstruction after the temporary worker is gone.
		read := func(count int) []farirecord.Frame {
			t.Helper()
			for deadline := time.Now().Add(4 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				ff := api("read", true, 200).Frames
				if len(ff) == count {
					return ff
				}
				if len(ff) > count || time.Now().After(deadline) {
					t.Fatalf("got %d records, want %d", len(ff), count)
				}
			}
		}
		if enabled {
			ff := read(7)
			if ff[3].ID != part.ID || ff[3].Payload != "What is six times seven?" || ff[4].ID != end.ID || len(ff[4].Tokens) != 0 ||
				ff[6].ID != ask.ID || ff[6].Payload != ask.Text || ff[6].ReplyTo != end.ID {
				t.Fatal("live speech diverged from the signed request or inference prompt")
			}
		}
		reply := next(`{"type":"answer","text":"<42><0><65535>"}`, "reply")
		if !enabled {
			read(1)
			continue
		}
		ff := read(11)
		for i, f := range ff[1:] {
			if f.Call != reply.Call || f.Op != "ada_agent" || f.ID == "" || f.Root == "" {
				t.Fatalf("missing call binding for event %d", i)
			}
		}
		if ff[5].AgentSwarm != reply.Agent.Swarm || ff[5].ID != reply.Agent.Request || ff[8].ID != reply.Agent.Reply ||
			ff[8].Root != reply.Agent.Root || ff[10].ID != reply.ID || ff[10].Root != reply.Root {
			t.Fatal("inner or outer receipt differs from the signed reply")
		}
		for _, i := range []int{7, 8, 10} {
			if !slices.Equal(ff[i].Tokens, []uint16{42, 0, 65535}) {
				t.Fatalf("answer tokens changed at %d", i)
			}
		}
	}
	api("stop", false, 200)
	api("read", false, 403)
	ff := api("read", true, 200).Frames
	verify := api("verify", true, 200)
	if len(ff) != 12 || verify.Count != len(ff) || verify.Root != ff[11].Hash || ff[11].Op != "recording_stop" || ff[0].Policy != digest {
		t.Fatal("replay did not verify against the recorded policy and final checkpoint")
	}
	if openAgentRecording(t.Context(), "stopped") != nil {
		t.Fatal("gateway could still connect after stop")
	}
}
