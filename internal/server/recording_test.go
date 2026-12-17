//go:build !google3

package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/coordination"
	"github.com/WillBeebe/nectere/internal/farirecord"
	"github.com/WillBeebe/nectere/internal/recordpolicy"
	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestRecordingOperatorOnly(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) { c.PreviousToken = "previous"; c.PreviousTokenExpiresAt = time.Now().Add(time.Minute) })
	ts := mustLiveServer(t, h.Handler)
	path := "/api/playback/recordings/test"
	for _, tc := range []struct{ header, value, query string }{
		{"X-Sidecar-Token", "previous", ""},
		{"X-Sidecar-Token", "", "?token=" + h.Token},
		{"Authorization", "Bearer " + h.Token, ""},
		{"X-Nectere-Member", "worker", ""},
		{"Origin", "https://different.example", ""},
		{"Sec-Fetch-Site", "cross-site", ""},
	} {
		req, err := h.buildReq("POST", ts.URL+path+tc.query, map[string]string{"action": "status"})
		srvMust(t, err)
		req.Header.Set(tc.header, tc.value)
		resp, err := ts.Client().Do(req)
		srvMust(t, err)
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("%s: code %d", tc.header, resp.StatusCode)
		}
	}
	assertUnauth(t, h, ts.URL, "POST", path, map[string]string{"action": "status"})
}

func TestRecordingPolicyAndReplay(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", home)
	h := newServerTestHarness(t, true)
	ts := mustLiveServer(t, h.Handler)
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Recorded", GoalPurpose: "Exercise real commands", CoordinatorConvID: "owner"})
	id := snap.SwarmID
	path := "/api/playback/recordings/" + id
	var digest string
	call := func(action, key string, want int) []byte {
		t.Helper()
		code, hdr, body := h.doLive(t, ts.URL, "POST", path, map[string]string{"action": action, "key": key, "policy": digest})
		if code != want || hdr.Get("Cache-Control") != "no-store" {
			t.Fatalf("unexpected recording response for %s: %d", action, code)
		}
		return body
	}
	call("start", "", 403)
	file := filepath.Join(home, "recording.key")
	_, err := recordpolicy.Create(id, file, true, false)
	srvMust(t, err)
	raw, err := os.ReadFile(file)
	srvMust(t, err)
	key := strings.TrimSpace(string(raw))
	wrong := strings.Repeat("A", 43) + "="
	call("start", wrong, 403)
	call("start", key, 409)
	var info struct{ Policy string }
	srvMust(t, json.Unmarshal(call("status", "", 200), &info))
	digest = info.Policy
	call("start", key, 200)
	if !h.Srv.recordings.Enabled(id) || h.Srv.recordings.PrivateEnabled(id) {
		t.Fatal("unexpected scopes")
	}
	_, err = h.Swarms.CreateTask(swarm.CreateTaskRequest{SwarmID: id, CallerConvID: "owner", Name: "audit", Purpose: "private instruction"})
	srvMust(t, err)
	call("read", wrong, 403)
	if b := call("status", "", 200); bytes.Contains(b, []byte("private instruction")) || bytes.Contains(b, []byte(key)) {
		t.Fatal("sensitive status")
	}
	_, err = recordpolicy.Disable(id)
	srvMust(t, err)
	deadline := time.Now().Add(4 * time.Second)
	for {
		st, err := h.Srv.recordings.Status(id)
		srvMust(t, err)
		if !st.Active {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("policy change did not stop capture")
		}
		time.Sleep(20 * time.Millisecond)
	}
	var read struct{ Frames []farirecord.Frame }
	srvMust(t, json.Unmarshal(call("read", key, 200), &read))
	if len(read.Frames) < 3 || read.Frames[0].Policy != digest || read.Frames[0].Config == "" || read.Frames[0].Build == "" || read.Frames[len(read.Frames)-1].Op != "recording_stop" {
		t.Fatal("missing session evidence")
	}
	var delivered, state bool
	for _, f := range read.Frames {
		if f.Op == "recording_state" && f.State != "" {
			state = true
		}
		if f.Op == "task_create" {
			b, err := coordination.Decode(f.Tokens)
			srvMust(t, err)
			delivered = string(b) == f.Payload && strings.Contains(f.Payload, "private instruction")
		}
	}
	if !delivered || !state {
		t.Fatal("missing exact command or state checkpoint")
	}
	var check struct {
		Count int
		Root  string
	}
	srvMust(t, json.Unmarshal(call("verify", key, 200), &check))
	if check.Count != len(read.Frames) || check.Root != read.Frames[check.Count-1].Hash {
		t.Fatal("checkpoint mismatch")
	}
	call("start", key, 403)
	call("delete", wrong, 403)
	call("delete", key, 200)
	if st, err := h.Srv.recordings.Status(id); err != nil || st.Exists {
		t.Fatal("delete failed")
	}
}
