//go:build !google3

package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/agentlisten"
	"github.com/WillBeebe/nectere/v2/internal/coordination"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/recordpolicy"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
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

func TestAgentRecordingRevocation(t *testing.T) {
	home, err := os.MkdirTemp("/tmp", "ada-")
	srvMust(t, err)
	t.Cleanup(func() { os.RemoveAll(home) })
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", home)
	const id = recordpolicy.AdaAgents
	file := filepath.Join(home, "key")
	policyPath, err := recordpolicy.Create(id, file, false, true)
	srvMust(t, err)
	p, err := recordpolicy.Load(id)
	srvMust(t, err)
	sock, err := recordpolicy.AgentSocket(p)
	srvMust(t, err)
	raw, err := os.ReadFile(file)
	srvMust(t, err)
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(raw)))
	srvMust(t, err)
	h := newServerTestHarness(t, false)
	if h.Srv.startRecording(id, key, "stale") == nil {
		t.Fatal("stale policy started listening")
	}
	srvMust(t, h.Srv.startRecording(id, key, p.Digest()))
	send := agentlisten.Open(t.Context(), sock, "alpha")
	if send == nil {
		t.Fatal("missing agent listener")
	}
	frame := farirecord.Frame{Op: "ada_agent", At: time.Now().UnixMilli(), ID: "first", Root: "root", Call: "alpha", From: "ada", To: "gateway", Kind: "part", Tokens: []uint16{42, 0, 65535}}
	send(frame)
	_, err = recordpolicy.Disable(id)
	srvMust(t, err)
	for deadline := time.Now().Add(4 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		st, err := h.Srv.recordings.Status(id)
		srvMust(t, err)
		if !st.Active {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("agent policy failed to revoke active recording")
		}
	}
	if _, err := os.Lstat(sock); !os.IsNotExist(err) {
		t.Fatal("agent socket survived revocation")
	}
	if h.Srv.startRecording(id, key, p.Digest()) == nil {
		t.Fatal("disabled policy started listening")
	}
	srvMust(t, os.WriteFile(policyPath, []byte(p.Source()), 0600))
	srvMust(t, h.Srv.startRecording(id, key, p.Digest()))
	frame.ID = "stale"
	send(frame)
	h.Srv.Close()
	if _, err := os.Lstat(sock); !os.IsNotExist(err) {
		t.Fatal("agent socket survived server shutdown")
	}
	frames, _, err := h.Srv.recordings.Read(id, key, 0)
	srvMust(t, err)
	if len(frames) != 5 || frames[1].ID != "first" || frames[2].Kind != "policy changed or expired" || frames[4].Kind != "shutdown" {
		t.Fatal("stale agent stream crossed a session or failed to seal")
	}
}

func parseNFRM(t *testing.T, body []byte) (struct {
	Status  farirecord.Status `json:"status"`
	More    bool              `json:"more"`
	Sources []agentStatus     `json:"sources"`
	Frames  []map[string]any  `json:"frames"`
}, []uint16) {
	t.Helper()
	var meta struct {
		Status  farirecord.Status `json:"status"`
		More    bool              `json:"more"`
		Sources []agentStatus     `json:"sources"`
		Frames  []map[string]any  `json:"frames"`
	}
	if len(body) < 8 || string(body[:4]) != "NFRM" {
		t.Fatalf("bad NFRM magic: %q", body[:min(len(body), 8)])
	}
	metaLen := int(binary.LittleEndian.Uint32(body[4:8]))
	if 8+metaLen > len(body) {
		t.Fatalf("truncated NFRM meta: metaLen=%d len=%d", metaLen, len(body))
	}
	srvMust(t, json.Unmarshal(body[8:8+metaLen], &meta))
	tokBytes := body[8+metaLen:]
	if len(tokBytes)%2 != 0 {
		t.Fatalf("odd NFRM token byte length: %d", len(tokBytes))
	}
	tokens := make([]uint16, len(tokBytes)/2)
	for i := range tokens {
		tokens[i] = binary.LittleEndian.Uint16(tokBytes[2*i : 2*i+2])
	}
	return meta, tokens
}

func TestRecordingContract1BinaryLiteLimitAndWait(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", home)
	h := newServerTestHarness(t, true)
	ts := mustLiveServer(t, h.Handler)
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Contract1", GoalPurpose: "Verify NFRM and long-poll", CoordinatorConvID: "owner"})
	id := snap.SwarmID
	path := "/api/playback/recordings/" + id

	// RawQuery != "" must remain 403 even with a valid X-Sidecar-Token.
	code, _, _ := h.doLive(t, ts.URL, "POST", path+"?format=bin", map[string]any{"action": "status"})
	if code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-empty RawQuery, got %d", code)
	}
	// Unknown format must return 400 application/json.
	code, hdr, _ := h.doLive(t, ts.URL, "POST", path, map[string]any{"action": "read", "format": "xml"})
	if code != http.StatusBadRequest || !strings.HasPrefix(hdr.Get("Content-Type"), "application/json") {
		t.Fatalf("expected 400 JSON for unknown format, got %d %q", code, hdr.Get("Content-Type"))
	}

	keyFile := filepath.Join(home, "rec.key")
	_, err := recordpolicy.Create(id, keyFile, true, false)
	srvMust(t, err)
	rawKey, err := os.ReadFile(keyFile)
	srvMust(t, err)
	key := strings.TrimSpace(string(rawKey))
	var info struct{ Policy string }
	_, _, statusBody := h.doLive(t, ts.URL, "POST", path, map[string]any{"action": "status"})
	srvMust(t, json.Unmarshal(statusBody, &info))
	code, _, _ = h.doLive(t, ts.URL, "POST", path, map[string]any{"action": "start", "key": key, "policy": info.Policy})
	if code != http.StatusOK {
		t.Fatalf("start failed: %d", code)
	}

	// Capture a frame with body+tokens and a frame without payload/config/state.
	h.Srv.recordings.Capture(id, farirecord.Frame{At: 100, Op: "task_dispatch", Payload: "secret-body", Tokens: []uint16{0, 42, 65535}})
	h.Srv.recordings.Capture(id, farirecord.Frame{At: 200, Op: "task_dispatch", Tokens: []uint16{7, 8}})
	var curCount int
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		st, err := h.Srv.recordings.Status(id)
		srvMust(t, err)
		if st.Count >= 3 {
			// Ensure both captured frames landed (recording_start + optional state + 2 captured).
			var full struct {
				Status farirecord.Status
				Frames []farirecord.Frame
			}
			_, _, b := h.doLive(t, ts.URL, "POST", path, map[string]any{"action": "read", "key": key, "after": 0})
			srvMust(t, json.Unmarshal(b, &full))
			if len(full.Frames) > 0 && slices.Equal(full.Frames[len(full.Frames)-1].Tokens, []uint16{7, 8}) {
				curCount = full.Status.Count
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for captured frames")
		}
	}

	// Errors remain application/json even when format=="bin".
	wrong := strings.Repeat("A", 43) + "="
	code, hdr, _ = h.doLive(t, ts.URL, "POST", path, map[string]any{"action": "read", "key": wrong, "format": "bin"})
	if code != http.StatusForbidden || !strings.HasPrefix(hdr.Get("Content-Type"), "application/json") {
		t.Fatalf("wrong key format=bin: %d %q", code, hdr.Get("Content-Type"))
	}
	code, hdr, _ = h.doLive(t, ts.URL, "POST", path, map[string]any{"action": "read", "key": key, "after": curCount + 5, "format": "bin"})
	if code != http.StatusForbidden || !strings.HasPrefix(hdr.Get("Content-Type"), "application/json") {
		t.Fatalf("after>count format=bin: %d %q", code, hdr.Get("Content-Type"))
	}

	// Short wait_ms timeout when active and idle returns 200 with empty NFRM frames.
	start := time.Now()
	code, hdr, body := h.doLive(t, ts.URL, "POST", path, map[string]any{"action": "read", "key": key, "after": curCount, "wait_ms": 60, "format": "bin"})
	if code != http.StatusOK || hdr.Get("Content-Type") != "application/octet-stream" || hdr.Get("Cache-Control") != "no-store" {
		t.Fatalf("idle wait_ms response: %d %v", code, hdr)
	}
	if time.Since(start) < 40*time.Millisecond {
		t.Fatalf("idle wait_ms returned too fast: %v", time.Since(start))
	}
	idleMeta, idleToks := parseNFRM(t, body)
	if len(idleMeta.Frames) != 0 || len(idleToks) != 0 || idleMeta.More || !idleMeta.Status.Active || idleMeta.Status.Count != curCount {
		t.Fatalf("unexpected idle NFRM: %+v toks=%d", idleMeta, len(idleToks))
	}

	// Long-poll wakes promptly on append.
	type pollRes struct {
		code int
		hdr  http.Header
		body []byte
		err  error
	}
	doPoll := func(ctx context.Context, payload map[string]any) <-chan pollRes {
		ch := make(chan pollRes, 1)
		go func() {
			req, err := h.buildReq("POST", ts.URL+path, payload)
			if err != nil {
				ch <- pollRes{err: err}
				return
			}
			req = req.WithContext(ctx)
			resp, err := ts.Client().Do(req)
			if err != nil {
				ch <- pollRes{err: err}
				return
			}
			defer resp.Body.Close()
			b, err := io.ReadAll(resp.Body)
			ch <- pollRes{code: resp.StatusCode, hdr: resp.Header, body: b, err: err}
		}()
		return ch
	}
	appendCh := doPoll(t.Context(), map[string]any{"action": "read", "key": key, "after": curCount, "wait_ms": 10000, "format": "bin", "lite": true})
	time.Sleep(40 * time.Millisecond)
	h.Srv.recordings.Capture(id, farirecord.Frame{At: 300, Op: "task_dispatch", Payload: "woke", Tokens: []uint16{99}})
	select {
	case res := <-appendCh:
		srvMust(t, res.err)
		if res.code != http.StatusOK || res.hdr.Get("Content-Type") != "application/octet-stream" {
			t.Fatalf("append poll failed: %d %v", res.code, res.hdr)
		}
		meta, toks := parseNFRM(t, res.body)
		if len(meta.Frames) != 1 || !slices.Equal(toks, []uint16{99}) || meta.Frames[0]["has_body"] != true {
			t.Fatalf("unexpected append poll NFRM: %+v toks=%v", meta, toks)
		}
		if _, hasPayload := meta.Frames[0]["payload"]; hasPayload {
			t.Fatal("lite=true leaked payload")
		}
		curCount = meta.Status.Count
	case <-time.After(3 * time.Second):
		t.Fatal("long-poll did not wake on append")
	}

	// Long-poll wakes promptly on client cancel.
	cancelCtx, cancel := context.WithCancel(t.Context())
	cancelCh := doPoll(cancelCtx, map[string]any{"action": "read", "key": key, "after": curCount, "wait_ms": 15000})
	time.Sleep(40 * time.Millisecond)
	cancel()
	select {
	case res := <-cancelCh:
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("long-poll did not abort on cancel")
	}

	// Long-poll wakes promptly on stop.
	stopCh := doPoll(t.Context(), map[string]any{"action": "read", "key": key, "after": curCount, "wait_ms": 15000})
	time.Sleep(40 * time.Millisecond)
	code, _, _ = h.doLive(t, ts.URL, "POST", path, map[string]any{"action": "stop"})
	if code != http.StatusOK {
		t.Fatalf("stop failed: %d", code)
	}
	select {
	case res := <-stopCh:
		srvMust(t, res.err)
		var out struct{ Status farirecord.Status }
		srvMust(t, json.Unmarshal(res.body, &out))
		if res.code != http.StatusOK || out.Status.Active {
			t.Fatalf("stop poll unexpected: %d %+v", res.code, out.Status)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("long-poll did not wake on stop")
	}

	// Compare full JSON read against format="bin" + lite=true.
	code, hdr, fullBody := h.doLive(t, ts.URL, "POST", path, map[string]any{"action": "read", "key": key, "after": 0})
	if code != http.StatusOK || !strings.HasPrefix(hdr.Get("Content-Type"), "application/json") {
		t.Fatalf("full read failed: %d %q", code, hdr.Get("Content-Type"))
	}
	var full struct {
		Status farirecord.Status
		More   bool
		Frames []farirecord.Frame
	}
	srvMust(t, json.Unmarshal(fullBody, &full))

	code, hdr, binBody := h.doLive(t, ts.URL, "POST", path, map[string]any{"action": "read", "key": key, "after": 0, "format": "bin", "lite": true})
	if code != http.StatusOK || hdr.Get("Content-Type") != "application/octet-stream" {
		t.Fatalf("bin lite read failed: %d %q", code, hdr.Get("Content-Type"))
	}
	binMeta, binToks := parseNFRM(t, binBody)
	if len(binMeta.Frames) != len(full.Frames) || binMeta.More != full.More || binMeta.Status.Count != full.Status.Count {
		t.Fatalf("bin/json mismatch: bin=%d json=%d", len(binMeta.Frames), len(full.Frames))
	}
	tokOff := 0
	targetSeq := -1
	for i, want := range full.Frames {
		got := binMeta.Frames[i]
		if _, hasTokens := got["tokens"]; hasTokens {
			t.Fatalf("frame %d included tokens key in NFRM meta", i)
		}
		tc, ok := got["token_count"].(float64)
		if !ok || int(tc) != len(want.Tokens) {
			t.Fatalf("frame %d token_count=%v want %d", i, got["token_count"], len(want.Tokens))
		}
		if !slices.Equal(binToks[tokOff:tokOff+len(want.Tokens)], want.Tokens) {
			t.Fatalf("frame %d tokens mismatch", i)
		}
		tokOff += len(want.Tokens)
		for _, stripped := range []string{"payload", "config", "state"} {
			if _, present := got[stripped]; present {
				t.Fatalf("frame %d leaked %s under lite=true", i, stripped)
			}
		}
		wantBody := want.Payload != "" || want.Config != "" || want.State != ""
		hb, hasHB := got["has_body"]
		if wantBody && (!hasHB || hb != true) {
			t.Fatalf("frame %d missing has_body:true", i)
		}
		if !wantBody && hasHB {
			t.Fatalf("frame %d unexpectedly set has_body=%v", i, hb)
		}
		if want.Payload == "secret-body" {
			targetSeq = want.Sequence
		}
	}
	if tokOff != len(binToks) || targetSeq < 1 {
		t.Fatalf("trailing tokens=%d or missing target frame seq=%d", len(binToks)-tokOff, targetSeq)
	}

	// JSON format="" also supports lite=true.
	_, _, liteJSON := h.doLive(t, ts.URL, "POST", path, map[string]any{"action": "read", "key": key, "after": targetSeq - 1, "limit": 1, "lite": true})
	var liteResp struct {
		More   bool
		Frames []map[string]any
	}
	srvMust(t, json.Unmarshal(liteJSON, &liteResp))
	if len(liteResp.Frames) != 1 || !liteResp.More || liteResp.Frames[0]["has_body"] != true || liteResp.Frames[0]["payload"] != nil {
		t.Fatalf("unexpected lite JSON: %+v", liteResp)
	}
	if _, hasTokens := liteResp.Frames[0]["tokens"]; !hasTokens {
		t.Fatal("lite JSON omitted tokens")
	}

	// limit=1 full-body fetch returns full payload without has_body.
	_, _, oneBin := h.doLive(t, ts.URL, "POST", path, map[string]any{"action": "read", "key": key, "after": targetSeq - 1, "limit": 1, "format": "bin"})
	oneMeta, oneToks := parseNFRM(t, oneBin)
	if len(oneMeta.Frames) != 1 || !oneMeta.More || oneMeta.Frames[0]["payload"] != "secret-body" || !slices.Equal(oneToks, []uint16{0, 42, 65535}) {
		t.Fatalf("unexpected limit=1 full-body NFRM: %+v toks=%v", oneMeta, oneToks)
	}
	if _, hasHB := oneMeta.Frames[0]["has_body"]; hasHB {
		t.Fatal("non-lite fetch unexpectedly set has_body")
	}
}

func TestRecordingStopReleasesRecordMuDuringTeardown(t *testing.T) {
	h := newServerTestHarness(t, false)
	release := make(chan struct{})
	started := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	src := &agentSources{cancel: cancel}
	src.wg.Go(func() {
		<-ctx.Done()
		close(started)
		<-release
	})
	h.Srv.recordGrants.Store("slow", recordingGrant{
		token:   nextRecordingGrantID.Add(1),
		expires: time.Now().Add(time.Minute),
		sources: src,
	})
	stopDone := make(chan struct{})
	go func() {
		h.Srv.stopRecording("slow", "operator")
		close(stopDone)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("teardown did not cancel sources")
	}
	if !h.Srv.recordMu.TryLock() {
		t.Fatal("recordMu held during sources.close() teardown")
	}
	h.Srv.recordMu.Unlock()
	if h.Srv.recordingAllowed("slow", false) {
		t.Fatal("grant remained allowed during teardown")
	}
	close(release)
	select {
	case <-stopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("stopRecording did not finish")
	}
	if _, ok := h.Srv.recordGrants.Load("slow"); ok {
		t.Fatal("recordingBusy entry leaked after teardown")
	}
}
