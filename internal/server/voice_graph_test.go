package server

import (
	"bytes"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os/exec"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph"
)

func TestVoiceGraphDemoEndToEnd(t *testing.T) {
	mockAda := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"text":"hold security audit"}`))
	}))
	defer mockAda.Close()
	t.Setenv("ADA_BASE_URL", mockAda.URL+"/v1")
	t.Setenv("ADA_API_KEY", "test-key")

	h := newServerTestHarness(t, true)

	// 1. UI and compiled Fari 4 voicehud surface serve 200.
	for _, path := range []string{"/voice", "/voice.js", "/assets/fari/voice-hud.v2.json", "/api/voice-demo/config"} {
		rec := h.doRec(http.MethodGet, path, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", path, rec.Code)
		}
	}

	// 2. Seed the 5-node demo swarm.
	var seedResp struct {
		Swarm *swarm.SwarmSnapshot `json:"swarm"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/voice-demo/seed", nil, &seedResp); code != http.StatusOK {
		t.Fatalf("POST /api/voice-demo/seed = %d, want 200", code)
	}
	swarmID := seedResp.Swarm.SwarmID
	if len(seedResp.Swarm.Tasks) != 5 {
		t.Fatalf("seeded tasks=%d, want 5", len(seedResp.Swarm.Tasks))
	}

	// 3. Provisional <part> frame runs transactional Preview* without mutating the swarm.
	var partResp voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/voice-frame", map[string]any{
		"kind":       "part",
		"transcript": "hold auth tests",
		"source":     "speech_rec",
	}, &partResp); code != http.StatusOK {
		t.Fatalf("POST voice-frame part = %d, want 200", code)
	}
	if partResp.Applied || partResp.Frame.Kind != "part" || !partResp.Frame.Pending {
		t.Fatalf("unexpected part response: %+v", partResp)
	}
	if partResp.Preview == nil || !partResp.Preview.Valid {
		t.Fatalf("expected valid transactional Preview* on <part>, got %+v", partResp.Preview)
	}

	// 4. <cancel> frame ("wait scratch that") clears provisional draft.
	var cancelResp voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/voice-frame", map[string]any{
		"kind":              "cancel",
		"draft_id":          partResp.Frame.DraftID,
		"stream_generation": partResp.Frame.StreamGeneration,
		"transcript":        "wait scratch that",
		"source":            "speech_rec",
	}, &cancelResp); code != http.StatusOK {
		t.Fatalf("POST voice-frame cancel = %d, want 200", code)
	}
	if cancelResp.Applied || cancelResp.Frame.Kind != "cancel" || cancelResp.Frame.Pending {
		t.Fatalf("unexpected cancel response: %+v", cancelResp)
	}

	// 5. Exercise all native single ops: hold, resume, insert_between, unlink, update, pause/resume swarm.
	for _, cmd := range []struct {
		transcript string
		wantAction string
	}{
		{"hold auth tests", "task_held"},
		{"resume auth tests", "task_resumed"},
		{"insert security scan between api build and auth tests", "task_inserted"},
		{"unlink ui build from auth tests", "task_unlinked"},
		{"make spec read only", "task_updated"},
		{"add witness verifier to release", "task_updated"},
		{"pause the swarm", "swarm_paused"},
		{"resume the swarm", "swarm_resumed"},
		{"add security audit after api build", "task_created"},
	} {
		var resp voiceFrameResp
		if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/voice-frame", map[string]any{
			"kind":       "say",
			"transcript": cmd.transcript,
		}, &resp); code != http.StatusOK {
			t.Fatalf("%q: status=%d, want 200", cmd.transcript, code)
		}
		if !resp.Applied || resp.Action != cmd.wantAction {
			t.Fatalf("%q: applied=%v action=%q error=%q, want action=%q",
				cmd.transcript, resp.Applied, resp.Action, resp.Error, cmd.wantAction)
		}
	}

	snap, ok := h.Swarms.GetSwarmReadOnly(swarmID)
	if !ok || snap == nil {
		t.Fatalf("GetSwarmReadOnly: swarm not found")
	}
	if _, ok := snap.Tasks["security_scan"]; !ok {
		t.Fatalf("expected security_scan inserted into DAG")
	}
	// auth_tests should now depend on security_scan and NOT ui_build (unlinked) or api_build (spliced).
	var authDeps []string
	for _, d := range snap.Tasks["auth_tests"].PendingDeps {
		authDeps = append(authDeps, d.TaskName)
	}
	if !slices.Contains(authDeps, "security_scan") || slices.Contains(authDeps, "ui_build") || slices.Contains(authDeps, "api_build") {
		t.Fatalf("auth_tests deps=%v, want [security_scan] only", authDeps)
	}
	if !snap.Tasks["spec"].ReadOnly {
		t.Fatalf("expected spec.ReadOnly=true")
	}
	if !slices.Contains(snap.Tasks["release"].RequiredWitnesses, "verifier") {
		t.Fatalf("expected verifier witness on release, got %v", snap.Tasks["release"].RequiredWitnesses)
	}
	if snap.Paused {
		t.Fatalf("expected swarm resumed (paused=false)")
	}

	// 6. Compound multi-op voice batch in ONE verified Fari frame!
	var batchResp voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/voice-frame", map[string]any{
		"kind":       "say",
		"transcript": "skip ui build, add fuzz tests after api build, and make fuzz tests critical",
	}, &batchResp); code != http.StatusOK {
		t.Fatalf("compound batch status=%d, want 200", code)
	}
	if !batchResp.Applied || len(batchResp.BatchResults) != 3 {
		t.Fatalf("expected 3 batch outcomes, got applied=%v results=%+v err=%q", batchResp.Applied, batchResp.BatchResults, batchResp.Error)
	}
	snap, _ = h.Swarms.GetSwarmReadOnly(swarmID)
	if snap.Tasks["ui_build"].Status != swarm.TaskStatusSkipped {
		t.Fatalf("ui_build status=%s, want skipped", snap.Tasks["ui_build"].Status)
	}
	if snap.Tasks["fuzz_tests"] == nil || snap.Tasks["fuzz_tests"].CostTier != "critical" {
		t.Fatalf("expected fuzz_tests created with cost_tier=critical, got %+v", snap.Tasks["fuzz_tests"])
	}

	// 7. Standalone POST /api/swarms/{id}/dag/batch (dry_run preview + live commit).
	var dryResp voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/dag/batch", dagBatchReq{
		DryRun: true,
		Ops: []voicegraph.GraphEdit{
			{Op: "replace", Task: "fuzz_tests", Subtasks: []string{"fuzz_v2"}},
		},
	}, &dryResp); code != http.StatusOK {
		t.Fatalf("dag/batch dry_run status=%d", code)
	}
	if dryResp.Applied || dryResp.Preview == nil || !dryResp.Preview.Valid {
		t.Fatalf("expected dry_run preview valid & unapplied, got %+v", dryResp)
	}
	var commitBatch voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/dag/batch", dagBatchReq{
		Continuation: dryResp.Frame.Continuation,
		Ops: []voicegraph.GraphEdit{
			{Op: "replace", Task: "fuzz_tests", Subtasks: []string{"fuzz_v2"}},
			{Op: "cancel_task", Task: "fuzz_v2", Cascade: true},
		},
	}, &commitBatch); code != http.StatusOK {
		t.Fatalf("dag/batch commit status=%d", code)
	}
	if !commitBatch.Applied || len(commitBatch.BatchResults) != 2 {
		t.Fatalf("dag/batch commit failed: %+v", commitBatch)
	}

	// 8. Audio upload -> mock Ada -> Fari -> DAG hold.
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	fw, err := mw.CreateFormFile("file", "utterance.wav")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fw.Write([]byte("RIFFmockwav"))
	_ = mw.WriteField("kind", "say")
	_ = mw.WriteField("source", "path_b_browser")
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/api/swarms/"+swarmID+"/voice-audio", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if h.Token != "" {
		req.Header.Set("Authorization", "Bearer "+h.Token)
	}
	rec := httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /voice-audio = %d: %s", rec.Code, rec.Body.String())
	}
	var audioResp voiceFrameResp
	if err := json.Unmarshal(rec.Body.Bytes(), &audioResp); err != nil {
		t.Fatalf("decode audioResp: %v", err)
	}
	if audioResp.Applied || !audioResp.ReviewRequired || audioResp.Frame.Edit.Task != "security_audit" {
		t.Fatalf("unexpected audio response: %+v", audioResp)
	}
	var confirmed voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/voice-frame", voiceFrameReq{
		Kind: "end", Continuation: audioResp.Frame.Continuation, Confirm: true,
	}, &confirmed); code != 200 || !confirmed.Applied || confirmed.Action != "task_held" {
		t.Fatalf("confirmation: %d %+v", code, confirmed)
	}
}

type gatedUpload struct {
	io.Reader
	gate func()
	once sync.Once
}

func (g *gatedUpload) Read(b []byte) (int, error) {
	g.once.Do(g.gate)
	return g.Reader.Read(b)
}

func TestVoiceLateTranscriptionCannotCommitAfterCancel(t *testing.T) {
	for _, phase := range []string{"recognition", "audio upload", "frame upload"} {
		t.Run(phase, func(t *testing.T) { testVoiceLateResult(t, phase) })
	}
}
func testVoiceLateResult(t *testing.T, phase string) {
	entered, finish := make(chan struct{}), make(chan struct{})
	ada := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if phase == "recognition" {
			close(entered)
			select {
			case <-finish:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"text":"hold auth tests"}`))
	}))
	defer ada.Close()
	defer func() {
		select {
		case <-finish:
		default:
			close(finish)
		}
	}()
	t.Setenv("ADA_BASE_URL", ada.URL+"/v1")
	t.Setenv("ADA_API_KEY", "test-key")
	h := newServerTestHarness(t, true)
	var seed struct {
		Swarm *swarm.SwarmSnapshot `json:"swarm"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/voice-demo/seed", nil, &seed); code != http.StatusOK {
		t.Fatal(code)
	}
	base := "/api/swarms/" + seed.Swarm.SwarmID
	var draft voicegraph.Continuation
	submit := func(kind string) voiceFrameResp {
		t.Helper()
		var res voiceFrameResp
		if code := h.recJSON(t, http.MethodPost, base+"/voice-frame", voiceFrameReq{Kind: kind, Transcript: "hold auth tests", Continuation: draft}, &res); code != http.StatusOK {
			t.Fatal(code)
		}
		draft = res.Frame.Continuation
		return res
	}
	if res := submit("part"); !res.Frame.Pending {
		t.Fatal("draft not open")
	}
	path, ctype, data := "/voice-audio?"+audioQuery("end", draft), "audio/wav", "RIFFmockwav"
	if phase == "frame upload" {
		raw, _ := json.Marshal(voiceFrameReq{Kind: "end", Transcript: "hold auth tests", Continuation: draft})
		path, ctype, data = "/voice-frame", "application/json", string(raw)
	}
	var body io.Reader = bytes.NewBufferString(data)
	if phase != "recognition" {
		body = &gatedUpload{Reader: body, gate: func() { close(entered); <-finish }}
	}
	req := httptest.NewRequest(http.MethodPost, base+path, body)
	req.Header.Set("Content-Type", ctype)
	if h.Token != "" {
		req.Header.Set("Authorization", "Bearer "+h.Token)
	}
	rec := httptest.NewRecorder()
	returned := make(chan struct{})
	go func() { defer close(returned); h.Handler.ServeHTTP(rec, req) }()
	select {
	case <-entered:
	case <-returned:
		t.Fatalf("early response %d", rec.Code)
	case <-time.After(5 * time.Second):
		t.Fatal("recognizer not invoked")
	}
	cancelled := submit("cancel")
	if cancelled.Frame.Pending || cancelled.Applied {
		t.Fatal("cancel failed")
	}
	close(finish)
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("recognizer did not drain")
	}
	if rec.Code != http.StatusConflict {
		t.Fatalf("late final returned %d: %s", rec.Code, rec.Body.String())
	}
	next := submit("say")
	if next.Frame.Seq != cancelled.Frame.Seq+1 || !next.Applied {
		t.Fatalf("late result consumed or applied a turn: %+v", next)
	}
}

func audioQuery(kind string, draft voicegraph.Continuation) string {
	return url.Values{
		"kind":              {kind},
		"stream_generation": {draft.StreamGeneration},
		"draft_id":          {draft.DraftID},
	}.Encode()
}

func seedVoiceSession(t *testing.T) (*serverTestHarness, string) {
	t.Helper()
	h := newServerTestHarness(t, true)
	var seed struct{ Swarm *swarm.SwarmSnapshot }
	if code := h.recJSON(t, http.MethodPost, "/api/voice-demo/seed", nil, &seed); code != http.StatusOK {
		t.Fatal(code)
	}
	return h, seed.Swarm.SwarmID
}

func TestVoiceDelayedFinalCannotBindAnotherDraft(t *testing.T) {
	h, id := seedVoiceSession(t)
	base := "/api/swarms/" + id
	send := func(kind, words string, draft voicegraph.Continuation, wantStatus int) voicegraph.FrameResult {
		t.Helper()
		var res voiceFrameResp
		code := h.recJSON(t, http.MethodPost, base+"/voice-frame", voiceFrameReq{
			Kind: kind, Transcript: words, Continuation: draft,
		}, &res)
		if code != wantStatus || res.Applied {
			t.Fatalf("%q got status %d, applied=%t, want %d without application", kind, code, res.Applied, wantStatus)
		}
		return res.Frame
	}
	var none voicegraph.Continuation
	a := send("part", "hold auth tests", none, http.StatusOK)
	if !a.Pending || a.DraftID == "" || a.DraftID != a.FrameID || a.StreamGeneration == "" {
		t.Fatalf("missing draft A identity: %+v", a)
	}
	send("cancel", "", a.Continuation, http.StatusOK)
	send("end", "hold auth tests", a.Continuation, http.StatusConflict)
	send("end", "hold auth tests", none, http.StatusConflict)
	b := send("part", "hold ui build", none, http.StatusOK)
	if !b.Pending || b.DraftID == a.DraftID || b.StreamGeneration != a.StreamGeneration {
		t.Fatalf("draft B identity: %+v", b)
	}
	before, _ := h.Swarms.GetSwarmReadOnly(id)
	// The delayed final first reaches HTTP after B is already open.
	for _, kind := range []string{"end", "part", "cancel"} {
		for _, draft := range []voicegraph.Continuation{
			a.Continuation, none, {DraftID: b.DraftID}, {StreamGeneration: b.StreamGeneration},
			{StreamGeneration: "another generation", DraftID: b.DraftID},
		} {
			send(kind, "hold auth tests", draft, http.StatusConflict)
		}
	}
	send("say", "hold auth tests", none, http.StatusConflict)
	send("say", "hold auth tests", b.Continuation, http.StatusConflict)
	send("", "hold auth tests", b.Continuation, http.StatusBadRequest)
	ops := []voicegraph.GraphEdit{{Op: "hold", Task: "auth_tests"}}
	for _, dryRun := range []bool{true, false} {
		got := h.doRec(http.MethodPost, base+"/dag/batch", dagBatchReq{Continuation: a.Continuation, DryRun: dryRun, Ops: ops})
		if got.Code != http.StatusConflict {
			t.Fatalf("delayed batch: %d", got.Code)
		}
	}
	after, _ := h.Swarms.GetSwarmReadOnly(id)
	if before.Tasks["auth_tests"].Status != after.Tasks["auth_tests"].Status || before.Tasks["ui_build"].Status != after.Tasks["ui_build"].Status {
		t.Fatal("stale request changed the graph")
	}
	cancelled := send("cancel", "", b.Continuation, http.StatusOK)
	if cancelled.Seq != b.Seq+1 || cancelled.Kind != "cancel" || cancelled.Pending {
		t.Fatalf("draft B was closed or changed: %+v", cancelled)
	}
}

func TestVoiceReserveBeforeTranscription(t *testing.T) {
	const capacity = 8
	entered, finish := make(chan struct{}, capacity+1), make(chan struct{})
	ada := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		select {
		case <-finish:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"text":"hold auth tests"}`))
		case <-r.Context().Done():
		}
	}))
	defer ada.Close()
	release := sync.OnceFunc(func() { close(finish) })
	defer release()
	t.Setenv("ADA_BASE_URL", ada.URL+"/v1")
	t.Setenv("ADA_API_KEY", "test-key")
	h, id := seedVoiceSession(t)
	base := "/api/swarms/" + id
	var preview voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, base+"/voice-frame", voiceFrameReq{Kind: "part", Transcript: "hold auth tests"}, &preview); code != http.StatusOK {
		t.Fatal(code)
	}
	draft := preview.Frame.Continuation
	results := make(chan int, capacity+1)
	start := func(kind string, expected voicegraph.Continuation) {
		req := httptest.NewRequest(http.MethodPost, base+"/voice-audio?"+audioQuery(kind, expected), bytes.NewBufferString("RIFFmockwav"))
		req.Header.Set("Content-Type", "audio/wav")
		req.Header.Set("X-Sidecar-Token", h.Token)
		go func() {
			rec := httptest.NewRecorder()
			h.Handler.ServeHTTP(rec, req)
			results <- rec.Code
		}()
	}
	wait := func(status int) {
		t.Helper()
		select {
		case code := <-results:
			if code != status {
				t.Fatalf("got HTTP %d, want %d", code, status)
			}
		case <-entered:
			t.Fatalf("started paid work, want HTTP %d", status)
		case <-time.After(5 * time.Second):
			t.Fatal("no response")
		}
	}
	start("end", voicegraph.Continuation{})
	wait(http.StatusConflict)
	for i := 0; i < capacity; i++ {
		start("end", draft)
		select {
		case <-entered:
		case code := <-results:
			t.Fatalf("early response %d", code)
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d transcriptions entered", i)
		}
	}
	start("end", draft)
	wait(http.StatusTooManyRequests)
	var cancelled voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, base+"/voice-frame", voiceFrameReq{Kind: "cancel", Continuation: draft}, &cancelled); code != http.StatusOK || cancelled.Frame.Pending {
		t.Fatalf("cancel while saturated: status=%d %+v", code, cancelled)
	}
	release()
	for i := 0; i < capacity; i++ {
		wait(http.StatusConflict)
	}
	start("say", voicegraph.Continuation{})
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("recognition capacity did not recover")
	}
	wait(http.StatusOK)
}

func TestVoiceBrowserUsesOnlyItsLatestPreview(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node unavailable")
	}
	const script = `
const assert = require('assert').strict;
const src = require('fs').readFileSync('assets/voice.js', 'utf8');
const boot = src.lastIndexOf('  initFariHUD();');
assert(boot > 0);
global.window = {addEventListener() {}};
global.document = {getElementById() {return {value: '', addEventListener() {}}}};
eval(src.slice(0, boot) + "state.swarmId = 'test'; handleVoiceEvent = () => {}; global.send = sendVoiceFrame; })()");
const sent = [];
global.fetch = async (_, req) => {
  const msg = JSON.parse(req.body);
  sent.push([msg.kind, msg.stream_generation, msg.draft_id]);
  await new Promise(resolve => setImmediate(resolve));
  if (msg.transcript === 'reject') return {ok: false, text: async () => 'stale'};
  const frame = msg.kind === 'part' ? {stream_generation: 'mic', draft_id: msg.transcript} : {};
  return {ok: true, json: async () => ({frame})};
};
(async () => {
  await send('part', 'A', 'text_sim');
  const revision = send('part', 'A2', 'text_sim');
  const cancel = send('cancel', '', 'text_sim');
  const next = send('part', 'B', 'text_sim');
  const final = send('end', 'B final', 'text_sim');
  await Promise.all([revision, cancel, next, final]);
  await send('end', 'one-shot', 'text_sim');
  await send('part', 'reject', 'speech_rec', 17);
  await send('end', 'do not commit', 'speech_rec', 17);
  assert.deepEqual(sent, [
    ['part', undefined, undefined], ['part', 'mic', 'A'], ['cancel', 'mic', 'A2'],
    ['part', undefined, undefined], ['end', 'mic', 'B'], ['say', undefined, undefined],
    ['part', undefined, undefined],
  ]);
})().catch(err => {console.error(err); process.exitCode = 1});
`
	if out, err := exec.CommandContext(t.Context(), node, "-e", script).CombinedOutput(); err != nil {
		t.Fatalf("browser continuations: %v\n%s", err, out)
	}
}

func TestVoiceBrowserPushToTalk(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node unavailable")
	}
	if out, err := exec.CommandContext(t.Context(), node, "testdata/voice_ptt.js").CombinedOutput(); err != nil {
		t.Fatalf("browser push-to-talk: %v\n%s", err, out)
	}
}

func TestVoiceBrowserSafety(t *testing.T) {
	h, id := seedVoiceSession(t)
	path := "/api/swarms/" + id + "/voice-frame"
	send := func(kind, transcript string, draft voicegraph.Continuation) voiceFrameResp {
		t.Helper()
		var out voiceFrameResp
		req := voiceFrameReq{Kind: kind, Source: "speech_rec", Transcript: transcript, Continuation: draft, UseAdaLLM: true}
		if code := h.recJSON(t, http.MethodPost, path, req, &out); code != http.StatusOK {
			t.Fatalf("%s: %d %+v", transcript, code, out)
		}
		return out
	}
	none := voicegraph.Continuation{}
	for _, bad := range []string{"Harold release", "How old release", "add security scan after", "hold build", "hold release now please cancel", "replace release with", "split release into", "add new test after build"} {
		pre := send("part", bad, none)
		out := send("end", bad, pre.Frame.Continuation)
		if out.Applied || out.ReviewRequired || out.Frame.Pending || out.Error == "" {
			t.Fatalf("unsafe %q: %+v", bad, out)
		}
	}
	preview := send("part", "hold release", none)
	if out := send("end", "Hold release.", preview.Frame.Continuation); !out.Applied || out.Action != "task_held" {
		t.Fatal(out)
	}
	preview = send("part", "add security scan after", none)
	review := send("end", "add security scan after release", preview.Frame.Continuation)
	if !review.ReviewRequired || review.Applied {
		t.Fatalf("changed target: %+v", review)
	}
	send("cancel", "", review.Frame.Continuation)
	preview = send("part", "skip ui build", none)
	review = send("end", "skip ui build", preview.Frame.Continuation)
	if !review.ReviewRequired || review.Applied || !review.Frame.Pending {
		t.Fatal(review)
	}
	var out voiceFrameResp
	request := voiceFrameReq{Kind: "end", Confirm: true, Continuation: review.Frame.Continuation, Transcript: "cancel release"}
	if code := h.recJSON(t, http.MethodPost, path, request, &out); code != 400 {
		t.Fatalf("substitution returned %d", code)
	}
	request.Transcript = ""
	if code := h.recJSON(t, http.MethodPost, path, request, &out); code != 200 || !out.Applied || out.Action != "task_skipped" || out.Frame.Edit.Task != "ui_build" {
		t.Fatalf("confirmation: %d %+v", code, out)
	}
	if code := h.recJSON(t, http.MethodPost, path, request, &out); code != 409 {
		t.Fatalf("replay returned %d", code)
	}
}
