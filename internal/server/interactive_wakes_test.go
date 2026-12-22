package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/server/wakegen"
)

type bareWakeMockLS struct {
	mu          sync.Mutex
	sent        []lsclient.SendMessageParams
	canceled    []string
	sendErr     error
	modelsCount atomic.Int64
}

func (m *bareWakeMockLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	m.modelsCount.Add(1)
	return []lsclient.ModelInfo{{Label: "test-model", ModelEnum: "m1"}}, nil
}
func (m *bareWakeMockLS) ResolveModel(context.Context, string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Label: "test-model", Enum: "m1"}, nil
}
func (m *bareWakeMockLS) StartCascade(context.Context, lsclient.StartCascadeParams) (string, error) {
	return "c-1", nil
}
func (m *bareWakeMockLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	m.mu.Lock()
	m.sent = append(m.sent, p)
	err := m.sendErr
	m.mu.Unlock()
	return err
}
func (m *bareWakeMockLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}
func (m *bareWakeMockLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (m *bareWakeMockLS) GetCascadeTrajectory(context.Context, string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{}, nil
}
func (m *bareWakeMockLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (m *bareWakeMockLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (m *bareWakeMockLS) CancelCascadeInvocation(_ context.Context, id string, _ bool) error {
	m.mu.Lock()
	m.canceled = append(m.canceled, id)
	m.mu.Unlock()
	return nil
}

type partialDriverTranscriptLS struct {
	*bareWakeMockLS
	closed     atomic.Bool
	closeCount atomic.Int64
}

func (p *partialDriverTranscriptLS) DriverMeta() harness.Meta {
	return harness.Meta{Name: "mock", DisplayName: "Mock"}
}
func (p *partialDriverTranscriptLS) Close() error {
	p.closed.Store(true)
	p.closeCount.Add(1)
	return nil
}
func (p *partialDriverTranscriptLS) GetTranscript(context.Context, string) (*harness.Transcript, error) {
	return &harness.Transcript{ConversationID: "conv-1"}, nil
}

type fullCapWakeMockLS struct {
	*partialDriverTranscriptLS
	invalidated atomic.Bool
	rateHookSet atomic.Bool
	rlMu        sync.Mutex
	onRateLimit func(string, int)
}

func (f *fullCapWakeMockLS) GetTranscriptTail(_ context.Context, cid string, limit int) (*harness.Transcript, error) {
	return &harness.Transcript{ConversationID: cid, Items: make([]harness.TranscriptItem, limit)}, nil
}
func (f *fullCapWakeMockLS) GetCascadeTokenUsage(context.Context, string) (*lsclient.TokenUsage, error) {
	return &lsclient.TokenUsage{InputTokens: 42}, nil
}
func (f *fullCapWakeMockLS) GetCascadeSessionState(context.Context, string) (*lsclient.SessionState, error) {
	return &lsclient.SessionState{StepCount: 3}, nil
}
func (f *fullCapWakeMockLS) GetAllCascadeTrajectoriesFresh(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{"fresh": {CascadeID: "fresh"}}, nil
}
func (f *fullCapWakeMockLS) InvalidateModelsCache() { f.invalidated.Store(true) }
func (f *fullCapWakeMockLS) SetOnRateLimit(fn func(string, int)) {
	f.rlMu.Lock()
	f.onRateLimit = fn
	f.rlMu.Unlock()
	if fn != nil {
		f.rateHookSet.Store(true)
	}
}
func (f *fullCapWakeMockLS) triggerRateLimit(path string, status int) {
	f.rlMu.Lock()
	fn := f.onRateLimit
	f.rlMu.Unlock()
	if fn != nil {
		fn(path, status)
	}
}
func (f *fullCapWakeMockLS) CachedModelStatus() (int, bool) { return 7, true }

func openWakeSSE(t *testing.T, url, token string, extraHdrs map[string]string) (*http.Response, *bufio.Reader) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("NewRequest SSE: %v", err)
	}
	if token != "" {
		req.Header.Set("X-Sidecar-Token", token)
	}
	for k, v := range extraHdrs {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{}).Do(req)
	if err != nil {
		t.Fatalf("Do SSE: %v", err)
	}
	return resp, bufio.NewReader(resp.Body)
}

func readWakeSSELine(t *testing.T, r *bufio.Reader, timeout time.Duration) string {
	t.Helper()
	ch := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		line, err := r.ReadString('\n')
		if err != nil {
			errCh <- err
			return
		}
		ch <- line
	}()
	select {
	case line := <-ch:
		return line
	case err := <-errCh:
		t.Fatalf("SSE read failed: %v", err)
	case <-time.After(timeout):
		t.Fatalf("timed out after %v waiting for SSE line", timeout)
	}
	return ""
}

func readNextWakeSSEEvent(t *testing.T, r *bufio.Reader, timeout time.Duration) (id, event, data string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		line := readWakeSSELine(t, r, time.Until(deadline))
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if event != "" || data != "" {
				return id, event, data
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if v, ok := strings.CutPrefix(line, "id:"); ok {
			id = strings.TrimSpace(v)
		} else if v, ok := strings.CutPrefix(line, "event:"); ok {
			event = strings.TrimSpace(v)
		} else if v, ok := strings.CutPrefix(line, "data:"); ok {
			data = strings.TrimSpace(v)
		}
	}
	t.Fatalf("timed out waiting for complete SSE event")
	return "", "", ""
}

func TestInteractiveWakes_AuthDeliveryAckTimeoutDisconnectAndCancel(t *testing.T) {
	srv := newMCPTestServer(t, true).Srv
	srv.interactiveWakes.pingInterval = 25 * time.Millisecond
	srv.interactiveWakes.ackTimeout = 150 * time.Millisecond
	srv.interactiveWakes.gracePeriod = 250 * time.Millisecond

	base := &fullCapWakeMockLS{partialDriverTranscriptLS: &partialDriverTranscriptLS{bareWakeMockLS: &bareWakeMockLS{}}}
	wrapped := srv.WrapLSWithInteractiveWakes(base)

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	convID := "conv-wake-1"
	wakeURL := ts.URL + "/api/sessions/" + convID + "/wakes"

	// 1. Auth checks: ?token= and Authorization: Bearer must be rejected even if X-Sidecar-Token is also set.
	for _, tc := range []struct {
		name string
		url  string
		hdrs map[string]string
	}{
		{name: "query_token_only", url: wakeURL + "?token=" + srv.cfg.Token},
		{name: "query_token_with_sidecar", url: wakeURL + "?token=" + srv.cfg.Token, hdrs: map[string]string{"X-Sidecar-Token": srv.cfg.Token}},
		{name: "bearer_only", url: wakeURL, hdrs: map[string]string{"Authorization": "Bearer " + srv.cfg.Token}},
		{name: "bearer_with_sidecar", url: wakeURL, hdrs: map[string]string{"X-Sidecar-Token": srv.cfg.Token, "Authorization": "Bearer " + srv.cfg.Token}},
		{name: "exec_hdr_with_sidecar", url: wakeURL, hdrs: map[string]string{"X-Sidecar-Token": srv.cfg.Token, "X-Nectere-Exec-Token": "exec_bad"}},
	} {
		req, _ := http.NewRequest(http.MethodGet, tc.url, nil)
		for k, v := range tc.hdrs {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s request: %v", tc.name, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s status=%d, want 401", tc.name, resp.StatusCode)
		}
	}

	// Ack endpoint must also enforce sidecar-header-only auth.
	ackReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/sessions/"+convID+"/wakes/wk-none/ack?token="+srv.cfg.Token, nil)
	ackReq.Header.Set("X-Sidecar-Token", srv.cfg.Token)
	ackResp, err := http.DefaultClient.Do(ackReq)
	if err != nil {
		t.Fatalf("ack query token check: %v", err)
	}
	ackResp.Body.Close()
	if ackResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("ack with ?token= status=%d, want 401", ackResp.StatusCode)
	}

	// 2. Without subscriber, SendUserCascadeMessage falls through to base.
	if err := wrapped.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
		CascadeID:       convID,
		Prompt:          "headless prompt",
		ClientMessageID: "cmsg-headless-1",
	}); err != nil {
		t.Fatalf("headless fallback SendUserCascadeMessage: %v", err)
	}
	if got := len(base.sent); got != 1 {
		t.Fatalf("expected 1 headless fallback call, got %d", got)
	}

	// 3. Connect SSE subscriber, verify ping, deliver wake & ack.
	resp, reader := openWakeSSE(t, wakeURL, srv.cfg.Token, nil)
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		t.Fatalf("SSE connect status=%d, want 200", resp.StatusCode)
	}

	// Confirm initial comment and ping comment arrive within pingInterval*3.
	firstLine := readWakeSSELine(t, reader, time.Second)
	if !strings.HasPrefix(firstLine, ": connected") {
		resp.Body.Close()
		t.Fatalf("expected : connected first line, got %q", firstLine)
	}
	sawPing := false
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		line := readWakeSSELine(t, reader, time.Until(deadline))
		if strings.HasPrefix(line, ": ping") {
			sawPing = true
			break
		}
	}
	if !sawPing {
		resp.Body.Close()
		t.Fatal("did not observe : ping keepalive on SSE stream")
	}

	// Trigger wrapped SendUserCascadeMessage -> intercepts and waits for ack.
	wakeErrCh := make(chan error, 1)
	go func() {
		wakeErrCh <- wrapped.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
			CascadeID:       convID,
			Prompt:          "hello interactive tui",
			ClientMessageID: "cmsg-1",
		})
	}()

	_, evName, rawData := readNextWakeSSEEvent(t, reader, time.Second)
	if evName != "wake" {
		resp.Body.Close()
		t.Fatalf("event=%q, want wake (data=%s)", evName, rawData)
	}
	var wakeEv interactiveWakeEvent
	if err := json.Unmarshal([]byte(rawData), &wakeEv); err != nil {
		resp.Body.Close()
		t.Fatalf("unmarshal wake event: %v", err)
	}
	if wakeEv.ConvID != convID || wakeEv.ClientMessageID != "cmsg-1" || wakeEv.Prompt != "hello interactive tui" {
		resp.Body.Close()
		t.Fatalf("unexpected wake event: %+v", wakeEv)
	}

	// Acknowledge via POST /api/sessions/{conv_id}/wakes/{id}/ack.
	postReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/sessions/"+convID+"/wakes/"+wakeEv.ID+"/ack", nil)
	postReq.Header.Set("X-Sidecar-Token", srv.cfg.Token)
	postResp, err := http.DefaultClient.Do(postReq)
	if err != nil {
		resp.Body.Close()
		t.Fatalf("POST ack: %v", err)
	}
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusOK {
		resp.Body.Close()
		t.Fatalf("POST ack status=%d, want 200", postResp.StatusCode)
	}
	if err := <-wakeErrCh; err != nil {
		resp.Body.Close()
		t.Fatalf("SendUserCascadeMessage returned error after ack: %v", err)
	}
	if len(base.sent) != 1 {
		resp.Body.Close()
		t.Fatalf("base headless LS was called during interactive wake! len(sent)=%d", len(base.sent))
	}

	// Duplicate ClientMessageID after ack must immediately return nil without duplicate SSE wake.
	if err := wrapped.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
		CascadeID:       convID,
		Prompt:          "hello interactive tui",
		ClientMessageID: "cmsg-1",
	}); err != nil {
		resp.Body.Close()
		t.Fatalf("deduped ClientMessageID returned error: %v", err)
	}

	// 4. Ack timeout must return (true, err) and NOT spawn base headless claude -p.
	intercepted, err := srv.DeliverWake(context.Background(), lsclient.SendMessageParams{
		CascadeID:       convID,
		Prompt:          "unacked timeout wake",
		ClientMessageID: "cmsg-timeout",
	})
	if !intercepted || !errors.Is(err, context.DeadlineExceeded) {
		resp.Body.Close()
		t.Fatalf("DeliverWake timeout got (%v, %v), want (true, DeadlineExceeded)", intercepted, err)
	}
	// Drain the wake event from reader before cancel test.
	_, evName, _ = readNextWakeSSEEvent(t, reader, time.Second)
	if evName != "wake" {
		resp.Body.Close()
		t.Fatalf("expected timeout wake frame, got %q", evName)
	}

	// 5. DeliverCancel emits event: cancel when active, and falls through to base when inactive.
	if err := wrapped.CancelCascadeInvocation(context.Background(), convID, true); err != nil {
		resp.Body.Close()
		t.Fatalf("CancelCascadeInvocation failed: %v", err)
	}
	_, cancelEvName, cancelData := readNextWakeSSEEvent(t, reader, time.Second)
	if cancelEvName != "cancel" {
		resp.Body.Close()
		t.Fatalf("cancel event=%q, want cancel (data=%s)", cancelEvName, cancelData)
	}
	if len(base.canceled) != 0 {
		resp.Body.Close()
		t.Fatalf("base CancelCascadeInvocation should not run while interactive active")
	}

	// 6. Subscriber disconnect mid-wait must return (true, err) promptly without calling base.
	midErrCh := make(chan error, 1)
	go func() {
		midErrCh <- wrapped.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
			CascadeID:       convID,
			Prompt:          "disconnect mid-wait",
			ClientMessageID: "cmsg-disconnect",
		})
	}()
	_, midEvName, _ := readNextWakeSSEEvent(t, reader, time.Second)
	if midEvName != "wake" {
		resp.Body.Close()
		t.Fatalf("mid-wait event=%q, want wake", midEvName)
	}
	resp.Body.Close()
	if err := <-midErrCh; err == nil {
		t.Fatal("expected error when subscriber disconnects before ack")
	}
	if len(base.sent) != 1 {
		t.Fatalf("base headless LS must NOT be spawned on interactive disconnect! len(sent)=%d", len(base.sent))
	}

	// 7. During 10s disconnect grace, DeliverWake intercepts and Last-Event-ID replay delivers missed wake on reconnect.
	graceErrCh := make(chan error, 1)
	srv.interactiveWakes.ackTimeout = 500 * time.Millisecond
	go func() {
		graceErrCh <- wrapped.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
			CascadeID:       convID,
			Prompt:          "queued during grace",
			ClientMessageID: "cmsg-grace",
		})
	}()
	// Wait briefly until wake is queued in ring during grace, then reconnect with Last-Event-ID=1.
	time.Sleep(40 * time.Millisecond)
	resp2, reader2 := openWakeSSE(t, wakeURL, srv.cfg.Token, map[string]string{"Last-Event-ID": "1"})
	defer resp2.Body.Close()

	var replayedWake interactiveWakeEvent
	for {
		_, eName, eData := readNextWakeSSEEvent(t, reader2, time.Second)
		if eName == "wake" {
			var candidate interactiveWakeEvent
			_ = json.Unmarshal([]byte(eData), &candidate)
			if candidate.ClientMessageID == "cmsg-grace" {
				replayedWake = candidate
				break
			}
		}
	}
	ackGraceReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/sessions/"+convID+"/wakes/"+replayedWake.ID+"/ack", nil)
	ackGraceReq.Header.Set("X-Sidecar-Token", srv.cfg.Token)
	ackGraceResp, err := http.DefaultClient.Do(ackGraceReq)
	if err != nil {
		t.Fatalf("ack replayed grace wake: %v", err)
	}
	ackGraceResp.Body.Close()
	if err := <-graceErrCh; err != nil {
		t.Fatalf("grace wake failed after reconnect ack: %v", err)
	}
	resp2.Body.Close()

	// 8. After grace period expires with 0 subscribers, headless fallback resumes cleanly.
	time.Sleep(350 * time.Millisecond)
	if err := wrapped.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
		CascadeID:       convID,
		Prompt:          "after grace headless",
		ClientMessageID: "cmsg-post-grace",
	}); err != nil {
		t.Fatalf("post-grace SendUserCascadeMessage: %v", err)
	}
	if len(base.sent) != 2 {
		t.Fatalf("expected headless fallback after grace expiry, len(sent)=%d", len(base.sent))
	}
	if err := wrapped.CancelCascadeInvocation(context.Background(), convID, false); err != nil {
		t.Fatalf("post-grace CancelCascadeInvocation: %v", err)
	}
	if len(base.canceled) != 1 {
		t.Fatalf("expected base CancelCascadeInvocation after grace expiry, got %d", len(base.canceled))
	}
}

func TestInteractiveWakes_RingBufferCap64(t *testing.T) {
	srv := newMCPTestServer(t, true).Srv
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	convID := "conv-ring-64"
	wakeURL := ts.URL + "/api/sessions/" + convID + "/wakes"
	resp, reader := openWakeSSE(t, wakeURL, srv.cfg.Token, nil)
	defer resp.Body.Close()
	_ = readWakeSSELine(t, reader, time.Second)

	// Emit 70 cancel events to fill >64 items into the bounded ring buffer.
	for i := 0; i < 70; i++ {
		intercepted, err := srv.DeliverCancel(context.Background(), convID, false)
		if !intercepted || err != nil {
			t.Fatalf("DeliverCancel %d: intercepted=%v err=%v", i, intercepted, err)
		}
	}
	resp.Body.Close()

	// Reconnect requesting replay from Last-Event-ID: 0 -> only latest 64 (seq 7..70) remain.
	resp2, reader2 := openWakeSSE(t, wakeURL, srv.cfg.Token, map[string]string{"Last-Event-ID": "0"})
	defer resp2.Body.Close()
	_ = readWakeSSELine(t, reader2, time.Second)

	var gotSeqs []uint64
	for i := 0; i < 64; i++ {
		_, evName, data := readNextWakeSSEEvent(t, reader2, time.Second)
		if evName != "cancel" {
			t.Fatalf("expected cancel event, got %q", evName)
		}
		var ce interactiveCancelEvent
		if err := json.Unmarshal([]byte(data), &ce); err != nil {
			t.Fatalf("unmarshal cancel event: %v", err)
		}
		gotSeqs = append(gotSeqs, ce.Seq)
	}
	if len(gotSeqs) != 64 || gotSeqs[0] != 7 || gotSeqs[63] != 70 {
		t.Fatalf("unexpected ring buffer seqs len=%d first=%d last=%d, want len=64 first=7 last=70",
			len(gotSeqs), gotSeqs[0], gotSeqs[len(gotSeqs)-1])
	}
}

func TestInteractiveWakesContextCompactCapability(t *testing.T) {
	hub := NewInteractiveWakeHub()
	defer hub.Close()
	if lsclient.SupportsContextCompact(hub.WrapLS(&bareWakeMockLS{}), "plain") {
		t.Fatal("plain driver cannot compact")
	}
	ls := hub.WrapLS(lsclient.New("http://localhost", "test"))
	if !lsclient.SupportsContextCompact(ls, "worker") {
		t.Fatal("native driver must retain compaction support")
	}
	_, _, ok := hub.subscribe("worker", 0, false)
	if !ok || lsclient.SupportsContextCompact(ls, "worker") || !lsclient.SupportsContextCompact(ls, "other") {
		t.Fatal("only the intercepted conversation should lose native compaction support")
	}
	err := ls.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{CascadeID: "worker", Compact: true})
	if !errors.Is(err, harness.ErrUnsupported) {
		t.Fatalf("wake stream must reject native compaction, got %v", err)
	}
}

func TestWrapLSWithInteractiveWakes_PreservesOptionalInterfaces(t *testing.T) {
	srv := newMCPTestServer(t, true).Srv

	if srv.WrapLSWithInteractiveWakes(nil) != nil {
		t.Fatal("nil base must return nil")
	}

	// 1. Bare lsclient.API exposes NO optional interfaces.
	bare := &bareWakeMockLS{}
	wBare := srv.WrapLSWithInteractiveWakes(bare)
	if _, ok := wBare.(harness.Driver); ok {
		t.Fatal("bare wrapper must not claim harness.Driver")
	}
	if _, ok := wBare.(harness.TranscriptProvider); ok {
		t.Fatal("bare wrapper must not claim harness.TranscriptProvider")
	}
	if _, ok := wBare.(lsclient.TokenUsageProvider); ok {
		t.Fatal("bare wrapper must not claim lsclient.TokenUsageProvider")
	}

	// 2. Partial subset (Driver + TranscriptProvider WITHOUT TailTranscriptProvider or lsclient optionals).
	partial := &partialDriverTranscriptLS{bareWakeMockLS: &bareWakeMockLS{}}
	wPartial := srv.WrapLSWithInteractiveWakes(partial)
	drv, ok := wPartial.(harness.Driver)
	if !ok {
		t.Fatal("partial wrapper must implement harness.Driver")
	}
	if drv.DriverMeta().Name != "mock" {
		t.Fatalf("unexpected DriverMeta: %+v", drv.DriverMeta())
	}
	if _, ok := wPartial.(harness.TranscriptProvider); !ok {
		t.Fatal("partial wrapper must implement harness.TranscriptProvider")
	}
	if _, ok := wPartial.(harness.TailTranscriptProvider); ok {
		t.Fatal("partial wrapper must NOT implement TailTranscriptProvider")
	}
	if _, ok := wPartial.(lsclient.ModelStatusProvider); ok {
		t.Fatal("partial wrapper must NOT implement ModelStatusProvider")
	}

	// 3. Full capability set must preserve EVERY optional interface and delegate properly.
	full := &fullCapWakeMockLS{partialDriverTranscriptLS: &partialDriverTranscriptLS{bareWakeMockLS: &bareWakeMockLS{}}}
	wFull := srv.WrapLSWithInteractiveWakes(full)

	if _, ok := wFull.(harness.Driver); !ok {
		t.Fatal("missing harness.Driver")
	}
	if _, ok := wFull.(harness.TranscriptProvider); !ok {
		t.Fatal("missing harness.TranscriptProvider")
	}
	ttp, ok := wFull.(harness.TailTranscriptProvider)
	if !ok {
		t.Fatal("missing harness.TailTranscriptProvider")
	}
	if tr, err := ttp.GetTranscriptTail(context.Background(), "cid-9", 15); err != nil || len(tr.Items) != 15 {
		t.Fatalf("GetTranscriptTail unexpected: tr=%+v err=%v", tr, err)
	}
	tup, ok := wFull.(lsclient.TokenUsageProvider)
	if !ok {
		t.Fatal("missing lsclient.TokenUsageProvider")
	}
	if tu, err := tup.GetCascadeTokenUsage(context.Background(), "cid-9"); err != nil || tu.InputTokens != 42 {
		t.Fatalf("GetCascadeTokenUsage unexpected: tu=%+v err=%v", tu, err)
	}
	ssp, ok := wFull.(lsclient.SessionStateProvider)
	if !ok {
		t.Fatal("missing lsclient.SessionStateProvider")
	}
	if st, err := ssp.GetCascadeSessionState(context.Background(), "cid-9"); err != nil || st.StepCount != 3 {
		t.Fatalf("GetCascadeSessionState unexpected: st=%+v err=%v", st, err)
	}
	ftp, ok := wFull.(lsclient.FreshTrajectoriesProvider)
	if !ok {
		t.Fatal("missing lsclient.FreshTrajectoriesProvider")
	}
	if trs, err := ftp.GetAllCascadeTrajectoriesFresh(context.Background()); err != nil || len(trs) != 1 {
		t.Fatalf("GetAllCascadeTrajectoriesFresh unexpected: trs=%+v err=%v", trs, err)
	}
	mci, ok := wFull.(lsclient.ModelsCacheInvalidator)
	if !ok {
		t.Fatal("missing lsclient.ModelsCacheInvalidator")
	}
	mci.InvalidateModelsCache()
	if !full.invalidated.Load() {
		t.Fatal("InvalidateModelsCache did not delegate to base")
	}
	rlh, ok := wFull.(lsclient.RateLimitHookSetter)
	if !ok {
		t.Fatal("missing lsclient.RateLimitHookSetter")
	}
	rlh.SetOnRateLimit(func(string, int) {})
	if !full.rateHookSet.Load() {
		t.Fatal("SetOnRateLimit did not delegate to base")
	}
	msp, ok := wFull.(lsclient.ModelStatusProvider)
	if !ok {
		t.Fatal("missing lsclient.ModelStatusProvider")
	}
	if cnt, conn := msp.CachedModelStatus(); cnt != 7 || !conn {
		t.Fatalf("CachedModelStatus got (%d, %v), want (7, true)", cnt, conn)
	}
}

type wakeDriverTokenMock struct{ *bareWakeMockLS }

func (m *wakeDriverTokenMock) DriverMeta() harness.Meta { return harness.Meta{Name: "dt"} }
func (m *wakeDriverTokenMock) Close() error             { return nil }
func (m *wakeDriverTokenMock) GetCascadeTokenUsage(context.Context, string) (*lsclient.TokenUsage, error) {
	return &lsclient.TokenUsage{OutputTokens: 17}, nil
}

type wakeDriverModelStatusMock struct{ *bareWakeMockLS }

func (m *wakeDriverModelStatusMock) DriverMeta() harness.Meta { return harness.Meta{Name: "dms"} }
func (m *wakeDriverModelStatusMock) Close() error             { return nil }
func (m *wakeDriverModelStatusMock) CachedModelStatus() (int, bool) {
	return 3, true
}

type wakeTranscriptSessionMock struct{ *bareWakeMockLS }

func (m *wakeTranscriptSessionMock) GetTranscript(context.Context, string) (*harness.Transcript, error) {
	return &harness.Transcript{ConversationID: "ts"}, nil
}
func (m *wakeTranscriptSessionMock) GetCascadeSessionState(context.Context, string) (*lsclient.SessionState, error) {
	return &lsclient.SessionState{StepCount: 9}, nil
}

func assertWakeCapsExact(t *testing.T, name string, base, wrapped lsclient.API) {
	t.Helper()
	check := func(iface string, want, got bool) {
		t.Helper()
		if want != got {
			t.Fatalf("%s: %s implemented=%v, want %v", name, iface, got, want)
		}
	}
	_, wDrv := base.(harness.Driver)
	_, gDrv := wrapped.(harness.Driver)
	check("harness.Driver", wDrv, gDrv)

	_, wTP := base.(harness.TranscriptProvider)
	_, gTP := wrapped.(harness.TranscriptProvider)
	check("harness.TranscriptProvider", wTP, gTP)

	_, wTTP := base.(harness.TailTranscriptProvider)
	_, gTTP := wrapped.(harness.TailTranscriptProvider)
	check("harness.TailTranscriptProvider", wTTP, gTTP)

	_, wTUP := base.(lsclient.TokenUsageProvider)
	_, gTUP := wrapped.(lsclient.TokenUsageProvider)
	check("lsclient.TokenUsageProvider", wTUP, gTUP)

	_, wSSP := base.(lsclient.SessionStateProvider)
	_, gSSP := wrapped.(lsclient.SessionStateProvider)
	check("lsclient.SessionStateProvider", wSSP, gSSP)

	_, wFTP := base.(lsclient.FreshTrajectoriesProvider)
	_, gFTP := wrapped.(lsclient.FreshTrajectoriesProvider)
	check("lsclient.FreshTrajectoriesProvider", wFTP, gFTP)

	_, wMCI := base.(lsclient.ModelsCacheInvalidator)
	_, gMCI := wrapped.(lsclient.ModelsCacheInvalidator)
	check("lsclient.ModelsCacheInvalidator", wMCI, gMCI)

	_, wRLH := base.(lsclient.RateLimitHookSetter)
	_, gRLH := wrapped.(lsclient.RateLimitHookSetter)
	check("lsclient.RateLimitHookSetter", wRLH, gRLH)

	_, wMSP := base.(lsclient.ModelStatusProvider)
	_, gMSP := wrapped.(lsclient.ModelStatusProvider)
	check("lsclient.ModelStatusProvider", wMSP, gMSP)
}

func TestWrapLSWithInteractiveWakes_ExactArbitrarySubsets(t *testing.T) {
	srv := newMCPTestServer(t, true).Srv
	bare := &bareWakeMockLS{}
	cases := []struct {
		name string
		base lsclient.API
	}{
		{"bare", bare},
		{"driver_plus_token_usage", &wakeDriverTokenMock{bare}},
		{"driver_plus_model_status", &wakeDriverModelStatusMock{bare}},
		{"transcript_plus_session_state", &wakeTranscriptSessionMock{bare}},
		{"partial_driver_transcript", &partialDriverTranscriptLS{bareWakeMockLS: bare}},
		{"full", &fullCapWakeMockLS{partialDriverTranscriptLS: &partialDriverTranscriptLS{bareWakeMockLS: bare}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wrapped := srv.WrapLSWithInteractiveWakes(tc.base)
			assertWakeCapsExact(t, tc.name, tc.base, wrapped)
			// Calling WrapLSWithInteractiveWakes again with same hub must be a no-op.
			if again := srv.WrapLSWithInteractiveWakes(wrapped); again != wrapped {
				t.Fatalf("%s: expected idempotent wrap", tc.name)
			}
		})
	}
}

func capBitMask(api lsclient.API) uint16 {
	var mask uint16
	if _, ok := api.(harness.Driver); ok {
		mask |= 1 << 0
	}
	if _, ok := api.(harness.TranscriptProvider); ok {
		mask |= 1 << 1
	}
	if _, ok := api.(harness.TailTranscriptProvider); ok {
		mask |= 1 << 2
	}
	if _, ok := api.(lsclient.TokenUsageProvider); ok {
		mask |= 1 << 3
	}
	if _, ok := api.(lsclient.SessionStateProvider); ok {
		mask |= 1 << 4
	}
	if _, ok := api.(lsclient.FreshTrajectoriesProvider); ok {
		mask |= 1 << 5
	}
	if _, ok := api.(lsclient.ModelsCacheInvalidator); ok {
		mask |= 1 << 6
	}
	if _, ok := api.(lsclient.RateLimitHookSetter); ok {
		mask |= 1 << 7
	}
	if _, ok := api.(lsclient.ModelStatusProvider); ok {
		mask |= 1 << 8
	}
	return mask
}

func assertDelegationForMask(t *testing.T, label string, wrapped lsclient.API, mask uint16, full *fullCapWakeMockLS) {
	t.Helper()
	ctx := context.Background()
	if mask&(1<<0) != 0 {
		drv, ok := wrapped.(harness.Driver)
		if !ok || drv.DriverMeta().Name != "mock" {
			t.Fatalf("%s mask=%d: Driver delegation failed (ok=%v)", label, mask, ok)
		}
	}
	if mask&(1<<1) != 0 {
		tp, ok := wrapped.(harness.TranscriptProvider)
		if !ok {
			t.Fatalf("%s mask=%d: missing TranscriptProvider", label, mask)
		}
		if tr, err := tp.GetTranscript(ctx, "cid"); err != nil || tr == nil || tr.ConversationID != "conv-1" {
			t.Fatalf("%s mask=%d: GetTranscript got (%+v, %v)", label, mask, tr, err)
		}
	}
	if mask&(1<<2) != 0 {
		ttp, ok := wrapped.(harness.TailTranscriptProvider)
		if !ok {
			t.Fatalf("%s mask=%d: missing TailTranscriptProvider", label, mask)
		}
		if tr, err := ttp.GetTranscriptTail(ctx, "cid-tail", 4); err != nil || tr == nil || len(tr.Items) != 4 {
			t.Fatalf("%s mask=%d: GetTranscriptTail got (%+v, %v)", label, mask, tr, err)
		}
	}
	if mask&(1<<3) != 0 {
		tup, ok := wrapped.(lsclient.TokenUsageProvider)
		if !ok {
			t.Fatalf("%s mask=%d: missing TokenUsageProvider", label, mask)
		}
		if tu, err := tup.GetCascadeTokenUsage(ctx, "cid"); err != nil || tu == nil || tu.InputTokens != 42 {
			t.Fatalf("%s mask=%d: GetCascadeTokenUsage got (%+v, %v)", label, mask, tu, err)
		}
	}
	if mask&(1<<4) != 0 {
		ssp, ok := wrapped.(lsclient.SessionStateProvider)
		if !ok {
			t.Fatalf("%s mask=%d: missing SessionStateProvider", label, mask)
		}
		if st, err := ssp.GetCascadeSessionState(ctx, "cid"); err != nil || st == nil || st.StepCount != 3 {
			t.Fatalf("%s mask=%d: GetCascadeSessionState got (%+v, %v)", label, mask, st, err)
		}
	}
	if mask&(1<<5) != 0 {
		ftp, ok := wrapped.(lsclient.FreshTrajectoriesProvider)
		if !ok {
			t.Fatalf("%s mask=%d: missing FreshTrajectoriesProvider", label, mask)
		}
		if trs, err := ftp.GetAllCascadeTrajectoriesFresh(ctx); err != nil || len(trs) != 1 {
			t.Fatalf("%s mask=%d: GetAllCascadeTrajectoriesFresh got (%+v, %v)", label, mask, trs, err)
		}
	}
	if mask&(1<<6) != 0 {
		mci, ok := wrapped.(lsclient.ModelsCacheInvalidator)
		if !ok {
			t.Fatalf("%s mask=%d: missing ModelsCacheInvalidator", label, mask)
		}
		full.invalidated.Store(false)
		mci.InvalidateModelsCache()
		if !full.invalidated.Load() {
			t.Fatalf("%s mask=%d: InvalidateModelsCache did not delegate", label, mask)
		}
	}
	if mask&(1<<7) != 0 {
		rlh, ok := wrapped.(lsclient.RateLimitHookSetter)
		if !ok {
			t.Fatalf("%s mask=%d: missing RateLimitHookSetter", label, mask)
		}
		var gotPath string
		var gotStatus int
		rlh.SetOnRateLimit(func(path string, status int) {
			gotPath = path
			gotStatus = status
		})
		full.triggerRateLimit("/v1/rate", http.StatusTooManyRequests)
		if gotPath != "/v1/rate" || gotStatus != http.StatusTooManyRequests {
			t.Fatalf("%s mask=%d: SetOnRateLimit callback got (%q, %d)", label, mask, gotPath, gotStatus)
		}
	}
	if mask&(1<<8) != 0 {
		msp, ok := wrapped.(lsclient.ModelStatusProvider)
		if !ok {
			t.Fatalf("%s mask=%d: missing ModelStatusProvider", label, mask)
		}
		if cnt, conn := msp.CachedModelStatus(); cnt != 7 || !conn {
			t.Fatalf("%s mask=%d: CachedModelStatus got (%d, %v)", label, mask, cnt, conn)
		}
	}
}

func TestInteractiveWakesGen_UpToDate(t *testing.T) {
	raw, err := os.ReadFile("interactive_wakes_gen.go")
	if err != nil {
		t.Fatalf("read interactive_wakes_gen.go: %v", err)
	}
	if err := wakegen.Check(raw); err != nil {
		t.Fatal(err)
	}
}

func TestWrapLSWithInteractiveWakes_All512SubsetsParity(t *testing.T) {
	if len(wakeCapBuilders) != wakegen.SubsetCount() {
		t.Fatalf("len(wakeCapBuilders)=%d, want %d", len(wakeCapBuilders), wakegen.SubsetCount())
	}

	full := &fullCapWakeMockLS{partialDriverTranscriptLS: &partialDriverTranscriptLS{bareWakeMockLS: &bareWakeMockLS{}}}
	fullCaps := wakeCaps{
		drv: full,
		tp:  full,
		ttp: full,
		tup: full,
		ssp: full,
		ftp: full,
		mci: full,
		rlh: full,
		msp: full,
	}
	hub1 := NewInteractiveWakeHub()
	hub2 := NewInteractiveWakeHub()
	defer hub1.Close()
	defer hub2.Close()

	for mask := uint16(0); mask < uint16(wakegen.SubsetCount()); mask++ {
		built := wakeCapBuilders[mask](&interactiveWakeCore{hub: hub1, base: full}, fullCaps)
		if got := capBitMask(built); got != mask {
			t.Fatalf("wakeCapBuilders[%d]: capBitMask=%#03x, want %#03x", mask, got, mask)
		}
		assertDelegationForMask(t, "built", built, mask, full)

		// Round-trip every subset through composeInteractiveWakeWrapper on a second hub.
		rewrapped := hub2.WrapLS(built)
		if got := capBitMask(rewrapped); got != mask {
			t.Fatalf("hub2.WrapLS(mask=%d): capBitMask=%#03x, want %#03x", mask, got, mask)
		}
		if again := hub2.WrapLS(rewrapped); again != rewrapped {
			t.Fatalf("hub2.WrapLS(mask=%d): expected idempotent same-hub wrap", mask)
		}
		assertDelegationForMask(t, "rewrapped", rewrapped, mask, full)
	}
}

type singleDriverMock struct{ *bareWakeMockLS }

func (singleDriverMock) DriverMeta() harness.Meta { return harness.Meta{Name: "single-drv"} }
func (singleDriverMock) Close() error             { return nil }

type singleTranscriptMock struct{ *bareWakeMockLS }

func (singleTranscriptMock) GetTranscript(context.Context, string) (*harness.Transcript, error) {
	return &harness.Transcript{ConversationID: "single-tp"}, nil
}

type singleTailTranscriptMock struct{ *bareWakeMockLS }

func (singleTailTranscriptMock) GetTranscriptTail(context.Context, string, int) (*harness.Transcript, error) {
	return &harness.Transcript{ConversationID: "single-ttp"}, nil
}

type singleTokenUsageMock struct{ *bareWakeMockLS }

func (singleTokenUsageMock) GetCascadeTokenUsage(context.Context, string) (*lsclient.TokenUsage, error) {
	return &lsclient.TokenUsage{InputTokens: 1}, nil
}

type singleSessionStateMock struct{ *bareWakeMockLS }

func (singleSessionStateMock) GetCascadeSessionState(context.Context, string) (*lsclient.SessionState, error) {
	return &lsclient.SessionState{StepCount: 1}, nil
}

type singleFreshTrajectoriesMock struct{ *bareWakeMockLS }

func (singleFreshTrajectoriesMock) GetAllCascadeTrajectoriesFresh(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}

type singleModelsInvalidatorMock struct{ *bareWakeMockLS }

func (singleModelsInvalidatorMock) InvalidateModelsCache() {}

type singleRateLimitMock struct{ *bareWakeMockLS }

func (singleRateLimitMock) SetOnRateLimit(func(string, int)) {}

type singleModelStatusMock struct{ *bareWakeMockLS }

func (singleModelStatusMock) CachedModelStatus() (int, bool) { return 1, true }

func TestWrapLSWithInteractiveWakes_SingleCapabilityBases(t *testing.T) {
	hub := NewInteractiveWakeHub()
	defer hub.Close()

	bare := &bareWakeMockLS{}
	cases := []struct {
		name string
		bit  uint
		base lsclient.API
	}{
		{"driver", 0, singleDriverMock{bare}},
		{"transcript", 1, singleTranscriptMock{bare}},
		{"tail_transcript", 2, singleTailTranscriptMock{bare}},
		{"token_usage", 3, singleTokenUsageMock{bare}},
		{"session_state", 4, singleSessionStateMock{bare}},
		{"fresh_trajectories", 5, singleFreshTrajectoriesMock{bare}},
		{"models_invalidator", 6, singleModelsInvalidatorMock{bare}},
		{"rate_limit_hook", 7, singleRateLimitMock{bare}},
		{"model_status", 8, singleModelStatusMock{bare}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wrapped := hub.WrapLS(tc.base)
			wantMask := uint16(1 << tc.bit)
			if got := capBitMask(wrapped); got != wantMask {
				t.Fatalf("%s: capBitMask=%#03x, want %#03x", tc.name, got, wantMask)
			}
			assertWakeCapsExact(t, tc.name, tc.base, wrapped)
		})
	}
}

func TestInteractiveWakes_InjectedHubServerShutdownAndDoubleWrap(t *testing.T) {
	hub := NewInteractiveWakeHub()
	hub.pingInterval = 25 * time.Millisecond
	hub.ackTimeout = 200 * time.Millisecond
	hub.gracePeriod = 150 * time.Millisecond

	base := &fullCapWakeMockLS{partialDriverTranscriptLS: &partialDriverTranscriptLS{bareWakeMockLS: &bareWakeMockLS{}}}
	if hub.WrapLS(nil) != nil {
		t.Fatal("hub.WrapLS(nil) must return nil")
	}
	if (*InteractiveWakeHub)(nil).WrapLS(base) != base {
		t.Fatal("nil hub WrapLS must return base unchanged")
	}

	wrapped := hub.WrapLS(base)
	srv := New(Config{
		PluginRoot:       t.TempDir(),
		DataDir:          t.TempDir(),
		Token:            "tok-injected-hub",
		LS:               wrapped,
		InteractiveWakes: hub,
	})
	defer srv.Close()

	if again := srv.WrapLSWithInteractiveWakes(wrapped); again != wrapped {
		t.Fatal("server with injected hub must treat pre-wrapped client as idempotent")
	}

	// Rate-limit callback fires through the wake wrapper with exact arguments.
	var rlPath string
	var rlStatus int
	wrapped.(lsclient.RateLimitHookSetter).SetOnRateLimit(func(path string, status int) {
		rlPath = path
		rlStatus = status
	})
	base.triggerRateLimit("/api/models", http.StatusTooManyRequests)
	if rlPath != "/api/models" || rlStatus != http.StatusTooManyRequests {
		t.Fatalf("rate-limit callback got (%q, %d), want (/api/models, 429)", rlPath, rlStatus)
	}

	// Missing TailTranscriptProvider stays absent so callers cleanly fall back to TranscriptProvider.
	partial := &partialDriverTranscriptLS{bareWakeMockLS: &bareWakeMockLS{}}
	wPartial := hub.WrapLS(partial)
	if _, hasTail := wPartial.(harness.TailTranscriptProvider); hasTail {
		t.Fatal("partial wrapper must not fabricate TailTranscriptProvider")
	}
	tp, hasTP := wPartial.(harness.TranscriptProvider)
	if !hasTP {
		t.Fatal("partial wrapper must retain TranscriptProvider for tail fallback")
	}
	if tr, err := tp.GetTranscript(context.Background(), "conv-tail-fallback"); err != nil || tr == nil || tr.ConversationID != "conv-1" {
		t.Fatalf("tail fallback GetTranscript got (%+v, %v)", tr, err)
	}

	// Double-wrap across two distinct hubs preserves exact capabilities and intercepts in order.
	outerHub := NewInteractiveWakeHub()
	outerHub.ackTimeout = 150 * time.Millisecond
	outerHub.gracePeriod = 50 * time.Millisecond
	defer outerHub.Close()

	doubleWrapped := outerHub.WrapLS(wrapped)
	assertWakeCapsExact(t, "double_wrap", base, doubleWrapped)

	// Subscriber attached on outerHub intercepts before reaching inner hub or base.
	outerSub, _, ok := outerHub.subscribe("conv-outer-only", 0, false)
	if !ok {
		t.Fatal("outerHub.subscribe failed")
	}
	outerDone := make(chan error, 1)
	go func() {
		outerDone <- doubleWrapped.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
			CascadeID:       "conv-outer-only",
			Prompt:          "outer wake",
			ClientMessageID: "cmsg-outer-1",
		})
	}()
	select {
	case frame := <-outerSub.ch:
		var ev interactiveWakeEvent
		if err := json.Unmarshal(frame.data, &ev); err != nil {
			t.Fatalf("unmarshal outer wake frame: %v", err)
		}
		if !outerHub.ack("conv-outer-only", ev.ID) {
			t.Fatalf("outerHub.ack(%q) returned false", ev.ID)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for outerHub wake frame")
	}
	if err := <-outerDone; err != nil {
		t.Fatalf("outerHub intercepted wake failed: %v", err)
	}
	outerHub.unregister("conv-outer-only", outerSub.id)
	base.mu.Lock()
	sentAfterOuter := len(base.sent)
	base.mu.Unlock()
	if sentAfterOuter != 0 {
		t.Fatalf("outerHub wake must not reach base; sent=%d", sentAfterOuter)
	}

	// No subscriber on either hub -> exactly one headless fallback delivery.
	if err := doubleWrapped.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
		CascadeID: "conv-fallback-once",
		Prompt:    "single fallback",
	}); err != nil {
		t.Fatalf("double-wrapped headless fallback: %v", err)
	}
	base.mu.Lock()
	sentAfterFallback := len(base.sent)
	base.mu.Unlock()
	if sentAfterFallback != 1 {
		t.Fatalf("expected exactly 1 headless fallback delivery, got %d", sentAfterFallback)
	}

	// Subscriber attached on inner server hub -> doubleWrapped falls through outerHub to inner hub,
	// AND asserting harness.Driver on wrapped must still route through wake interception (never bypass to raw base).
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	convID := "conv-injected-live"
	wakeURL := ts.URL + "/api/sessions/" + convID + "/wakes"
	resp, reader := openWakeSSE(t, wakeURL, srv.cfg.Token, nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE connect status=%d, want 200", resp.StatusCode)
	}
	_ = readWakeSSELine(t, reader, time.Second)

	drvView, ok := doubleWrapped.(harness.Driver)
	if !ok {
		t.Fatal("doubleWrapped must implement harness.Driver")
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- drvView.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
			CascadeID:       convID,
			Prompt:          "via driver view",
			ClientMessageID: "cmsg-drv-view",
		})
	}()
	_, evName, rawData := readNextWakeSSEEvent(t, reader, time.Second)
	if evName != "wake" {
		t.Fatalf("expected wake event through Driver view, got %q", evName)
	}
	var wakeEv interactiveWakeEvent
	if err := json.Unmarshal([]byte(rawData), &wakeEv); err != nil {
		t.Fatalf("unmarshal wake event: %v", err)
	}
	ackReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/sessions/"+convID+"/wakes/"+wakeEv.ID+"/ack", nil)
	ackReq.Header.Set("X-Sidecar-Token", srv.cfg.Token)
	ackResp, err := http.DefaultClient.Do(ackReq)
	if err != nil {
		t.Fatalf("POST ack: %v", err)
	}
	ackResp.Body.Close()
	if ackResp.StatusCode != http.StatusOK {
		t.Fatalf("POST ack status=%d, want 200", ackResp.StatusCode)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("drvView.SendUserCascadeMessage after ack: %v", err)
	}

	if err := drvView.CancelCascadeInvocation(context.Background(), convID, true); err != nil {
		t.Fatalf("drvView.CancelCascadeInvocation: %v", err)
	}
	_, cancelEv, _ := readNextWakeSSEEvent(t, reader, time.Second)
	if cancelEv != "cancel" {
		t.Fatalf("expected cancel event through Driver view, got %q", cancelEv)
	}
	base.mu.Lock()
	sentNow, canceledNow := len(base.sent), len(base.canceled)
	base.mu.Unlock()
	if sentNow != 1 || canceledNow != 0 {
		t.Fatalf("Driver assertion bypassed wake interception: sent=%d canceled=%d, want 1 and 0", sentNow, canceledNow)
	}

	// Server owns hub shutdown: closing srv cancels in-flight wakes with errInteractiveWakeClosed,
	// rejects new SSE connections, and does not close the underlying driver.
	inFlightCh := make(chan error, 1)
	go func() {
		inFlightCh <- wrapped.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
			CascadeID:       convID,
			Prompt:          "in-flight during shutdown",
			ClientMessageID: "cmsg-shutdown",
		})
	}()
	_, shutdownEv, _ := readNextWakeSSEEvent(t, reader, time.Second)
	if shutdownEv != "wake" {
		t.Fatalf("expected wake frame before shutdown, got %q", shutdownEv)
	}

	srv.Close()
	srv.Close() // idempotent

	if err := <-inFlightCh; !errors.Is(err, errInteractiveWakeClosed) {
		t.Fatalf("in-flight wake on srv.Close() got %v, want errInteractiveWakeClosed", err)
	}
	if got := base.closeCount.Load(); got != 0 {
		t.Fatalf("srv.Close() must not close underlying driver; closeCount=%d", got)
	}

	postCloseResp, _ := openWakeSSE(t, wakeURL, srv.cfg.Token, nil)
	postCloseResp.Body.Close()
	if postCloseResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("SSE connect after srv.Close() status=%d, want 503", postCloseResp.StatusCode)
	}

	if err := drvView.Close(); err != nil {
		t.Fatalf("drvView.Close(): %v", err)
	}
	if got := base.closeCount.Load(); got != 1 {
		t.Fatalf("expected underlying driver closed once, got %d", got)
	}
}
