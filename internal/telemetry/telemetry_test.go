package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestDurationHist(t *testing.T) {
	var h DurationHist
	h.Observe(-5 * time.Millisecond)
	h.Observe(500 * time.Microsecond)
	h.Observe(3 * time.Millisecond)
	h.Observe(20 * time.Millisecond)
	h.Observe(80 * time.Millisecond)
	h.Observe(400 * time.Millisecond)
	h.Observe(1500 * time.Millisecond)
	h.Observe(5 * time.Second)
	h.Observe(30 * time.Second)
	h.Observe(90 * time.Second)

	snap := h.Snapshot()
	if snap.Count != 10 {
		t.Fatalf("Count = %d, want 10", snap.Count)
	}
	if snap.MaxNs != uint64(90*time.Second) {
		t.Fatalf("MaxNs = %d, want %d", snap.MaxNs, uint64(90*time.Second))
	}
	if snap.Buckets["<=1ms"] != 2 || snap.Buckets[">60s"] != 1 {
		t.Fatalf("unexpected buckets: %+v", snap.Buckets)
	}

	var nilHist *DurationHist
	nilHist.Observe(time.Second)
	if ns := nilHist.Snapshot(); ns.Count != 0 {
		t.Fatalf("nil snapshot Count = %d, want 0", ns.Count)
	}
}

func TestByteHistAndDBSizeBucket(t *testing.T) {
	var h ByteHist
	h.Observe(-10)
	h.Observe(128)
	h.Observe(1024)
	h.Observe(4096)
	h.Observe(100 << 20)

	snap := h.Snapshot()
	if snap.Count != 5 {
		t.Fatalf("Count = %d, want 5", snap.Count)
	}
	if snap.MaxBytes != 100<<20 {
		t.Fatalf("MaxBytes = %d, want %d", snap.MaxBytes, 100<<20)
	}
	if snap.Buckets["<=256B"] != 2 || snap.Buckets[">16MB"] != 1 {
		t.Fatalf("unexpected byte buckets: %+v", snap.Buckets)
	}

	var nilHist *ByteHist
	nilHist.Observe(100)
	if ns := nilHist.Snapshot(); ns.Count != 0 {
		t.Fatalf("nil ByteHist Count = %d, want 0", ns.Count)
	}

	cases := []struct {
		bytes int64
		want  string
	}{
		{0, "<1MB"},
		{512 << 10, "<1MB"},
		{1 << 20, "1-10MB"},
		{25 << 20, "10-100MB"},
		{250 << 20, "100MB-1GB"},
		{2 << 30, ">=1GB"},
	}
	for _, tc := range cases {
		if got := DBSizeBucket(tc.bytes); got != tc.want {
			t.Errorf("DBSizeBucket(%d) = %q, want %q", tc.bytes, got, tc.want)
		}
	}
}

func TestSanitizeTokenAndOrOther(t *testing.T) {
	valid := []string{
		"nex_task_claim",
		"rate_limited",
		"eof",
		"mcp:call",
		"v2.4.0-ok",
	}
	for _, v := range valid {
		tok, ok := SanitizeToken(v)
		if !ok || tok != v {
			t.Errorf("SanitizeToken(%q) = (%q, %v), want (%q, true)", v, tok, ok, v)
		}
		if got := SanitizeOrOther(v); got != v {
			t.Errorf("SanitizeOrOther(%q) = %q, want %q", v, got, v)
		}
	}

	invalid := []string{
		"",
		"   ",
		"550e8400-e29b-41d4-a716-446655440000",
		"prefix-550e8400-e29b-41d4-a716-446655440000",
		"15551234567",
		"peer_15551234567_closed",
		"dc0f4a0b0e5c9f5d",
		"0123456789abcdef01234567",
		"deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
		"/home/user/secret",
		`C:\Users\example\file.db`,
		"../etc/passwd",
		"alice@example.com",
		"swm-20261207-170332-f416f076",
		"task:swm-20261207-170332-f416f076",
		"has spaces",
		strings.Repeat("a", 65),
	}
	for _, inv := range invalid {
		if tok, ok := SanitizeToken(inv); ok || tok != "" {
			t.Errorf("SanitizeToken(%q) = (%q, %v), want (\"\", false)", inv, tok, ok)
		}
		if got := SanitizeOrOther(inv); got != "other" {
			t.Errorf("SanitizeOrOther(%q) = %q, want \"other\"", inv, got)
		}
	}
}

func TestIsDisabledEnv(t *testing.T) {
	for _, v := range []string{"1", "true", "TRUE", " yes ", "On"} {
		if !IsDisabledEnv(v) {
			t.Errorf("IsDisabledEnv(%q) = false, want true", v)
		}
	}
	for _, v := range []string{"", "0", "false", "no", "off", "maybe"} {
		if IsDisabledEnv(v) {
			t.Errorf("IsDisabledEnv(%q) = true, want false", v)
		}
	}
}

func TestSanitizeExtraAndSink(t *testing.T) {
	if got := SanitizeExtra(nil); got != nil {
		t.Fatalf("SanitizeExtra(nil) = %v, want nil", got)
	}
	in := map[string]string{
		"op":                                   "claim",
		"bad/key":                              "ignored",
		"user@email.com":                       "ignored",
		"peer":                                 "0123456789abcdef0123456789abcdef",
		"550e8400-e29b-41d4-a716-446655440000": "ignored",
	}
	got := SanitizeExtra(in)
	if len(got) != 2 || got["op"] != "claim" || got["peer"] != "other" {
		t.Fatalf("SanitizeExtra = %+v, want op=claim, peer=other", got)
	}

	// Cap at 16 entries.
	many := make(map[string]string, 25)
	for i := 0; i < 25; i++ {
		many[fmt.Sprintf("k_%d", i)] = "ok"
	}
	if capped := SanitizeExtra(many); len(capped) != 16 {
		t.Fatalf("SanitizeExtra cap = %d, want 16", len(capped))
	}

	m := New()
	var recorded []Event
	m.SetSink(sinkFunc(func(ev Event) { recorded = append(recorded, ev) }))
	m.Emit(Event{
		Component: "/bad/path",
		Action:    "nex_task_claim",
		Outcome:   "ok",
		Extra:     map[string]string{"tool": "nex_task_claim", "email": "a@b.com"},
	})
	if len(recorded) != 1 {
		t.Fatalf("recorded = %d, want 1", len(recorded))
	}
	if recorded[0].Component != "other" || recorded[0].Extra["email"] != "other" {
		t.Fatalf("unexpected emitted event: %+v", recorded[0])
	}
	m.SetSink(nil)
	if _, ok := m.Sink().(NopSink); !ok {
		t.Fatalf("expected NopSink after SetSink(nil)")
	}
}

type sinkFunc func(Event)

func (f sinkFunc) Emit(ev Event) { f(ev) }

func TestClassifyMCPError(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{nil, "none"},
		{context.DeadlineExceeded, "timeout"},
		{context.Canceled, "canceled"},
		{errors.New("429 rate limit exceeded"), "rate_limited"},
		{errors.New("unverified caller identity"), "permission_denied"},
		{errors.New("swarm not found"), "not_found"},
		{errors.New("task_name is required"), "invalid_argument"},
		{errors.New("language server unavailable"), "unavailable"},
		{errors.New("resource already locked"), "conflict"},
		{errors.New("unexpected panic"), "internal"},
	}
	for _, tc := range cases {
		if got := ClassifyMCPError(tc.err); got != tc.want {
			t.Errorf("ClassifyMCPError(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}

func TestCollectorsAndNilSafety(t *testing.T) {
	// Nil-receiver safety across Metrics and all 5 collectors.
	var nilM *Metrics
	nilM.SetSink(NopSink{})
	nilM.Emit(Event{Component: "mcp", Action: "call"})
	_ = nilM.Snapshot()

	var nilMCP *MCPMetrics
	nilMCP.ObserveCall("nex_task_claim", time.Millisecond, nil)
	_ = nilMCP.Snapshot()

	var nilWake *WakeMetrics
	nilWake.ObserveCoalesced(2)
	nilWake.ObserveRetry("busy")
	nilWake.ObserveDeferral("rate_limit")
	nilWake.ObserveWakeToStep(time.Millisecond)
	nilWake.ObserveDispatch("ok")
	_ = nilWake.Snapshot()

	var nilWD *WatchdogMetrics
	nilWD.ObserveWitnessRewoke()
	nilWD.ObserveWitnessEscalation()
	nilWD.ObserveActiveRecovery()
	nilWD.ObserveActiveEscalation()
	nilWD.ObserveTick(time.Millisecond)
	_ = nilWD.Snapshot()

	var nilNex *NexumMetrics
	nilNex.ObservePaillierKeygen(time.Millisecond)
	nilNex.ObservePaillierEncrypt(time.Millisecond)
	nilNex.ObservePaillierProve(time.Millisecond)
	nilNex.ObservePaillierTally(time.Millisecond)
	nilNex.ObserveVerifySwarmProofs(time.Millisecond)
	nilNex.ObserveWALFlush(time.Millisecond)
	nilNex.ObserveDBSize("/tmp/secret.db", 1024)
	_ = nilNex.Snapshot()

	var nilCom *ComlinkMetrics
	nilCom.ObserveReconnect()
	nilCom.ObserveRedial("eof")
	nilCom.ObserveDisconnect("timeout")
	nilCom.ObserveChunkTransfer(time.Millisecond, 512, true)
	nilCom.ObserveFrame("swarm_init", 256)
	nilCom.ObserveRingDrop("telemetry", 3)
	nilCom.ObserveBackpressure()
	nilCom.ObserveSentinelError("frame_too_large")
	_ = nilCom.Snapshot()

	if Default() == nil {
		t.Fatal("Default() returned nil")
	}

	m := New()
	m.MCP.ObserveCall("nex_task_claim", 10*time.Millisecond, nil)
	m.MCP.ObserveCallClass("nex_task_claim", 5*time.Millisecond, "")
	m.MCP.ObserveCallClass("nex_task_claim", 5*time.Millisecond, "   ")
	m.MCP.ObserveCallClass("nex_task_claim", 5*time.Millisecond, "none")
	m.MCP.ObserveCallClass("nex_task_claim", 5*time.Millisecond, "NONE")
	m.MCP.ObserveCall("nex_task_claim", 20*time.Millisecond, context.DeadlineExceeded)
	m.MCP.ObserveCallClass("nex_task_claim", 15*time.Millisecond, "bad/error")
	m.Wake.ObserveCoalesced(3)
	m.Wake.ObserveRetry("running")
	m.Wake.ObserveDeferral("rate_limit")
	m.Wake.ObserveWakeToStep(15 * time.Millisecond)
	m.Wake.ObserveDispatch("delivered")
	m.Watchdog.ObserveWitnessRewoke()
	m.Watchdog.ObserveWitnessEscalation()
	m.Watchdog.ObserveActiveRecovery()
	m.Watchdog.ObserveActiveEscalation()
	m.Watchdog.ObserveTick(5 * time.Millisecond)
	m.Nexum.ObservePaillierKeygen(12 * time.Millisecond)
	m.Nexum.ObservePaillierEncrypt(2 * time.Millisecond)
	m.Nexum.ObservePaillierProve(4 * time.Millisecond)
	m.Nexum.ObservePaillierTally(8 * time.Millisecond)
	m.Nexum.ObserveVerifySwarmProofs(6 * time.Millisecond)
	m.Nexum.ObserveWALFlush(3 * time.Millisecond)
	m.Comlink.ObserveReconnect()
	m.Comlink.ObserveRedial("eof")
	m.Comlink.ObserveDisconnect("reset")
	m.Comlink.ObserveChunkTransfer(50*time.Millisecond, 4096, true)
	m.Comlink.ObserveFrame("accord_vote", 512)
	m.Comlink.ObserveRingDrop("telemetry", 4)
	m.Comlink.ObserveBackpressure()
	m.Comlink.ObserveSentinelError("frame_too_large")

	snap := m.Snapshot()
	if snap.MCP.TotalCalls != 7 || snap.MCP.TotalErrors != 2 ||
		snap.MCP.ErrorClasses["timeout"] != 1 || snap.MCP.ErrorClasses["other"] != 1 ||
		snap.MCP.ByTool["nex_task_claim"].Errors != 2 {
		t.Fatalf("unexpected MCP snapshot: %+v", snap.MCP)
	}
	if snap.Wake.CoalescedTotal != 3 || snap.Wake.RetriesTotal != 1 || snap.Wake.DeferralsTotal != 1 {
		t.Fatalf("unexpected Wake snapshot: %+v", snap.Wake)
	}
	if snap.Watchdog.WitnessRewokes != 1 || snap.Watchdog.WitnessEscalations != 1 ||
		snap.Watchdog.ActiveRecoveries != 1 || snap.Watchdog.ActiveEscalations != 1 {
		t.Fatalf("unexpected Watchdog snapshot: %+v", snap.Watchdog)
	}
	if snap.Nexum.PaillierKeygen.Count != 1 || snap.Nexum.VerifySwarmProofs.Count != 1 || snap.Nexum.WALFlush.Count != 1 {
		t.Fatalf("unexpected Nexum snapshot: %+v", snap.Nexum)
	}
	if snap.Comlink.Reconnects != 1 || snap.Comlink.Redials != 1 || snap.Comlink.ChunkResumes != 1 ||
		snap.Comlink.BackpressureEvents != 1 || snap.Comlink.FramesByOp["accord_vote"].Count != 1 {
		t.Fatalf("unexpected Comlink snapshot: %+v", snap.Comlink)
	}
}

func TestObserveDBSizeCapAndNoSlotKeyLeak(t *testing.T) {
	m := New()
	for i := 0; i < 4500; i++ {
		slot := fmt.Sprintf("/secret/path/swm-20261207-%04d/nexum.db", i)
		m.Nexum.ObserveDBSize(slot, 2<<20) // 1-10MB
	}
	// Existing slot updates in place even at cap.
	m.Nexum.ObserveDBSize("/secret/path/swm-20261207-0000/nexum.db", 20<<20) // 10-100MB

	snap := m.Nexum.Snapshot()
	var total uint64
	for _, cnt := range snap.DBSizeBuckets {
		total += cnt
	}
	if total != 4096 {
		t.Fatalf("DBSizeBuckets total = %d, want 4096 cap", total)
	}
	if snap.DBSizeBuckets["1-10MB"] != 4095 || snap.DBSizeBuckets["10-100MB"] != 1 {
		t.Fatalf("unexpected DBSizeBuckets: %+v", snap.DBSizeBuckets)
	}

	rawJSON, err := json.Marshal(m.Snapshot())
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	s := string(rawJSON)
	if strings.Contains(s, "/secret/path") || strings.Contains(s, "nexum.db") || strings.Contains(s, "swm-20261207") {
		t.Fatalf("slotKey leaked into JSON snapshot: %s", s)
	}
}

func TestConcurrentWritesUnderRace(t *testing.T) {
	m := New()
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				m.MCP.ObserveCall("nex_task_claim", time.Millisecond, nil)
				m.Wake.ObserveCoalesced(1)
				m.Wake.ObserveWakeToStep(2 * time.Millisecond)
				m.Watchdog.ObserveWitnessRewoke()
				m.Watchdog.ObserveActiveRecovery()
				m.Nexum.ObservePaillierEncrypt(time.Millisecond)
				m.Nexum.ObserveWALFlush(time.Millisecond)
				m.Nexum.ObserveDBSize(fmt.Sprintf("slot-%d", id), int64(i)<<18)
				m.Comlink.ObserveFrame("board_post", 512)
				m.Comlink.ObserveChunkTransfer(time.Millisecond, 1024, i%2 == 0)
				m.Emit(Event{Component: "swarm", Action: "step"})
				if i%10 == 0 {
					_ = m.Snapshot()
				}
			}
		}(g)
	}
	wg.Wait()

	snap := m.Snapshot()
	if snap.MCP.TotalCalls != 800 || snap.Watchdog.WitnessRewokes != 800 || snap.Comlink.ChunkResumes != 400 {
		t.Fatalf("unexpected concurrent totals: mcp=%d wd=%d resumes=%d",
			snap.MCP.TotalCalls, snap.Watchdog.WitnessRewokes, snap.Comlink.ChunkResumes)
	}
}

func TestZeroValueCollectorsAndDisabledEnv(t *testing.T) {
	var zm MCPMetrics
	zm.ObserveCallClass("nex_wait", time.Millisecond, "")
	if s := zm.Snapshot(); s.TotalCalls != 1 || s.TotalErrors != 0 {
		t.Fatalf("zero MCPMetrics snapshot = %+v", s)
	}

	var zn NexumMetrics
	zn.ObserveDBSize("slot", 2<<20)
	if s := zn.Snapshot(); s.DBSizeBuckets["1-10MB"] != 1 {
		t.Fatalf("zero NexumMetrics snapshot = %+v", s)
	}

	var zc ComlinkMetrics
	zc.ObserveFrame("board_post", 128)
	if s := zc.Snapshot(); s.FramesByOp["board_post"].Count != 1 {
		t.Fatalf("zero ComlinkMetrics snapshot = %+v", s)
	}

	for _, envName := range []string{"NECTERE_TELEMETRY_DISABLED", "ANTIGRAVITY_TELEMETRY_DISABLED"} {
		t.Run(envName, func(t *testing.T) {
			t.Setenv(envName, "1")
			m := New()
			m.MCP.ObserveCall("nex_task_claim", time.Millisecond, errors.New("boom"))
			m.Wake.ObserveCoalesced(5)
			m.Watchdog.ObserveWitnessRewoke()
			m.Nexum.ObserveWALFlush(time.Millisecond)
			m.Comlink.ObserveReconnect()
			snap := m.Snapshot()
			if !snap.Disabled || snap.MCP.TotalCalls != 0 || snap.Wake.CoalescedTotal != 0 ||
				snap.Watchdog.WitnessRewokes != 0 || snap.Nexum.WALFlush.Count != 0 || snap.Comlink.Reconnects != 0 {
				t.Fatalf("expected disabled metrics to stay zero, got %+v", snap)
			}
		})
	}
}
