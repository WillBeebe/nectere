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

type sinkFunc func(Event)

func (f sinkFunc) Emit(ev Event) { f(ev) }

func req(t *testing.T, ok bool, msg string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(msg, args...)
	}
}

func TestHistogramsSanitizeAndErrors(t *testing.T) {
	var dh DurationHist
	for _, d := range []time.Duration{-5 * time.Millisecond, 500 * time.Microsecond, 3 * time.Millisecond, 20 * time.Millisecond, 80 * time.Millisecond, 400 * time.Millisecond, 1500 * time.Millisecond, 5 * time.Second, 30 * time.Second, 90 * time.Second} {
		dh.Observe(d)
	}
	ds := dh.Snapshot()
	req(t, ds.Count == 10 && ds.MaxNs == uint64(90*time.Second) && ds.Buckets["<=1ms"] == 2 && ds.Buckets[">60s"] == 1, "bad DurationHist: %+v", ds)
	var nilDH *DurationHist
	nilDH.Observe(time.Second)
	req(t, nilDH.Snapshot().Count == 0, "nil DurationHist non-zero")

	var bh ByteHist
	for _, n := range []int64{-10, 128, 1024, 4096, 100 << 20} {
		bh.Observe(n)
	}
	bs := bh.Snapshot()
	req(t, bs.Count == 5 && bs.MaxBytes == 100<<20 && bs.Buckets["<=256B"] == 2 && bs.Buckets[">16MB"] == 1, "bad ByteHist: %+v", bs)
	var nilBH *ByteHist
	nilBH.Observe(100)
	req(t, nilBH.Snapshot().Count == 0, "nil ByteHist non-zero")

	for b, want := range map[int64]string{0: "<1MB", 512 << 10: "<1MB", 1 << 20: "1-10MB", 25 << 20: "10-100MB", 250 << 20: "100MB-1GB", 2 << 30: ">=1GB"} {
		req(t, DBSizeBucket(b) == want, "DBSizeBucket(%d)", b)
	}
	for _, v := range []string{"nex_task_claim", "rate_limited", "eof", "mcp:call", "v2.4.0-ok"} {
		tok, ok := SanitizeToken(v)
		req(t, ok && tok == v && SanitizeOrOther(v) == v, "valid token %q", v)
	}
	for _, inv := range []string{
		"", "   ", "550e8400-e29b-41d4-a716-446655440000", "prefix-550e8400-e29b-41d4-a716-446655440000", "15551234567",
		"peer_15551234567_closed", "dc0f4a0b0e5c9f5d", "0123456789abcdef01234567", "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
		"/home/user/secret", `C:\Users\example\file.db`, "../etc/passwd", "user@example.com",
		"swm-20261207-170332-f416f076", "task:swm-20261207-170332-f416f076", "has spaces", strings.Repeat("a", 65),
	} {
		tok, ok := SanitizeToken(inv)
		req(t, !ok && tok == "" && SanitizeOrOther(inv) == "other", "invalid token %q", inv)
	}
	for v, want := range map[string]bool{"1": true, "true": true, "TRUE": true, " yes ": true, "On": true, "": false, "0": false, "false": false, "no": false, "off": false, "maybe": false} {
		req(t, IsDisabledEnv(v) == want, "IsDisabledEnv(%q)", v)
	}

	req(t, SanitizeExtra(nil) == nil && SanitizeExtra(map[string]string{"bad/key": "x"}) == nil, "nil SanitizeExtra")
	got := SanitizeExtra(map[string]string{"op": "claim", "bad/key": "ignored", "user@email.com": "ignored", "peer": "0123456789abcdef0123456789abcdef", "550e8400-e29b-41d4-a716-446655440000": "ignored"})
	req(t, len(got) == 2 && got["op"] == "claim" && got["peer"] == "other", "SanitizeExtra=%+v", got)
	many := make(map[string]string, 25)
	for i := 0; i < 25; i++ {
		many[fmt.Sprintf("k_%d", i)] = "ok"
	}
	req(t, len(SanitizeExtra(many)) == 16, "SanitizeExtra cap")

	m := New()
	var recorded []Event
	m.SetSink(sinkFunc(func(ev Event) { recorded = append(recorded, ev) }))
	m.Emit(Event{Component: "/bad/path", Action: "nex_task_claim", Outcome: "ok", DurationMs: -1, Bytes: -5, Extra: map[string]string{"tool": "nex_task_claim", "email": "a@b.com"}})
	req(t, len(recorded) == 1 && recorded[0].Component == "other" && recorded[0].Extra["email"] == "other" && recorded[0].DurationMs == 0 && recorded[0].Bytes == 0, "bad event: %+v", recorded)
	m.SetSink(nil)
	_, ok := m.Sink().(NopSink)
	req(t, ok, "expected NopSink")

	for err, want := range map[error]string{
		nil: "none", context.DeadlineExceeded: "timeout", context.Canceled: "canceled",
		errors.New("429 rate limit exceeded"): "rate_limited", errors.New("unverified caller identity"): "permission_denied",
		errors.New("swarm not found"): "not_found", errors.New("task_name is required"): "invalid_argument",
		errors.New("language server unavailable"): "unavailable", errors.New("resource already locked"): "conflict", errors.New("unexpected panic"): "internal",
	} {
		req(t, ClassifyMCPError(err) == want, "ClassifyMCPError(%v)", err)
	}
}

func exerciseCollectors(m *Metrics, mcp *MCPMetrics, w *WakeMetrics, wd *WatchdogMetrics, n *NexumMetrics, c *ComlinkMetrics) {
	m.SetSink(NopSink{})
	_ = m.Sink()
	m.Emit(Event{Component: "mcp", Action: "call"})
	_ = m.Snapshot()
	mcp.ObserveCall("nex_task_claim", 10*time.Millisecond, nil)
	for _, cls := range []string{"", "   ", "none", "NONE"} {
		mcp.ObserveCallClass("nex_task_claim", 5*time.Millisecond, cls)
	}
	mcp.ObserveCall("nex_task_claim", 20*time.Millisecond, context.DeadlineExceeded)
	mcp.ObserveCallClass("nex_task_claim", 15*time.Millisecond, "bad/error")
	w.ObserveCoalesced(3)
	w.ObserveRetry("running")
	w.ObserveDeferral("rate_limit")
	w.ObserveWakeToStep(15 * time.Millisecond)
	w.ObserveDispatch("delivered")
	wd.ObserveWitnessRewoke()
	wd.ObserveWitnessEscalation()
	wd.ObserveActiveRecovery()
	wd.ObserveActiveEscalation()
	wd.ObserveTick(5 * time.Millisecond)
	n.ObservePaillierKeygen(12 * time.Millisecond)
	n.ObservePaillierEncrypt(2 * time.Millisecond)
	n.ObservePaillierProve(4 * time.Millisecond)
	n.ObservePaillierTally(8 * time.Millisecond)
	n.ObserveVerifySwarmProofs(6 * time.Millisecond)
	n.ObserveWALFlush(3 * time.Millisecond)
	n.ObserveFlushDirty(4*time.Millisecond, errors.New("flush err"))
	n.ObserveDBSize("/tmp/secret.db", 1024)
	c.ObserveReconnect()
	c.ObserveRedial("eof")
	c.ObserveDisconnect("reset")
	c.ObserveChunkTransfer(50*time.Millisecond, 4096, true)
	c.ObserveFrame("accord_vote", 512)
	c.ObserveRingDrop("telemetry", 4)
	c.ObserveBackpressure()
	c.ObserveSentinelError("frame_too_large")
	_, _, _, _, _ = mcp.Snapshot(), w.Snapshot(), wd.Snapshot(), n.Snapshot(), c.Snapshot()
}

func TestCollectorsNilZeroDisabledCapAndRace(t *testing.T) {
	exerciseCollectors(nil, nil, nil, nil, nil, nil)
	req(t, Default() != nil, "Default() nil")

	m := New()
	exerciseCollectors(m, m.MCP, m.Wake, m.Watchdog, m.Nexum, m.Comlink)
	s := m.Snapshot()
	req(t, s.MCP.TotalCalls == 7 && s.MCP.TotalErrors == 2 && s.MCP.ErrorClasses["timeout"] == 1 && s.MCP.ErrorClasses["other"] == 1 && s.MCP.ByTool["nex_task_claim"].Errors == 2 &&
		s.Wake.CoalescedTotal == 3 && s.Wake.RetriesTotal == 1 && s.Wake.DeferralsTotal == 1 &&
		s.Watchdog.WitnessRewokes == 1 && s.Watchdog.WitnessEscalations == 1 && s.Watchdog.ActiveRecoveries == 1 && s.Watchdog.ActiveEscalations == 1 &&
		s.Nexum.PaillierKeygen.Count == 1 && s.Nexum.VerifySwarmProofs.Count == 1 && s.Nexum.WALFlush.Count == 1 && s.Nexum.FlushDirty.Count == 1 && s.Nexum.FlushDirtyErrors == 1 &&
		s.Comlink.Reconnects == 1 && s.Comlink.Redials == 1 && s.Comlink.ChunkResumes == 1 && s.Comlink.BackpressureEvents == 1 && s.Comlink.FramesByOp["accord_vote"].Count == 1, "bad active snapshot: %+v", s)

	var zm MCPMetrics
	zm.ObserveCallClass("nex_wait", time.Millisecond, "")
	var zn NexumMetrics
	zn.ObserveDBSize("slot", 2<<20)
	var zc ComlinkMetrics
	zc.ObserveFrame("board_post", 128)
	req(t, zm.Snapshot().TotalCalls == 1 && zn.Snapshot().DBSizeBuckets["1-10MB"] == 1 && zc.Snapshot().FramesByOp["board_post"].Count == 1, "zero-value failed")

	cmCap := New()
	for i := 0; i < 4500; i++ {
		cmCap.Nexum.ObserveDBSize(fmt.Sprintf("/secret/path/swm-20261207-%04d/nexum.db", i), 2<<20)
	}
	cmCap.Nexum.ObserveDBSize("/secret/path/swm-20261207-0000/nexum.db", 20<<20)
	var total uint64
	for _, cnt := range cmCap.Nexum.Snapshot().DBSizeBuckets {
		total += cnt
	}
	req(t, total == 4096 && cmCap.Nexum.Snapshot().DBSizeBuckets["1-10MB"] == 4095 && cmCap.Nexum.Snapshot().DBSizeBuckets["10-100MB"] == 1, "DBSizeBuckets cap=%d", total)
	rawJSON, err := json.Marshal(cmCap.Snapshot())
	req(t, err == nil, "json.Marshal: %v", err)
	str := string(rawJSON)
	req(t, !strings.Contains(str, "/secret/path") && !strings.Contains(str, "nexum.db") && !strings.Contains(str, "swm-20261207"), "slotKey leaked")

	cm := New()
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := 0; i < 50; i++ {
				cm.MCP.ObserveCall("nex_task_claim", time.Millisecond, nil)
				cm.Wake.ObserveCoalesced(1)
				cm.Wake.ObserveWakeToStep(2 * time.Millisecond)
				cm.Watchdog.ObserveWitnessRewoke()
				cm.Watchdog.ObserveActiveRecovery()
				cm.Nexum.ObservePaillierEncrypt(time.Millisecond)
				cm.Nexum.ObserveWALFlush(time.Millisecond)
				cm.Nexum.ObserveFlushDirty(time.Millisecond, nil)
				cm.Nexum.ObserveDBSize(fmt.Sprintf("slot-%d", g), int64(i)<<18)
				cm.Comlink.ObserveFrame("board_post", 512)
				cm.Comlink.ObserveChunkTransfer(time.Millisecond, 1024, i%2 == 0)
				cm.Emit(Event{Component: "swarm", Action: "step"})
				if i%10 == 0 {
					_ = cm.Snapshot()
				}
			}
		})
	}
	wg.Wait()
	cs := cm.Snapshot()
	req(t, cs.MCP.TotalCalls == 800 && cs.Watchdog.WitnessRewokes == 800 && cs.Comlink.ChunkResumes == 400, "race totals: %+v", cs)

	t.Setenv("NECTERE_TELEMETRY_DISABLED", "1")
	dm := New()
	exerciseCollectors(dm, dm.MCP, dm.Wake, dm.Watchdog, dm.Nexum, dm.Comlink)
	ds := dm.Snapshot()
	req(t, ds.Disabled && ds.MCP.TotalCalls == 0 && ds.Wake.CoalescedTotal == 0 && ds.Watchdog.WitnessRewokes == 0 && ds.Nexum.WALFlush.Count == 0 && ds.Nexum.FlushDirty.Count == 0 && ds.Nexum.FlushDirtyErrors == 0 && ds.Comlink.Reconnects == 0, "disabled not zero: %+v", ds)
}
