package mockprobe

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestReplayInputValidation(t *testing.T) {
	validFixture := filepath.Join("testdata", "faithful.html")
	validActions := []byte(`[{"at_ms":0,"verb":"reset","target":"none"}]`)

	if _, err := Replay(context.Background(), "", validFixture, validActions); err == nil {
		t.Fatal("expected error for empty browser")
	}
	nonExec := filepath.Join(t.TempDir(), "not-exec")
	if err := os.WriteFile(nonExec, []byte("#!/bin/sh\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := Replay(context.Background(), nonExec, validFixture, validActions); err == nil {
		t.Fatal("expected error for non-executable browser")
	}
	if _, err := Replay(context.Background(), "/nonexistent/chrome-binary", validFixture, validActions); err == nil {
		t.Fatal("expected error for missing browser")
	}
	if _, err := Replay(context.Background(), "sh", "", validActions); err == nil {
		t.Fatal("expected error for empty mockPath")
	}
	if _, err := Replay(context.Background(), "sh", t.TempDir(), validActions); err == nil {
		t.Fatal("expected error for directory mockPath")
	}
	if _, err := Replay(context.Background(), "sh", filepath.Join("testdata", "does_not_exist.html"), validActions); err == nil {
		t.Fatal("expected error for missing mockPath")
	}

	var tooMany strings.Builder
	tooMany.WriteByte('[')
	for i := 0; i < 65; i++ {
		if i > 0 {
			tooMany.WriteByte(',')
		}
		tooMany.WriteString(`{"at_ms":0,"verb":"observe","target":"none"}`)
	}
	tooMany.WriteByte(']')

	oversized := []byte(`[` + strings.Repeat(`{"at_ms":0,"verb":"observe","target":"none"},`, 1600) + `{"at_ms":0,"verb":"observe","target":"none"}]`)

	invalidCases := []struct {
		name string
		raw  []byte
	}{
		{"empty", nil},
		{"oversized", oversized},
		{"invalid_utf8", []byte{0xff, 0xfe, '['}},
		{"not_array", []byte(`{"at_ms":0,"verb":"reset","target":"none"}`)},
		{"empty_array", []byte(`[]`)},
		{"too_many_actions", []byte(tooMany.String())},
		{"trailing_tokens", []byte(`[{"at_ms":0,"verb":"reset","target":"none"}] {}`)},
		{"missing_key", []byte(`[{"at_ms":0,"verb":"reset"}]`)},
		{"unknown_key", []byte(`[{"at_ms":0,"verb":"reset","target":"none","extra":1}]`)},
		{"duplicate_key", []byte(`[{"at_ms":0,"at_ms":1,"verb":"reset","target":"none"}]`)},
		{"null_at_ms", []byte(`[{"at_ms":null,"verb":"reset","target":"none"}]`)},
		{"null_verb", []byte(`[{"at_ms":0,"verb":null,"target":"none"}]`)},
		{"null_target", []byte(`[{"at_ms":0,"verb":"reset","target":null}]`)},
		{"float_at_ms", []byte(`[{"at_ms":1.5,"verb":"reset","target":"none"}]`)},
		{"exp_at_ms", []byte(`[{"at_ms":1e2,"verb":"reset","target":"none"}]`)},
		{"string_at_ms", []byte(`[{"at_ms":"0","verb":"reset","target":"none"}]`)},
		{"bool_at_ms", []byte(`[{"at_ms":true,"verb":"reset","target":"none"}]`)},
		{"negative_at_ms", []byte(`[{"at_ms":-1,"verb":"reset","target":"none"}]`)},
		{"over_max_at_ms", []byte(`[{"at_ms":60001,"verb":"reset","target":"none"}]`)},
		{"decreasing_at_ms", []byte(`[{"at_ms":10,"verb":"reset","target":"none"},{"at_ms":5,"verb":"observe","target":"none"}]`)},
		{"unknown_verb", []byte(`[{"at_ms":0,"verb":"click","target":"A"}]`)},
		{"unknown_target", []byte(`[{"at_ms":0,"verb":"pointer_enter","target":"C"}]`)},
		{"reset_with_A", []byte(`[{"at_ms":0,"verb":"reset","target":"A"}]`)},
		{"observe_with_B", []byte(`[{"at_ms":0,"verb":"observe","target":"B"}]`)},
		{"enter_with_none", []byte(`[{"at_ms":0,"verb":"pointer_enter","target":"none"}]`)},
		{"leave_with_none", []byte(`[{"at_ms":0,"verb":"pointer_leave","target":"none"}]`)},
		{"focus_with_none", []byte(`[{"at_ms":0,"verb":"keyboard_focus","target":"none"}]`)},
		{"blur_with_none", []byte(`[{"at_ms":0,"verb":"keyboard_blur","target":"none"}]`)},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Replay(context.Background(), "sh", validFixture, tc.raw); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func requireTestChrome(t *testing.T) string {
	t.Helper()
	browser := os.Getenv("NECTERE_TEST_CHROME")
	if browser == "" {
		t.Skip("set NECTERE_TEST_CHROME for real-browser mockprobe tests")
	}
	return browser
}

func TestReplayFaithfulSyntheticFixture(t *testing.T) {
	browser := requireTestChrome(t)
	actions := []byte(`[
		{"at_ms":0,"verb":"reset","target":"none"},
		{"at_ms":0,"verb":"pointer_enter","target":"B"},
		{"at_ms":249,"verb":"observe","target":"none"},
		{"at_ms":250,"verb":"observe","target":"none"},
		{"at_ms":260,"verb":"pointer_leave","target":"B"},
		{"at_ms":340,"verb":"keyboard_focus","target":"A"},
		{"at_ms":540,"verb":"observe","target":"none"},
		{"at_ms":550,"verb":"keyboard_blur","target":"A"}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	raw, err := Replay(ctx, browser, filepath.Join("testdata", "faithful.html"), actions)
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}

	var tr Trace
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	if tr.Schema != "design-trace/v1" || tr.Surface != "mock-dom" || tr.Clock != "virtual-ms" {
		t.Fatalf("unexpected header: %+v", tr)
	}
	if tr.Capabilities.Mode != "real-browser" ||
		tr.Capabilities.Dimmed != "computed-css" ||
		tr.Capabilities.CameraMoved != "transform-or-scroll" ||
		tr.Capabilities.Chain != "rendered-edges" ||
		tr.Capabilities.Geometry != "real-browser" ||
		tr.Capabilities.Notes == nil {
		t.Fatalf("unexpected capabilities: %+v", tr.Capabilities)
	}
	if len(tr.Frames) != 8 {
		t.Fatalf("expected 8 frames, got %d", len(tr.Frames))
	}

	// Frame 2 (249ms): before 250ms dwell completes.
	assertObs(t, tr.Frames[2], "none", "none", "none", 0, false, false)
	// Frame 3 (250ms): B hover dwell opens.
	assertObs(t, tr.Frames[3], "B", "B", "none", 1, false, false)
	// Frame 5 (340ms): keyboard_focus A opens immediately.
	assertObs(t, tr.Frames[5], "A", "A", "A", 1, false, false)
	// Frame 7 (550ms): keyboard_blur A clears focus, but 135ms close timer has not fired yet.
	assertObs(t, tr.Frames[7], "A", "A", "none", 1, false, false)
}

func TestReplayBrokenSyntheticFixture(t *testing.T) {
	browser := requireTestChrome(t)
	actions := []byte(`[
		{"at_ms":0,"verb":"reset","target":"none"},
		{"at_ms":0,"verb":"pointer_enter","target":"B"}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	raw, err := Replay(ctx, browser, filepath.Join("testdata", "broken.html"), actions)
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}

	var tr Trace
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	if len(tr.Frames) != 2 {
		t.Fatalf("expected 2 frames, got %d", len(tr.Frames))
	}
	// Broken fixture sets owner=B but highlights both chains, dims sentinel, and moves camera.
	assertObs(t, tr.Frames[1], "B", "mixed", "none", 1, true, true)
}

func TestReplayMissingCapabilitiesEmitsNull(t *testing.T) {
	browser := requireTestChrome(t)
	actions := []byte(`[
		{"at_ms":0,"verb":"reset","target":"none"},
		{"at_ms":10,"verb":"keyboard_focus","target":"A"}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	raw, err := Replay(ctx, browser, filepath.Join("testdata", "missing_caps.html"), actions)
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}

	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	caps := parsed["capabilities"].(map[string]any)
	if caps["chain"] != "unsupported" || caps["dimmed"] != "unsupported" || caps["camera_moved"] != "unsupported" {
		t.Fatalf("expected unsupported capabilities, got %v", caps)
	}
	frames := parsed["frames"].([]any)
	obs := frames[1].(map[string]any)["observation"].(map[string]any)
	if obs["chain"] != nil || obs["dimmed"] != nil || obs["camera_moved"] != nil {
		t.Fatalf("expected null for unmeasurable fields, got %v", obs)
	}
	if obs["focus"] != "A" {
		t.Fatalf("expected focus A, got %v", obs["focus"])
	}
}

func TestReplayTruncatedHistoricalTopology(t *testing.T) {
	browser := requireTestChrome(t)
	actions := []byte(`[
		{"at_ms":0,"verb":"reset","target":"none"},
		{"at_ms":10,"verb":"pointer_enter","target":"A"}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	raw, err := Replay(ctx, browser, filepath.Join("testdata", "truncated_topology.html"), actions)
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	var tr Trace
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	if len(tr.Frames) != 2 {
		t.Fatalf("expected 2 frames, got %d", len(tr.Frames))
	}
	// Edge 3-6 was removed from the historical topology, so highlighting only 0-3 must report partial (not A).
	assertObs(t, tr.Frames[1], "A", "partial", "none", 0, false, false)
}

func TestReplayKeylessExtraHighlight(t *testing.T) {
	browser := requireTestChrome(t)
	actions := []byte(`[
		{"at_ms":0,"verb":"reset","target":"none"},
		{"at_ms":10,"verb":"pointer_enter","target":"A"},
		{"at_ms":20,"verb":"pointer_enter","target":"B"}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	raw, err := Replay(ctx, browser, filepath.Join("testdata", "keyless_highlight.html"), actions)
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	var tr Trace
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	if len(tr.Frames) != 3 {
		t.Fatalf("expected 3 frames, got %d", len(tr.Frames))
	}
	// Frame 1 highlights 0-3, 3-6 plus keyless edge; Frame 2 highlights empty-key edge only. Both must fail closed.
	assertObs(t, tr.Frames[1], "A", "unknown", "none", 0, false, false)
	assertObs(t, tr.Frames[2], "B", "unknown", "none", 0, false, false)
}

func TestReplayDOMReplacement(t *testing.T) {
	browser := requireTestChrome(t)
	actions := []byte(`[
		{"at_ms":0,"verb":"reset","target":"none"},
		{"at_ms":10,"verb":"pointer_enter","target":"A"},
		{"at_ms":20,"verb":"keyboard_focus","target":"B"}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	raw, err := Replay(ctx, browser, filepath.Join("testdata", "replacement.html"), actions)
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	var tr Trace
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	if len(tr.Frames) != 3 {
		t.Fatalf("expected 3 frames, got %d", len(tr.Frames))
	}
	assertObs(t, tr.Frames[1], "A", "A", "none", 0, false, false)
	assertObs(t, tr.Frames[2], "B", "B", "B", 0, false, false)
}

func TestReplayAbsentSheetSupportEmitsNull(t *testing.T) {
	browser := requireTestChrome(t)
	actions := []byte(`[
		{"at_ms":0,"verb":"reset","target":"none"},
		{"at_ms":10,"verb":"keyboard_focus","target":"A"}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	raw, err := Replay(ctx, browser, filepath.Join("testdata", "absent_sheets.html"), actions)
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	frames := parsed["frames"].([]any)
	for i, f := range frames {
		obs := f.(map[string]any)["observation"].(map[string]any)
		if v, exists := obs["sheets"]; !exists || v != nil {
			t.Fatalf("seq %d: expected sheets=null when no sheet surface exists, got %v (exists=%v)", i, v, exists)
		}
	}
	obs1 := frames[1].(map[string]any)["observation"].(map[string]any)
	if obs1["owner"] != "A" || obs1["chain"] != "A" || obs1["focus"] != "A" {
		t.Fatalf("unexpected obs on seq 1: %v", obs1)
	}
}

func TestReplayParentCellComputedDimming(t *testing.T) {
	browser := requireTestChrome(t)
	actions := []byte(`[
		{"at_ms":0,"verb":"reset","target":"none"},
		{"at_ms":10,"verb":"pointer_enter","target":"A"}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	raw, err := Replay(ctx, browser, filepath.Join("testdata", "parent_dimmed.html"), actions)
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	var tr Trace
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	if len(tr.Frames) != 2 {
		t.Fatalf("expected 2 frames, got %d", len(tr.Frames))
	}
	if tr.Capabilities.Dimmed != "computed-css" {
		t.Fatalf("expected dimmed capability computed-css, got %q", tr.Capabilities.Dimmed)
	}
	assertObs(t, tr.Frames[0], "none", "none", "none", 0, false, false)
	assertObs(t, tr.Frames[1], "A", "A", "none", 0, true, false)
}

func TestReplayAnimatedEntranceSheetVisible(t *testing.T) {
	browser := requireTestChrome(t)
	actions := []byte(`[
		{"at_ms":0,"verb":"reset","target":"none"},
		{"at_ms":10,"verb":"keyboard_focus","target":"A"}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	raw, err := Replay(ctx, browser, filepath.Join("testdata", "animated_sheet.html"), actions)
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	var tr Trace
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	if len(tr.Frames) != 2 {
		t.Fatalf("expected 2 frames, got %d", len(tr.Frames))
	}
	// Static opacity:0 sheet stays hidden (0), while animated entrance #lens counts as 1.
	assertObs(t, tr.Frames[0], "none", "none", "none", 0, false, false)
	assertObs(t, tr.Frames[1], "A", "A", "A", 1, false, false)
	if len(tr.Capabilities.Notes) == 0 {
		t.Fatalf("expected capability note documenting animated entrance sheet handling, got empty notes")
	}
}

func TestReplayMicrotaskScheduledTimers(t *testing.T) {
	browser := requireTestChrome(t)
	actions := []byte(`[
		{"at_ms":0,"verb":"reset","target":"none"},
		{"at_ms":10,"verb":"keyboard_focus","target":"A"},
		{"at_ms":11,"verb":"observe","target":"none"},
		{"at_ms":20,"verb":"pointer_enter","target":"B"}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	raw, err := Replay(ctx, browser, filepath.Join("testdata", "microtask_timers.html"), actions)
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	var tr Trace
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	if len(tr.Frames) != 4 {
		t.Fatalf("expected 4 frames, got %d", len(tr.Frames))
	}
	assertObs(t, tr.Frames[0], "none", "none", "none", 0, false, false)
	// Frame 1 (10ms): >8-deep microtask chain -> due-zero setTimeout(0) -> microtask sheet open must run;
	// future setTimeout(1) dimming sentinel must NOT run yet.
	assertObs(t, tr.Frames[1], "A", "A", "A", 1, false, false)
	// Frame 2 (11ms): future setTimeout(1) now fires.
	assertObs(t, tr.Frames[2], "A", "A", "A", 1, true, false)
	// Frame 3 (20ms): direct queueMicrotask(() => setTimeout(show, 0)) on pointer_enter B fires immediately.
	assertObs(t, tr.Frames[3], "B", "B", "A", 1, true, false)
}

func TestReplayCameraLossAndOnePixelScroll(t *testing.T) {
	browser := requireTestChrome(t)
	actions := []byte(`[
		{"at_ms":0,"verb":"reset","target":"none"},
		{"at_ms":10,"verb":"pointer_enter","target":"A"},
		{"at_ms":20,"verb":"pointer_leave","target":"A"},
		{"at_ms":30,"verb":"pointer_enter","target":"B"}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	raw, err := Replay(ctx, browser, filepath.Join("testdata", "camera_edge.html"), actions)
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	caps := parsed["capabilities"].(map[string]any)
	if caps["camera_moved"] != "transform-or-scroll" {
		t.Fatalf("expected camera_moved capability transform-or-scroll, got %v", caps["camera_moved"])
	}
	frames := parsed["frames"].([]any)
	if len(frames) != 4 {
		t.Fatalf("expected 4 frames, got %d", len(frames))
	}
	camAt := func(i int) any {
		obs := frames[i].(map[string]any)["observation"].(map[string]any)
		v, ok := obs["camera_moved"]
		if !ok {
			t.Fatalf("seq %d: missing camera_moved key", i)
		}
		return v
	}
	if got := camAt(0); got != false {
		t.Fatalf("seq 0: camera_moved=%v, want false", got)
	}
	if got := camAt(1); got != true {
		t.Fatalf("seq 1 (1px element scroll): camera_moved=%v, want true", got)
	}
	if got := camAt(2); got != nil {
		t.Fatalf("seq 2 (replaced camera ID, comparison lost): camera_moved=%v, want null", got)
	}
	if got := camAt(3); got != true {
		t.Fatalf("seq 3 (1px positive window scroll despite lost ID): camera_moved=%v, want true", got)
	}
}

func TestReplayOptionalExternalMock(t *testing.T) {
	browser := requireTestChrome(t)
	mockPath := os.Getenv("NECTERE_CONTRACT_MOCK")
	if mockPath == "" {
		t.Skip("set NECTERE_CONTRACT_MOCK to replay an external mock HTML file")
	}

	actions := []byte(`[
		{"at_ms":0,"verb":"reset","target":"none"},
		{"at_ms":0,"verb":"pointer_enter","target":"B"},
		{"at_ms":249,"verb":"observe","target":"none"},
		{"at_ms":250,"verb":"observe","target":"none"},
		{"at_ms":260,"verb":"pointer_leave","target":"B"},
		{"at_ms":340,"verb":"keyboard_focus","target":"A"},
		{"at_ms":540,"verb":"observe","target":"none"},
		{"at_ms":550,"verb":"keyboard_blur","target":"A"}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	raw, err := Replay(ctx, browser, mockPath, actions)
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	if outPath := os.Getenv("NECTERE_CONTRACT_TRACE_OUT"); outPath != "" {
		if err := os.MkdirAll(filepath.Dir(outPath), 0755); err != nil {
			t.Fatalf("mkdir trace out: %v", err)
		}
		if err := os.WriteFile(outPath, raw, 0644); err != nil {
			t.Fatalf("write trace out: %v", err)
		}
	}
	var tr Trace
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	if len(tr.Frames) != 8 {
		t.Fatalf("expected 8 frames, got %d", len(tr.Frames))
	}
}

func assertObs(t *testing.T, f Frame, owner, chain, focus string, sheets int, dimmed, cam bool) {
	t.Helper()
	o := f.Observation
	if o.Owner == nil || *o.Owner != owner {
		t.Fatalf("seq %d: owner=%v, want %q", f.Seq, ptrStr(o.Owner), owner)
	}
	if o.Chain == nil || *o.Chain != chain {
		t.Fatalf("seq %d: chain=%v, want %q", f.Seq, ptrStr(o.Chain), chain)
	}
	if o.Focus == nil || *o.Focus != focus {
		t.Fatalf("seq %d: focus=%v, want %q", f.Seq, ptrStr(o.Focus), focus)
	}
	if o.Sheets == nil || *o.Sheets != sheets {
		t.Fatalf("seq %d: sheets=%v, want %d", f.Seq, o.Sheets, sheets)
	}
	if o.Dimmed == nil || *o.Dimmed != dimmed {
		t.Fatalf("seq %d: dimmed=%v, want %v", f.Seq, o.Dimmed, dimmed)
	}
	if o.CameraMoved == nil || *o.CameraMoved != cam {
		t.Fatalf("seq %d: camera_moved=%v, want %v", f.Seq, o.CameraMoved, cam)
	}
}

func ptrStr(p *string) string {
	if p == nil {
		return "<nil>"
	}
	return *p
}
