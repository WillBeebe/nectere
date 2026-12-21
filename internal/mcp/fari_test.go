package mcp

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func newFariPair(t *testing.T) (*mcpTestHarness, string, string, string) {
	t.Helper()
	h := newMCPTestHarness(t)
	sid, convs := h.initWithMembers(t, "fari-coord", "Fari", "Coordinate a change", nil, []map[string]any{
		{"name": "one", "role": "worker", "brief": "Update the duration"},
		{"name": "two", "role": "worker", "brief": "Update callers"},
	})
	return h, sid, convs["one"], convs["two"]
}

func TestFariPrivateConversation(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	def := assertToolProps(t, "nex_fari", "swarm_id", "action", "peer", "kind", "tokens", "text", "reply_to", "task_name", "decision", "after_seq", "limit")
	if !slices.Equal(def.InputSchema["required"].([]string), []string{"swarm_id", "action"}) {
		t.Fatal("inbox should require only swarm_id and action")
	}
	for _, want := range []string{fari.ProtocolV1, "4096", "65536", "2048"} {
		if !strings.Contains(def.Description, want) {
			t.Fatalf("nex_fari description missing %q: %s", want, def.Description)
		}
	}
	props := def.InputSchema["properties"].(map[string]any)
	tokSchema := props["tokens"].(map[string]any)
	if tokSchema["maxItems"] != fari.MaxTokensV1 || !strings.Contains(tokSchema["description"].(string), "4096") || !strings.Contains(tokSchema["description"].(string), "65536") {
		t.Fatalf("unexpected nex_fari tokens schema: %+v", tokSchema)
	}
	textSchema := props["text"].(map[string]any)
	if !strings.Contains(textSchema["description"].(string), "4096") {
		t.Fatalf("unexpected nex_fari text schema: %+v", textSchema)
	}
	limitSchema := props["limit"].(map[string]any)
	if limitSchema["maximum"] != swarm.MaxFariReadLimit || !strings.Contains(limitSchema["description"].(string), "256") || !strings.Contains(limitSchema["description"].(string), "1024") {
		t.Fatalf("unexpected nex_fari limit schema: %+v", limitSchema)
	}
	h, sid, one, two := newFariPair(t)
	call := func(conv, action string, fields map[string]any) *swarm.FariResponse {
		t.Helper()
		args := mergeArgs(map[string]any{"swarm_id": sid, "action": action}, fields)
		res := h.mustCall(t, conv, "nex_fari", args)
		reply := res.StructuredContent.(*swarm.FariResponse)
		if action == "send" && (len(reply.Frames) != 1 || reply.Frames[0].ID == "" || reply.Root == "" || reply.Root != reply.Frames[0].Root) {
			t.Fatal("send must return the admitted frame and root")
		}
		return reply
	}

	const message = "  Change Δ to 250?  "
	say := call(one, "send", map[string]any{"peer": "two", "kind": "say", "text": message}).Frames[0]
	snap, _ := h.Mgr.GetSwarm(sid)
	if say.Sender != snap.Members["one"].PublicID || say.Text != message || say.Seq != 1 {
		t.Fatal("first frame lost the member identity, order or verbatim text")
	}
	inbox := call(two, "inbox", nil)
	if len(inbox.Threads) != 1 || inbox.Threads[0].Peer != "one" || inbox.Threads[0].Count != 1 || inbox.Threads[0].Root != say.Root || len(inbox.Frames) != 0 {
		t.Fatal("recipient did not discover the private thread")
	}
	got := call(two, "read", map[string]any{"peer": "one"})
	if len(got.Frames) != 1 || got.Frames[0].ID != say.ID || got.Frames[0].Text != message {
		t.Fatal("recipient could not read the original signed message")
	}
	which := call(two, "send", map[string]any{"peer": "one", "kind": "which", "reply_to": say.ID}).Frames[0]
	if which.Sender != snap.Members["two"].PublicID || which.ReplyTo != say.ID {
		t.Fatal("which did not cite the first worker's utterance")
	}
	clarify := call(one, "send", map[string]any{"peer": "two", "kind": "clarify", "reply_to": which.ID, "tokens": []any{float64(0), float64(65535)}}).Frames[0]
	page := call(two, "read", map[string]any{"peer": "one", "after_seq": which.Seq, "limit": 1})
	if len(page.Frames) != 1 || page.Frames[0].ID != clarify.ID || page.Frames[0].ReplyTo != which.ID ||
		!slices.Equal(page.Frames[0].Tokens, []uint16{0, 65535}) || page.Root != clarify.Root || page.Count != 3 {
		t.Fatal("reader lost the clarification, raw vocabulary tokens, or current root")
	}
	if len(call("fari-coord", "inbox", nil).Threads) != 0 || len(call("fari-coord", "read", map[string]any{"peer": "one"}).Frames) != 0 {
		t.Fatal("coordinator saw another pair's conversation")
	}
	board := h.mustCall(t, "fari-coord", "nex_board_read", map[string]any{"swarm_id": sid, "since_seq": 0, "unread_only": false})
	raw, err := json.Marshal(board)
	if err != nil || strings.Contains(string(raw), strings.TrimSpace(message)) || strings.Contains(string(raw), say.ID) {
		t.Fatal("private Fari frame was exposed on the board")
	}
}

func TestFariRequiresVerifiedMembersAndStrictTokens(t *testing.T) {
	h, sid, one, _ := newFariPair(t)
	inbox := map[string]any{"swarm_id": sid, "action": "inbox"}
	read := map[string]any{"swarm_id": sid, "action": "read", "peer": "two"}
	send := map[string]any{"swarm_id": sid, "action": "send", "peer": "two", "kind": "say"}
	for _, req := range []map[string]any{inbox, read, mergeArgs(send, map[string]any{"text": "hello"})} {
		h.assertErr(t, "outsider", "nex_fari", req, "not authorized")
		for _, allow := range []bool{false, true} {
			h.Exec.AllowUnverified = allow
			res := h.unverified(one, "nex_fari", req)
			if !res.IsError || !strings.Contains(firstTextBlock(res.Content), "unverified") {
				t.Fatal("unsigned caller_conv_id permitted a private operation")
			}
		}
	}
	h.Exec.AllowUnverified = false
	h.assertErr(t, one, "nex_fari", map[string]any{"action": "inbox"}, "swarm_id")
	h.assertErr(t, one, "nex_fari", mergeArgs(read, map[string]any{"peer": ""}), "peer")
	h.assertErr(t, one, "nex_fari", mergeArgs(read, map[string]any{"peer": "one"}), "peer")
	if r := h.mustCall(t, one, "nex_fari", mergeArgs(read, map[string]any{"limit": swarm.MaxFariReadLimit})).StructuredContent.(*swarm.FariResponse); len(r.Frames) != 0 {
		t.Fatalf("unexpected frames on empty thread: %d", len(r.Frames))
	}
	h.assertErr(t, one, "nex_fari", mergeArgs(read, map[string]any{"limit": swarm.MaxFariReadLimit + 1}), "1024")
	h.assertErr(t, one, "nex_fari", mergeArgs(send, map[string]any{"text": "test", "tokens": []int{1}}), "either")
	h.assertErr(t, one, "nex_fari", mergeArgs(send, map[string]any{"text": string([]byte{0xff})}), "UTF-8")
	h.assertErr(t, one, "nex_fari", mergeArgs(send, map[string]any{"text": strings.Repeat("Δ", fari.MaxTokensV1/2+1)}), "4096")
	h.assertErr(t, one, "nex_fari", mergeArgs(send, map[string]any{"text": strings.Repeat("a", fari.MaxTokensV1+1)}), "4096")
	for _, invalid := range []any{nil, "[1]", []any{nil}, []any{false}, []any{"1"}, []any{1.5}, []int{-1}, []int{65536}, make([]int, fari.MaxTokensV1+1), make([]any, fari.MaxTokensV1+1)} {
		h.assertErr(t, one, "nex_fari", mergeArgs(send, map[string]any{"tokens": invalid}), "tokens")
	}
	h.assertErr(t, one, "nex_fari", mergeArgs(send, map[string]any{"tokens": make([]any, fari.MaxTokensV1+1)}), "4096")
	h.assertErr(t, one, "nex_fari", mergeArgs(send, map[string]any{"tokens": make([]int, fari.MaxTokensV1+1)}), "4096")
	if r := h.mustCall(t, one, "nex_fari", inbox).StructuredContent.(*swarm.FariResponse); len(r.Threads) != 0 {
		t.Fatal("invalid sends changed the inbox")
	}
}

func TestFariV1MultipartThroughMCP(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	h, sid, one, two := newFariPair(t)
	// 4,096-byte UTF-8 text frame (2,048 two-byte runes).
	msg := strings.Repeat("Δ", fari.MaxTokensV1/2)
	sent := h.mustCall(t, one, "nex_fari", map[string]any{
		"swarm_id": sid, "action": "send", "peer": "two", "kind": "say", "text": msg,
	}).StructuredContent.(*swarm.FariResponse)
	if len(sent.Frames) != 1 || sent.Frames[0].Text != msg {
		t.Fatalf("4096-byte text frame round-trip failed")
	}
	// 4,096-token frame via JSON-decoded []any and 65,536-token multipart stream.
	full := make([]any, fari.MaxTokensV1)
	for i := range full {
		full[i] = float64(65535)
	}
	var tail string
	for range fari.MaxStreamTokensV1 / fari.MaxTokensV1 {
		r := h.mustCall(t, two, "nex_fari", map[string]any{
			"swarm_id": sid, "action": "send", "peer": "one", "kind": "part", "tokens": full, "reply_to": tail,
		}).StructuredContent.(*swarm.FariResponse)
		tail = r.Frames[0].ID
	}
	h.assertErr(t, two, "nex_fari", map[string]any{
		"swarm_id": sid, "action": "send", "peer": "one", "kind": "end", "tokens": []any{float64(1)}, "reply_to": tail,
	}, "tokens")
	done := h.mustCall(t, two, "nex_fari", map[string]any{
		"swarm_id": sid, "action": "send", "peer": "one", "kind": "end", "reply_to": tail,
	}).StructuredContent.(*swarm.FariResponse)
	if len(done.Frames) != 1 || len(done.Frames[0].Tokens) != fari.MaxStreamTokensV1 {
		t.Fatalf("65536-token MCP multipart stream failed: len=%d", len(done.Frames[0].Tokens))
	}
}

func TestFariConcurrentConversationsUsePool(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	h := newMCPTestHarness(t)
	sid, convs := h.initWithMembers(t, "fari-coord", "Fari", "Concurrent pairs", nil, []map[string]any{
		{"name": "a", "role": "worker", "brief": "Pair 1 left"},
		{"name": "b", "role": "worker", "brief": "Pair 1 right"},
		{"name": "c", "role": "worker", "brief": "Pair 2 left"},
		{"name": "d", "role": "worker", "brief": "Pair 2 right"},
	})
	pairs := [][2]string{{"a", "b"}, {"c", "d"}, {"a", "c"}, {"b", "d"}}
	const perPair = 6
	var wg sync.WaitGroup
	errs := make(chan error, len(pairs)*perPair)
	for _, p := range pairs {
		for i := range perPair {
			left, right, n := p[0], p[1], i
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := h.Mgr.Fari(t.Context(), sid, convs[left], swarm.FariRequest{
					Action: "send",
					Peer:   right,
					Kind:   "say",
					Text:   fmt.Sprintf("%s->%s #%d", left, right, n),
				})
				if err != nil {
					errs <- fmt.Errorf("%s->%s #%d: %w", left, right, n, err)
				}
			}()
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for _, p := range pairs {
		read := h.mustCall(t, convs[p[1]], "nex_fari", map[string]any{
			"swarm_id": sid, "action": "read", "peer": p[0], "limit": 16,
		}).StructuredContent.(*swarm.FariResponse)
		if read.Count != perPair || len(read.Frames) != perPair {
			t.Fatalf("pair %v: count=%d len=%d", p, read.Count, len(read.Frames))
		}
		for i, f := range read.Frames {
			if f.Seq != i+1 {
				t.Fatalf("pair %v: frame %d had seq %d", p, i, f.Seq)
			}
		}
	}
}

func TestFariMultipartPagesFitBridge(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	h, sid, one, two := newFariPair(t)
	// 255 frames fit the default count limit, but the assembled messages,
	// raw tokens and escaped text together exceed the bridge's reply budget.
	const messages = 15
	const parts = fari.MaxStreamTokensV1 / fari.MaxTokensV1
	const total = messages * (parts + 1)
	text := strings.Repeat("<", fari.MaxTokensV1)
	var root string
	for range messages {
		var tail string
		for i := range parts + 1 {
			req := swarm.FariRequest{Action: "send", Peer: "two", Kind: "part", Text: text, ReplyTo: tail}
			if i == parts {
				req.Kind, req.Text = "end", ""
			}
			sent, err := h.Mgr.Fari(t.Context(), sid, one, req)
			if err != nil {
				t.Fatal(err)
			}
			tail, root = sent.Frames[0].ID, sent.Root
		}
	}
	after, pages := 0, 0
	for after < total {
		result := h.mustCall(t, two, "nex_fari", map[string]any{
			"swarm_id": sid, "action": "read", "peer": "one", "after_seq": after,
		})
		pages++
		page := result.StructuredContent.(*swarm.FariResponse)
		if page.Count != total || page.Root != root || len(page.Frames) == 0 {
			t.Fatalf("page %d: inconsistent snapshot or no progress", pages)
		}
		if n := len(result.Content[0].Text); n > swarm.MaxFariReadBytes {
			t.Fatalf("page %d: JSON size %d exceeds read budget", pages, n)
		}
		wire, err := json.Marshal(result)
		if err != nil || len(wire) >= 16<<20 { // cmd/nectere-mcp maxToolReplyBytes
			t.Fatalf("page %d: encoded MCP reply %d bytes, err=%v", pages, len(wire), err)
		}
		for _, frame := range page.Frames {
			if frame.Seq != after+1 {
				t.Fatalf("frame %d follows %d", frame.Seq, after)
			}
			if frame.Kind == "end" && len(frame.Text) != fari.MaxStreamTokensV1 {
				t.Fatalf("truncated multipart message at %d", frame.Seq)
			}
			after = frame.Seq
		}
		if after == total {
			if page.NextAfterSeq != 0 {
				t.Fatalf("unexpected continuation on final page: %d", page.NextAfterSeq)
			}
		} else if page.NextAfterSeq != after {
			t.Fatalf("continuation %d, want %d", page.NextAfterSeq, after)
		}
	}
	if pages < 2 {
		t.Fatal("large messages must split the default page")
	}
}
