package mcp

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/fari"
	"github.com/WillBeebe/nectere/internal/scriptum/link"
	"github.com/WillBeebe/nectere/internal/swarm"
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
	h.assertErr(t, one, "nex_fari", mergeArgs(read, map[string]any{"limit": 65}), "limit")
	h.assertErr(t, one, "nex_fari", mergeArgs(send, map[string]any{"text": "test", "tokens": []int{1}}), "either")
	h.assertErr(t, one, "nex_fari", mergeArgs(send, map[string]any{"text": string([]byte{0xff})}), "UTF-8")
	h.assertErr(t, one, "nex_fari", mergeArgs(send, map[string]any{"text": strings.Repeat("Δ", 129)}), "UTF-8")
	for _, invalid := range []any{nil, "[1]", []any{nil}, []any{false}, []any{"1"}, []any{1.5}, []int{-1}, []int{65536}, make([]int, fari.MaxTokens+1)} {
		h.assertErr(t, one, "nex_fari", mergeArgs(send, map[string]any{"tokens": invalid}), "tokens")
	}
	if r := h.mustCall(t, one, "nex_fari", inbox).StructuredContent.(*swarm.FariResponse); len(r.Threads) != 0 {
		t.Fatal("invalid sends changed the inbox")
	}
}
