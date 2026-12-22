package swarm

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestMemberPinDecisionReplay(t *testing.T) {
	_, d, err := evaluateMemberPinPolicy(memberPinPolicyInput{
		RawModel: "private/catalog-model", Role: RoleWorker, StrictModelPin: true,
	})
	noErr(t, err, "classify strict worker pin")
	src, err := os.ReadFile("member_pin_policy.fari")
	noErr(t, err, "read policy")
	wantEq(t, d.SourceSHA256, fmt.Sprintf("%x", sha256.Sum256(src)), "compiled source")
	wantEq(t, d.Rule, "classify.force_strict", "rule")
	wantEq(t, d.Outcome, "grant", "ruling")
	wantTrue(t, d.Reason != "", "pin ruling needs an explanation")
	wantEq(t, d.Facts, model.PinFacts{StrictFlag: true, WorkerLike: true}, "facts")

	for _, tc := range []struct {
		name string
		edit func(*model.PinDecision)
		want string
	}{
		{"original", func(*model.PinDecision) {}, "match"},
		{"no record", func(d *model.PinDecision) { *d = model.PinDecision{} }, "unavailable"},
		{"older policy", func(d *model.PinDecision) { d.SourceSHA256 = strings.Repeat("0", 64) }, "different_source"},
		{"different rule", func(d *model.PinDecision) { d.Rule = "classify.automatic" }, "changed"},
		{"different outcome", func(d *model.PinDecision) { d.Outcome = "fail" }, "changed"},
		{"different reason", func(d *model.PinDecision) { d.Reason = "" }, "changed"},
		{"different classification", func(d *model.PinDecision) { d.Facts.StrictFlag = false }, "changed"},
		{"conflicting facts", func(d *model.PinDecision) { d.Facts.AllowSpill = true }, "changed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record := d
			tc.edit(&record)
			wantEq(t, ReplayMemberPinDecision(record), tc.want, "replay")
		})
	}
}

func TestMemberPinDecisionStorage(t *testing.T) {
	f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
		"conv-pin-storage", "Pin replay", "Keep only classifier inputs and explanation")
	w := f.spawn("private-worker", RoleWorker, "flash-lite", func(r *SpawnMemberRequest) {
		r.Brief = "private worker instructions"
		r.StartParked = true
	})
	raw, err := json.Marshal(w)
	noErr(t, err, "marshal member")
	var decoded MemberRecord
	noErr(t, json.Unmarshal(raw, &decoded), "restore member")
	wantEq(t, decoded.PinDecision, w.PinDecision, "restored pin")
	wantEq(t, ReplayMemberPinDecision(decoded.PinDecision), "match", "restored pin replay")

	var wire struct {
		Decision json.RawMessage `json:"pin_decision"`
	}
	noErr(t, json.Unmarshal(raw, &wire), "isolate decision")
	for _, secret := range []string{w.Name, w.Brief, w.ConversationID, w.PublicID, "flash-lite"} {
		if secret != "" && bytes.Contains(wire.Decision, []byte(secret)) {
			t.Fatal("pin record leaked member or model details")
		}
	}
	var payload map[string]json.RawMessage
	noErr(t, json.Unmarshal(wire.Decision, &payload), "decode decision")
	wantEq(t, len(payload), 5, "only source, rule, outcome, reason and facts")
	var facts map[string]bool
	noErr(t, json.Unmarshal(payload["facts"], &facts), "pin facts must be booleans")
	wantEq(t, len(facts), 7, "pin fact count")
	for _, name := range []string{"raw_empty", "auto_request", "explicit_flag", "strict_flag", "allow_spill", "worker_like", "verifier_reserve"} {
		_, ok := facts[name]
		wantTrue(t, ok, "missing pin fact %q", name)
	}

	for _, transport := range []string{TransportExec, TransportLocal} {
		worker := f.spawn("zero-"+transport, RoleWorker, "", func(r *SpawnMemberRequest) {
			r.QuotaClass, r.Transport, r.StartParked = QuotaClassZeroToken, transport, true
		})
		wantEq(t, ReplayMemberPinDecision(worker.PinDecision), "unavailable", transport)
		raw, err := json.Marshal(worker)
		noErr(t, err, "marshal zero-token worker")
		wantTrue(t, !bytes.Contains(raw, []byte(`"pin_decision"`)), "member without placement should omit pin_decision")
	}
	var legacy MemberRecord
	noErr(t, json.Unmarshal([]byte(`{"name":"worker"}`), &legacy), "legacy member")
	wantEq(t, ReplayMemberPinDecision(legacy.PinDecision), "unavailable", "legacy replay")
}
