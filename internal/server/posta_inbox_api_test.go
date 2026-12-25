package server

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/posta"
	"github.com/WillBeebe/nectere/v2/internal/postaconfig"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	libposta "github.com/WillBeebe/posta"
)

const postaSecret = "ZEBRA-PRIVATE-MARKER"

var bobNumber = strings.Repeat("b0", 64)

type postaFixture struct {
	*serverTestHarness
	t       *testing.T
	me, bob *libposta.PrivateIdentity
	cfg     postaconfig.Config
}

// newPostaFixture turns Posta on the way an operator does: with a settings file.
func newPostaFixture(t *testing.T, edit func(*postaconfig.Config), mods ...func(*Config)) *postaFixture {
	t.Helper()
	dir := t.TempDir()
	f := &postaFixture{t: t}
	for id, dst := range map[string]**libposta.PrivateIdentity{"me": &f.me, "bob": &f.bob} {
		priv, err := libposta.GenerateIdentity(id)
		if err != nil {
			t.Fatal(err)
		}
		*dst = priv
	}
	f.cfg = postaconfig.Config{
		Schema: postaconfig.Schema, Enabled: true, CheckpointDir: filepath.Join(dir, "checkpoints"),
		PublicIdentityFile: filepath.Join(dir, "me.pub.json"), PrivateIdentityFile: filepath.Join(dir, "me.json"),
	}
	if edit != nil {
		edit(&f.cfg)
	}
	if err := libposta.SavePublicIdentity(f.cfg.PublicIdentityFile, f.me.Public, false); err != nil {
		t.Fatal(err)
	}
	if err := libposta.SavePrivateIdentity(filepath.Join(dir, "me.json"), f.me, false); err != nil {
		t.Fatal(err)
	}
	mods = append(mods, func(c *Config) { writePostaConfig(t, c.DataDir, f.cfg) })
	f.serverTestHarness = newServerTestHarness(t, true, mods...)
	if f.Srv.posta.Service == nil {
		t.Fatalf("Posta did not start: %s", f.Srv.posta.reason)
	}
	return f
}

func writePostaConfig(t *testing.T, dataDir string, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	path := postaconfig.Path(dataDir)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (f *postaFixture) call(method, path string, body any, want int) map[string]any {
	f.t.Helper()
	code, raw := doJSONReq(f.t, f.serverTestHarness, method, path, body, nil, f.Token)
	if code != want {
		f.t.Fatalf("%s %s = %d, want %d: %s", method, path, code, want, raw)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		f.t.Fatalf("%s %s: %v: %s", method, path, err, raw)
	}
	return out
}

func (f *postaFixture) pinBob() {
	f.t.Helper()
	f.call("POST", "/api/posta/contacts", map[string]any{
		"action": "pin", "contact_id": "bob", "public_identity": f.bob.Public, "expected_fingerprint": f.bob.Public.Fingerprint,
		"method": "in person", "display_name": "Bob", "approved": true, "allowed_routes": []string{"direct_ssh", "offline_file"}, "ssh_host_alias": "bob-host",
		"comlink_peer_id": bobNumber,
	}, http.StatusOK)
}

func plainInvitation(summary string) libposta.Invitation {
	id, _ := libposta.NewInvitationID()
	return libposta.Invitation{Schema: libposta.InvitationSchema, InvitationID: id, WorkRef: "task:" + postaSecret + id, Action: "review", Summary: summary}
}

func (f *postaFixture) deliver(inv libposta.Invitation) string {
	f.t.Helper()
	env, err := libposta.Seal(f.bob, f.me.Public, inv, libposta.SealOptions{TTL: time.Hour})
	if err != nil {
		f.t.Fatal(err)
	}
	raw, err := json.Marshal(env)
	if err != nil {
		f.t.Fatal(err)
	}
	if got := f.call("POST", "/api/posta/receive", string(raw), http.StatusOK); got["outcome"] != "stored" || got["receipt"] == nil {
		f.t.Fatalf("receive = %v", got)
	}
	return env.EnvelopeID
}

func revOf(m map[string]any) int64 {
	return int64(m["invitation"].(map[string]any)["revision"].(float64))
}

func invState(m map[string]any) string { return m["invitation"].(map[string]any)["state"].(string) }

func TestPostaInboxIsOffByDefault(t *testing.T) {
	h := newServerTestHarness(t, true)
	code, raw := doJSONReq(t, h, "GET", "/api/inbox/invitations", nil, nil, h.Token)
	if code != http.StatusOK || !bytes.Contains(raw, []byte(`"enabled":false`)) || !bytes.Contains(raw, []byte(`"reason":"disabled"`)) {
		t.Fatalf("list = %d %s", code, raw)
	}
	for _, path := range []string{"/api/inbox/invitations/env-1/open", "/api/inbox/invitations/sync", "/api/posta/invite", "/api/posta/receive"} {
		if code, _ := doJSONReq(t, h, "POST", path, map[string]any{}, nil, h.Token); code != http.StatusServiceUnavailable {
			t.Fatalf("POST %s = %d, want 503", path, code)
		}
	}
	if _, err := os.Stat(filepath.Join(h.DataDir, "posta")); !os.IsNotExist(err) {
		t.Fatalf("an upgrade created Posta state: %v", err)
	}

	// Bad settings keep Posta off without taking the rest of the daemon down.
	bad := newServerTestHarness(t, true, func(c *Config) { writePostaConfig(t, c.DataDir, map[string]any{"enabled": true}) })
	code, raw = doJSONReq(t, bad, "GET", "/api/posta/status", nil, nil, bad.Token)
	if code != http.StatusOK || !bytes.Contains(raw, []byte("invalid_settings")) {
		t.Fatalf("status = %d %s", code, raw)
	}
	if code, _ := doJSONReq(t, bad, "GET", "/api/inbox/questions", nil, nil, bad.Token); code != http.StatusOK {
		t.Fatalf("questions = %d", code)
	}
}

func TestPostaInvitationReviewDeferDeclineAndReply(t *testing.T) {
	var logs syncBuffer
	log.SetOutput(&logs)
	defer log.SetOutput(os.Stderr)
	f := newPostaFixture(t, nil)
	f.pinBob()
	id := f.deliver(plainInvitation("please review " + postaSecret))
	base := "/api/inbox/invitations/" + id

	// Listing and showing must not open the invitation.
	for range 3 {
		list := f.call("GET", "/api/inbox/invitations", nil, http.StatusOK)
		show := f.call("GET", base, nil, http.StatusOK)
		raw, _ := json.Marshal([]any{list, show})
		if bytes.Contains(raw, []byte(postaSecret)) {
			t.Fatalf("metadata contains message text: %s", raw)
		}
		inv := show["invitation"].(map[string]any)
		if list["pending"].(float64) != 1 || inv["state"] != "received" || inv["logical_open_count"].(float64) != 0 || inv["contact_name"] != "Bob" || inv["contact_verified"] != true {
			t.Fatalf("metadata = %s", raw)
		}
	}
	rev := revOf(f.call("GET", base, nil, http.StatusOK))

	// A reply needs the private review first.
	f.call("POST", base+"/decide", map[string]any{"decision": "decline", "expected_revision": rev, "request_id": "r0", "reply": map[string]any{}}, http.StatusConflict)

	// The generic question answer route has no authority over invitations.
	code, _ := doJSONReq(t, f.serverTestHarness, "POST", "/api/inbox/questions/"+id+"/answer", map[string]any{"expected_revision": "1", "answer": "accept", "request_id": "x"}, nil, f.Token)
	if code < 400 || revOf(f.call("GET", base, nil, http.StatusOK)) != rev {
		t.Fatalf("question answer route changed an invitation (%d)", code)
	}

	opened := f.call("POST", base+"/open", map[string]any{"expected_revision": rev, "request_id": "o1"}, http.StatusOK)
	if opened["first_open"] != true || !strings.Contains(opened["message"].(map[string]any)["summary"].(string), postaSecret) {
		t.Fatalf("open = %v", opened)
	}
	again := f.call("POST", base+"/open", map[string]any{"expected_revision": revOf(opened), "request_id": "o2"}, http.StatusOK)
	if again["first_open"] != false {
		t.Fatalf("second open consumed the original again: %v", again)
	}

	deferred := f.call("POST", base+"/decide", map[string]any{"decision": "defer", "expected_revision": revOf(again), "request_id": "d1"}, http.StatusOK)
	stale := f.call("POST", base+"/decide", map[string]any{"decision": "decline", "expected_revision": rev, "request_id": "d2"}, http.StatusConflict)
	if stale["code"] != "revision_conflict" || int64(stale["current_revision"].(float64)) != revOf(deferred) || stale["current_state"] != "deferred" {
		t.Fatalf("stale decision = %v", stale)
	}
	reopened := f.call("POST", base+"/open", map[string]any{"expected_revision": revOf(deferred), "request_id": "o3"}, http.StatusOK)
	body := map[string]any{"decision": "decline", "expected_revision": revOf(reopened), "request_id": "d3", "reply": map[string]any{"summary": "not now " + postaSecret}}
	declined := f.call("POST", base+"/decide", body, http.StatusOK)
	reply, _ := declined["queued_reply"].(map[string]any)
	if invState(declined) != "declined" || reply["state"] != "queued" || reply["profile"] != "response.v1" {
		t.Fatalf("decline = %v", declined)
	}
	if replay := f.call("POST", base+"/decide", body, http.StatusOK); replay["idempotent_replay"] != true {
		t.Fatalf("replay = %v", replay)
	}
	if out := f.call("GET", "/api/posta/outbox", nil, http.StatusOK); out["count"].(float64) != 1 {
		t.Fatalf("outbox = %v", out)
	}
	if list := f.call("GET", "/api/inbox/invitations", nil, http.StatusOK); list["pending"].(float64) != 0 || list["count"].(float64) != 0 {
		t.Fatalf("declined item still listed: %v", list)
	}
	if list := f.call("GET", "/api/inbox/invitations?include_decided=true", nil, http.StatusOK); list["count"].(float64) != 1 {
		t.Fatalf("history = %v", list)
	}

	if strings.Contains(logs.String(), postaSecret) || strings.Contains(logs.String(), "bob") {
		t.Fatalf("log contains private data:\n%s", logs.String())
	}
	err := filepath.WalkDir(f.DataDir, func(path string, d os.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		raw, err := os.ReadFile(path)
		if err == nil && bytes.Contains(raw, []byte(postaSecret)) {
			t.Errorf("%s contains message text", path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestPostaInboxAdmitsOnlyTheOperator(t *testing.T) {
	const hmacKey = "posta-hmac-key-32-bytes-minimum!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatal(err)
	}
	f := newPostaFixture(t, nil, func(c *Config) { c.HMACKey = hmacKey })
	f.pinBob()
	id := f.deliver(plainInvitation("hello"))
	f.Swarms.SetExecAuthIssuer(iss)
	snap := mustInitSwarm(t, f.Swarms, swarm.InitSwarmRequest{Title: "S", GoalPurpose: "G", CoordinatorConvID: "conv-coord"})
	tryV(f.Swarms.SpawnMembersMixed(context.Background(), swarm.SpawnMembersMixedRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord",
		Members: []swarm.SpawnMemberRequest{{Name: "w1", Role: swarm.RoleWorker, Model: "auto", Brief: "worker", StartParked: true}},
	}))(t, "SpawnMembersMixed")
	cur, _ := f.Swarms.GetSwarm(snap.SwarmID)
	execTok := mintExecTokenForTestMember(t, iss, cur, "w1")

	callers := []struct {
		name  string
		hdr   map[string]string
		token string
		want  int
	}{
		{"no token", nil, "", http.StatusUnauthorized},
		{"wrong token", nil, "nope", http.StatusUnauthorized},
		{"exec token", map[string]string{execauth.HeaderExecToken: execTok}, "", http.StatusForbidden},
		{"exec token beside the sidecar token", map[string]string{execauth.HeaderExecToken: execTok}, f.Token, http.StatusUnauthorized},
		{"member headers", map[string]string{"X-Nectere-Swarm-ID": snap.SwarmID, "X-Nectere-Member": "w1"}, f.Token, http.StatusUnauthorized},
		// The question inbox lets a coordinator conversation answer. Invitations do not.
		{"signed agent conversation", map[string]string{HeaderConvID: "conv-coord", HeaderConvSig: activeconv.SignCaller(hmacKey, "conv-coord", 0, "mcp_conv_header")}, f.Token, http.StatusForbidden},
		{"forged conversation", map[string]string{HeaderConvID: "conv-coord", HeaderConvSig: "x"}, f.Token, http.StatusUnauthorized},
		{"other origin", map[string]string{"Origin": "https://evil.example"}, f.Token, http.StatusForbidden},
		{"other local port", map[string]string{"Origin": "http://127.0.0.1:9"}, f.Token, http.StatusForbidden},
		{"cross-site fetch", map[string]string{"Sec-Fetch-Site": "cross-site"}, f.Token, http.StatusForbidden},
	}
	base := "/api/inbox/invitations"
	for _, rt := range [][2]string{
		{"GET", base}, {"GET", base + "/" + id}, {"POST", base + "/" + id + "/open"}, {"POST", base + "/" + id + "/decide"},
		{"POST", base + "/" + id + "/continue"}, {"POST", base + "/sync"}, {"GET", "/api/posta/status"}, {"GET", "/api/posta/contacts"},
		{"POST", "/api/posta/contacts"}, {"POST", "/api/posta/invite"}, {"GET", "/api/posta/outbox"}, {"POST", "/api/posta/outbox/x/cancel"},
		{"POST", "/api/posta/receive"}, {"POST", "/api/posta/exchange?peer=bob"},
	} {
		for _, c := range callers {
			if code, raw := doJSONReq(t, f.serverTestHarness, rt[0], rt[1], map[string]any{}, c.hdr, c.token); code != c.want {
				t.Errorf("%s: %s %s = %d, want %d: %s", c.name, rt[0], rt[1], code, c.want, raw)
			}
		}
	}
	if got := f.call("GET", base+"/"+id, nil, http.StatusOK); invState(got) != "received" {
		t.Fatalf("a refused caller changed the invitation: %v", got)
	}
	// A caller cannot declare itself human, and must name what it is acting on.
	f.call("POST", base+"/"+id+"/open", map[string]any{"expected_revision": 1, "request_id": "a", "actor_is_human": true}, http.StatusBadRequest)
	f.call("POST", base+"/"+id+"/open", map[string]any{"request_id": "a"}, http.StatusBadRequest)
	f.call("POST", base+"/"+id+"/decide", map[string]any{"decision": "accept_offline", "request_id": "a"}, http.StatusBadRequest)
	f.call("POST", base+"/"+id+"/decide", map[string]any{"decision": "invalidated", "expected_revision": 1, "request_id": "a"}, http.StatusBadRequest)
}

func (f *postaFixture) accept(id, decision string, extra map[string]any, want int) map[string]any {
	f.t.Helper()
	base := "/api/inbox/invitations/" + id
	opened := f.call("POST", base+"/open", map[string]any{"expected_revision": revOf(f.call("GET", base, nil, 200)), "request_id": "open-" + id}, http.StatusOK)
	body := map[string]any{"decision": decision, "expected_revision": revOf(opened), "request_id": "accept-" + id}
	for k, v := range extra {
		body[k] = v
	}
	return f.call("POST", base+"/decide", body, want)
}

func TestPostaContinuationStartsOnceAndChecksItsWorkflow(t *testing.T) {
	live, consent, ran := false, false, 0
	f := newPostaFixture(t, nil, func(c *Config) {
		c.Posta = PostaRuntime{
			Live:    func(context.Context) (map[string]bool, error) { return map[string]bool{bobNumber: live}, nil },
			Consent: func(context.Context, string, string) (bool, error) { return consent, nil },
			Workflows: map[string]PostaContinueFunc{"speculum_reproduce": func(context.Context, posta.ContinuationOperation) (any, error) {
				ran++
				return "ok", nil
			}},
		}
	})
	f.pinBob()

	t.Run("manual", func(t *testing.T) {
		id := f.deliver(plainInvitation("one"))
		op := f.accept(id, "accept_offline", nil, http.StatusOK)["operation"].(map[string]any)
		path := "/api/inbox/invitations/" + id + "/continue"
		f.call("POST", path, map[string]any{"operation_id": "op-other"}, http.StatusConflict)
		f.call("POST", path, map[string]any{"operation_id": op["operation_id"], "outcome": "completed"}, http.StatusConflict)
		started := f.call("POST", path, map[string]any{"operation_id": op["operation_id"]}, http.StatusOK)
		if started["operation"].(map[string]any)["state"] != "running" {
			t.Fatalf("continue = %v", started)
		}
		f.call("POST", path, map[string]any{"operation_id": op["operation_id"]}, http.StatusConflict)
		done := f.call("POST", path, map[string]any{"operation_id": op["operation_id"], "outcome": "completed", "reference": "note-1"}, http.StatusOK)
		if done["operation"].(map[string]any)["state"] != "completed" {
			t.Fatalf("outcome = %v", done)
		}
		if list := f.call("GET", "/api/inbox/invitations", nil, http.StatusOK); list["count"].(float64) != 0 {
			t.Fatalf("finished work is still listed: %v", list)
		}
	})

	t.Run("live call", func(t *testing.T) {
		id := f.deliver(plainInvitation("two"))
		op := f.accept(id, "accept_live", nil, http.StatusOK)["operation"].(map[string]any)
		path, body := "/api/inbox/invitations/"+id+"/continue", map[string]any{"operation_id": op["operation_id"]}
		if got := f.call("POST", path, body, http.StatusConflict); got["code"] != "peer_unavailable" {
			t.Fatalf("offline peer = %v", got)
		}
		live = true
		if got := f.call("POST", path, body, http.StatusConflict); got["code"] != "consent_required" {
			t.Fatalf("no consent = %v", got)
		}
		consent = true
		got := f.call("POST", path, body, http.StatusOK)
		if got["result"].(map[string]any)["comlink_number"] != bobNumber || got["operation"].(map[string]any)["state"] != "running" {
			t.Fatalf("ticket = %v", got)
		}
		f.call("POST", path, body, http.StatusConflict)
	})

	t.Run("typed workflow", func(t *testing.T) {
		digest := "sha256:" + strings.Repeat("ab", 32)
		id := f.deliver(sampleReproduce(t, digest))
		if got := f.accept(id, "accept_offline", nil, http.StatusConflict); got["code"] != "workflow_inputs_required" {
			t.Fatalf("accept without inputs = %v", got)
		}
		// The built-in kinds must not be a way around the typed workflow.
		for _, kind := range []string{postaWorkflowManual, postaWorkflowLiveCall} {
			f.accept2(id, map[string]any{"workflow_kind": kind, "input_digests_hash": digest, "policy_revision": "p1"}, http.StatusConflict)
		}
		op := f.accept2(id, map[string]any{"workflow_kind": "speculum_reproduce", "input_digests_hash": digest, "policy_revision": "p1"}, http.StatusOK)["operation"].(map[string]any)
		path := "/api/inbox/invitations/" + id + "/continue"
		f.call("POST", path, map[string]any{"operation_id": op["operation_id"], "outcome": "completed"}, http.StatusConflict)
		if got := f.call("POST", path, map[string]any{"operation_id": op["operation_id"]}, http.StatusOK); got["result"] != "ok" || ran != 1 {
			t.Fatalf("workflow = %v (ran %d)", got, ran)
		}
		delete(f.Srv.posta.Workflows, "speculum_reproduce")
		if got := f.call("POST", path, map[string]any{"operation_id": op["operation_id"]}, http.StatusConflict); got["code"] != "workflow_not_connected" || ran != 1 {
			t.Fatalf("missing workflow = %v", got)
		}
	})
}

// accept2 accepts an invitation that is already open.
func (f *postaFixture) accept2(id string, op map[string]any, want int) map[string]any {
	f.t.Helper()
	base := "/api/inbox/invitations/" + id
	return f.call("POST", base+"/decide", map[string]any{
		"decision": "accept_offline", "expected_revision": revOf(f.call("GET", base, nil, 200)), "request_id": "typed-" + id, "operation": op,
	}, want)
}

func sampleReproduce(t *testing.T, digest string) libposta.Invitation {
	t.Helper()
	p := libposta.ReproduceProfile{PolicyRef: "speculum-default-v1", SourceDigest: digest, RecipeDigest: digest}
	id, _ := libposta.NewInvitationID()
	inv, err := p.ToInvitation(libposta.InvitationMeta{InvitationID: id, WorkRef: "task:1", Summary: "reproduce"})
	if err != nil {
		t.Fatal(err)
	}
	return inv
}

func TestPostaInvitePreviewQueueAndSyncAreSeparate(t *testing.T) {
	f := newPostaFixture(t, func(c *postaconfig.Config) {
		// A client that always fails stands in for "no approved connection".
		c.SSH.Binary = "/usr/bin/false"
	})
	f.pinBob()
	inv := map[string]any{"work_ref": "task:9", "action": "review", "summary": "look at this"}
	body := map[string]any{"contact_id": "bob", "invitation": inv, "ttl_seconds": 3600, "dry_run": true}
	p := f.call("POST", "/api/posta/invite", body, http.StatusOK)["preview"].(map[string]any)
	if p["fingerprint"] != f.bob.Public.Fingerprint || p["route_id"] != "direct_ssh" || p["blocked"] != nil || !strings.HasPrefix(p["content_sha256"].(string), "sha256:") {
		t.Fatalf("preview = %v", p)
	}
	if out := f.call("GET", "/api/posta/outbox", nil, http.StatusOK); out["count"].(float64) != 0 {
		t.Fatalf("a preview queued mail: %v", out)
	}

	body["dry_run"], body["request_id"] = false, "inv-1"
	body["expected_fingerprint"], body["expected_content_sha256"] = p["fingerprint"], p["content_sha256"]
	inv["summary"] = "something else"
	if got := f.call("POST", "/api/posta/invite", body, http.StatusConflict); got["code"] != "preview_changed" {
		t.Fatalf("changed text = %v", got)
	}
	inv["summary"] = "look at this"
	first := f.call("POST", "/api/posta/invite", body, http.StatusOK)
	second := f.call("POST", "/api/posta/invite", body, http.StatusOK)
	q := first["queued"].(map[string]any)
	if q["state"] != "queued" || q["attempt_count"].(float64) != 0 || first["sent"] != false || second["queued"].(map[string]any)["outbox_id"] != q["outbox_id"] {
		t.Fatalf("queue = %v then %v", first, second)
	}

	dry := f.call("POST", "/api/inbox/invitations/sync", map[string]any{"dry_run": true, "send": true}, http.StatusOK)
	if len(dry["would_send"].([]any)) != 1 {
		t.Fatalf("sync dry run = %v", dry)
	}
	// Without send, a sync stays on this machine.
	if got := f.call("POST", "/api/inbox/invitations/sync", nil, http.StatusOK); got["sent"] != nil || got["reconciled"] == nil {
		t.Fatalf("local sync = %v", got)
	}
	got := f.call("POST", "/api/inbox/invitations/sync", map[string]any{"send": true}, http.StatusOK)
	if got["sent"].(map[string]any)["needs_operator"].(float64) != 1 {
		t.Fatalf("send without a connection = %v", got)
	}
	out := f.call("GET", "/api/posta/outbox", nil, http.StatusOK)["outbox"].([]any)[0].(map[string]any)
	if out["state"] != "queued" {
		t.Fatalf("outbox = %v", out)
	}

	dest := filepath.Join(t.TempDir(), "out.posta.json")
	f.call("POST", "/api/posta/outbox/"+q["outbox_id"].(string)+"/export", map[string]any{"path": "relative.json"}, http.StatusBadRequest)
	f.call("POST", "/api/posta/outbox/"+q["outbox_id"].(string)+"/export", map[string]any{"path": dest}, http.StatusOK)
	if raw, err := os.ReadFile(dest); err != nil || bytes.Contains(raw, []byte("look at this")) {
		t.Fatalf("export = %v", err)
	}

	bad := map[string]any{"contact_id": "bob", "dry_run": true, "invitation": map[string]any{"work_ref": "x", "action": "run-this", "summary": "s"}}
	if got := f.call("POST", "/api/posta/invite", bad, http.StatusBadRequest); got["code"] != "invalid_invitation" {
		t.Fatalf("bad action = %v", got)
	}

	off := newPostaFixture(t, nil)
	if got := off.call("POST", "/api/inbox/invitations/sync", map[string]any{"send": true}, http.StatusConflict); got["code"] != "sending_not_configured" {
		t.Fatalf("no client = %v", got)
	}
}

func TestPostaContactChangesNeedTheCheckedFingerprint(t *testing.T) {
	f := newPostaFixture(t, nil)
	pin := map[string]any{"action": "pin", "contact_id": "bob", "public_identity": f.bob.Public, "method": "phone", "approved": true}
	dry := map[string]any{"dry_run": true}
	for k, v := range pin {
		dry[k] = v
	}
	if got := f.call("POST", "/api/posta/contacts", dry, http.StatusOK); got["fingerprint"] != f.bob.Public.Fingerprint {
		t.Fatalf("dry run = %v", got)
	}
	if got := f.call("POST", "/api/posta/contacts", pin, http.StatusConflict); got["code"] != "fingerprint_mismatch" {
		t.Fatalf("pin without fingerprint = %v", got)
	}
	if got := f.call("GET", "/api/posta/contacts", nil, http.StatusOK); got["count"].(float64) != 0 {
		t.Fatalf("a refused pin was saved: %v", got)
	}
	f.pinBob()
	id := f.deliver(plainInvitation("before"))

	// Editing one field leaves the others alone.
	f.call("POST", "/api/posta/contacts", map[string]any{"action": "update", "contact_id": "bob", "display_name": "Robert"}, http.StatusOK)
	c := f.call("GET", "/api/posta/contacts", nil, http.StatusOK)["contacts"].([]any)[0].(map[string]any)["contact"].(map[string]any)
	if c["display_name"] != "Robert" || c["ssh_host_alias"] != "bob-host" || c["approved"] != true {
		t.Fatalf("update = %v", c)
	}

	f.call("POST", "/api/posta/contacts", map[string]any{"action": "revoke", "contact_id": "bob"}, http.StatusConflict)
	f.call("POST", "/api/posta/contacts", map[string]any{"action": "revoke", "contact_id": "bob", "expected_fingerprint": f.bob.Public.Fingerprint, "reason": "lost laptop"}, http.StatusOK)
	if got := f.call("GET", "/api/inbox/invitations/"+id, nil, http.StatusOK); invState(got) != "invalidated" {
		t.Fatalf("revoked contact's invitation = %v", got)
	}
	f.call("POST", "/api/posta/contacts", map[string]any{"action": "update", "contact_id": "bob", "approved": true}, http.StatusConflict)

	// The old key stays refused; a newly checked key works.
	pin["expected_fingerprint"] = f.bob.Public.Fingerprint
	f.call("POST", "/api/posta/contacts", pin, http.StatusConflict)
	next, err := libposta.GenerateIdentity("bob")
	if err != nil {
		t.Fatal(err)
	}
	f.bob = next
	pin["public_identity"], pin["expected_fingerprint"] = next.Public, next.Public.Fingerprint
	f.call("POST", "/api/posta/contacts", pin, http.StatusOK)
	f.deliver(plainInvitation("after"))
}

func TestPostaLockedKeyIsNotReportedAsRevoked(t *testing.T) {
	f := newPostaFixture(t, func(c *postaconfig.Config) { c.PrivateIdentityFile = "" })
	f.pinBob()
	env, err := libposta.Seal(f.bob, f.me.Public, plainInvitation("locked"), libposta.SealOptions{TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(env)
	if got := f.call("POST", "/api/posta/receive", string(raw), http.StatusOK); got["outcome"] != "stored_unsigned" {
		t.Fatalf("receive = %v", got)
	}
	base := "/api/inbox/invitations/" + env.EnvelopeID
	show := f.call("GET", base, nil, http.StatusOK)
	if inv := show["invitation"].(map[string]any); inv["blocked"] != "key_locked" {
		t.Fatalf("show = %v", show)
	}
	for path, body := range map[string]map[string]any{
		"/open":   {"expected_revision": revOf(show), "request_id": "a"},
		"/decide": {"decision": "defer", "expected_revision": revOf(show), "request_id": "b"},
	} {
		if got := f.call("POST", base+path, body, http.StatusLocked); got["code"] != "key_locked" {
			t.Fatalf("%s = %v", path, got)
		}
	}
}

func TestPostaMCPViewFollowsTheSettingsFile(t *testing.T) {
	const hmacKey = "posta-hmac-key-32-bytes-minimum!"
	exec := &mcp.Executor{HMACKey: hmacKey}
	f := newPostaFixture(t, nil, func(c *Config) { c.HMACKey, c.MCP = hmacKey, exec })
	f.pinBob()
	id := f.deliver(plainInvitation("mcp"))
	ask := func(conv string) mcp.CallResult {
		args := map[string]any{"action": "list", "view": "invitations"}
		args[activeconv.CallerConvField], args[activeconv.CallerStepField] = conv, 1
		args[activeconv.CallerSigField] = activeconv.SignCaller(hmacKey, conv, 1, "nex_inbox")
		return exec.Execute(context.Background(), "nex_inbox", args)
	}
	if res := ask("conv-1"); !res.IsError {
		t.Fatalf("no delegation, but got %+v", res)
	}
	share := func(d ...postaconfig.Delegation) {
		f.cfg.MCPDelegations = d
		writePostaConfig(t, f.DataDir, f.cfg)
	}
	exp := time.Now().Add(time.Hour)
	share(postaconfig.Delegation{ConversationID: "conv-1", Scope: postaconfig.ScopeCounts, Contacts: []string{"bob"}, ExpiresAt: exp})
	res := ask("conv-1")
	raw, _ := json.Marshal(res)
	if res.IsError || !bytes.Contains(raw, []byte(`"pending":1`)) || bytes.Contains(raw, []byte(id)) || bytes.Contains(raw, []byte("bob")) {
		t.Fatalf("counts = %s", raw)
	}
	if res := ask("conv-2"); !res.IsError {
		t.Fatalf("another conversation got %+v", res)
	}
	share(postaconfig.Delegation{ConversationID: "conv-1", Scope: postaconfig.ScopeMetadata, Contacts: []string{"bob"}, ExpiresAt: exp})
	raw, _ = json.Marshal(ask("conv-1"))
	if !bytes.Contains(raw, []byte(id)) || bytes.Contains(raw, []byte("bob")) || bytes.Contains(raw, []byte(postaSecret)) {
		t.Fatalf("metadata = %s", raw)
	}
	share(postaconfig.Delegation{ConversationID: "conv-1", Scope: postaconfig.ScopeMetadata, Contacts: []string{"carol"}, ExpiresAt: exp})
	raw, _ = json.Marshal(ask("conv-1"))
	if !bytes.Contains(raw, []byte(`"pending":0`)) {
		t.Fatalf("other contact = %s", raw)
	}
	share()
	if res := ask("conv-1"); !res.IsError {
		t.Fatalf("withdrawn delegation still works: %+v", res)
	}
}

func TestPostaInvitationAssets(t *testing.T) {
	read := func(parts ...string) string {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(append([]string{"assets"}, parts...)...))
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	css := read("posta_invitations.css")
	if !strings.HasPrefix(css, "/* Code generated by faricss. Sources: posta_invitations.fari. DO NOT EDIT. */") || strings.Contains(css, "--vscode-") {
		t.Fatal("posta_invitations.css was not generated from its Fari source")
	}
	if !strings.Contains(read("index.html"), `href="/posta_invitations.css"`) {
		t.Fatal("index.html does not load the stylesheet")
	}
	h := newServerTestHarness(t, false)
	if rec := h.doRec("GET", "/posta_invitations.css", nil); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), ".pi-view") {
		t.Fatalf("GET stylesheet = %d", rec.Code)
	}
	js := read("js", "06_posta_invitations.js")
	for _, bad := range []string{
		"innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(", "localStorage", "sessionStorage", "indexedDB",
		"Notification", "caches.", "console.", "sendWorkspaceMessage", "postMessage", ".href", "etag",
	} {
		if strings.Contains(js, bad) {
			t.Errorf("06_posta_invitations.js uses %s", bad)
		}
	}
}

func TestPostaInvitationsUI(t *testing.T) {
	prelude := `
function makeNode(tag) {
  const attrs = {}, ls = {};
  let classes = new Set();
  let text = '';
  const node = {
    tagName: String(tag).toUpperCase(), value: '', type: '', checked: false, disabled: false, childNodes: [],
    get className() { return [...classes].join(' '); },
    set className(v) { classes = new Set(String(v).split(/\s+/).filter(Boolean)); },
    get textContent() { return text + this.childNodes.map((c) => c.textContent).join(''); },
    set textContent(v) { text = String(v); this.childNodes = this.childNodes.filter((c) => c._keep); },
    classList: {
      add(c) { classes.add(c); }, remove(c) { classes.delete(c); }, contains(c) { return classes.has(c); },
      toggle(c, on) { if (on === undefined ? !classes.has(c) : on) classes.add(c); else classes.delete(c); },
    },
    get firstChild() { return this.childNodes[0] || null; },
    setAttribute(k, v) { attrs[k] = String(v); if (k === 'aria-selected') __mutated(); }, getAttribute(k) { return attrs[k]; },
    appendChild(c) { this.childNodes.push(c); return c; },
    removeChild(c) { this.childNodes = this.childNodes.filter((x) => x !== c); },
    replaceChildren(...c) { this.childNodes = c; },
    contains(x) { return x === this || this.childNodes.some((c) => c.contains(x)); },
    querySelector(sel) { return walk(this, (n) => n !== this && n.classList.contains(sel.slice(1)))[0] || null; },
    addEventListener(ev, fn) { (ls[ev] = ls[ev] || []).push(fn); },
    removeEventListener(ev, fn) { ls[ev] = (ls[ev] || []).filter((f) => f !== fn); },
    fire(ev) { for (const fn of (ls[ev] || []).slice()) fn({ type: ev, preventDefault() {} }); },
  };
  return node;
}
function walk(n, pred, out = []) {
  if (pred(n)) out.push(n);
  for (const c of n.childNodes) walk(c, pred, out);
  return out;
}
const __nodes = { 'btn-inbox-toggle': makeNode('button'), 'inbox-open-badge': makeNode('span'), 'all-swarms-inbox': makeNode('section') };
__nodes['all-swarms-inbox'].classList.add('hidden');
globalThis.document = {
  hidden: false, readyState: 'complete', activeElement: null,
  getElementById: (id) => __nodes[id] || null, createElement: makeNode, addEventListener() {}, removeEventListener() {},
};
window.addEventListener = () => {}; window.removeEventListener = () => {};
const __observers = [];
// Like a browser, report every setAttribute call, even one that changes nothing.
let __deliveries = 0, __queued = false;
function __mutated() {
  if (__queued || !__observers.length) return;
  __queued = true;
  Promise.resolve().then(() => {
    __queued = false;
    __deliveries += 1;
    __observers.forEach((o) => o.fn());
  });
}
window.MutationObserver = class { constructor(fn) { this.fn = fn; __observers.push(this); } observe() {} disconnect() { this.fn = () => {}; } };
const __timers = [];
window.setInterval = globalThis.setInterval = (fn, ms) => { __timers.push({ fn, ms, live: true }); return __timers.length; };
window.clearInterval = globalThis.clearInterval = (id) => { __timers[id - 1].live = false; };
const __expiry = [];
window.setTimeout = (fn, ms) => { __expiry.push({ fn, ms, live: true }); return __expiry.length; };
window.clearTimeout = (id) => { __expiry[id - 1].live = false; };
const __calls = [];
const SECRET = '<img src=x onerror=boom> secret';
let __server = { enabled: false, reason: 'disabled', invitations: [], pending: 0 };
let __fail = null;
const __item = {
  envelope_id: 'e/1', sender_id: 'bob', contact_name: '<b>Bob</b>', contact_verified: true, sender_fingerprint: 'sha256:aa', state: 'received', revision: 0,
  logical_open_count: 0, effective_expires_at: '2027-01-01T00:00:00Z', actions: ['open', 'defer', 'decline'],
};
globalThis.__nectere = { api: {
  isHostOccluded: () => false,
  async fetch(path, opts) {
    const body = opts.body ? JSON.parse(opts.body) : null;
    __calls.push({ m: opts.method, path, body });
    if (__fail && opts.method === 'POST') { const e = __fail; __fail = null; throw e; }
    if (path.startsWith('/api/inbox/invitations') && opts.method === 'GET') return JSON.parse(JSON.stringify(__server));
    if (path === '/api/posta/outbox') return { outbox: [{ state: 'queued', route_id: 'direct_ssh' }, { state: 'queued', route_id: 'offline_file' }] };
    if (path.endsWith('/open')) {
      Object.assign(__item, { state: 'opened_review', revision: 1, logical_open_count: 1, route_target: 'manual_legacy', actions: ['open', 'defer', 'accept', 'decline'] });
      return { message: { summary: SECRET, action: 'review', work_ref: 'task:1' }, review_copy_expires_at: new Date(Date.now() + 60000).toISOString() };
    }
    if (path.endsWith('/decide')) { __server.invitations = []; __server.pending = 0; return { queued_reply: body.reply ? {} : null }; }
    return { questions: [], handoffs: [], reconciled: {} };
  },
} };
`
	body := `
runPromise((async () => {
const settle = async () => { for (let i = 0; i < 30; i += 1) await Promise.resolve(); };
const panel = __nodes['all-swarms-inbox'];
const byText = (t) => walk(panel, (n) => n.tagName === 'BUTTON' && n.textContent === t)[0];
const tab = () => walk(panel, (n) => n.classList.contains('pi-tab'))[0];
const posts = () => __calls.filter((c) => c.m === 'POST');
const pi = globalThis.__nectere.postaInvitations;
await settle();
assert(tab() && tab().classList.contains('hidden'), 'no tab while Posta is off');

__server = { enabled: true, invitations: [__item], pending: 1 };
await pi.refresh();
const badge = walk(__nodes['btn-inbox-toggle'], (n) => n.classList.contains('pi-badge'))[0];
assert(badge.textContent === '1' && !badge.classList.contains('hidden'), 'separate count is shown');
assert(!tab().classList.contains('hidden'), 'tab appears');

globalThis.__nectere.questionInbox.open();
await settle();
tab().fire('click');
await settle();
const deliveries = __deliveries;
await settle();
assert(__deliveries === deliveries, 'the tab observer does not trigger itself');
assert(panel.classList.contains('is-invitations') && tab().getAttribute('aria-selected') === 'true', 'tab is active');
assert(walk(panel, (n) => n.getAttribute('role') === 'tab' && n.getAttribute('aria-selected') === 'true').length === 1, 'one tab is selected');
assert(walk(panel, (n) => n.textContent === '<b>Bob</b>' && !n.childNodes.length).length === 1, 'the name is plain text');
assert(posts().length === 0, 'looking at the list opens nothing');

byText('Open privately').fire('click');
await settle();
assert(posts().length === 1 && posts()[0].path === '/api/inbox/invitations/e%2F1/open' && posts()[0].body.expected_revision === 0 && posts()[0].body.request_id, 'open names its revision');
assert(panel.textContent.includes(SECRET) && walk(panel, (n) => n.tagName === 'IMG').length === 0, 'the message is plain text');

// The question module repaints its tabs on its own timer.
globalThis.__nectere.questionInbox.setTab('questions');
__observers.forEach((o) => o.fn());
assert(walk(panel, (n) => n.getAttribute('role') === 'tab' && n.getAttribute('aria-selected') === 'true').length === 1, 'still one selected tab');

// Leaving drops the text, whichever way the operator leaves.
walk(panel, (n) => n.textContent === 'Questions' && n.tagName === 'BUTTON')[0].fire('click');
assert(!panel.textContent.includes(SECRET) && !panel.classList.contains('is-invitations'), 'another tab drops the text');
tab().fire('click'); await settle();
assert(!panel.textContent.includes(SECRET), 'the text does not come back by itself');
byText('Read again').fire('click'); await settle();
assert(panel.textContent.includes(SECRET), 'opened again');
globalThis.__nectere.questionInbox.close();
__observers.forEach((o) => o.fn());
assert(!panel.textContent.includes(SECRET), 'closing the panel drops the text');
globalThis.__nectere.questionInbox.open();
tab().fire('click'); await settle();
byText('Read again').fire('click'); await settle();
const timer = __expiry.filter((x) => x.live).pop();
assert(timer && timer.ms > 0 && timer.ms <= 60000, 'expiry timer is set');
timer.fn(); await settle();
assert(!panel.textContent.includes(SECRET), 'expiry drops the text');

// A reply being typed survives a background refresh.
byText('Read again').fire('click'); await settle();
let ta = walk(panel, (n) => n.tagName === 'TEXTAREA')[0];
ta.value = 'no thanks'; ta.fire('input');
document.activeElement = ta;
__timers.filter((x) => x.live && x.ms === 15000).forEach((x) => x.fn()); await settle();
assert(walk(panel, (n) => n === ta).length === 1, 'the text box was not replaced');
document.activeElement = null;

const before = posts().length;
byText('Decline').fire('click'); await settle();
assert(posts().length === before, 'one click does not decline');
__fail = Object.assign(new Error('this item changed since you last read it'), { status: 409 });
byText('Confirm: decline').fire('click'); await settle();
assert(panel.textContent.includes('this item changed'), 'the error is shown');
byText('Decline').fire('click');
byText('Confirm: decline').fire('click'); await settle();
const sent = posts().slice(-2).map((c) => c.body);
assert(sent[0].decision === 'decline' && sent[0].expected_revision === 1 && sent[0].reply.summary === 'no thanks', 'decline carries the reply');
assert(sent[0].request_id === sent[1].request_id, 'a retry of the same step keeps its ID');
assert(panel.textContent.includes('queued, not sent') && !panel.textContent.includes(SECRET), 'saved, and the text is gone');
assert(badge.classList.contains('hidden'), 'count is cleared');

byText('Check for mail').fire('click'); await settle();
assert(posts().pop().body.send === false, 'checking does not send');
byText('Send 1 queued').fire('click'); await settle();
assert(posts().pop().body.send === true, 'sending is its own step');

pi.destroy();
assert(__timers.filter((x) => x.live && x.ms === 60000).length === 0, 'timers stop');
globalThis.__nectere.questionInbox.destroy();
})());
`
	runJSHarness(t, "posta_invitations_ui", []string{"assets/js/05_question_inbox.js", "assets/js/06_posta_invitations.js"}, false, prelude, body)
}

// Pausing the watcher leaves everything else on: delivered mail still arrives,
// and a file in the spool waits for an explicit sync.
func TestPostaWatcherCanBePausedAlone(t *testing.T) {
	spooled := func(f *postaFixture) string {
		t.Helper()
		env, err := libposta.Seal(f.bob, f.me.Public, plainInvitation("spooled"), libposta.SealOptions{TTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(env)
		if err := os.WriteFile(filepath.Join(f.DataDir, "posta", "spool", "incoming", env.EnvelopeID+".posta.json"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		return "/api/inbox/invitations/" + env.EnvelopeID
	}
	on := newPostaFixture(t, nil)
	if st := on.call("GET", "/api/posta/status", nil, http.StatusOK); st["watcher_paused"] != false || on.Srv.posta.watcher == nil {
		t.Fatalf("default = %v", st)
	}

	f := newPostaFixture(t, func(c *postaconfig.Config) { c.PauseWatcher = true })
	if st := f.call("GET", "/api/posta/status", nil, http.StatusOK); st["watcher_paused"] != true || f.Srv.posta.watcher != nil {
		t.Fatalf("paused = %v", st)
	}
	f.pinBob()
	f.deliver(plainInvitation("still arrives"))
	path := spooled(f)
	f.call("GET", path, nil, http.StatusNotFound)
	f.call("POST", "/api/inbox/invitations/sync", nil, http.StatusOK)
	f.call("GET", path, nil, http.StatusOK)
	f.Srv.Close() // Must not wait for a watcher that never started.
}
