package exchange

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
)

type offerHarness struct {
	req       *endpoint
	prov      *endpoint
	reqDir    string
	provDir   string
	provWS    string
	call      string
	rpcCount  int
	intercept func(ctx context.Context, peer string, reqRaw []byte, next func([]byte) ([]byte, error)) ([]byte, error)
}

func newOfferHarness(t *testing.T, clock func() time.Time) *offerHarness {
	t.Helper()
	reqKeys, err := newKeys("requester")
	if err != nil {
		t.Fatal(err)
	}
	provKeys, err := newKeys("provider")
	if err != nil {
		t.Fatal(err)
	}
	reqPins, err := reqKeys.public()
	if err != nil {
		t.Fatal(err)
	}
	provPins, err := provKeys.public()
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/tmp", "nx-offer-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	reqDir := filepath.Join(root, "req")
	reqWS := filepath.Join(root, "req-ws")
	provDir := filepath.Join(root, "prov")
	provWS := filepath.Join(root, "prov-ws")
	for _, d := range []string{reqDir, filepath.Join(reqWS, "out"), provDir, filepath.Join(provWS, "out")} {
		makePrivateDir(t, d)
	}
	reqSpec := leaseworker.Spec{
		Workspace:      reqWS,
		Command:        []string{"/bin/sh", "-ec", "echo req-secret > out/req.txt"},
		WriteDirs:      []string{"out"},
		CPUPercent:     100,
		MemoryBytes:    1 << 30,
		TimeoutSeconds: 60,
	}
	provSpec := leaseworker.Spec{
		Workspace:      provWS,
		Command:        []string{"/usr/bin/env", "SECRET_CMD=do-not-disclose", "/bin/sh", "-ec", "echo ok > out/result.txt"},
		WriteDirs:      []string{"out"},
		CPUPercent:     100,
		MemoryBytes:    1 << 30,
		TimeoutSeconds: 90,
	}
	peerReq := strings.Repeat("a", 128)
	peerProv := strings.Repeat("b", 128)
	daemonReq := strings.Repeat("1", 64)
	daemonProv := strings.Repeat("2", 64)

	reqCfg := Config{
		Dir:        reqDir,
		Credential: "keychain:00112233445566778899aabbccddeeff",
		Machine:    fabrica.Machine{ID: "requester", CPUMilli: 1000, MemoryMiB: 1024},
		Profile: compute.Profile{
			Name:      "req-profile",
			Isolation: compute.Cooperative,
			Outputs:   []string{"out/req.txt"},
			Spec:      reqSpec,
		},
		Peer:     peerProv,
		DaemonID: daemonProv,
		Pins:     provPins,
		Enabled:  true,
	}
	provCfg := Config{
		Dir:        provDir,
		Credential: "keychain:ffeeddccbbaa99887766554433221100",
		Machine:    fabrica.Machine{ID: "provider", CPUMilli: 1000, MemoryMiB: 1024},
		Profile: compute.Profile{
			Name:      "prov-profile",
			Isolation: compute.Cooperative,
			Outputs:   []string{"out/result.txt"},
			Spec:      provSpec,
		},
		Peer:     peerReq,
		DaemonID: daemonReq,
		Pins:     reqPins,
		Enabled:  true,
	}
	if err := reqCfg.validate(); err != nil {
		t.Fatalf("reqCfg.validate: %v", err)
	}
	if err := provCfg.validate(); err != nil {
		t.Fatalf("provCfg.validate: %v", err)
	}

	ledger, err := compute.OpenLedger(compute.LedgerConfig{
		Path:    filepath.Join(provDir, "provider.sqlite"),
		Machine: provCfg.Machine,
		Key:     provKeys.Grant,
		Now:     clock,
	})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	t.Cleanup(func() { _ = ledger.Close() })

	h := &offerHarness{
		reqDir:  reqDir,
		provDir: provDir,
		provWS:  provWS,
		call:    "call-offer-1",
	}
	h.req = &endpoint{
		config: reqCfg,
		keys:   reqKeys,
		clock:  clock,
		circuitFn: func() (comlinkbridge.Carrier, string, error) {
			if h.call == "" {
				return nil, "", errUnavailable
			}
			return nil, h.call, nil
		},
		rpcFn: func(ctx context.Context, peer string, payload []byte) ([]byte, error) {
			h.rpcCount++
			if peer != peerProv {
				return nil, errUnavailable
			}
			next := func(raw []byte) ([]byte, error) {
				return h.prov.handle(ctx, peerReq, h.call, raw)
			}
			if h.intercept != nil {
				return h.intercept(ctx, peer, payload, next)
			}
			return next(payload)
		},
	}
	h.prov = &endpoint{
		config: provCfg,
		keys:   provKeys,
		ledger: ledger,
		clock:  clock,
		circuitFn: func() (comlinkbridge.Carrier, string, error) {
			if h.call == "" {
				return nil, "", errUnavailable
			}
			return nil, h.call, nil
		},
		rpcFn: func(ctx context.Context, peer string, payload []byte) ([]byte, error) {
			if peer != peerReq {
				return nil, errUnavailable
			}
			return h.req.handle(ctx, peerProv, h.call, payload)
		},
	}

	// Establish real bidirectional Ed25519 probe readiness on both endpoints.
	if err := h.req.probe(t.Context()); err != nil {
		t.Fatalf("req.probe: %v", err)
	}
	if err := h.prov.probe(t.Context()); err != nil {
		t.Fatalf("prov.probe: %v", err)
	}
	h.rpcCount = 0

	// Serve requester's local Unix socket so tests exercise exported Call().
	sock := filepath.Join(reqDir, "compute.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(h.req.local)}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = ln.Close()
	})
	return h
}

func TestNewJob(t *testing.T) {
	now := time.Date(2026, 12, 14, 5, 0, 12, 750000000, time.UTC)
	h := newOfferHarness(t, func() time.Time { return now })
	cfg := h.prov.config

	job1, err := newJobAt(cfg, now)
	if err != nil {
		t.Fatalf("newJobAt: %v", err)
	}
	job2, err := NewJob(cfg)
	if err != nil {
		t.Fatalf("NewJob: %v", err)
	}
	if !validOfferNonce(job1.Request.RequestID) || !validOfferNonce(job2.Request.RequestID) {
		t.Fatalf("unexpected request IDs: %q, %q", job1.Request.RequestID, job2.Request.RequestID)
	}
	if job1.Request.RequestID == job2.Request.RequestID {
		t.Fatal("NewJob reused request ID")
	}
	if job1.TaskID != nex.Hash("compute/"+job1.Request.RequestID) {
		t.Fatalf("TaskID = %q, want %q", job1.TaskID, nex.Hash("compute/"+job1.Request.RequestID))
	}
	if job1.Generation != 1 {
		t.Fatalf("Generation = %d, want 1", job1.Generation)
	}
	if job1.Provider != cfg.Machine.ID || job1.Request.Owner != cfg.Pins.Party.PartyID {
		t.Fatalf("unexpected parties: provider=%q owner=%q", job1.Provider, job1.Request.Owner)
	}
	if !slices.Equal(job1.Request.AllowedMachines, []string{cfg.Machine.ID}) {
		t.Fatalf("AllowedMachines = %v, want [%s]", job1.Request.AllowedMachines, cfg.Machine.ID)
	}
	if job1.Request.CPUMilli != cfg.Machine.CPUMilli || job1.Request.MemoryMiB != cfg.Machine.MemoryMiB {
		t.Fatalf("unexpected resources: cpu=%d mem=%d", job1.Request.CPUMilli, job1.Request.MemoryMiB)
	}
	if job1.Request.DurationSeconds != int64(cfg.Profile.Spec.TimeoutSeconds) {
		t.Fatalf("DurationSeconds = %d, want %d", job1.Request.DurationSeconds, cfg.Profile.Spec.TimeoutSeconds)
	}
	if job1.MaxCharge != cfg.Profile.MaxCharge || job1.Request.MaxBudget != cfg.Profile.MaxCharge || job1.Paid != nil {
		t.Fatalf("unexpected charge fields: max_charge=%d max_budget=%d paid=%v", job1.MaxCharge, job1.Request.MaxBudget, job1.Paid)
	}
	if job1.Profile != cfg.Profile.Name || job1.Isolation != cfg.Profile.Isolation {
		t.Fatalf("unexpected profile metadata: profile=%q isolation=%q", job1.Profile, job1.Isolation)
	}
	wantDigest := cfg.Profile.Spec.Digest(cfg.Profile.Spec.Workspace)
	if job1.ProfileDigest != wantDigest {
		t.Fatalf("ProfileDigest = %q, want %q", job1.ProfileDigest, wantDigest)
	}
	wantDeadline := now.UTC().Truncate(time.Second).Add(time.Duration(cfg.Profile.Spec.TimeoutSeconds) * time.Second)
	if !job1.Deadline.Equal(wantDeadline) {
		t.Fatalf("Deadline = %v, want %v", job1.Deadline, wantDeadline)
	}
	if err := compute.ValidateJob(job1); err != nil {
		t.Fatalf("ValidateJob: %v", err)
	}
	if err := cfg.Profile.Permits(job1); err != nil {
		t.Fatalf("Profile.Permits: %v", err)
	}

	// Outputs must be cloned so mutating the job does not mutate Config.
	job1.Outputs[0] = "out/mutated.txt"
	if cfg.Profile.Outputs[0] != "out/result.txt" {
		t.Fatalf("NewJob aliased Config.Profile.Outputs: %v", cfg.Profile.Outputs)
	}

	// Ensure public job JSON discloses no executable, directories, or credential/keys.
	raw, err := json.Marshal(job2)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	for _, secret := range []string{
		cfg.Dir,
		cfg.Profile.Spec.Workspace,
		cfg.Credential,
		"/usr/bin/env",
		"SECRET_CMD",
		"do-not-disclose",
		cfg.Pins.Party.PublicKey,
	} {
		if strings.Contains(text, secret) {
			t.Fatalf("NewJob JSON disclosed private field %q: %s", secret, text)
		}
	}

	// Negative config cases.
	badCases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"zero_timeout", func(c *Config) { c.Profile.Spec.TimeoutSeconds = 0 }},
		{"negative_timeout", func(c *Config) { c.Profile.Spec.TimeoutSeconds = -5 }},
		{"cpu_mismatch", func(c *Config) { c.Machine.CPUMilli = 500 }},
		{"memory_mismatch", func(c *Config) { c.Machine.MemoryMiB = 512 }},
		{"same_owner_provider", func(c *Config) { c.Pins.Party.PartyID = c.Machine.ID }},
		{"empty_outputs", func(c *Config) { c.Profile.Outputs = nil }},
		{"negative_max_charge", func(c *Config) { c.Profile.MaxCharge = -1 }},
		{"empty_profile_name", func(c *Config) { c.Profile.Name = "" }},
		{"invalid_isolation", func(c *Config) { c.Profile.Isolation = "unknown" }},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			bad := cfg
			bad.Profile.Outputs = slices.Clone(cfg.Profile.Outputs)
			tc.mutate(&bad)
			if _, err := NewJob(bad); err == nil {
				t.Fatalf("NewJob accepted invalid config %s", tc.name)
			}
		})
	}
}

func TestOfferCallEndToEndAndNoSideEffects(t *testing.T) {
	now := time.Date(2026, 12, 14, 5, 0, 0, 0, time.UTC)
	h := newOfferHarness(t, func() time.Time { return now })

	var wireReqs [][]byte
	var wireResps [][]byte
	h.intercept = func(_ context.Context, _ string, reqRaw []byte, next func([]byte) ([]byte, error)) ([]byte, error) {
		wireReqs = append(wireReqs, slices.Clone(reqRaw))
		respRaw, err := next(reqRaw)
		if err == nil {
			wireResps = append(wireResps, slices.Clone(respRaw))
		}
		return respRaw, err
	}

	resp1, err := Call(t.Context(), h.reqDir, Command{Op: "offer"})
	if err != nil {
		t.Fatalf("Call(offer #1): %v", err)
	}
	resp2, err := Call(t.Context(), h.reqDir, Command{Op: "offer"})
	if err != nil {
		t.Fatalf("Call(offer #2): %v", err)
	}
	if resp1.Offer == nil || resp2.Offer == nil {
		t.Fatalf("expected non-nil offers: %+v, %+v", resp1, resp2)
	}
	if resp1.Available || resp1.Quote != nil || resp1.Decision != nil || resp1.Approval != nil || len(resp1.Proof) != 0 || resp1.Error != "" {
		t.Fatalf("unexpected extra fields on local offer response: %+v", resp1)
	}
	if resp1.Offer.Request.RequestID == resp2.Offer.Request.RequestID {
		t.Fatal("two offers returned identical request_id")
	}

	// Verify fresh requester nonces were sent on the wire.
	var m1, m2 message
	if err := decode(wireReqs[0], &m1); err != nil {
		t.Fatal(err)
	}
	if err := decode(wireReqs[1], &m2); err != nil {
		t.Fatal(err)
	}
	if !validOfferNonce(m1.ID) || !validOfferNonce(m2.ID) || m1.ID == m2.ID {
		t.Fatalf("expected distinct valid wire nonces, got %q and %q", m1.ID, m2.ID)
	}

	// Verify offer matches provider's installed profile and passes validation.
	if err := compute.ValidateJob(*resp1.Offer); err != nil {
		t.Fatalf("ValidateJob: %v", err)
	}
	if err := h.prov.config.Profile.Permits(*resp1.Offer); err != nil {
		t.Fatalf("provider profile does not permit its own offer: %v", err)
	}
	if resp1.Offer.Provider != "provider" || resp1.Offer.Request.Owner != "requester" {
		t.Fatalf("unexpected roles: provider=%q owner=%q", resp1.Offer.Provider, resp1.Offer.Request.Owner)
	}

	// Verify wire response never discloses executable, workspace, state dir, or credential.
	wireText := string(wireResps[0])
	for _, secret := range []string{
		h.provDir,
		h.provWS,
		h.prov.config.Credential,
		"/usr/bin/env",
		"SECRET_CMD",
		"do-not-disclose",
	} {
		if strings.Contains(wireText, secret) {
			t.Fatalf("wire offer response disclosed %q: %s", secret, wireText)
		}
	}

	// Offer must never start, reserve, or touch ledger state.
	active, err := h.prov.ledger.Active(t.Context())
	if err != nil {
		t.Fatalf("ledger.Active: %v", err)
	}
	if len(active) != 0 {
		t.Fatalf("offer created active ledger records: %+v", active)
	}
	if _, err := h.prov.ledger.Status(t.Context(), resp1.Offer.Request.RequestID); !errors.Is(err, compute.ErrNotFound) {
		t.Fatalf("ledger.Status(%q) = %v, want ErrNotFound", resp1.Offer.Request.RequestID, err)
	}
}

func TestOfferRefusesDisabledAndUnpaired(t *testing.T) {
	now := time.Date(2026, 12, 14, 5, 0, 0, 0, time.UTC)

	t.Run("requester_disabled", func(t *testing.T) {
		h := newOfferHarness(t, func() time.Time { return now })
		h.req.config.Enabled = false
		if _, err := Call(t.Context(), h.reqDir, Command{Op: "offer"}); err == nil {
			t.Fatal("expected error when requester disabled")
		}
		if h.rpcCount != 0 {
			t.Fatalf("disabled requester sent %d RPCs, want 0", h.rpcCount)
		}
	})

	t.Run("provider_disabled", func(t *testing.T) {
		h := newOfferHarness(t, func() time.Time { return now })
		h.prov.config.Enabled = false
		if _, err := Call(t.Context(), h.reqDir, Command{Op: "offer"}); err == nil {
			t.Fatal("expected error when provider disabled")
		}
	})

	t.Run("requester_unpaired_no_circuit", func(t *testing.T) {
		h := newOfferHarness(t, func() time.Time { return now })
		h.call = ""
		if _, err := Call(t.Context(), h.reqDir, Command{Op: "offer"}); err == nil {
			t.Fatal("expected error when circuit unavailable")
		}
	})

	t.Run("requester_unprobed", func(t *testing.T) {
		h := newOfferHarness(t, func() time.Time { return now })
		h.req.mu.Lock()
		h.req.incoming = ""
		h.req.mu.Unlock()
		if _, err := Call(t.Context(), h.reqDir, Command{Op: "offer"}); err == nil {
			t.Fatal("expected error when bidirectional probe incomplete")
		}
	})

	t.Run("requester_stale_probe", func(t *testing.T) {
		h := newOfferHarness(t, func() time.Time { return now })
		h.req.mu.Lock()
		h.req.lastProof = time.Now().Add(-31 * time.Second)
		h.req.mu.Unlock()
		if _, err := Call(t.Context(), h.reqDir, Command{Op: "offer"}); err == nil {
			t.Fatal("expected error when probe proof is stale")
		}
	})

	t.Run("provider_unpaired_wrong_peer_or_call", func(t *testing.T) {
		h := newOfferHarness(t, func() time.Time { return now })
		raw, _ := json.Marshal(message{Command: Command{Op: "offer", ID: strings.Repeat("a", 32)}})
		if _, err := h.prov.handle(t.Context(), strings.Repeat("z", 128), h.call, raw); err == nil {
			t.Fatal("provider accepted offer from wrong peer")
		}
		if _, err := h.prov.handle(t.Context(), h.prov.config.Peer, "wrong-call", raw); err == nil {
			t.Fatal("provider accepted offer on wrong call")
		}
		h.prov.mu.Lock()
		h.prov.outgoing = ""
		h.prov.mu.Unlock()
		if _, err := h.prov.handle(t.Context(), h.prov.config.Peer, h.call, raw); err == nil {
			t.Fatal("provider accepted offer before bidirectional probe ready")
		}
	})
}

func TestOfferRejectsExtraFields(t *testing.T) {
	now := time.Date(2026, 12, 14, 5, 0, 0, 0, time.UTC)
	h := newOfferHarness(t, func() time.Time { return now })
	sampleJob, err := newJobAt(h.prov.config, now)
	if err != nil {
		t.Fatal(err)
	}

	// Local Command extra fields.
	for _, tc := range []struct {
		name string
		cmd  Command
	}{
		{"local_id", Command{Op: "offer", ID: strings.Repeat("a", 32)}},
		{"local_fence", Command{Op: "offer", Fence: 1}},
		{"local_job", Command{Op: "offer", Job: &sampleJob}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Call(t.Context(), h.reqDir, tc.cmd); err == nil {
				t.Fatalf("Call accepted %s", tc.name)
			}
		})
	}

	// Local HTTP raw JSON unknown fields & trailing data.
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(h.reqDir, "compute.sock"))
	}}
	defer tr.CloseIdleConnections()
	for _, body := range []string{
		`{"op":"offer","extra":1}`,
		`{"op":"offer"}{"op":"offer"}`,
	} {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://localhost/compute", strings.NewReader(body))
		resp, err := tr.RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("local POST %s returned %d, want 400", body, resp.StatusCode)
		}
	}

	// Wire request extra fields & bad nonces rejected by provider.
	validNonce := strings.Repeat("a", 32)
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"unknown_req_field", `{"op":"offer","id":"` + validNonce + `","extra":1}`},
		{"trailing_req_json", `{"op":"offer","id":"` + validNonce + `"} {}`},
		{"empty_nonce", `{"op":"offer"}`},
		{"short_nonce", `{"op":"offer","id":"abcd"}`},
		{"uppercase_nonce", `{"op":"offer","id":"` + strings.Repeat("A", 32) + `"}`},
		{"non_hex_nonce", `{"op":"offer","id":"` + strings.Repeat("g", 32) + `"}`},
		{"req_fence", `{"op":"offer","id":"` + validNonce + `","fence":1}`},
		{"req_proof", `{"op":"offer","id":"` + validNonce + `","proof":"AQID"}`},
	} {
		t.Run("wire_"+tc.name, func(t *testing.T) {
			out, err := h.prov.handle(t.Context(), h.prov.config.Peer, h.call, []byte(tc.raw))
			if err == nil {
				var r Response
				if decErr := decode(out, &r); decErr != nil || r.Error == "" {
					t.Fatalf("provider accepted %s: out=%s", tc.name, string(out))
				}
			}
		})
	}
	for _, tc := range []struct {
		name string
		msg  message
	}{
		{"req_job", message{Command: Command{Op: "offer", ID: validNonce, Job: &sampleJob}}},
		{"req_request", message{Command: Command{Op: "offer", ID: validNonce}, Request: &compute.Request{Job: sampleJob}}},
	} {
		t.Run("wire_"+tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.msg)
			if err != nil {
				t.Fatal(err)
			}
			out, err := h.prov.handle(t.Context(), h.prov.config.Peer, h.call, raw)
			if err == nil {
				var r Response
				if decErr := decode(out, &r); decErr != nil || r.Error == "" {
					t.Fatalf("provider accepted %s: out=%s", tc.name, string(out))
				}
			}
		})
	}

	// Wire response unknown fields, trailing JSON, and extra sibling fields rejected by requester.
	injectResp := func(t *testing.T, mut func(respRaw []byte) []byte) {
		t.Helper()
		h.intercept = func(_ context.Context, _ string, reqRaw []byte, next func([]byte) ([]byte, error)) ([]byte, error) {
			respRaw, err := next(reqRaw)
			if err != nil {
				return nil, err
			}
			return mut(respRaw), nil
		}
		defer func() { h.intercept = nil }()
		if _, err := Call(t.Context(), h.reqDir, Command{Op: "offer"}); err == nil {
			t.Fatal("requester accepted malformed wire response")
		}
	}

	t.Run("resp_unknown_top_field", func(t *testing.T) {
		injectResp(t, func(raw []byte) []byte {
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			m["extra"] = "unexpected"
			b, _ := json.Marshal(m)
			return b
		})
	})
	t.Run("resp_unknown_offer_field", func(t *testing.T) {
		injectResp(t, func(raw []byte) []byte {
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			offer := m["offer"].(map[string]any)
			offer["command"] = []string{"/bin/sh"}
			b, _ := json.Marshal(m)
			return b
		})
	})
	t.Run("resp_trailing_json", func(t *testing.T) {
		injectResp(t, func(raw []byte) []byte {
			return append(slices.Clone(raw), []byte(" {}")...)
		})
	})
	for _, tc := range []struct {
		name string
		mut  func(*Response)
	}{
		{"resp_available_true", func(r *Response) { r.Available = true }},
		{"resp_quote", func(r *Response) { r.Quote = &compute.Quote{Provider: "provider"} }},
		{"resp_decision", func(r *Response) { r.Decision = &compute.Decision{State: compute.Granted} }},
		{"resp_approval", func(r *Response) { r.Approval = &pactum.Approval{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			injectResp(t, func(raw []byte) []byte {
				var r Response
				if err := decode(raw, &r); err != nil {
					t.Fatal(err)
				}
				tc.mut(&r)
				b, _ := json.Marshal(r)
				return b
			})
		})
	}
}

func TestOfferTamperingAndReplay(t *testing.T) {
	now := time.Date(2026, 12, 14, 5, 0, 0, 0, time.UTC)
	h := newOfferHarness(t, func() time.Time { return now })

	// Capture one authentic signed response for replay tests.
	var capturedResp []byte
	h.intercept = func(_ context.Context, _ string, reqRaw []byte, next func([]byte) ([]byte, error)) ([]byte, error) {
		respRaw, err := next(reqRaw)
		if err == nil {
			capturedResp = slices.Clone(respRaw)
		}
		return respRaw, err
	}
	if _, err := Call(t.Context(), h.reqDir, Command{Op: "offer"}); err != nil {
		t.Fatalf("baseline Call(offer): %v", err)
	}
	h.intercept = nil

	// 1. Replay of a genuine signed offer from an earlier request (different requester nonce).
	t.Run("replay_previous_nonce", func(t *testing.T) {
		h.intercept = func(_ context.Context, _ string, _ []byte, _ func([]byte) ([]byte, error)) ([]byte, error) {
			return slices.Clone(capturedResp), nil
		}
		defer func() { h.intercept = nil }()
		if _, err := Call(t.Context(), h.reqDir, Command{Op: "offer"}); err == nil {
			t.Fatal("accepted replayed offer from earlier nonce")
		}
	})

	// 2. Replay bound to a different answered call ID even with matching nonce.
	t.Run("replay_different_call", func(t *testing.T) {
		h.intercept = func(_ context.Context, _ string, reqRaw []byte, _ func([]byte) ([]byte, error)) ([]byte, error) {
			var m message
			if err := decode(reqRaw, &m); err != nil {
				return nil, err
			}
			// Sign for a different answered call ID using the real provider Grant key.
			resp, err := h.prov.provideOffer("call-other-99", m)
			if err != nil {
				return nil, err
			}
			return json.Marshal(resp)
		}
		defer func() { h.intercept = nil }()
		if _, err := Call(t.Context(), h.reqDir, Command{Op: "offer"}); err == nil {
			t.Fatal("accepted offer signed for a different answered call")
		}
	})

	// 3. Cross-protocol replay using provider's real probe signature.
	t.Run("cross_protocol_probe_signature", func(t *testing.T) {
		h.intercept = func(_ context.Context, _ string, reqRaw []byte, next func([]byte) ([]byte, error)) ([]byte, error) {
			var m message
			if err := decode(reqRaw, &m); err != nil {
				return nil, err
			}
			respRaw, err := next(reqRaw)
			if err != nil {
				return nil, err
			}
			var r Response
			if err := decode(respRaw, &r); err != nil {
				return nil, err
			}
			r.Proof = ed25519.Sign(h.prov.keys.Grant, challenge(h.call, m.ID))
			return json.Marshal(r)
		}
		defer func() { h.intercept = nil }()
		if _, err := Call(t.Context(), h.reqDir, Command{Op: "offer"}); err == nil {
			t.Fatal("accepted probe signature as offer proof")
		}
	})

	// 4. Proof corruption / missing / wrong signing key.
	_, roguePriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		mut  func(call, nonce string, r *Response)
	}{
		{"missing_proof", func(_, _ string, r *Response) { r.Proof = nil }},
		{"truncated_proof", func(_, _ string, r *Response) { r.Proof = r.Proof[:len(r.Proof)-1] }},
		{"bit_flipped_proof", func(_, _ string, r *Response) { r.Proof[0] ^= 0x01 }},
		{"rogue_key_signature", func(call, nonce string, r *Response) {
			p, _ := offerProofPayload(call, nonce, *r.Offer)
			r.Proof = ed25519.Sign(roguePriv, p)
		}},
		{"requester_own_key_signature", func(call, nonce string, r *Response) {
			p, _ := offerProofPayload(call, nonce, *r.Offer)
			r.Proof = ed25519.Sign(h.req.keys.Grant, p)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.intercept = func(_ context.Context, _ string, reqRaw []byte, next func([]byte) ([]byte, error)) ([]byte, error) {
				var m message
				_ = decode(reqRaw, &m)
				respRaw, err := next(reqRaw)
				if err != nil {
					return nil, err
				}
				var r Response
				_ = decode(respRaw, &r)
				tc.mut(h.call, m.ID, &r)
				return json.Marshal(r)
			}
			defer func() { h.intercept = nil }()
			if _, err := Call(t.Context(), h.reqDir, Command{Op: "offer"}); err == nil {
				t.Fatalf("accepted %s", tc.name)
			}
		})
	}

	// 5. Post-signing tampering of every public job field.
	for _, tc := range []struct {
		name string
		mut  func(*compute.Job)
	}{
		{"tamper_request_id", func(j *compute.Job) { j.Request.RequestID = strings.Repeat("0", 32) }},
		{"tamper_task_id", func(j *compute.Job) { j.TaskID = nex.Hash("tampered") }},
		{"tamper_generation", func(j *compute.Job) { j.Generation++ }},
		{"tamper_profile", func(j *compute.Job) { j.Profile = "other-profile" }},
		{"tamper_profile_digest", func(j *compute.Job) { j.ProfileDigest = nex.Hash("other-spec") }},
		{"tamper_isolation", func(j *compute.Job) { j.Isolation = compute.Isolated }},
		{"tamper_outputs", func(j *compute.Job) { j.Outputs = []string{"out/other.txt"} }},
		{"tamper_cpu", func(j *compute.Job) { j.Request.CPUMilli = 2000 }},
		{"tamper_memory", func(j *compute.Job) { j.Request.MemoryMiB = 2048 }},
		{"tamper_duration", func(j *compute.Job) { j.Request.DurationSeconds = 30 }},
		{"tamper_charge", func(j *compute.Job) { j.MaxCharge = 100; j.Request.MaxBudget = 100 }},
		{"tamper_deadline_sec", func(j *compute.Job) { j.Deadline = j.Deadline.Add(time.Second) }},
		{"tamper_deadline_ns", func(j *compute.Job) { j.Deadline = j.Deadline.Add(time.Nanosecond) }},
		{"tamper_paid", func(j *compute.Job) {
			j.Paid = &compute.Allowance{Account: "acct", Bucket: "tok", Reset: now.Add(time.Hour), Units: 1}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.intercept = func(_ context.Context, _ string, reqRaw []byte, next func([]byte) ([]byte, error)) ([]byte, error) {
				respRaw, err := next(reqRaw)
				if err != nil {
					return nil, err
				}
				var r Response
				if err := decode(respRaw, &r); err != nil {
					return nil, err
				}
				tc.mut(r.Offer)
				return json.Marshal(r)
			}
			defer func() { h.intercept = nil }()
			if _, err := Call(t.Context(), h.reqDir, Command{Op: "offer"}); err == nil {
				t.Fatalf("accepted %s", tc.name)
			}
		})
	}
}

func TestOfferValidatesRolesAndDeadline(t *testing.T) {
	now := time.Date(2026, 12, 14, 5, 0, 0, 0, time.UTC)
	h := newOfferHarness(t, func() time.Time { return now })

	// Helper: build a provider-signed Response for an arbitrary mutated Job
	// using the real provider Grant key over the current (call, nonce).
	signCustomOffer := func(mut func(*compute.Job)) {
		h.intercept = func(_ context.Context, _ string, reqRaw []byte, _ func([]byte) ([]byte, error)) ([]byte, error) {
			var m message
			if err := decode(reqRaw, &m); err != nil {
				return nil, err
			}
			j, err := newJobAt(h.prov.config, now)
			if err != nil {
				return nil, err
			}
			mut(&j)
			payload, err := offerProofPayload(h.call, m.ID, j)
			var sig []byte
			if err == nil {
				sig = ed25519.Sign(h.prov.keys.Grant, payload)
			} else {
				// Even with zero/invalid fields that offerProofPayload rejects,
				// pass a syntactically valid 64-byte signature so checkOffer must
				// reject on role/deadline validation.
				sig = bytes.Repeat([]byte{0x42}, ed25519.SignatureSize)
			}
			return json.Marshal(Response{Offer: &j, Proof: sig})
		}
	}

	cases := []struct {
		name   string
		mut    func(*compute.Job)
		accept bool
	}{
		{
			name:   "valid_future_deadline",
			mut:    func(j *compute.Job) { j.Deadline = now.Add(time.Minute) },
			accept: true,
		},
		{
			name: "expired_deadline",
			mut:  func(j *compute.Job) { j.Deadline = now.Add(-time.Second) },
		},
		{
			name: "boundary_deadline_equal_now",
			mut:  func(j *compute.Job) { j.Deadline = now },
		},
		{
			name: "zero_deadline",
			mut:  func(j *compute.Job) { j.Deadline = time.Time{} },
		},
		{
			name: "swapped_roles",
			mut: func(j *compute.Job) {
				j.Provider = "requester"
				j.Request.Owner = "provider"
				j.Request.AllowedMachines = []string{"requester"}
			},
		},
		{
			name: "wrong_provider",
			mut: func(j *compute.Job) {
				j.Provider = "other-provider"
				j.Request.AllowedMachines = []string{"other-provider"}
			},
		},
		{
			name: "wrong_owner",
			mut:  func(j *compute.Job) { j.Request.Owner = "other-owner" },
		},
		{
			name: "self_addressed",
			mut: func(j *compute.Job) {
				j.Provider = "provider"
				j.Request.Owner = "provider"
				j.Request.AllowedMachines = []string{"provider"}
			},
		},
		{
			name: "wrong_allowed_machines",
			mut:  func(j *compute.Job) { j.Request.AllowedMachines = []string{"provider", "other"} },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			signCustomOffer(tc.mut)
			defer func() { h.intercept = nil }()
			resp, err := Call(t.Context(), h.reqDir, Command{Op: "offer"})
			if tc.accept {
				if err != nil || resp.Offer == nil {
					t.Fatalf("expected acceptance for %s, got resp=%+v err=%v", tc.name, resp, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected rejection for %s, got resp=%+v", tc.name, resp)
			}
		})
	}
}
