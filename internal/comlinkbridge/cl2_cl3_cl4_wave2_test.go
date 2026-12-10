package comlinkbridge

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
)

type cl2FakeHandset struct {
	mu                sync.Mutex
	w                 io.Writer
	seq               uint64
	selfNumber        string
	advertiseOutcomes bool
	nextCallIdx       int
	maxCallsReg       int
	registeredProfile *IntroductionProfile
	updatedProfile    *IntroductionProfile
	whoisResponses    map[string]any
	dialOutcome       *DeliveryEnvelope
	sayOutcome        *DeliveryEnvelope
	sayIsError        bool
	malformedPacketOK bool
	says              []struct{ Call, Text string }
	sayCh             chan struct{ Call, Text string }
	calls             map[string]string
	contacts          []Contact
}

func startCL2FakeHandset(t *testing.T, selfNumber string, advertiseOutcomes bool, contacts []Contact) (*Client, *cl2FakeHandset) {
	t.Helper()
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()

	srv := &cl2FakeHandset{
		w:                 s2cW,
		selfNumber:        selfNumber,
		advertiseOutcomes: advertiseOutcomes,
		whoisResponses:    make(map[string]any),
		sayCh:             make(chan struct{ Call, Text string }, 128),
		calls:             make(map[string]string),
		contacts:          contacts,
	}

	go func() {
		defer s2cW.Close()
		sc := bufio.NewScanner(c2sR)
		sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
		for sc.Scan() {
			var req struct {
				ID     *int64          `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
				continue
			}
			switch req.Method {
			case "initialize":
				exp := map[string]any{
					EventCapability: map[string]int{"version": EventVersion},
				}
				if srv.advertiseOutcomes {
					exp[OutcomesCapability] = map[string]int{"version": OutcomesVersion}
				}
				srv.writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      *req.ID,
					"result": map[string]any{
						"protocolVersion": "2025-06-18",
						"capabilities": map[string]any{
							"experimental": exp,
						},
					},
				})
			case "tools/call":
				var tc struct {
					Name      string         `json:"name"`
					Arguments map[string]any `json:"arguments"`
				}
				_ = json.Unmarshal(req.Params, &tc)
				srv.handleToolCall(*req.ID, tc.Name, tc.Arguments)
			}
		}
	}()

	client, err := ConnectPipes(context.Background(), s2cR, c2sW, ClientOptions{})
	if err != nil {
		t.Fatalf("ConnectPipes: %v", err)
	}
	t.Cleanup(func() {
		client.Close()
		_ = c2sR.Close()
	})
	return client, srv
}

func (s *cl2FakeHandset) writeJSON(v any) {
	raw, _ := json.Marshal(v)
	raw = append(raw, '\n')
	s.mu.Lock()
	_, _ = s.w.Write(raw)
	s.mu.Unlock()
}

func (s *cl2FakeHandset) emitEvent(ev Event) {
	s.mu.Lock()
	s.seq++
	ev.Version = EventVersion
	ev.Seq = s.seq
	s.mu.Unlock()
	s.writeJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  EventNotification,
		"params":  ev,
	})
}

func (s *cl2FakeHandset) handleToolCall(id int64, name string, args map[string]any) {
	reply := func(isErr bool, structured any) {
		res := map[string]any{"structuredContent": structured}
		if isErr {
			res["isError"] = true
		}
		s.writeJSON(map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"result":  res,
		})
	}
	s.mu.Lock()
	switch name {
	case "register":
		mc := 1
		if v, ok := args["max_calls"].(float64); ok && int(v) > 0 {
			mc = int(v)
		}
		s.maxCallsReg = mc
		if n, ok := args["name"].(string); ok {
			bio, _ := args["bio"].(string)
			s.registeredProfile = &IntroductionProfile{Name: n, Bio: bio}
		}
		num := s.selfNumber
		s.mu.Unlock()
		reply(false, map[string]any{"number": num, "max_calls": mc})
	case "contacts_list":
		cts := append([]Contact(nil), s.contacts...)
		s.mu.Unlock()
		reply(false, map[string]any{"contacts": cts})
	case "update_profile":
		n, _ := args["name"].(string)
		b, _ := args["bio"].(string)
		prof := IntroductionProfile{Name: n, Bio: b}
		s.updatedProfile = &prof
		s.mu.Unlock()
		reply(false, map[string]any{"updated": true, "introduction": prof})
	case "whois":
		num, _ := args["number"].(string)
		resp, ok := s.whoisResponses[num]
		s.mu.Unlock()
		if ok {
			reply(false, resp)
		} else {
			reply(false, map[string]any{"online": false})
		}
	case "dial":
		to, _ := args["to"].(string)
		if s.dialOutcome != nil {
			env := *s.dialOutcome
			isErr := env.Outcome != OutcomeSwitchAccepted
			if env.Call != "" && !isErr {
				s.calls[env.Call] = to
			}
			s.mu.Unlock()
			reply(isErr, env)
			return
		}
		s.nextCallIdx++
		cid := fmt.Sprintf("%064x", 0xC12000+s.nextCallIdx)
		s.calls[cid] = to
		advOut := s.advertiseOutcomes
		malformed := s.malformedPacketOK
		s.mu.Unlock()
		if malformed {
			reply(false, map[string]any{"ok": true})
			return
		}
		if advOut {
			reply(false, DeliveryEnvelope{Outcome: OutcomeSwitchAccepted, Call: cid, Seq: 1})
		} else {
			reply(false, map[string]any{"call": cid})
		}
	case "say":
		cid, _ := args["call"].(string)
		txt, _ := args["text"].(string)
		rec := struct{ Call, Text string }{cid, txt}
		s.says = append(s.says, rec)
		customEnv := s.sayOutcome
		isErr := s.sayIsError
		advOut := s.advertiseOutcomes
		malformed := s.malformedPacketOK
		s.mu.Unlock()
		select {
		case s.sayCh <- rec:
		default:
		}
		if customEnv != nil {
			env := *customEnv
			if env.Call == "" {
				env.Call = cid
			}
			reply(isErr || env.Outcome != OutcomeSwitchAccepted, env)
			return
		}
		if malformed {
			reply(false, map[string]any{"sent": true})
			return
		}
		if advOut {
			reply(false, DeliveryEnvelope{Outcome: OutcomeSwitchAccepted, Call: cid, Seq: 2})
		} else {
			reply(false, map[string]any{"sent": true})
		}
	case "answer", "reject", "hangup":
		cid, _ := args["call"].(string)
		advOut := s.advertiseOutcomes
		s.mu.Unlock()
		if advOut {
			reply(false, DeliveryEnvelope{Outcome: OutcomeSwitchAccepted, Call: cid, Seq: 3})
		} else {
			reply(false, map[string]any{"ok": true})
		}
	default:
		s.mu.Unlock()
		reply(false, map[string]any{"ok": true})
	}
}

func TestCL3_MaxCalls128_ConfigRegisterAndFederationStatus(t *testing.T) {
	if DefaultMaxCalls != 128 || MaxAllowedCalls != 128 {
		t.Fatalf("expected DefaultMaxCalls=MaxAllowedCalls=128, got %d/%d", DefaultMaxCalls, MaxAllowedCalls)
	}

	// ConfigFromEnv defaults to 128, accepts 1..128, ignores out-of-range values (>128 or <=0).
	t.Setenv("NECTERE_COMLINK_HANDSET", "/usr/local/bin/comlink")
	t.Setenv("NECTERE_COMLINK_STATE", t.TempDir())
	t.Setenv("NECTERE_COMLINK_MAX_CALLS", "")
	cfg, ok := ConfigFromEnv()
	if !ok || cfg.MaxCalls != 128 {
		t.Fatalf("ConfigFromEnv default max_calls: ok=%v max_calls=%d, want 128", ok, cfg.MaxCalls)
	}

	for _, tc := range []struct {
		env  string
		want int
	}{
		{"1", 1},
		{"64", 64},
		{"128", 128},
		{"0", 128},
		{"-1", 128},
		{"129", 128},
		{"512", 128},
	} {
		t.Setenv("NECTERE_COMLINK_MAX_CALLS", tc.env)
		c, ok := ConfigFromEnv()
		if !ok || c.MaxCalls != tc.want {
			t.Fatalf("NECTERE_COMLINK_MAX_CALLS=%q -> ok=%v max_calls=%d, want %d", tc.env, ok, c.MaxCalls, tc.want)
		}
	}

	// Client.Register supports 128 and clamps >128 to 128.
	selfNum := "mother00" + strings.Repeat("a", 120)
	client, srv := startCL2FakeHandset(t, selfNum, true, nil)

	num, mc, err := client.Register(context.Background(), 128)
	if err != nil || num != selfNum || mc != 128 {
		t.Fatalf("Register(128): num=%q mc=%d err=%v", num, mc, err)
	}
	srv.mu.Lock()
	gotReg := srv.maxCallsReg
	srv.mu.Unlock()
	if gotReg != 128 {
		t.Fatalf("server received max_calls=%d, want 128", gotReg)
	}

	// Over-cap request clamps cleanly to 128.
	_, mcClamped, err := client.Register(context.Background(), 256)
	if err != nil || mcClamped != 128 {
		t.Fatalf("Register(256) clamp: mc=%d err=%v, want 128", mcClamped, err)
	}

	fed := NewFederationBridgeWithOptions(client, nil, FederationOptions{
		SelfNumber: selfNum,
		MaxCalls:   mc,
		DualLane:   true,
	})
	defer fed.Close()
	st := fed.FederationStatus()
	if !st.Configured || st.MaxCalls != 128 || !st.DualLaneEnabled || !st.OutcomesNegotiated {
		t.Fatalf("unexpected FederationStatus: %+v", st)
	}
}

func TestCL2_OutcomesV1NegotiationAndDeliveryEnvelopes(t *testing.T) {
	selfNum := "mother00" + strings.Repeat("1", 120)
	peerNum := "mother00" + strings.Repeat("2", 120)

	// 1. Legacy server without comlink.fyi/outcomes -> SupportsOutcomes() == false, legacy responses succeed.
	legacyClient, _ := startCL2FakeHandset(t, selfNum, false, nil)
	if legacyClient.SupportsOutcomes() {
		t.Fatal("expected SupportsOutcomes() == false on legacy handset")
	}
	legacyCall, err := legacyClient.Dial(context.Background(), peerNum)
	if err != nil || !callHex64Pattern.MatchString(legacyCall) {
		t.Fatalf("legacy Dial failed: call=%q err=%v", legacyCall, err)
	}
	if err := legacyClient.Say(context.Background(), legacyCall, "hello legacy"); err != nil {
		t.Fatalf("legacy Say failed: %v", err)
	}

	// 2. CL-2 server advertising comlink.fyi/outcomes v1.
	cl, srv := startCL2FakeHandset(t, selfNum, true, nil)
	if !cl.SupportsOutcomes() {
		t.Fatal("expected SupportsOutcomes() == true when handset advertises comlink.fyi/outcomes v1")
	}

	dialEnv, err := cl.DialWithOutcome(context.Background(), peerNum)
	if err != nil || dialEnv.Outcome != OutcomeSwitchAccepted || !callHex64Pattern.MatchString(dialEnv.Call) || dialEnv.Seq != 1 {
		t.Fatalf("DialWithOutcome: env=%+v err=%v", dialEnv, err)
	}
	ansEnv, err := cl.AnswerWithOutcome(context.Background(), dialEnv.Call)
	if err != nil || ansEnv.Outcome != OutcomeSwitchAccepted || ansEnv.Call != dialEnv.Call {
		t.Fatalf("AnswerWithOutcome: env=%+v err=%v", ansEnv, err)
	}
	sayEnv, err := cl.SayFrameWithOutcome(context.Background(), dialEnv.Call, `{"nectere_op":"host_heartbeat"}`)
	if err != nil || sayEnv.Outcome != OutcomeSwitchAccepted || sayEnv.Seq != 2 {
		t.Fatalf("SayFrameWithOutcome: env=%+v err=%v", sayEnv, err)
	}
	if env, err := cl.RejectWithOutcome(context.Background(), dialEnv.Call); err != nil || env.Outcome != OutcomeSwitchAccepted {
		t.Fatalf("RejectWithOutcome: env=%+v err=%v", env, err)
	}
	if env, err := cl.HangupWithOutcome(context.Background(), dialEnv.Call); err != nil || env.Outcome != OutcomeSwitchAccepted {
		t.Fatalf("HangupWithOutcome: env=%+v err=%v", env, err)
	}

	// 3. Classified non-accepted outcomes fail closed with DeliveryError.
	for _, outcome := range []string{OutcomeRefused, OutcomeNotSubmitted, OutcomeUnknown, OutcomeCallClosed} {
		srv.mu.Lock()
		srv.sayOutcome = &DeliveryEnvelope{
			Outcome: outcome,
			Call:    dialEnv.Call,
			Seq:     9,
			Reason:  "exchange_" + outcome + "\x00\x07_control",
		}
		srv.sayIsError = true
		srv.mu.Unlock()

		env, err := cl.SayWithOutcome(context.Background(), dialEnv.Call, "test")
		if err == nil {
			t.Fatalf("expected error for outcome %q, got nil", outcome)
		}
		if env.Outcome != outcome || env.Seq != 9 {
			t.Fatalf("outcome %q: got env=%+v", outcome, env)
		}
		if strings.ContainsAny(env.Reason, "\x00\x07") {
			t.Fatalf("expected control chars stripped from DeliveryEnvelope.Reason, got %q", env.Reason)
		}
		deEnv, ok := DeliveryEnvelopeFromError(err)
		if !ok || deEnv.Outcome != outcome {
			t.Fatalf("DeliveryEnvelopeFromError(%v) = (%+v, %v), want %q", err, deEnv, ok, outcome)
		}
	}

	// 4. Outcomes-negotiated handset returning non-envelope payload fails closed as OutcomeUnknown.
	srv.mu.Lock()
	srv.sayOutcome = nil
	srv.sayIsError = false
	srv.malformedPacketOK = true
	srv.mu.Unlock()
	env, err := cl.SayWithOutcome(context.Background(), dialEnv.Call, "missing envelope")
	if err == nil || env.Outcome != OutcomeUnknown {
		t.Fatalf("expected OutcomeUnknown error for missing outcomes v1 envelope, got env=%+v err=%v", env, err)
	}

	// 5. SayFrameWithOutcome > MaxEventTextBytes fails closed with ErrFrameTooLarge + OutcomeNotSubmitted.
	oversized := strings.Repeat("x", MaxEventTextBytes+1)
	env, err = cl.SayFrameWithOutcome(context.Background(), dialEnv.Call, oversized)
	if !errors.Is(err, ErrFrameTooLarge) || env.Outcome != OutcomeNotSubmitted {
		t.Fatalf("oversized SayFrameWithOutcome: env=%+v err=%v", env, err)
	}
}

func TestCL2_SignedIntroductionProfileAndPeerDirectory(t *testing.T) {
	mother, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	peerAId, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	peerBId, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	attackerId, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	peerAPub, _ := peerAId.Public()
	peerBPub, _ := peerBId.Public()

	selfNum := "mother00" + strings.Repeat("0", 120)
	peerANum := "mother00" + strings.Repeat("a", 120)
	peerBNum := "mother00" + strings.Repeat("b", 120)
	peerCNum := "mother00" + strings.Repeat("c", 120)

	credA, err := circuit.Mint(mother, peerANum, peerAPub)
	if err != nil {
		t.Fatal(err)
	}
	credB, err := circuit.Mint(mother, peerBNum, peerBPub)
	if err != nil {
		t.Fatal(err)
	}

	// 1. IntroductionProfile.Valid bounds & control character checks.
	if !(IntroductionProfile{Name: "gpu-farm-1", Bio: "role=verifier_farm;tags=gpu,go"}).Valid() {
		t.Fatal("expected valid IntroductionProfile")
	}
	if (IntroductionProfile{Name: strings.Repeat("a", 65)}).Valid() {
		t.Fatal("expected >64 rune name rejected")
	}
	if (IntroductionProfile{Bio: strings.Repeat("b", 281)}).Valid() {
		t.Fatal("expected >280 rune bio rejected")
	}
	if (IntroductionProfile{Name: "bad\nname"}).Valid() || (IntroductionProfile{Bio: "bad\u200bbio"}).Valid() {
		t.Fatal("expected control and Cf runes rejected")
	}

	// 2. SignedIntroduction sign + verify + tamper fail-closed.
	profA := IntroductionProfile{Name: "VerFarm-Alpha", Bio: "role=verifier_farm;tags=gpu,hydrogen;region=us-west"}
	signedA, err := SignIntroduction(peerAId, peerANum, "sess-alpha-1", profA)
	if err != nil {
		t.Fatalf("SignIntroduction A: %v", err)
	}
	if !signedA.Verify(credA) {
		t.Fatal("expected valid SignedIntroduction to verify")
	}
	tamperedA := *signedA
	tamperedA.Profile.Bio = "role=attacker"
	if tamperedA.Verify(credA) {
		t.Fatal("tampered SignedIntroduction unexpectedly verified")
	}
	forgedByAttacker, err := SignIntroduction(attackerId, peerANum, "sess-alpha-1", profA)
	if err != nil {
		t.Fatal(err)
	}
	if forgedByAttacker.Verify(credA) {
		t.Fatal("attacker-signed introduction unexpectedly verified against peerA credential")
	}

	// 3. Client.UpdateProfile + Client.WhoisProfile (both raw signed & handset-verified shapes + fail-closed tamper).
	cl, srv := startCL2FakeHandset(t, selfNum, true, nil)
	if _, _, err := cl.RegisterWithProfile(context.Background(), 128, &IntroductionProfile{Name: "local-host", Bio: "role=worker;tags=go"}); err != nil {
		t.Fatalf("RegisterWithProfile: %v", err)
	}
	updated, err := cl.UpdateProfile(context.Background(), IntroductionProfile{Name: "local-host-v2", Bio: "role=general;tags=go,rust"})
	if err != nil || updated.Name != "local-host-v2" {
		t.Fatalf("UpdateProfile: got %+v err=%v", updated, err)
	}

	profB := IntroductionProfile{Name: "Worker-Beta", Bio: "role=worker;tags=cpu,go"}
	srv.mu.Lock()
	srv.whoisResponses[peerANum] = map[string]any{
		"online":       true,
		"credential":   credA,
		"introduction": signedA, // raw SignedIntroduction shape
	}
	srv.whoisResponses[peerBNum] = map[string]any{
		"online":                      true,
		"credential":                  credB,
		"introduction":                profB, // handset-verified IntroductionProfile shape
		"introduction_self_described": true,
	}
	srv.whoisResponses[peerCNum] = map[string]any{
		"online":       true,
		"credential":   credA,
		"introduction": tamperedA, // tampered signature -> MUST fail closed
	}
	srv.mu.Unlock()

	wA, err := cl.WhoisProfile(context.Background(), peerANum)
	if err != nil || !wA.Online || !wA.IntroductionVerified || wA.Introduction == nil || wA.Introduction.Name != "VerFarm-Alpha" {
		t.Fatalf("WhoisProfile peerA: %+v err=%v", wA, err)
	}
	wB, err := cl.WhoisProfile(context.Background(), peerBNum)
	if err != nil || !wB.Online || !wB.IntroductionVerified || wB.Introduction == nil || wB.Introduction.Name != "Worker-Beta" {
		t.Fatalf("WhoisProfile peerB: %+v err=%v", wB, err)
	}
	if _, err := cl.WhoisProfile(context.Background(), peerCNum); err == nil {
		t.Fatal("expected WhoisProfile with credential mismatch / tampered signature to fail closed")
	}

	// 4. FederationBridge live peer directory combining HostCapacity + introduction.Profile + DualLane.
	var hookCalls atomic.Int32
	fed := NewFederationBridgeWithOptions(cl, nil, FederationOptions{
		SelfNumber:        selfNum,
		AllowedParentsRaw: peerANum + "," + peerBNum,
		DualLane:          true,
		MaxCalls:          128,
		Hooks: FederationHooks{
			OnPeerProfile: func(_ context.Context, _ string, _ IntroductionProfile, verified bool) {
				if verified {
					hookCalls.Add(1)
				}
			},
		},
	})
	defer fed.Close()

	// Seed peerA (verifier_farm, DualLane active, git_ref=true, 16 slots) and peerB (worker, 8 slots).
	seedAutoRoutingCircuit(fed, peerANum, fmt.Sprintf("%064x", 0xA1), HostCapacity{
		MaxLocalWorkers:      32,
		ActiveWorkers:        16,
		FreeSlots:            16,
		RoleHint:             "verifier_farm",
		Models:               []string{"gemini-4-hydrogen", "claude-4.6-opus"},
		FamilyQuotaPct:       map[string]int{"google": 95, "anthropic": 80},
		SupportsGitRefRemote: true,
		RTTMs:                12,
		UpdatedAt:            time.Now().UTC(),
	})
	fed.mu.Lock()
	fed.circuits[peerANum].peerDualLane = true
	fed.circuits[peerANum].bulkCallID = fmt.Sprintf("%064x", 0xA2)
	fed.mu.Unlock()

	seedAutoRoutingCircuit(fed, peerBNum, fmt.Sprintf("%064x", 0xB1), HostCapacity{
		MaxLocalWorkers:      16,
		ActiveWorkers:        8,
		FreeSlots:            8,
		RoleHint:             "worker",
		FamilyQuotaPct:       map[string]int{"google": 60},
		SupportsGitRefRemote: false,
		RTTMs:                40,
		UpdatedAt:            time.Now().UTC(),
	})

	// Reject forged UpsertVerifiedPeerProfile fail-closed.
	if err := fed.UpsertVerifiedPeerProfile(peerANum, credA, *forgedByAttacker); err == nil {
		t.Fatal("expected forged UpsertVerifiedPeerProfile to fail closed")
	}
	if err := fed.UpsertVerifiedPeerProfile(peerANum, credA, *signedA); err != nil {
		t.Fatalf("UpsertVerifiedPeerProfile A: %v", err)
	}
	if hookCalls.Load() < 1 {
		t.Fatalf("expected OnPeerProfile hook fired, got %d", hookCalls.Load())
	}

	// Concurrent ListFederationPeers + RefreshProfiles under -race.
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			peers, err := fed.ListFederationPeers(context.Background(), swarm.FederationPeerQuery{
				PreferredRole:          "verifier_farm",
				TargetFamily:           "google",
				RequireOnline:          true,
				RefreshProfiles:        idx == 0,
				RequireVerifiedProfile: false,
			})
			if err != nil {
				t.Errorf("ListFederationPeers: %v", err)
				return
			}
			if len(peers) != 2 || peers[0].PeerNumber != peerANum {
				t.Errorf("expected peerA ranked #1 of 2, got %+v", peers)
			}
		}(i)
	}
	wg.Wait()

	peers, err := fed.ListFederationPeers(context.Background(), swarm.FederationPeerQuery{
		PreferredRole:          "verifier_farm",
		TargetFamily:           "google",
		RequireGitRef:          true,
		RequireVerifiedProfile: true,
		MinFreeSlots:           4,
	})
	if err != nil {
		t.Fatalf("ListFederationPeers filtered: %v", err)
	}
	if len(peers) != 1 {
		t.Fatalf("expected 1 filtered peer, got %d (%+v)", len(peers), peers)
	}
	p := peers[0]
	if p.PeerNumber != peerANum || !p.Eligible || !p.DualLaneActive || !p.ProfileVerified || p.ProfileName != "VerFarm-Alpha" {
		t.Fatalf("unexpected peerA info: %+v", p)
	}
	if len(p.ProfileTags) == 0 {
		t.Fatalf("expected parsed ProfileTags from bio, got empty")
	}
}

func TestCL4_ActionCardSchemaSizeCapAndEd25519Verification(t *testing.T) {
	// 1. Oversized inputs (>50 KiB + control chars) across >4 escalation kinds must ALWAYS produce valid <=3500 B ActionCards.
	kinds := []string{
		swarm.EscalationKindPendingPermission,
		swarm.EscalationKindPendingQuestion,
		swarm.EscalationKindAccordDeadlocked,
		swarm.EscalationKindReworkExhausted,
		swarm.EscalationKindEffectQuarantined,
		swarm.EscalationKindBudgetThreshold,
		swarm.EscalationKindSpecDefect,
		swarm.EscalationKindCustom,
		"custom:deploy_gate",
	}
	hugeSummary := strings.Repeat("summary-chunk-\r\x07-", 2000)
	hugeDetail := strings.Repeat("detail-payload-\x00\u200b-", 3000)
	exp := time.Now().UTC().Add(time.Hour).Truncate(time.Second)

	for _, kind := range kinds {
		card, err := BuildEscalationActionCard(swarm.EscalationEvent{
			SwarmID:    "sw-cl4",
			EventID:    "ev-" + strings.ReplaceAll(kind, ":", "-"),
			Kind:       kind,
			MemberName: "w1",
			TaskName:   "t10",
			GateID:     "g1",
			Summary:    hugeSummary,
			Detail:     hugeDetail,
		}, "nonce-"+strings.ReplaceAll(kind, ":", "-"), exp)
		if err != nil {
			t.Fatalf("BuildEscalationActionCard(%q): %v", kind, err)
		}
		wire, err := card.MarshalWire()
		if err != nil {
			t.Fatalf("MarshalWire(%q): %v", kind, err)
		}
		if len(wire) > MaxActionCardBytes {
			t.Fatalf("ActionCard(%q) length %d > MaxActionCardBytes %d", kind, len(wire), MaxActionCardBytes)
		}
		if len(wire) >= 4096 {
			t.Fatalf("ActionCard(%q) must be strictly under 4096 B ceiling, got %d", kind, len(wire))
		}
		parsed, isCard, err := ParseActionCardWire(wire)
		if err != nil || !isCard || parsed.Schema != ActionCardSchema || parsed.Kind != kind || len(parsed.Actions) == 0 {
			t.Fatalf("ParseActionCardWire(%q) failed: isCard=%v err=%v parsed=%+v", kind, isCard, err, parsed)
		}
		// Prefixed form also parses identically.
		parsedPref, isCardPref, err := ParseActionCardWire(ActionCardWirePrefix + wire)
		if err != nil || !isCardPref || parsedPref.ID != parsed.ID {
			t.Fatalf("prefixed ParseActionCardWire(%q) failed: %v", kind, err)
		}
	}

	// 2. Cross-verify ActionCardReply Ed25519 domain & canonical JSON byte-for-byte against bb-3-441cbd99.
	ownerID, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ownerPub, _ := ownerID.Public()
	wrongID, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	wrongPub, _ := wrongID.Public()

	signedAt := time.Date(2026, 12, 9, 16, 45, 0, 0, time.UTC)
	reply := ActionCardReply{
		Schema:       ActionCardReplySchema,
		CardID:       "ev-effect-1",
		ActionID:     "approve",
		Text:         "Retry with idempotency key",
		Nonce:        "deadbeef12345678",
		SwarmID:      "sw-cl4",
		TaskName:     "t10",
		CallID:       fmt.Sprintf("%064x", 1),
		SignerNumber: "mother00" + strings.Repeat("b", 120),
		SignedAt:     signedAt,
	}
	signed, err := SignActionCardReply(ownerID, reply)
	if err != nil {
		t.Fatalf("SignActionCardReply: %v", err)
	}

	// Independently build bb-3-441cbd99 signing input and verify signature with stdlib ed25519.
	canonJSON, err := json.Marshal(struct {
		Schema       string    `json:"schema"`
		CardID       string    `json:"card_id"`
		ActionID     string    `json:"action_id"`
		Text         string    `json:"text,omitempty"`
		Nonce        string    `json:"nonce"`
		SwarmID      string    `json:"swarm_id,omitempty"`
		TaskName     string    `json:"task_name,omitempty"`
		GateID       string    `json:"gate_id,omitempty"`
		CallID       string    `json:"call_id,omitempty"`
		SignerNumber string    `json:"signer_number,omitempty"`
		OwnerPubKey  []byte    `json:"owner_pub_key"`
		SignedAt     time.Time `json:"signed_at"`
	}{
		Schema:       ActionCardReplySchema,
		CardID:       signed.CardID,
		ActionID:     signed.ActionID,
		Text:         signed.Text,
		Nonce:        signed.Nonce,
		SwarmID:      signed.SwarmID,
		TaskName:     signed.TaskName,
		GateID:       signed.GateID,
		CallID:       signed.CallID,
		SignerNumber: signed.SignerNumber,
		OwnerPubKey:  ownerPub.Signing,
		SignedAt:     signedAt.UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	expectedInput := append([]byte("comlink/action-card-reply/v1\x00"), canonJSON...)
	if !ed25519.Verify(ed25519.PublicKey(ownerPub.Signing), expectedInput, signed.Signature) {
		t.Fatal("independent bb-3-441cbd99 Ed25519 signature verification failed")
	}

	// Valid owner passes.
	if err := VerifyActionCardReply(signed, ed25519.PublicKey(ownerPub.Signing)); err != nil {
		t.Fatalf("VerifyActionCardReply valid failed: %v", err)
	}
	// Wrong owner key fails closed.
	if err := VerifyActionCardReply(signed, ed25519.PublicKey(wrongPub.Signing)); err == nil {
		t.Fatal("expected VerifyActionCardReply with wrong owner pubkey to fail closed")
	}
	// Tampered field fails closed.
	tampered := signed
	tampered.ActionID = "deny"
	if err := VerifyActionCardReply(tampered, ed25519.PublicKey(ownerPub.Signing)); err == nil {
		t.Fatal("expected tampered ActionCardReply to fail closed")
	}
	// ParseEd25519PublicKey supports hex and base64 and rejects malformed keys.
	if kHex, err := ParseEd25519PublicKey(hex.EncodeToString(ownerPub.Signing)); err != nil || string(kHex) != string(ownerPub.Signing) {
		t.Fatalf("ParseEd25519PublicKey hex failed: %v", err)
	}
	if kB64, err := ParseEd25519PublicKey(base64.StdEncoding.EncodeToString(ownerPub.Signing)); err != nil || string(kB64) != string(ownerPub.Signing) {
		t.Fatalf("ParseEd25519PublicKey base64 failed: %v", err)
	}
	if _, err := ParseEd25519PublicKey("not-a-valid-key"); err == nil {
		t.Fatal("expected invalid key string rejected")
	}
}

func TestCL4_EscalationBridge_PinnedEd25519AndGeneralizedKindsEndToEnd(t *testing.T) {
	selfNum := "mother00" + strings.Repeat("e", 120)
	ownerNum := "mother00" + strings.Repeat("f", 120)

	ownerID, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ownerPub, _ := ownerID.Public()
	attackerID, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}

	client, srv := startCL2FakeHandset(t, selfNum, true, []Contact{
		{Name: "owner-ios", Number: ownerNum, CommunicationApproved: true},
	})
	if _, _, err := client.Register(context.Background(), 128); err != nil {
		t.Fatal(err)
	}

	// Wire real swarm.Manager to verify engine.go generalizes recordAttention beyond 4 kinds!
	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	snap, err := mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		CoordinatorConvID: "conv-coord-cl4",
		Title:             "CL-4 Generalized Escalation Test",
		GoalPurpose:       "Verify >4 escalation kinds and pinned Ed25519 ActionCardReply",
	})
	if err != nil {
		t.Fatal(err)
	}

	esc, err := NewEscalationBridgeWithOwnerKey(client, mgr, "owner-ios", ed25519.PublicKey(ownerPub.Signing))
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetEscalationNotifier(esc)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for {
			ev, ok := client.NextEvent(ctx)
			if !ok {
				return
			}
			esc.HandleEvent(ctx, ev)
		}
	}()

	// Routine non-blocking events must stay silent even when NotifyEscalation is called directly.
	esc.NotifyEscalation(swarm.EscalationEvent{SwarmID: snap.SwarmID, EventID: "sys-1", Kind: "system", Summary: "routine"})
	esc.NotifyEscalation(swarm.EscalationEvent{SwarmID: snap.SwarmID, EventID: "wake-1", Kind: "wake", Summary: "routine"})
	select {
	case s := <-srv.sayCh:
		t.Fatalf("unexpected say for routine event: %+v", s)
	case <-time.After(60 * time.Millisecond):
	}

	// Emit a new >4 kind escalation (effect_quarantined) through swarm.Manager.EmitEscalation!
	if err := mgr.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{
		ID:         "eff-q-1",
		Kind:       swarm.EscalationKindEffectQuarantined,
		MemberName: "w1",
		TaskName:   "deploy_step",
		Summary:    "External effect quarantined after 3 failures",
		Detail:     "HTTP 503 on target endpoint",
	}); err != nil {
		t.Fatalf("EmitEscalation effect_quarantined: %v", err)
	}

	// Wait for dial to ownerNum.
	var escCall string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		srv.mu.Lock()
		for cid, to := range srv.calls {
			if to == ownerNum {
				escCall = cid
			}
		}
		srv.mu.Unlock()
		if escCall != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if escCall == "" {
		t.Fatal("expected EscalationBridge to dial owner for effect_quarantined")
	}

	// Owner answers -> receives valid <=3500 B ActionCard JSON!
	srv.emitEvent(Event{Type: "answer", Call: escCall, From: ownerNum})
	var card ActionCard
	select {
	case msg := <-srv.sayCh:
		if len(msg.Text) > MaxActionCardBytes {
			t.Fatalf("ActionCard wire length %d > %d", len(msg.Text), MaxActionCardBytes)
		}
		parsed, isCard, parseErr := ParseActionCardWire(msg.Text)
		if parseErr != nil || !isCard {
			t.Fatalf("expected valid ActionCard JSON, got err=%v isCard=%v text=%q", parseErr, isCard, msg.Text)
		}
		card = parsed
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ActionCard prompt")
	}
	if card.ID != "eff-q-1" || card.Kind != swarm.EscalationKindEffectQuarantined || card.Nonce == "" {
		t.Fatalf("unexpected ActionCard: %+v", card)
	}

	drainSay := func() string {
		select {
		case msg := <-srv.sayCh:
			return msg.Text
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for bridge reply")
			return ""
		}
	}

	// A) Unsigned plain-text reply MUST fail closed when owner Ed25519 key is pinned!
	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: "approve eff-q-1"})
	if resp := drainSay(); !strings.Contains(resp, "Rejected unsigned reply") {
		t.Fatalf("expected unsigned plain-text rejection, got: %q", resp)
	}

	// B) Wrong Ed25519 key signing ActionCardReply MUST fail closed!
	wrongSigned, err := SignActionCardReply(attackerID, ActionCardReply{
		CardID:       card.ID,
		ActionID:     "approve",
		Text:         "spoofed",
		Nonce:        card.Nonce,
		SwarmID:      snap.SwarmID,
		CallID:       escCall,
		SignerNumber: ownerNum,
	})
	if err != nil {
		t.Fatal(err)
	}
	wrongRaw, _ := wrongSigned.MarshalJSONBounded()
	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: string(wrongRaw)})
	if resp := drainSay(); !strings.Contains(resp, "Rejected action_card_reply") {
		t.Fatalf("expected wrong-key rejection, got: %q", resp)
	}

	// C) Tampered signature (valid owner signed, then action_id altered) MUST fail closed!
	tamperedSigned, err := SignActionCardReply(ownerID, ActionCardReply{
		CardID:       card.ID,
		ActionID:     "approve",
		Text:         "legit",
		Nonce:        card.Nonce,
		SwarmID:      snap.SwarmID,
		CallID:       escCall,
		SignerNumber: ownerNum,
	})
	if err != nil {
		t.Fatal(err)
	}
	tamperedSigned.ActionID = "deny"
	tamperedRaw, _ := tamperedSigned.MarshalJSONBounded()
	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: string(tamperedRaw)})
	if resp := drainSay(); !strings.Contains(resp, "Rejected action_card_reply") {
		t.Fatalf("expected tampered signature rejection, got: %q", resp)
	}

	// D) Wrong nonce MUST fail closed!
	badNonceSigned, err := SignActionCardReply(ownerID, ActionCardReply{
		CardID:       card.ID,
		ActionID:     "approve",
		Nonce:        "wrong-nonce-1234",
		SwarmID:      snap.SwarmID,
		CallID:       escCall,
		SignerNumber: ownerNum,
	})
	if err != nil {
		t.Fatal(err)
	}
	badNonceRaw, _ := badNonceSigned.MarshalJSONBounded()
	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: string(badNonceRaw)})
	if resp := drainSay(); !strings.Contains(resp, "nonce mismatch") {
		t.Fatalf("expected nonce mismatch rejection, got: %q", resp)
	}

	// Confirm eff-q-1 is STILL pending after all 4 adversarial attempts!
	curSnap, _ := mgr.GetSwarm(snap.SwarmID)
	stillPending := false
	for _, ae := range curSnap.Attention {
		if ae.ID == "eff-q-1" && ae.Pending {
			stillPending = true
		}
	}
	if !stillPending {
		t.Fatal("eff-q-1 was unexpectedly resolved by rejected replies")
	}

	// E) Valid owner-signed ActionCardReply resolves eff-q-1 cleanly!
	goodSigned, err := SignActionCardReply(ownerID, ActionCardReply{
		CardID:       card.ID,
		ActionID:     "approve",
		Text:         "Retry effect now",
		Nonce:        card.Nonce,
		SwarmID:      snap.SwarmID,
		CallID:       escCall,
		SignerNumber: ownerNum,
	})
	if err != nil {
		t.Fatal(err)
	}
	goodRaw, _ := goodSigned.MarshalJSONBounded()
	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: string(goodRaw)})
	if resp := drainSay(); !strings.Contains(resp, "Resolved blocker eff-q-1 (approve)") {
		t.Fatalf("expected resolved confirmation, got: %q", resp)
	}

	// Replay of the exact same signed reply must now fail closed (deleted from pending)!
	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: string(goodRaw)})
	if resp := drainSay(); !strings.Contains(resp, "No pending blocker") {
		t.Fatalf("expected replay rejection after resolution, got: %q", resp)
	}

	// Verify 3 more >4 escalation kinds (budget_threshold, spec_defect, custom) all flow end-to-end!
	for _, tc := range []struct {
		id     string
		kind   string
		action string
		text   string
	}{
		{"bud-1", swarm.EscalationKindBudgetThreshold, "approve", "Raise cap by 20%"},
		{"spec-1", swarm.EscalationKindSpecDefect, "reply", "Use v2 schema instead"},
		{"cust-1", swarm.EscalationKindCustom, "dismiss", ""},
	} {
		if err := mgr.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{
			ID:      tc.id,
			Kind:    tc.kind,
			Summary: "Escalation for " + tc.kind,
		}); err != nil {
			t.Fatalf("EmitEscalation %s: %v", tc.kind, err)
		}
		promptWire := drainSay()
		c, isCard, err := ParseActionCardWire(promptWire)
		if err != nil || !isCard || c.ID != tc.id || c.Kind != tc.kind {
			t.Fatalf("kind %s card parse failed: isCard=%v err=%v card=%+v", tc.kind, isCard, err, c)
		}
		rep, err := SignActionCardReply(ownerID, ActionCardReply{
			CardID:       c.ID,
			ActionID:     tc.action,
			Text:         tc.text,
			Nonce:        c.Nonce,
			SwarmID:      snap.SwarmID,
			CallID:       escCall,
			SignerNumber: ownerNum,
		})
		if err != nil {
			t.Fatalf("sign %s: %v", tc.kind, err)
		}
		raw, _ := rep.MarshalJSONBounded()
		// Exercise ActionCardReplyWirePrefix path as well.
		srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: ActionCardReplyWirePrefix + string(raw)})
		if resp := drainSay(); !strings.Contains(resp, "Resolved blocker "+tc.id) {
			t.Fatalf("expected resolution for %s, got %q", tc.kind, resp)
		}
	}

	// Verify all 4 generalized attention events are resolved in swarm.Manager!
	finalSnap, _ := mgr.GetSwarm(snap.SwarmID)
	for _, wantID := range []string{"eff-q-1", "bud-1", "spec-1", "cust-1"} {
		found := false
		for _, ae := range finalSnap.Attention {
			if ae.ID == wantID {
				found = true
				if ae.Pending {
					t.Fatalf("expected %s to be resolved (Pending=false)", wantID)
				}
			}
		}
		if !found {
			t.Fatalf("missing attention event %s in swarm snapshot", wantID)
		}
	}

	// Verify nex.Identity compatibility helper isn't broken by imports.
	_, _ = nex.NewIdentity()
}
