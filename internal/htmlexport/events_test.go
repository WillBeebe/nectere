package htmlexport

import (
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

type testEventSigner struct {
	pub  farisPublic
	priv ed25519.PrivateKey
}

func newTestEventSigner(t *testing.T) testEventSigner {
	t.Helper()
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	xPriv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return testEventSigner{
		pub:  farisPublic{Signing: edPub, Encryption: xPriv.PublicKey().Bytes()},
		priv: edPriv,
	}
}

func (s testEventSigner) sign(t *testing.T, rec nexumEventRecord) (nexumEventEnvelope, string) {
	t.Helper()
	recBytes, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	recSum := sha256.Sum256(recBytes)
	msg := []byte(EventSignaturePrefix + hex.EncodeToString(recSum[:]))
	sig := ed25519.Sign(s.priv, msg)
	env := nexumEventEnvelope{
		Schema:    EventSchema,
		Author:    s.pub,
		Record:    rec,
		Signature: sig,
	}
	envBytes, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	envSum := sha256.Sum256(envBytes)
	return env, hex.EncodeToString(envSum[:])
}

func TestStrictEventsChainVerification(t *testing.T) {
	evalAt := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	signer := newTestEventSigner(t)
	otherSigner := newTestEventSigner(t)

	e1, d1 := signer.sign(t, nexumEventRecord{
		Component:        "nexum",
		Kind:             "handoff",
		Action:           "verify",
		Outcome:          "ok",
		PrevDigest:       "genesis",
		Seq:              1,
		ObservedAtUnixMs: evalAt.Add(-2 * time.Minute).UnixMilli(),
		Attrs: map[string]string{
			"action_id":        "act-valid",
			"expires_at":       evalAt.Add(10 * time.Minute).Format(time.RFC3339),
			"inspected_digest": strings.Repeat("a", 64),
			"approved_digest":  strings.Repeat("a", 64),
		},
		Metrics: map[string]int64{
			"ttl_ms": 600000,
		},
	})
	e2, d2 := signer.sign(t, nexumEventRecord{
		Component:        "nexum",
		Kind:             "settlement",
		Action:           "commit",
		PrevDigest:       d1,
		Seq:              2,
		ObservedAtUnixMs: evalAt.Add(-1 * time.Minute).UnixMilli(),
	})

	ingestSingle := func(t *testing.T, resultObj any) StrictValidationResult {
		t.Helper()
		payload := map[string]any{
			"schema":  SchemaVersion,
			"project": "nexum",
			"status":  "ok",
			"summary": "Event chain test",
			"result":  resultObj,
		}
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		data := Ingest([]Input{{Source: "chain.json", Data: raw}}, Options{Now: func() time.Time { return evalAt }})
		if data.Counts.Invalid != 0 || len(data.Reports) != 1 {
			t.Fatalf("unexpected ingest failure: %+v", data.Invalid)
		}
		return ValidateDashboardEvents(data, evalAt)
	}

	t.Run("valid container with pin_author_id and expected_head", func(t *testing.T) {
		res := ingestSingle(t, map[string]any{
			"event_chain": map[string]any{
				"schema":        EventSchema,
				"pin_author_id": signer.pub.id(),
				"expected_head": d2,
				"envelopes":     []nexumEventEnvelope{e1, e2},
			},
		})
		if res.HasFailures() || res.CheckedChains != 1 || res.CheckedEnvelopes != 2 || res.CheckedActionExpiries != 1 {
			t.Fatalf("unexpected validation result: %+v", res)
		}
	})

	t.Run("valid bare events array", func(t *testing.T) {
		res := ingestSingle(t, map[string]any{
			"events": []nexumEventEnvelope{e1, e2},
		})
		if res.HasFailures() || res.CheckedChains != 1 || res.CheckedEnvelopes != 2 {
			t.Fatalf("unexpected events array validation result: %+v", res)
		}
	})

	t.Run("tampered signature fails", func(t *testing.T) {
		bad := e1
		bad.Signature = append([]byte(nil), e1.Signature...)
		bad.Signature[0] ^= 0xff
		res := ingestSingle(t, map[string]any{
			"event_chain": []nexumEventEnvelope{bad},
		})
		if len(res.EventChainIssues) == 0 || !strings.Contains(res.EventChainIssues[0].Message, "signature") {
			t.Fatalf("expected signature failure, got %+v", res)
		}
	})

	t.Run("low-order X25519 key rejected", func(t *testing.T) {
		lowOrder := make([]byte, 32)
		bad := e1
		bad.Author.Encryption = lowOrder
		res := ingestSingle(t, map[string]any{
			"event_chain": []nexumEventEnvelope{bad},
		})
		if len(res.EventChainIssues) == 0 || !strings.Contains(res.EventChainIssues[0].Message, "author identity") {
			t.Fatalf("expected author identity failure, got %+v", res)
		}
	})

	t.Run("broken prev_digest fails", func(t *testing.T) {
		bad2, _ := signer.sign(t, nexumEventRecord{
			Component:        "nexum",
			Kind:             "settlement",
			Action:           "commit",
			PrevDigest:       strings.Repeat("b", 64),
			Seq:              2,
			ObservedAtUnixMs: evalAt.UnixMilli(),
		})
		res := ingestSingle(t, map[string]any{
			"event_chain": []nexumEventEnvelope{e1, bad2},
		})
		if len(res.EventChainIssues) == 0 || !strings.Contains(res.EventChainIssues[0].Message, "prev_digest") {
			t.Fatalf("expected prev_digest mismatch, got %+v", res)
		}
	})

	t.Run("non-sequential seq fails", func(t *testing.T) {
		bad2, _ := signer.sign(t, nexumEventRecord{
			Component:        "nexum",
			Kind:             "settlement",
			Action:           "commit",
			PrevDigest:       d1,
			Seq:              4,
			ObservedAtUnixMs: evalAt.UnixMilli(),
		})
		res := ingestSingle(t, map[string]any{
			"event_chain": []nexumEventEnvelope{e1, bad2},
		})
		if len(res.EventChainIssues) == 0 || !strings.Contains(res.EventChainIssues[0].Message, "non-sequential") {
			t.Fatalf("expected non-sequential failure, got %+v", res)
		}
	})

	t.Run("duplicate envelope digest fails", func(t *testing.T) {
		res := ingestSingle(t, map[string]any{
			"event_chain": []nexumEventEnvelope{e1, e1},
		})
		if len(res.EventChainIssues) == 0 || !strings.Contains(res.EventChainIssues[0].Message, "duplicate envelope digest") {
			t.Fatalf("expected duplicate digest failure, got %+v", res)
		}
	})

	t.Run("pin_author_id and expected_head mismatches fail", func(t *testing.T) {
		resPin := ingestSingle(t, map[string]any{
			"event_chain": map[string]any{
				"pin_author_id": otherSigner.pub.id(),
				"events":        []nexumEventEnvelope{e1},
			},
		})
		if len(resPin.EventChainIssues) == 0 || !strings.Contains(resPin.EventChainIssues[0].Message, "author mismatch") {
			t.Fatalf("expected author mismatch, got %+v", resPin)
		}

		resHead := ingestSingle(t, map[string]any{
			"event_chain": map[string]any{
				"expected_head": strings.Repeat("f", 64),
				"events":        []nexumEventEnvelope{e1},
			},
		})
		if len(resHead.EventChainIssues) == 0 || !strings.Contains(resHead.EventChainIssues[0].Message, "expected_head") {
			t.Fatalf("expected expected_head mismatch, got %+v", resHead)
		}
	})
}

func TestActionExpiryAndApprovalDigestPins(t *testing.T) {
	evalAt := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

	runCheck := func(t *testing.T, resultObj any) StrictValidationResult {
		t.Helper()
		raw, err := json.Marshal(map[string]any{
			"schema":  SchemaVersion,
			"project": "pactum",
			"status":  "ok",
			"summary": "Action expiry checks",
			"result":  resultObj,
		})
		if err != nil {
			t.Fatal(err)
		}
		data := Ingest([]Input{{Source: "actions.json", Data: raw}}, Options{Now: func() time.Time { return evalAt }})
		return ValidateDashboardEvents(data, evalAt)
	}

	// Valid across top-level, action_expiry, action_expiries, actions
	digA := strings.Repeat("1", 64)
	digB := strings.Repeat("2", 64)
	validRes := runCheck(t, map[string]any{
		"expires_at": evalAt.Add(time.Second).Format(time.RFC3339),
		"action_expiry": map[string]any{
			"action_id":          "approve-deploy",
			"expires_at_unix_ms": evalAt.UnixMilli() + 5000,
			"inspected_digest":   digA,
			"approved_digest":    digA,
		},
		"action_expiries": []map[string]any{
			{
				"id":                "height-check",
				"expires_at_height": 100,
				"current_height":    99,
			},
		},
		"actions": []map[string]any{
			{"name": "plain-step", "status": "done"},
			{"name": "pinned-step", "inspected_digest": digB, "current_digest": digB},
		},
	})
	if validRes.HasFailures() || validRes.CheckedActionExpiries != 4 {
		t.Fatalf("expected all 4 action constraints valid, got %+v", validRes)
	}

	// Boundary now == expires_at -> expired
	expBoundary := runCheck(t, map[string]any{
		"action_expiry": map[string]any{
			"action":     "boundary",
			"expires_at": evalAt.Format(time.RFC3339),
		},
	})
	if len(expBoundary.ActionExpiryIssues) != 1 || expBoundary.ActionExpiryIssues[0].Status != ActionExpiryExpired {
		t.Fatalf("expected expired at exact boundary, got %+v", expBoundary)
	}

	// Height expired (current_height == expires_at_height)
	expHeight := runCheck(t, map[string]any{
		"action_expiries": []map[string]any{
			{"action": "height-hit", "expires_at_height": 50, "current_height": 50},
		},
	})
	if len(expHeight.ActionExpiryIssues) != 1 || expHeight.ActionExpiryIssues[0].Status != ActionExpiryExpired {
		t.Fatalf("expected height expired, got %+v", expHeight)
	}

	// Changed approval digest
	changedRes := runCheck(t, map[string]any{
		"actions": []map[string]any{
			{
				"action_id":        "cfg-pin",
				"inspected_digest": digA,
				"approved_digest":  digB,
			},
		},
	})
	if len(changedRes.ActionExpiryIssues) != 1 || changedRes.ActionExpiryIssues[0].Status != ActionExpiryChanged {
		t.Fatalf("expected changed digest failure, got %+v", changedRes)
	}

	// Invalid item: missing paired current_height + incomplete digest pin
	invalidRes := runCheck(t, map[string]any{
		"action_expiry": []map[string]any{
			{"expires_at_height": 10},
			{"inspected_digest": digA},
		},
	})
	if len(invalidRes.ActionExpiryIssues) != 2 ||
		invalidRes.ActionExpiryIssues[0].Status != ActionExpiryInvalid ||
		invalidRes.ActionExpiryIssues[1].Status != ActionExpiryInvalid {
		t.Fatalf("expected 2 invalid action-expiry issues, got %+v", invalidRes)
	}
}
