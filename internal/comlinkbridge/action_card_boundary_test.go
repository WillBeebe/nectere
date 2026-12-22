package comlinkbridge

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type actionCardCompatFixture struct {
	FixtureVersion int    `json:"fixture_version"`
	Description    string `json:"description"`
	Constants      struct {
		Schema                    string `json:"schema"`
		ReplySchema               string `json:"reply_schema"`
		WirePrefix                string `json:"wire_prefix"`
		ReplyWirePrefix           string `json:"reply_wire_prefix"`
		ReplySignDomain           string `json:"reply_sign_domain"`
		MaxActionCardBytes        int    `json:"max_action_card_bytes"`
		MaxActionCardReplyBytes   int    `json:"max_action_card_reply_bytes"`
		HandsetPlainTextLimitByte int    `json:"handset_plain_text_limit_bytes"`
	} `json:"constants"`
	OwnerKey struct {
		Ed25519SeedHex   string `json:"ed25519_seed_hex"`
		Ed25519PubHex    string `json:"ed25519_pub_hex"`
		Ed25519PubBase64 string `json:"ed25519_pub_base64"`
	} `json:"owner_key"`
	Cards []struct {
		Name          string     `json:"name"`
		ExpectValid   bool       `json:"expect_valid"`
		GoHTMLEscaped bool       `json:"go_html_escaped"`
		ExpectedBytes int        `json:"expected_bytes"`
		SummaryRunes  int        `json:"summary_runes"`
		Card          ActionCard `json:"card"`
		WireJSON      string     `json:"wire_json"`
	} `json:"cards"`
	Replies []struct {
		Name          string          `json:"name"`
		ExpectValid   bool            `json:"expect_valid"`
		GoHTMLEscaped bool            `json:"go_html_escaped"`
		ExpectedBytes int             `json:"expected_bytes"`
		TextRunes     int             `json:"text_runes"`
		Reply         ActionCardReply `json:"reply"`
		WireJSON      string          `json:"wire_json"`
	} `json:"replies"`
}

func TestCL4_ActionCardCompatibilityFixture(t *testing.T) {
	fixturePath := filepath.Join("testdata", "action_card_v1_compat.json")
	rawFixture, err := os.ReadFile(fixturePath)
	if err != nil {
		t.Fatalf("read compatibility fixture %s: %v", fixturePath, err)
	}
	var fx actionCardCompatFixture
	if err := json.Unmarshal(rawFixture, &fx); err != nil {
		t.Fatalf("unmarshal compatibility fixture: %v", err)
	}

	if fx.FixtureVersion != 1 {
		t.Fatalf("fixture_version = %d, want 1", fx.FixtureVersion)
	}
	if fx.Constants.Schema != ActionCardSchema ||
		fx.Constants.ReplySchema != ActionCardReplySchema ||
		fx.Constants.WirePrefix != ActionCardWirePrefix ||
		fx.Constants.ReplyWirePrefix != ActionCardReplyWirePrefix ||
		fx.Constants.ReplySignDomain != ActionCardReplySignDomain ||
		fx.Constants.MaxActionCardBytes != MaxActionCardBytes ||
		fx.Constants.MaxActionCardReplyBytes != MaxActionCardReplyBytes {
		t.Fatalf("fixture constants drift from production constants: %+v", fx.Constants)
	}
	if MaxActionCardBytes != 3500 || MaxActionCardReplyBytes != 3500 {
		t.Fatalf("expected 3500-byte action card/reply caps, got %d/%d", MaxActionCardBytes, MaxActionCardReplyBytes)
	}
	// The handset and the bridge have independent transport budgets.
	limit := min(fx.Constants.HandsetPlainTextLimitByte, MaxEventTextBytes)
	if len(ActionCardWirePrefix)+MaxActionCardBytes > limit ||
		len(ActionCardReplyWirePrefix)+MaxActionCardReplyBytes > limit {
		t.Fatalf("prefixed card and reply must fit the smaller transport budget (%d bytes)", limit)
	}

	seed, err := hex.DecodeString(fx.OwnerKey.Ed25519SeedHex)
	if err != nil || len(seed) != ed25519.SeedSize {
		t.Fatalf("invalid fixture ed25519 seed: err=%v len=%d", err, len(seed))
	}
	priv := ed25519.NewKeyFromSeed(seed)
	pub := priv.Public().(ed25519.PublicKey)
	if gotHex := hex.EncodeToString(pub); gotHex != fx.OwnerKey.Ed25519PubHex {
		t.Fatalf("derived pub hex %s != fixture %s", gotHex, fx.OwnerKey.Ed25519PubHex)
	}
	if gotB64 := base64.StdEncoding.EncodeToString(pub); gotB64 != fx.OwnerKey.Ed25519PubBase64 {
		t.Fatalf("derived pub base64 %s != fixture %s", gotB64, fx.OwnerKey.Ed25519PubBase64)
	}
	for _, encoded := range []string{fx.OwnerKey.Ed25519PubHex, fx.OwnerKey.Ed25519PubBase64} {
		parsedPub, err := ParseEd25519PublicKey(encoded)
		if err != nil || !bytes.Equal(parsedPub, pub) {
			t.Fatalf("ParseEd25519PublicKey(%q): err=%v match=%v", encoded, err, bytes.Equal(parsedPub, pub))
		}
	}

	if len(fx.Cards) == 0 || len(fx.Replies) == 0 {
		t.Fatalf("expected non-empty cards (%d) and replies (%d) in fixture", len(fx.Cards), len(fx.Replies))
	}

	for _, tc := range fx.Cards {
		t.Run(tc.Name, func(t *testing.T) {
			if len(tc.WireJSON) != tc.ExpectedBytes {
				t.Fatalf("wire_json len = %d, want %d", len(tc.WireJSON), tc.ExpectedBytes)
			}
			if gotRunes := utf8.RuneCountInString(tc.Card.Summary); gotRunes != tc.SummaryRunes || gotRunes > 2000 {
				t.Fatalf("summary runes = %d (fixture=%d), must stay <= 2000", gotRunes, tc.SummaryRunes)
			}
			encoded, err := json.Marshal(tc.Card)
			if err != nil {
				t.Fatalf("json.Marshal(card): %v", err)
			}
			if string(encoded) != tc.WireJSON {
				t.Fatalf("json.Marshal(card) drifted from fixture wire_json (got len %d, want len %d)", len(encoded), len(tc.WireJSON))
			}

			if tc.ExpectValid {
				assertActionCardAcceptedAtBoundary(t, tc.Card, tc.ExpectedBytes)
			} else {
				assertActionCardRejectedOverBoundary(t, tc.Card, encoded, tc.ExpectedBytes)
			}
		})
	}

	for _, tc := range fx.Replies {
		t.Run(tc.Name, func(t *testing.T) {
			if len(tc.WireJSON) != tc.ExpectedBytes {
				t.Fatalf("wire_json len = %d, want %d", len(tc.WireJSON), tc.ExpectedBytes)
			}
			if gotRunes := utf8.RuneCountInString(tc.Reply.Text); gotRunes != tc.TextRunes || gotRunes > 2000 {
				t.Fatalf("text runes = %d (fixture=%d), must stay <= 2000", gotRunes, tc.TextRunes)
			}

			unsigned := tc.Reply
			unsigned.OwnerPubKey = nil
			unsigned.Signature = nil
			signed, signErr := SignActionCardReplyWithKey(priv, unsigned)
			if !bytes.Equal(signed.Signature, tc.Reply.Signature) {
				t.Fatalf("Ed25519 signature drifted from fixture")
			}
			encoded, err := json.Marshal(signed)
			if err != nil {
				t.Fatalf("json.Marshal(reply): %v", err)
			}
			if string(encoded) != tc.WireJSON {
				t.Fatalf("json.Marshal(reply) drifted from fixture wire_json (got len %d, want len %d)", len(encoded), len(tc.WireJSON))
			}

			if tc.ExpectValid {
				if signErr != nil {
					t.Fatalf("SignActionCardReplyWithKey(%d bytes) failed: %v", tc.ExpectedBytes, signErr)
				}
				assertActionCardReplyAcceptedAtBoundary(t, signed, pub, tc.ExpectedBytes)
			} else {
				if signErr == nil || !strings.Contains(signErr.Error(), "exceeds 3500 byte cap") {
					t.Fatalf("SignActionCardReplyWithKey(%d bytes) err = %v, want exceeds 3500 byte cap", tc.ExpectedBytes, signErr)
				}
				assertActionCardReplyRejectedOverBoundary(t, signed, pub, encoded, tc.ExpectedBytes)
			}
		})
	}
}

func TestCL4_ActionCardBoundary_ExactAndOneByteOver_EscapedAndMultibyte(t *testing.T) {
	baseCard := func(summary string) ActionCard {
		return ActionCard{
			Schema:            ActionCardSchema,
			ID:                "card-boundary-01",
			Kind:              swarm.EscalationKindPendingPermission,
			SwarmID:           "sw-cl4-boundary",
			TaskName:          "t-boundary",
			GateID:            "g-boundary",
			Title:             "Boundary test card",
			Summary:           summary,
			Actions:           defaultActionOptionsForKind(swarm.EscalationKindPendingPermission),
			ExpiresAt:         time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC),
			Nonce:             "nonce-boundary-01",
			NexumVersion:      ActionCardNexumVersion,
			AgreementProtocol: ActionCardAgreementProtocol,
			Capabilities:      ActionCardCapabilities(),
		}
	}

	profiles := []struct {
		name string
		unit string
	}{
		{name: "json_quotes_backslashes", unit: "\"\\"},
		{name: "json_newlines_tabs", unit: "\n\t"},
		{name: "go_html_escapes", unit: "<>&"},
		{name: "utf8_2byte_latin", unit: "é"},
		{name: "utf8_3byte_cjk", unit: "語"},
		{name: "utf8_4byte_emoji", unit: "🚀"},
		{name: "mixed_escape_and_multibyte", unit: "\"\\\n\t<>&é語🚀"},
	}

	for _, p := range profiles {
		t.Run(p.name, func(t *testing.T) {
			exactSummary := padStringToExactJSONBytes(t, p.unit, MaxActionCardBytes, func(s string) ([]byte, error) {
				return json.Marshal(baseCard(s))
			})
			exactCard := baseCard(exactSummary)
			assertActionCardAcceptedAtBoundary(t, exactCard, MaxActionCardBytes)

			overVariants := []struct {
				name    string
				summary string
				sameLen bool
			}{
				{name: "plus_one_ascii", summary: exactSummary + "a", sameLen: false},
				{name: "same_runes_escaped_quote", summary: exactSummary[:len(exactSummary)-1] + `"`, sameLen: true},
				{name: "same_runes_multibyte_utf8", summary: exactSummary[:len(exactSummary)-1] + "é", sameLen: true},
			}
			for _, ov := range overVariants {
				t.Run(ov.name, func(t *testing.T) {
					if ov.sameLen && utf8.RuneCountInString(ov.summary) != utf8.RuneCountInString(exactSummary) {
						t.Fatalf("expected identical rune count: got %d want %d",
							utf8.RuneCountInString(ov.summary), utf8.RuneCountInString(exactSummary))
					}
					if utf8.RuneCountInString(ov.summary) > 2000 {
						t.Fatalf("rune count %d exceeded 2000; test must exercise byte cap, not rune cap",
							utf8.RuneCountInString(ov.summary))
					}
					overCard := baseCard(ov.summary)
					raw, err := json.Marshal(overCard)
					if err != nil {
						t.Fatalf("json.Marshal(overCard): %v", err)
					}
					if len(raw) != MaxActionCardBytes+1 {
						t.Fatalf("overCard serialized len = %d, want %d", len(raw), MaxActionCardBytes+1)
					}
					assertActionCardRejectedOverBoundary(t, overCard, raw, MaxActionCardBytes+1)
				})
			}
		})
	}
}

func TestCL4_ActionCardReplyBoundary_ExactAndOneByteOver_EscapedAndMultibyte(t *testing.T) {
	seed := bytes.Repeat([]byte{0x42}, ed25519.SeedSize)
	priv := ed25519.NewKeyFromSeed(seed)
	pub := priv.Public().(ed25519.PublicKey)
	signedAt := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

	baseReply := func(text string) ActionCardReply {
		return ActionCardReply{
			Schema:       ActionCardReplySchema,
			CardID:       "card-boundary-01",
			ActionID:     "reply",
			Text:         text,
			Nonce:        "nonce-boundary-01",
			SwarmID:      "sw-cl4-boundary",
			TaskName:     "t-boundary",
			GateID:       "g-boundary",
			CallID:       strings.Repeat("0", 63) + "1",
			SignerNumber: "owner-handset-01",
			SignedAt:     signedAt,
		}
	}
	marshalSigned := func(text string) ([]byte, error) {
		r, _ := SignActionCardReplyWithKey(priv, baseReply(text))
		if len(r.Signature) != ed25519.SignatureSize {
			t.Fatalf("SignActionCardReplyWithKey failed field validation for %d runes", utf8.RuneCountInString(text))
		}
		return json.Marshal(r)
	}

	profiles := []struct {
		name string
		unit string
	}{
		{name: "json_quotes_backslashes", unit: "\"\\"},
		{name: "json_newlines_tabs", unit: "\n\t"},
		{name: "go_html_escapes", unit: "<>&"},
		{name: "utf8_2byte_latin", unit: "é"},
		{name: "utf8_3byte_cjk", unit: "語"},
		{name: "utf8_4byte_emoji", unit: "🚀"},
		{name: "mixed_escape_and_multibyte", unit: "\"\\\n\t<>&é語🚀"},
	}

	for _, p := range profiles {
		t.Run(p.name, func(t *testing.T) {
			exactText := padStringToExactJSONBytes(t, p.unit, MaxActionCardReplyBytes, marshalSigned)
			exactReply, err := SignActionCardReplyWithKey(priv, baseReply(exactText))
			if err != nil {
				t.Fatalf("SignActionCardReplyWithKey(exact 3500): %v", err)
			}
			assertActionCardReplyAcceptedAtBoundary(t, exactReply, pub, MaxActionCardReplyBytes)

			overVariants := []struct {
				name    string
				text    string
				sameLen bool
			}{
				{name: "plus_one_ascii", text: exactText + "a", sameLen: false},
				{name: "same_runes_escaped_quote", text: exactText[:len(exactText)-1] + `"`, sameLen: true},
				{name: "same_runes_multibyte_utf8", text: exactText[:len(exactText)-1] + "é", sameLen: true},
			}
			for _, ov := range overVariants {
				t.Run(ov.name, func(t *testing.T) {
					if ov.sameLen && utf8.RuneCountInString(ov.text) != utf8.RuneCountInString(exactText) {
						t.Fatalf("expected identical rune count: got %d want %d",
							utf8.RuneCountInString(ov.text), utf8.RuneCountInString(exactText))
					}
					if utf8.RuneCountInString(ov.text) > 2000 {
						t.Fatalf("rune count %d exceeded 2000; test must exercise byte cap, not rune cap",
							utf8.RuneCountInString(ov.text))
					}
					overReply, signErr := SignActionCardReplyWithKey(priv, baseReply(ov.text))
					if signErr == nil || !strings.Contains(signErr.Error(), "exceeds 3500 byte cap") {
						t.Fatalf("SignActionCardReplyWithKey(3501) err = %v, want exceeds 3500 byte cap", signErr)
					}
					raw, err := json.Marshal(overReply)
					if err != nil {
						t.Fatalf("json.Marshal(overReply): %v", err)
					}
					if len(raw) != MaxActionCardReplyBytes+1 {
						t.Fatalf("overReply serialized len = %d, want %d", len(raw), MaxActionCardReplyBytes+1)
					}
					assertActionCardReplyRejectedOverBoundary(t, overReply, pub, raw, MaxActionCardReplyBytes+1)
				})
			}
		})
	}
}

func TestCL4_BuildEscalationActionCard_EscapedAndMultibyteFits3500(t *testing.T) {
	exp := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		summary string
		detail  string
	}{
		{
			name:    "html_and_json_escapes",
			summary: strings.Repeat(`<tag attr="val" & \path>`+"\n", 150),
			detail:  strings.Repeat(`{"nested":"value"}\t<>&`+"\n", 150),
		},
		{
			name:    "multibyte_cjk_and_emoji",
			summary: strings.Repeat("承認待ち🚀é語", 250),
			detail:  strings.Repeat("詳細データ🚀é語\n", 250),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			card, err := BuildEscalationActionCard(swarm.EscalationEvent{
				SwarmID:    "sw-cl4-shrink",
				EventID:    "ev-" + tc.name,
				Kind:       swarm.EscalationKindPendingPermission,
				MemberName: "worker-1",
				TaskName:   "t-shrink",
				GateID:     "g-shrink",
				Summary:    tc.summary,
				Detail:     tc.detail,
			}, "nonce-"+tc.name, exp)
			if err != nil {
				t.Fatalf("BuildEscalationActionCard: %v", err)
			}
			wire, err := card.MarshalWire()
			if err != nil {
				t.Fatalf("MarshalWire: %v", err)
			}
			if len(wire) == 0 || len(wire) > MaxActionCardBytes {
				t.Fatalf("MarshalWire len = %d, want 1..%d", len(wire), MaxActionCardBytes)
			}
			if !utf8.ValidString(wire) {
				t.Fatalf("MarshalWire produced invalid UTF-8")
			}
			parsed, ok, err := ParseActionCardWire(wire)
			if err != nil || !ok || parsed.ID != card.ID {
				t.Fatalf("ParseActionCardWire: ok=%v err=%v id=%q", ok, err, parsed.ID)
			}
		})
	}
}

// padStringToExactJSONBytes repeats unit and appends trailing ASCII 'x' bytes so the
// marshaled JSON reaches targetBytes exactly while remaining <= 2000 runes and ending in 'x'.
func padStringToExactJSONBytes(t *testing.T, unit string, targetBytes int, marshalFn func(string) ([]byte, error)) string {
	t.Helper()
	var b strings.Builder
	for {
		cand := b.String() + unit + "x"
		if utf8.RuneCountInString(cand) > 2000 {
			break
		}
		raw, err := marshalFn(cand)
		if err != nil {
			t.Fatalf("marshal candidate: %v", err)
		}
		if len(raw) > targetBytes {
			break
		}
		b.WriteString(unit)
	}
	base := b.String()
	rawBase, err := marshalFn(base)
	if err != nil {
		t.Fatalf("marshal base: %v", err)
	}
	rem := targetBytes - len(rawBase)
	if rem < 1 {
		t.Fatalf("insufficient room for trailing padding byte: base len=%d target=%d", len(rawBase), targetBytes)
	}
	out := base + strings.Repeat("x", rem)
	if utf8.RuneCountInString(out) > 2000 {
		t.Fatalf("padded rune count %d exceeds 2000", utf8.RuneCountInString(out))
	}
	rawFinal, err := marshalFn(out)
	if err != nil {
		t.Fatalf("marshal final: %v", err)
	}
	if len(rawFinal) != targetBytes {
		t.Fatalf("final serialized len = %d, want %d", len(rawFinal), targetBytes)
	}
	return out
}

func assertActionCardAcceptedAtBoundary(t *testing.T, card ActionCard, wantBytes int) {
	t.Helper()
	if err := card.Validate(); err != nil {
		t.Fatalf("Validate(%d bytes): %v", wantBytes, err)
	}
	raw, err := card.MarshalJSONBounded()
	if err != nil || len(raw) != wantBytes {
		t.Fatalf("MarshalJSONBounded: len=%d want=%d err=%v", len(raw), wantBytes, err)
	}
	wire, err := card.MarshalWire()
	if err != nil || len(wire) != wantBytes {
		t.Fatalf("MarshalWire: len=%d want=%d err=%v", len(wire), wantBytes, err)
	}
	parsed, err := ParseActionCard(raw)
	if err != nil || parsed.Summary != card.Summary || parsed.ID != card.ID {
		t.Fatalf("ParseActionCard(%d bytes): err=%v id=%q", wantBytes, err, parsed.ID)
	}
	for _, frame := range []string{wire, ActionCardWirePrefix + wire} {
		got, ok, err := ParseActionCardWire(frame)
		if err != nil || !ok || got.Summary != card.Summary || got.ID != card.ID {
			t.Fatalf("ParseActionCardWire(%d bytes, prefixed=%v): ok=%v err=%v",
				wantBytes, strings.HasPrefix(frame, ActionCardWirePrefix), ok, err)
		}
	}
}

func assertActionCardRejectedOverBoundary(t *testing.T, card ActionCard, raw []byte, wantBytes int) {
	t.Helper()
	if len(raw) != wantBytes {
		t.Fatalf("raw len = %d, want %d", len(raw), wantBytes)
	}
	if err := card.Validate(); err == nil || !strings.Contains(err.Error(), "exceeds 3500 byte cap") {
		t.Fatalf("Validate(%d bytes) err = %v, want exceeds 3500 byte cap", wantBytes, err)
	}
	if _, err := card.MarshalJSONBounded(); err == nil || !strings.Contains(err.Error(), "exceeds 3500 byte cap") {
		t.Fatalf("MarshalJSONBounded(%d bytes) err = %v, want exceeds 3500 byte cap", wantBytes, err)
	}
	if _, err := card.MarshalWire(); err == nil || !strings.Contains(err.Error(), "exceeds 3500 byte cap") {
		t.Fatalf("MarshalWire(%d bytes) err = %v, want exceeds 3500 byte cap", wantBytes, err)
	}
	if _, err := ParseActionCard(raw); err == nil || !strings.Contains(err.Error(), "invalid payload size") {
		t.Fatalf("ParseActionCard(%d bytes) err = %v, want invalid payload size", wantBytes, err)
	}
	for _, frame := range []string{string(raw), ActionCardWirePrefix + string(raw)} {
		_, ok, err := ParseActionCardWire(frame)
		if !ok || err == nil || !strings.Contains(err.Error(), "invalid payload size") {
			t.Fatalf("ParseActionCardWire(%d bytes, prefixed=%v): ok=%v err=%v, want ok=true invalid payload size",
				wantBytes, strings.HasPrefix(frame, ActionCardWirePrefix), ok, err)
		}
	}
}

func assertActionCardReplyAcceptedAtBoundary(t *testing.T, reply ActionCardReply, pub ed25519.PublicKey, wantBytes int) {
	t.Helper()
	raw, err := reply.MarshalJSONBounded()
	if err != nil || len(raw) != wantBytes {
		t.Fatalf("MarshalJSONBounded: len=%d want=%d err=%v", len(raw), wantBytes, err)
	}
	if err := reply.Verify(); err != nil {
		t.Fatalf("Verify(%d bytes): %v", wantBytes, err)
	}
	if err := VerifyActionCardReply(reply, pub); err != nil {
		t.Fatalf("VerifyActionCardReply(%d bytes): %v", wantBytes, err)
	}
	for _, frame := range []string{string(raw), ActionCardReplyWirePrefix + string(raw)} {
		got, ok, err := ParseActionCardReplyWire(frame)
		if err != nil || !ok || got.Text != reply.Text || got.CardID != reply.CardID {
			t.Fatalf("ParseActionCardReplyWire(%d bytes, prefixed=%v): ok=%v err=%v",
				wantBytes, strings.HasPrefix(frame, ActionCardReplyWirePrefix), ok, err)
		}
		if err := VerifyActionCardReply(got, pub); err != nil {
			t.Fatalf("VerifyActionCardReply(parsed %d bytes): %v", wantBytes, err)
		}
	}
}

func assertActionCardReplyRejectedOverBoundary(t *testing.T, reply ActionCardReply, pub ed25519.PublicKey, raw []byte, wantBytes int) {
	t.Helper()
	if len(raw) != wantBytes {
		t.Fatalf("raw len = %d, want %d", len(raw), wantBytes)
	}
	if _, err := reply.MarshalJSONBounded(); err == nil || !strings.Contains(err.Error(), "exceeds 3500 byte cap") {
		t.Fatalf("MarshalJSONBounded(%d bytes) err = %v, want exceeds 3500 byte cap", wantBytes, err)
	}
	if err := reply.Verify(); err == nil || !strings.Contains(err.Error(), "exceeds 3500 byte cap") {
		t.Fatalf("Verify(%d bytes) err = %v, want exceeds 3500 byte cap", wantBytes, err)
	}
	if err := VerifyActionCardReply(reply, pub); err == nil || !strings.Contains(err.Error(), "exceeds 3500 byte cap") {
		t.Fatalf("VerifyActionCardReply(%d bytes) err = %v, want exceeds 3500 byte cap", wantBytes, err)
	}
	for _, frame := range []string{string(raw), ActionCardReplyWirePrefix + string(raw)} {
		_, ok, err := ParseActionCardReplyWire(frame)
		if !ok || err == nil || !strings.Contains(err.Error(), "invalid payload size") {
			t.Fatalf("ParseActionCardReplyWire(%d bytes, prefixed=%v): ok=%v err=%v, want ok=true invalid payload size",
				wantBytes, strings.HasPrefix(frame, ActionCardReplyWirePrefix), ok, err)
		}
	}
}
