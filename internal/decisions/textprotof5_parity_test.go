package decisions

import (
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/decisions/internal/textprotof5"
)

func TestTextprotoF5UTF8EscapesAndRoundtrip(t *testing.T) {
	// Non-ASCII UTF-8 (Latin accents, em-dash, CJK, emoji) + escapes MUST be preserved verbatim.
	utf8Text := "catēna — résumé 日本語 🚀 \"quoted\" \\slash\n\t\r\x01\x7f"
	req := CreateDecisionRequest{
		Model: DefaultModel,
		Input: []Content{NewTextContent(utf8Text)},
		Questions: map[string]Question{
			"q1": {
				Instructions: []Content{NewTextContent("Check résumé & catēna — 日本語")},
				Noul:         &NoulQuestion{},
			},
		},
	}
	txt, err := MarshalCreateDecisionTextproto(req)
	if err != nil {
		t.Fatalf("MarshalCreateDecisionTextproto UTF-8 failed: %v", err)
	}
	wantQuoted := `"catēna — résumé 日本語 🚀 \"quoted\" \\slash\n\t\r\x01\x7f"`
	if !strings.Contains(txt, wantQuoted) {
		t.Fatalf("UTF-8 quoting mismatch:\ngot:\n%s\nwant substring:\n%s", txt, wantQuoted)
	}

	// Parse textproto with \u, \U, octal UTF-8 (\342\200\224 = "—"), \x hex UTF-8, and raw UTF-8.
	raw := `
prompt_feedback {
  block_reason: SAFETY
  block_reason_message: "cat\u0113na \342\200\224 r\xC3\xA9sum\xC3\xA9 \U0001F680 日本語"
}
answers <
  key: "q_angle"
  value <
    confidence: 0.75f
    noul < true_probability: 0.80 >
  >
>;
`
	resp, err := ParseCreateDecisionTextproto(raw)
	if err != nil {
		t.Fatalf("ParseCreateDecisionTextproto escapes failed: %v", err)
	}
	wantMsg := "catēna — résumé 🚀 日本語"
	if resp.PromptFeedback == nil || resp.PromptFeedback.BlockReasonMessage != wantMsg {
		t.Fatalf("decoded UTF-8 escapes mismatch: got %q, want %q", resp.PromptFeedback.BlockReasonMessage, wantMsg)
	}
	ans := resp.Answers["q_angle"]
	if ans.Confidence != 0.75 || ans.Noul == nil || !ans.Noul.Value || math.Abs(ans.Noul.FalseProbability-0.20) > 1e-12 {
		t.Fatalf("unexpected angle-bracket answer: %+v", ans)
	}

	// Raw invalid UTF-8 bytes in input must be escaped as \xHH without dropping bytes.
	badUTF8 := string([]byte{'a', 0xff, 0xfe, 'b'})
	qRes, err := textprotof5.TryQuoteTextprotoBytes([]byte(badUTF8))
	if err != nil || !qRes.Ok || qRes.Value != `"a\xff\xfeb"` {
		t.Fatalf("invalid UTF-8 escaping failed: res=%+v err=%v", qRes, err)
	}
}

func TestTextprotoF5CapAndCapPlusOneBoundaries(t *testing.T) {
	// Cap (2048-byte quota bucket) succeeds; Cap+1 (2049-byte) fails closed.
	b2048 := "team/" + strings.Repeat("b", 2043)
	if _, err := MarshalQuotaBucketExtensionTextproto(b2048); err != nil {
		t.Fatalf("cap 2048 quota bucket failed: %v", err)
	}
	b2049 := "team/" + strings.Repeat("b", 2044)
	if _, err := MarshalQuotaBucketExtensionTextproto(b2049); err == nil {
		t.Fatal("cap+1 2049 quota bucket must fail closed")
	}

	// Cap+1 raw textproto (>1048576 bytes) fails closed cleanly without panic.
	huge := strings.Repeat(" ", 1048577)
	if _, err := ParseCreateDecisionTextproto(huge); err == nil {
		t.Fatal("cap+1 1048577-byte textproto must fail closed")
	}
	// Cap (1048576 bytes of whitespace) parses cleanly as empty response.
	if _, err := ParseCreateDecisionTextproto(strings.Repeat(" ", 1048576)); err != nil {
		t.Fatalf("cap 1048576-byte textproto failed: %v", err)
	}

	// NaN/Inf temperature fails closed.
	if _, err := MarshalCreateDecisionTextproto(CreateDecisionRequest{
		Input:       []Content{NewTextContent("hi")},
		Temperature: math.NaN(),
		Questions:   map[string]Question{"q": {Instructions: []Content{NewTextContent("ok?")}, Noul: &NoulQuestion{}}},
	}); err == nil {
		t.Fatal("NaN temperature must fail closed")
	}

	// Deeply nested unknown block (>64 depth) fails closed.
	deep := "x " + strings.Repeat("{ y ", 66) + "1" + strings.Repeat(" }", 66)
	if _, err := ParseCreateDecisionTextproto(deep); err == nil {
		t.Fatal("depth >64 unknown block must fail closed")
	}
}

func FuzzTextprotoF5FloatAndQuoteRoundtrip(f *testing.F) {
	f.Add("catēna — 日本語 \"test\"\n", -0.0725)
	f.Add("plain ascii 123", 1.65e-4)
	f.Fuzz(func(t *testing.T, s string, v float64) {
		if len(s) <= 4096 {
			qRes, err := textprotof5.TryQuoteTextprotoBytes([]byte(s))
			if err != nil || !qRes.Ok {
				t.Fatalf("TryQuoteTextprotoBytes failed on %d bytes: res=%+v err=%v", len(s), qRes, err)
			}
			if !strings.HasPrefix(qRes.Value, `"`) || !strings.HasSuffix(qRes.Value, `"`) {
				t.Fatalf("quoted string missing quotes: %q", qRes.Value)
			}
			// Round-trip valid UTF-8 strings through ParseCreateDecisionTextproto and assert exact equality!
			if strings.ToValidUTF8(s, "") == s && len(qRes.Value) <= 16000 {
				raw := "prompt_feedback { block_reason_message: " + qRes.Value + " }"
				parsed, pErr := ParseCreateDecisionTextproto(raw)
				if pErr != nil {
					t.Fatalf("roundtrip parse failed for %q (quoted=%s): %v", s, qRes.Value, pErr)
				}
				if parsed.PromptFeedback == nil || parsed.PromptFeedback.BlockReasonMessage != s {
					t.Fatalf("roundtrip mismatch: got %q, want %q", parsed.PromptFeedback.BlockReasonMessage, s)
				}
			}
		}
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			fs := strconv.FormatFloat(v, 'g', -1, 64)
			got := textprotof5.ParseFloat64Str(fs)
			if !got.F0 {
				t.Fatalf("ParseFloat64Str(%q) failed", fs)
			}
			if math.Abs(got.F1-v) > 1e-13*math.Max(1.0, math.Abs(v)) {
				t.Fatalf("ParseFloat64Str(%q) = %.17g, want %.17g", fs, got.F1, v)
			}
		}
	})
}

func TestTextprotoF5_W4V2Regressions(t *testing.T) {
	// 1. quote_textproto_bytes part count with 4096 newlines (8194 parts) & 128 KiB input.
	q4096 := strings.Repeat("a\n", 4096)
	res4096, err := textprotof5.TryQuoteTextprotoBytes([]byte(q4096))
	if err != nil || !res4096.Ok || len(res4096.Value) < 8192 {
		t.Fatalf("TryQuoteTextprotoBytes(4096 newlines) failed: res=%+v err=%v", res4096, err)
	}
	q128k := strings.Repeat("a\n", 65536) // 131072 B, ~131074 parts
	res128k, err := textprotof5.TryQuoteTextprotoBytes([]byte(q128k))
	if err != nil || !res128k.Ok {
		t.Fatalf("TryQuoteTextprotoBytes(128KiB newlines) failed: err=%v msg=%s", err, res128k.ErrMsg)
	}

	// 2. 1000 2-option choice questions marshal + parse roundtrip.
	qs1000 := make(map[string]Question, 1000)
	order1000 := make([]string, 0, 1002)
	var respB strings.Builder
	for i := 0; i < 1000; i++ {
		k := "q" + strconv.Itoa(i)
		qs1000[k] = Question{
			Instructions: []Content{NewTextContent("pick")},
			Choice:       &ChoiceQuestion{Criteria: map[string]string{"a": "yes", "b": "no"}},
		}
		order1000 = append(order1000, k)
		respB.WriteString("answers { key: \"" + k + "\" value { confidence: 0.9 choice { choice: \"a\" probabilities { key: \"a\" value: 0.9 } probabilities { key: \"b\" value: 0.1 } } } }\n")
	}
	// Also append duplicate + unknown entries in QuestionOrder past 1000 + >512B + bad UTF-8 key test below.
	order1000 = append(order1000, "q0", "unknown_extra_key")
	mTxt, err := MarshalCreateDecisionTextproto(CreateDecisionRequest{
		Model: DefaultModel, Input: []Content{NewTextContent("batch 1000")},
		Questions: qs1000, QuestionOrder: order1000,
	})
	if err != nil || !strings.Contains(mTxt, `key: "q999"`) {
		t.Fatalf("MarshalCreateDecisionTextproto(1000 choice) failed: err=%v len=%d", err, len(mTxt))
	}
	parsed1000, err := ParseCreateDecisionTextproto(respB.String())
	if err != nil || len(parsed1000.Answers) != 1000 {
		t.Fatalf("ParseCreateDecisionTextproto(1000 choice) failed: len=%d err=%v", len(parsed1000.Answers), err)
	}

	// 3. Long (>512B) + invalid UTF-8 keys in MarshalCreateDecisionTextproto succeed without key bound error.
	longKey := strings.Repeat("k", 600)
	badKey := string([]byte{'k', 0xff, 0xfe, '1'})
	longReq := CreateDecisionRequest{
		Model: DefaultModel, Input: []Content{NewTextContent("hi")},
		Questions: map[string]Question{
			longKey: {Instructions: []Content{NewTextContent("long")}, Noul: &NoulQuestion{}},
			badKey:  {Instructions: []Content{NewTextContent("bad")}, Noul: &NoulQuestion{}},
		},
		QuestionOrder: append(make([]string, 1005), badKey, longKey),
	}
	if _, _, err := prepareCreateDecisionRequest(longReq); err != nil {
		t.Fatalf("prepareCreateDecisionRequest(>512B/non-UTF8/>1000 order) failed: %v", err)
	}

	// 4. Subnormal / extreme normal float64 parsing parity.
	floatCases := []struct {
		s    string
		want float64
	}{
		{"2.2250738585072014e-308", 2.2250738585072014e-308},
		{"1.2345678901234567e-308", 1.2345678901234567e-308},
		{"5e-324", math.SmallestNonzeroFloat64},
		{"1.79e+308", 1.79e+308},
		{"0.5F", 0.5},
	}
	for _, fc := range floatCases {
		got := textprotof5.ParseFloat64Str(fc.s)
		if !got.F0 || got.F1 == 0 {
			t.Fatalf("ParseFloat64Str(%q) = (%v, %.17g), want %.17g", fc.s, got.F0, got.F1, fc.want)
		}
		relErr := math.Abs(got.F1-fc.want) / fc.want
		if relErr > 1e-12 {
			t.Fatalf("ParseFloat64Str(%q) = %.17g, want %.17g (relErr=%g)", fc.s, got.F1, fc.want, relErr)
		}
	}

	// 5. NaN comparisons in parse_noul_block and parse_score_block do not invert canonical ordering.
	noulNanRaw := `answers { key: "qn" value { noul { noul: nan } } }`
	noulResp, err := ParseCreateDecisionTextproto(noulNanRaw)
	if err != nil {
		t.Fatalf("parse noul:nan err: %v", err)
	}
	na := noulResp.Answers["qn"].Noul
	if na == nil || !math.IsNaN(na.Noul) || na.Value || na.FalseProbability != 0 {
		t.Fatalf("noul:nan inverted guard: %+v", na)
	}
	scoreNanRaw := `answers { key: "qs" value { score { probabilities { key: 1 value: nan } probabilities { key: 2 value: 0.4 } } } }`
	scoreResp, err := ParseCreateDecisionTextproto(scoreNanRaw)
	if err != nil {
		t.Fatalf("parse score:nan err: %v", err)
	}
	if sa := scoreResp.Answers["qs"].Score; sa == nil || sa.MostLikelyLevel != 2 {
		t.Fatalf("score:nan inverted guard: %+v", sa)
	}
}
