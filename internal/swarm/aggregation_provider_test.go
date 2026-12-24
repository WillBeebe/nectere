package swarm

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/exthelper"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Replay fixtures pinned before Concordia was unbundled from nectere. The
// study, seeded lab keys, signed summaries, and derived agent-report/v1 bytes
// are deterministic, so these 4 digests must never move unless the wire
// contract is intentionally versioned.
const (
	pinnedAggregationPolicy = "73abba055da798ecea8e8a18b7b764aef324d3e17c91eb9ed99d0d7598fed12a"
	pinnedAggregationMethod = "23f5f2bfb3c59eb6312586770a648821fa66039a44c22c093d25d751dd4f7494"
	pinnedAggregationTerms  = "8ecff347aed5db51290ecb0619905835627ab978ae3fd6847a52094afe2d952c"
	pinnedAggregationReport = "d7d6e83039b1859936e47e3d9f538a6cb417174206eaaea9ef0878e7e064374d"
)

const (
	fixtureAggregationInput = `{"keyring":{"schema":"concordia.keyring/v1","labs":[{"lab_id":"lab-a","key_id":"ed25519:fa4d86c3b551aa6c","public_key_base64":"zswVB9wd3XKVlRwpCIjwla25BE0bc9aW5t8GXWg71Pw="},{"lab_id":"lab-b","key_id":"ed25519:e3c1b362c0df36f6","public_key_base64":"a3nFfmoJUjkoLASBjpYRLz8DpAAbqXpWTCOFKj8epfw="}]},"schema":"nectere.concordia-input/v1","study":{"schema":"concordia.study/v1","study_id":"swarm-study","metric_name":"latency","value_column":"value","decimal_places":2,"unit":"ms","min_samples_per_lab":1,"min_labs":2},"summaries":[{"schema":"concordia.summary/v1","study_id":"swarm-study","definition_digest":"sha256:02867a37f8e44d958ce932637f1124513ff111b0a812e62e97d93ff02ce65736","lab_id":"lab-a","count":1,"sum_scaled":200,"decimal_places":2,"created_at":"2026-12-13T12:00:00Z","key_id":"ed25519:fa4d86c3b551aa6c","signature":"kSOW7bQTCb/8v/QueKLgGWCfA6QBgKGhWIQpz8Xv9IH9T1QKo3PeeSJPEhl58heb8h9geS8aBh4L68lw+l4GCA=="},{"schema":"concordia.summary/v1","study_id":"swarm-study","definition_digest":"sha256:02867a37f8e44d958ce932637f1124513ff111b0a812e62e97d93ff02ce65736","lab_id":"lab-b","count":2,"sum_scaled":400,"decimal_places":2,"created_at":"2026-12-13T12:00:00Z","key_id":"ed25519:e3c1b362c0df36f6","signature":"LilOGh9TZYPPm5g1An8Nfxk8Yv6UkWZ8wGAeST2GK5fkXjJlqNr0b8dz8AAVq/02+7oh1hO7W8SKbKwRLGJxDw=="}]}`

	fixtureAggregationPartial = `{"keyring":{"schema":"concordia.keyring/v1","labs":[{"lab_id":"lab-a","key_id":"ed25519:fa4d86c3b551aa6c","public_key_base64":"zswVB9wd3XKVlRwpCIjwla25BE0bc9aW5t8GXWg71Pw="},{"lab_id":"lab-b","key_id":"ed25519:e3c1b362c0df36f6","public_key_base64":"a3nFfmoJUjkoLASBjpYRLz8DpAAbqXpWTCOFKj8epfw="}]},"schema":"nectere.concordia-input/v1","study":{"schema":"concordia.study/v1","study_id":"swarm-study","metric_name":"latency","value_column":"value","decimal_places":2,"unit":"ms","min_samples_per_lab":1,"min_labs":2},"summaries":[{"schema":"concordia.summary/v1","study_id":"swarm-study","definition_digest":"sha256:02867a37f8e44d958ce932637f1124513ff111b0a812e62e97d93ff02ce65736","lab_id":"lab-a","count":1,"sum_scaled":200,"decimal_places":2,"created_at":"2026-12-13T12:00:00Z","key_id":"ed25519:fa4d86c3b551aa6c","signature":"kSOW7bQTCb/8v/QueKLgGWCfA6QBgKGhWIQpz8Xv9IH9T1QKo3PeeSJPEhl58heb8h9geS8aBh4L68lw+l4GCA=="}]}`

	fixtureAggregationTampered = `{"keyring":{"schema":"concordia.keyring/v1","labs":[{"lab_id":"lab-a","key_id":"ed25519:fa4d86c3b551aa6c","public_key_base64":"zswVB9wd3XKVlRwpCIjwla25BE0bc9aW5t8GXWg71Pw="},{"lab_id":"lab-b","key_id":"ed25519:e3c1b362c0df36f6","public_key_base64":"a3nFfmoJUjkoLASBjpYRLz8DpAAbqXpWTCOFKj8epfw="}]},"schema":"nectere.concordia-input/v1","study":{"schema":"concordia.study/v1","study_id":"swarm-study","metric_name":"latency","value_column":"value","decimal_places":2,"unit":"ms","min_samples_per_lab":1,"min_labs":2},"summaries":[{"schema":"concordia.summary/v1","study_id":"swarm-study","definition_digest":"sha256:02867a37f8e44d958ce932637f1124513ff111b0a812e62e97d93ff02ce65736","lab_id":"lab-a","count":1,"sum_scaled":201,"decimal_places":2,"created_at":"2026-12-13T12:00:00Z","key_id":"ed25519:fa4d86c3b551aa6c","signature":"kSOW7bQTCb/8v/QueKLgGWCfA6QBgKGhWIQpz8Xv9IH9T1QKo3PeeSJPEhl58heb8h9geS8aBh4L68lw+l4GCA=="},{"schema":"concordia.summary/v1","study_id":"swarm-study","definition_digest":"sha256:02867a37f8e44d958ce932637f1124513ff111b0a812e62e97d93ff02ce65736","lab_id":"lab-b","count":2,"sum_scaled":400,"decimal_places":2,"created_at":"2026-12-13T12:00:00Z","key_id":"ed25519:e3c1b362c0df36f6","signature":"LilOGh9TZYPPm5g1An8Nfxk8Yv6UkWZ8wGAeST2GK5fkXjJlqNr0b8dz8AAVq/02+7oh1hO7W8SKbKwRLGJxDw=="}]}`

	fixtureAggregationRekeyed = `{"keyring":{"schema":"concordia.keyring/v1","labs":[{"lab_id":"lab-a","key_id":"ed25519:fa4d86c3b551aa6c","public_key_base64":"zswVB9wd3XKVlRwpCIjwla25BE0bc9aW5t8GXWg71Pw="},{"lab_id":"lab-b","key_id":"ed25519:e3c1b362c0df36f6","public_key_base64":"a3nFfmoJUjkoLASBjpYRLz8DpAAbqXpWTCOFKj8epfw="},{"lab_id":"lab-c","key_id":"ed25519:db0743e2dcba9ebf","public_key_base64":"2tvRhKLVJvHr3VwG/a2TWbIodZtNf3nWZon6JUqthUY="}]},"schema":"nectere.concordia-input/v1","study":{"schema":"concordia.study/v1","study_id":"swarm-study","metric_name":"latency","value_column":"value","decimal_places":2,"unit":"ms","min_samples_per_lab":1,"min_labs":2},"summaries":[{"schema":"concordia.summary/v1","study_id":"swarm-study","definition_digest":"sha256:02867a37f8e44d958ce932637f1124513ff111b0a812e62e97d93ff02ce65736","lab_id":"lab-a","count":1,"sum_scaled":200,"decimal_places":2,"created_at":"2026-12-13T12:00:00Z","key_id":"ed25519:fa4d86c3b551aa6c","signature":"kSOW7bQTCb/8v/QueKLgGWCfA6QBgKGhWIQpz8Xv9IH9T1QKo3PeeSJPEhl58heb8h9geS8aBh4L68lw+l4GCA=="},{"schema":"concordia.summary/v1","study_id":"swarm-study","definition_digest":"sha256:02867a37f8e44d958ce932637f1124513ff111b0a812e62e97d93ff02ce65736","lab_id":"lab-b","count":2,"sum_scaled":400,"decimal_places":2,"created_at":"2026-12-13T12:00:00Z","key_id":"ed25519:e3c1b362c0df36f6","signature":"LilOGh9TZYPPm5g1An8Nfxk8Yv6UkWZ8wGAeST2GK5fkXjJlqNr0b8dz8AAVq/02+7oh1hO7W8SKbKwRLGJxDw=="}]}`

	fixtureAggregationReport = `{"schema":"agent-report/v1","project":"nectere","status":"ok","summary":"Verified 2 of 2 lab summaries. The sample-weighted mean is 2 ms across 3 samples.","result":{"aggregation_sha256":"73abba055da798ecea8e8a18b7b764aef324d3e17c91eb9ed99d0d7598fed12a","study_id":"swarm-study","metric_name":"latency","unit":"ms","definition_digest":"sha256:02867a37f8e44d958ce932637f1124513ff111b0a812e62e97d93ff02ce65736","expected_labs":["lab-a","lab-b"],"received_labs":["lab-a","lab-b"],"missing_labs":[],"min_labs_required":2,"min_samples_per_lab":1,"aggregate":{"schema":"concordia.aggregate/v1","study_id":"swarm-study","metric_name":"latency","unit":"ms","definition_digest":"sha256:02867a37f8e44d958ce932637f1124513ff111b0a812e62e97d93ff02ce65736","decimal_places":2,"mean_decimal_places":6,"lab_count":2,"min_labs_required":2,"min_samples_per_lab":1,"total_count":3,"total_sum_scaled":600,"total_sum_decimal":"6.00","weighted_mean":2,"weighted_mean_decimal":"2","weighted_mean_decimal_rounded":false,"weighted_mean_exact_ratio":"2/1","unweighted_mean_of_means":2,"unweighted_mean_decimal":"2","unweighted_mean_decimal_rounded":false,"unweighted_mean_exact_ratio":"2/1","labs":[{"lab_id":"lab-a","key_id":"ed25519:fa4d86c3b551aa6c","count":1,"sum_scaled":200,"sum_decimal":"2.00","mean":2,"mean_decimal":"2","mean_decimal_rounded":false,"mean_exact_ratio":"2/1","weight_share":0.3333333333333333},{"lab_id":"lab-b","key_id":"ed25519:e3c1b362c0df36f6","count":2,"sum_scaled":400,"sum_decimal":"4.00","mean":2,"mean_decimal":"2","mean_decimal_rounded":false,"mean_exact_ratio":"2/1","weight_share":0.6666666666666666}],"differential_privacy_used":false,"disclosure_notice":"Exact aggregate release only; no differential privacy noise or formal privacy budget is applied. Small cohorts, outliers, and overlapping queries may still leak individual information."},"differential_privacy_used":false,"disclosure_notice":"Exact aggregate release only; no differential privacy noise or formal privacy budget is applied. Small cohorts, outliers, and overlapping queries may still leak individual information."}}`
)

type aggregationReplay struct {
	pin                                       string
	input, partial, tampered, rekeyed, report []byte
}

func aggregationReplayFixture(t *testing.T) aggregationReplay {
	t.Helper()
	return aggregationReplay{
		pin:      pinnedAggregationPolicy,
		input:    []byte(fixtureAggregationInput),
		partial:  []byte(fixtureAggregationPartial),
		tampered: []byte(fixtureAggregationTampered),
		rekeyed:  []byte(fixtureAggregationRekeyed),
		report:   []byte(fixtureAggregationReport),
	}
}

func sha256Hex(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }

type fakeAggregationProvider struct {
	domain string
	fn     func(proof []byte, policySHA256 string) ([]byte, error)
}

func (f fakeAggregationProvider) methodDomain() string { return f.domain }

func (f fakeAggregationProvider) verify(proof []byte, policySHA256 string) ([]byte, error) {
	return f.fn(proof, policySHA256)
}

func staticFakeAggregationProvider() aggregationProvider {
	return fakeAggregationProvider{
		domain: concordiaMethodDomain,
		fn: func(proof []byte, policySHA256 string) ([]byte, error) {
			if policySHA256 != pinnedAggregationPolicy {
				return nil, errors.New("aggregation: policy digest mismatch")
			}
			trimmed := bytes.TrimSpace(proof)
			if bytes.Equal(trimmed, []byte(fixtureAggregationInput)) {
				return []byte(fixtureAggregationReport), nil
			}
			if bytes.Equal(trimmed, []byte(fixtureAggregationPartial)) {
				return nil, errors.New("aggregation: verified summaries are below the required threshold")
			}
			if bytes.Equal(trimmed, []byte(fixtureAggregationRekeyed)) {
				return nil, errors.New("aggregation: policy digest mismatch")
			}
			return nil, errors.New("aggregation: Concordia verification failed")
		},
	}
}

func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// installFakeConcordiaBin creates a zero-Python executable test shim in a temp
// directory that speaks the nectere-concordia --oneshot NDJSON contract via
// TestHelperConcordiaVerifier and configures NECTERE_CONCORDIA_BIN.
func installFakeConcordiaBin(t *testing.T, mode string) string {
	t.Helper()
	exe, err := os.Executable()
	noErr(t, err, "resolve test executable")
	binPath := filepath.Join(t.TempDir(), "nectere-concordia-fake")
	script := "#!/bin/sh\nexec env GO_WANT_CONCORDIA_HELPER=" + shellSingleQuote(mode) + " " +
		shellSingleQuote(exe) + " -test.run='^TestHelperConcordiaVerifier$' -- \"$@\"\n"
	noErr(t, os.WriteFile(binPath, []byte(script), 0700), "write fake concordia verifier")
	t.Setenv(concordiaBinEnv, binPath)
	return binPath
}

// TestHelperConcordiaVerifier is invoked as a subprocess by installFakeConcordiaBin
// to exercise externalConcordiaProvider over the real --oneshot NDJSON protocol
// without importing the standalone concordia module.
func TestHelperConcordiaVerifier(t *testing.T) {
	mode := os.Getenv("GO_WANT_CONCORDIA_HELPER")
	if mode == "" {
		return
	}
	raw, err := io.ReadAll(os.Stdin)
	if err != nil {
		os.Exit(2)
	}
	if mode == "exit_fail" {
		_, _ = os.Stderr.WriteString("simulated verifier failure\n")
		os.Exit(2)
	}
	if mode == "bad_json" {
		_, _ = os.Stdout.WriteString("{not-json\n")
		os.Exit(0)
	}

	var msg exthelper.IncomingMessage
	if err := json.Unmarshal(bytes.TrimSpace(raw), &msg); err != nil {
		os.Exit(2)
	}
	var payload struct {
		Action       string `json:"action"`
		PolicySHA256 string `json:"policy_sha256"`
		InputBase64  string `json:"input_base64"`
		SubmitReview bool   `json:"submit_review"`
	}
	if err := json.Unmarshal(msg.Payload, &payload); err != nil {
		os.Exit(2)
	}
	proof, err := base64.StdEncoding.DecodeString(payload.InputBase64)
	if err != nil {
		os.Exit(2)
	}

	writeResp := func(exitCode int, resp map[string]any) {
		b, _ := json.Marshal(resp)
		_, _ = os.Stdout.Write(append(b, '\n'))
		os.Exit(exitCode)
	}

	reportBytes, verifyErr := staticFakeAggregationProvider().verify(proof, payload.PolicySHA256)
	if verifyErr != nil {
		writeResp(1, map[string]any{
			"id":              msg.ID,
			"type":            "turn_result",
			"ok":              false,
			"agent":           "concordia-aggregation-verifier",
			"zero_llm_tokens": true,
			"error":           verifyErr.Error(),
			"data": map[string]any{
				"action":        payload.Action,
				"method_domain": concordiaMethodDomain,
				"passed":        false,
				"dissent":       true,
				"policy_sha256": payload.PolicySHA256,
				"proof_sha256":  sha256Hex(proof),
				"error":         verifyErr.Error(),
			},
		})
	}

	data := map[string]any{
		"action":        payload.Action,
		"method_domain": concordiaMethodDomain,
		"passed":        true,
		"dissent":       false,
		"policy_sha256": payload.PolicySHA256,
		"proof_sha256":  sha256Hex(proof),
		"report_sha256": sha256Hex(reportBytes),
		"report_base64": base64.StdEncoding.EncodeToString(reportBytes),
	}
	switch mode {
	case "bad_domain":
		data["method_domain"] = "rogue/domain/v1"
	case "bad_policy_digest":
		data["policy_sha256"] = strings.Repeat("f", 64)
	case "bad_proof_digest":
		data["proof_sha256"] = strings.Repeat("0", 64)
	case "bad_report_digest":
		data["report_sha256"] = strings.Repeat("0", 64)
	case "empty_report":
		data["report_base64"] = ""
	case "dissent":
		data["dissent"] = true
	case "bad_envelope":
		bad := []byte(`{"schema":"wrong/v1","result":{"aggregation_sha256":"` + pinnedAggregationPolicy + `"}}`)
		data["report_base64"] = base64.StdEncoding.EncodeToString(bad)
		data["report_sha256"] = sha256Hex(bad)
	}
	writeResp(0, map[string]any{
		"id":              msg.ID,
		"type":            "turn_result",
		"ok":              true,
		"agent":           "concordia-aggregation-verifier",
		"action":          payload.Action,
		"zero_llm_tokens": true,
		"data":            data,
	})
}

func TestAggregationProviderPinnedDigests(t *testing.T) {
	// Historical method and acceptance hashes must replay identically even when
	// NECTERE_CONCORDIA_BIN is unset.
	t.Setenv(concordiaBinEnv, "")
	fx := aggregationReplayFixture(t)
	wantEq(t, fx.pin, pinnedAggregationPolicy, "policy digest")
	wantEq(t, sha256Hex(fx.report), pinnedAggregationReport, "report digest")
	m := taskMethod(&TaskRecord{AggregationSHA256: fx.pin})
	wantEq(t, m.slot, aggregationSlot, "slot")
	wantTrue(t, m.agg != nil, "aggregation task has no provider")
	wantEq(t, m.agg.methodDomain(), "nectere/concordia/v1", "binding")
	wantEq(t, m.hash(), nex.Hash([2]string{"nectere/concordia/v1", fx.pin}), "method hash formula")
	wantEq(t, m.hash(), pinnedAggregationMethod, "method hash")
	terms := taskAcceptanceHash(&TaskRecord{AggregationSHA256: fx.pin, AcceptanceCriteria: "Require the signed study result"})
	wantEq(t, terms, nex.Hash([4]string{"nex/required-method/v1", nex.Hash("Require the signed study result"), pinnedAggregationMethod, aggregationSlot}), "terms formula")
	wantEq(t, terms, pinnedAggregationTerms, "acceptance hash")
	// Reproduction and plain tasks never receive the aggregation provider.
	wantTrue(t, taskMethod(&TaskRecord{ReproductionSHA256: fx.pin}).agg == nil, "reproduction got aggregation provider")
	wantTrue(t, taskMethod(&TaskRecord{}).agg == nil, "plain task got aggregation provider")
}

func TestAggregationProviderParityAndReplay(t *testing.T) {
	fx := aggregationReplayFixture(t)
	wantEq(t, sha256Hex(fx.report), pinnedAggregationReport, "pinned report bytes")

	// Verify both the direct fake aggregationProvider and the real externalConcordiaProvider.
	installFakeConcordiaBin(t, "ok")
	for _, tc := range []struct {
		name string
		p    aggregationProvider
	}{
		{"fake", staticFakeAggregationProvider()},
		{"external", defaultAggregationProvider()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i := range 3 {
				got, err := verifyAggregation(tc.p, fx.input, fx.pin)
				noErr(t, err, "provider verify")
				wantTrue(t, bytes.Equal(got, fx.report), "replay %d differs from pinned report", i)
				wantEq(t, sha256Hex(got), pinnedAggregationReport, "replayed digest")
			}
			for _, bad := range []struct {
				name, want string
				proof      []byte
			}{
				{"partial", "required threshold", fx.partial},
				{"tampered", "verification failed", fx.tampered},
				{"rekeyed", "policy digest mismatch", fx.rekeyed},
			} {
				_, err := verifyAggregation(tc.p, bad.proof, fx.pin)
				wantErr(t, err, bad.want)
			}
		})
	}

	// The report path stores the exact proof and derived output bytes.
	arts, err := OpenArtifactStore(t.TempDir())
	noErr(t, err, "artifact store")
	m := taskMethod(&TaskRecord{AggregationSHA256: fx.pin})
	out, err := m.report(arts, string(fx.input), time.Now())
	noErr(t, err, "report")
	primary, err := arts.GetVerified(out.Primary)
	noErr(t, err, "read primary")
	wantTrue(t, bytes.Equal(primary, fx.report), "primary output differs")
	wantEq(t, out.Primary.MediaType, "application/json", "primary media type")
	wantTrue(t, slices.Equal(slices.Collect(maps.Keys(out.StagedArtifacts)), []string{aggregationSlot}), "proof slots %v", out.StagedArtifacts)
	wantTrue(t, maps.Equal(out.StagedArtifacts, out.AdditionalArtifacts), "staged and additional artifacts differ")
	proof, err := arts.GetVerified(out.StagedArtifacts[aggregationSlot])
	noErr(t, err, "read proof")
	wantTrue(t, bytes.Equal(proof, fx.input), "proof is not the reviewed input")
	again, err := m.report(arts, string(fx.input), time.Now())
	noErr(t, err, "replay report")
	wantEq(t, again.Primary, out.Primary, "replayed primary ref")
	wantEq(t, again.StagedArtifacts[aggregationSlot], out.StagedArtifacts[aggregationSlot], "replayed proof ref")

	for _, bad := range [][]byte{nil, fx.partial, fx.tampered, fx.rekeyed} {
		_, err := m.report(arts, string(bad), time.Now())
		wantErr(t, err, "verify aggregation")
	}
}

func TestAggregationProviderFailsClosed(t *testing.T) {
	fx := aggregationReplayFixture(t)
	p := staticFakeAggregationProvider()
	expected, err := verifyAggregation(p, fx.input, fx.pin)
	noErr(t, err, "verify")
	read := func(b []byte) func() ([]byte, error) { return func() ([]byte, error) { return b, nil } }
	noErr(t, checkAggregationAcceptance(p, fx.input, fx.pin, read(expected)), "accept")

	_, err = verifyAggregation(nil, fx.input, fx.pin)
	wantTrue(t, errors.Is(err, errNoAggregationProvider), "nil provider: %v", err)
	wantEq(t, aggregationMethodHash(nil, fx.pin), "", "nil provider method hash")
	wantErr(t, checkAggregationAcceptance(nil, fx.input, fx.pin, read(expected)))

	emptyDomain := fakeAggregationProvider{domain: "", fn: func([]byte, string) ([]byte, error) { return fx.report, nil }}
	wantEq(t, aggregationMethodHash(emptyDomain, fx.pin), "", "empty domain method hash")
	_, err = verifyAggregation(emptyDomain, fx.input, fx.pin)
	wantTrue(t, errors.Is(err, errNoAggregationProvider), "empty domain: %v", err)

	emptyOutput := fakeAggregationProvider{domain: concordiaMethodDomain, fn: func([]byte, string) ([]byte, error) { return nil, nil }}
	_, err = verifyAggregation(emptyOutput, fx.input, fx.pin)
	wantTrue(t, errors.Is(err, errAggregationEmpty), "empty output: %v", err)

	for _, pin := range []string{"", "not-a-digest", nex.Hash("other")[:63], "A" + fx.pin[1:]} {
		_, err = verifyAggregation(p, fx.input, pin)
		wantErr(t, err)
	}
	_, err = verifyAggregation(p, fx.input, nex.Hash("another policy"))
	wantErr(t, err, "policy digest mismatch")
	for _, missing := range [][]byte{nil, {}} {
		_, err = verifyAggregation(p, missing, fx.pin)
		wantTrue(t, errors.Is(err, errAggregationProof), "missing proof: %v", err)
	}
	changed := bytes.Clone(fx.input)
	changed[len(changed)/2] ^= 1
	wantErr(t, checkAggregationAcceptance(p, changed, fx.pin, read(expected)))
	wantErr(t, checkAggregationAcceptance(p, fx.tampered, fx.pin, read(expected)))
	altered := bytes.Clone(expected)
	altered[len(altered)-2] ^= 1
	wantErr(t, checkAggregationAcceptance(p, fx.input, fx.pin, read(altered)), "does not match verified aggregate")
	wantErr(t, checkAggregationAcceptance(p, fx.input, fx.pin, nil), "missing task output")
	readErr := errors.New("artifact unavailable")
	err = checkAggregationAcceptance(p, fx.input, fx.pin, func() ([]byte, error) { return nil, readErr })
	wantTrue(t, errors.Is(err, readErr), "read error: %v", err)
	// The output is not read when the proof fails.
	err = checkAggregationAcceptance(p, changed, fx.pin, func() ([]byte, error) { t.Fatal("read output before proof verified"); return nil, nil })
	wantErr(t, err)

	// A required method without its provider fails the report path closed.
	arts, err := OpenArtifactStore(t.TempDir())
	noErr(t, err, "artifact store")
	_, err = requiredMethod{slot: aggregationSlot, pin: fx.pin}.report(arts, string(fx.input), time.Now())
	wantErr(t, err, "no verified provider")

	// External Concordia provider fails closed on missing/invalid NECTERE_CONCORDIA_BIN.
	ext := defaultAggregationProvider()
	dir := t.TempDir()
	nonExec := filepath.Join(dir, "not-exec")
	noErr(t, os.WriteFile(nonExec, []byte("#!/bin/sh\n"), 0600), "write non-exec")
	for name, binVal := range map[string]string{
		"unset":     "",
		"relative":  "relative/nectere-concordia",
		"missing":   filepath.Join(dir, "does-not-exist"),
		"directory": dir,
		"non_exec":  nonExec,
	} {
		t.Run("bin_"+name, func(t *testing.T) {
			t.Setenv(concordiaBinEnv, binVal)
			_, err := verifyAggregation(ext, fx.input, fx.pin)
			wantErr(t, err, "NECTERE_CONCORDIA_BIN")
			_, err = CreateTaskRequest{AggregationSHA256: fx.pin}.methodOutputs([]string{"output"}, time.Now())
			wantErr(t, err, "NECTERE_CONCORDIA_BIN")
		})
	}

	// External Concordia provider fails closed on rogue/corrupted subprocess responses.
	for _, mode := range []string{
		"exit_fail", "bad_json", "bad_domain", "bad_policy_digest",
		"bad_proof_digest", "bad_report_digest", "empty_report", "dissent", "bad_envelope",
	} {
		t.Run("mode_"+mode, func(t *testing.T) {
			installFakeConcordiaBin(t, mode)
			_, err := verifyAggregation(ext, fx.input, fx.pin)
			wantErr(t, err)
		})
	}
}

// Acceptance re-derives the output from the signed, reviewed proof. A proof
// that verifies to the same aggregate but has different bytes is still rejected.
func TestAggregationProviderAcceptanceReplay(t *testing.T) {
	fx := aggregationReplayFixture(t)
	binPath := installFakeConcordiaBin(t, "ok")
	h := newTestHarness(t)
	f := h.initSwarm("conv-agg-provider", "Aggregation provider", "Replay signed aggregation")
	worker := f.spawn("aggregator", RoleWorker, "pro-max")
	f.spawn("reviewer", RoleVerifier, "pro")
	f.task("aggregate", "Combine signed summaries", func(r *CreateTaskRequest) { r.AggregationSHA256 = fx.pin; r.Witnesses = []string{"reviewer"} })
	f.claim("aggregate", "aggregator", func(r *ClaimTaskRequest) { r.Witness = "reviewer" })
	reported, err := h.mgr.ReportWork(ReportWorkRequest{SwarmID: f.id, CallerConvID: worker.ConversationID, TaskName: "aggregate", Content: string(fx.input)})
	noErr(t, err, "report")
	ls := f.live()
	now := time.Now()
	for i := range 2 {
		noErr(t, checkMethodAcceptance(ls, reported, now), "accept replay", string(rune('0'+i)))
	}
	withArtifact := func(slot string, content []byte) *TaskRecord {
		t.Helper()
		cp := cloneTask(reported)
		cp.Artifacts = maps.Clone(reported.Artifacts)
		if content == nil {
			delete(cp.Artifacts, slot)
			return cp
		}
		ref, err := ls.artifacts.Put(content, "application/json")
		noErr(t, err, "put")
		cp.Artifacts[slot] = ref
		return cp
	}
	// Missing proof slot.
	wantErr(t, checkMethodAcceptance(ls, withArtifact(aggregationSlot, nil), now), "read aggregation evidence")
	// Changed proof bytes that no longer verify.
	changed := bytes.Clone(fx.input)
	changed[len(changed)/2] ^= 1
	wantErr(t, checkMethodAcceptance(ls, withArtifact(aggregationSlot, changed), now))
	// Equivalent proof with different bytes is not the signed reviewed output.
	padded := append(bytes.Clone(fx.input), '\n')
	_, err = verifyAggregation(defaultAggregationProvider(), padded, fx.pin)
	noErr(t, err, "padded proof still verifies")
	wantErr(t, checkMethodAcceptance(ls, withArtifact(aggregationSlot, padded), now), "missing signed aggregation method")
	// A substituted output fails the byte comparison.
	wantErr(t, checkMethodAcceptance(ls, withArtifact("output", []byte(`{"schema":"agent-report/v1"}`)), now), "does not match verified aggregate")
	// Missing evidence slot declaration.
	noSlot := cloneTask(reported)
	noSlot.Outputs = []string{"output"}
	wantErr(t, checkMethodAcceptance(ls, noSlot, now), "missing required aggregation slots")

	// Interruption between report and acceptance: unsetting NECTERE_CONCORDIA_BIN
	// fails closed, and restoring it recovers cleanly to one consistent result.
	f.review("reviewer", "aggregate", false, "checked signed aggregate")
	t.Setenv(concordiaBinEnv, "")
	_, err = h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "aggregate", Outcome: "accept", Reason: "verified"})
	wantErr(t, err, "NECTERE_CONCORDIA_BIN")
	t.Setenv(concordiaBinEnv, binPath)
	final := f.resolve("aggregate", "accept", "verified")
	wantEq(t, final.Outcome, nex.TaskAccepted, "outcome")
}
