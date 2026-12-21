package aggregation

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/concordia"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func TestAggregateUsesConcordiaAndReportsMissingParticipants(t *testing.T) {
	study := testStudy()
	keyring, summaries := fixture(t, study)
	input := encodeInput(t, study, keyring, summaries[:2], 2)
	wire, err := Aggregate(input)
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	var report struct {
		Schema string `json:"schema"`
		Status string `json:"status"`
		Result struct {
			Expected  []string                  `json:"expected_labs"`
			Received  []string                  `json:"received_labs"`
			Missing   []string                  `json:"missing_labs"`
			Aggregate concordia.AggregateResult `json:"aggregate"`
		} `json:"result"`
	}
	if err := json.Unmarshal(wire, &report); err != nil {
		t.Fatal(err)
	}
	if report.Schema != "agent-report/v1" || report.Status != "attention" {
		t.Fatalf("schema/status = %q/%q", report.Schema, report.Status)
	}
	if strings.Join(report.Result.Expected, ",") != "lab-a,lab-b,lab-c" || strings.Join(report.Result.Received, ",") != "lab-a,lab-b" || strings.Join(report.Result.Missing, ",") != "lab-c" {
		t.Fatalf("participant disclosure mismatch: expected=%v received=%v missing=%v", report.Result.Expected, report.Result.Received, report.Result.Missing)
	}
	// lab-a contributes 1 sample at 2.00 and lab-b contributes 3 at 10.00;
	// Concordia's count-weighted mean is 8.00 (not the unweighted 6.00).
	if report.Result.Aggregate.WeightedMeanDecimal != "8" || report.Result.Aggregate.TotalCount != 4 {
		t.Fatalf("weighted result = %s with n=%d", report.Result.Aggregate.WeightedMeanDecimal, report.Result.Aggregate.TotalCount)
	}
}

func TestAggregateBelowThresholdHasNoMean(t *testing.T) {
	study := testStudy()
	keyring, summaries := fixture(t, study)
	wire, err := Aggregate(encodeInput(t, study, keyring, summaries[:1], 2))
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	var report map[string]json.RawMessage
	if err := json.Unmarshal(wire, &report); err != nil {
		t.Fatal(err)
	}
	var status string
	_ = json.Unmarshal(report["status"], &status)
	if status != "attention" {
		t.Fatalf("status = %q", status)
	}
	var result map[string]json.RawMessage
	_ = json.Unmarshal(report["result"], &result)
	if _, exists := result["aggregate"]; exists {
		t.Fatal("reported an aggregate below min_labs")
	}
}

func TestAggregateRejectsTamperingAndNonStrictInput(t *testing.T) {
	study := testStudy()
	keyring, summaries := fixture(t, study)
	summaries[0].SumScaled++
	if _, err := Aggregate(encodeInput(t, study, keyring, summaries[:2], 2)); err == nil {
		t.Fatal("tampered summary accepted")
	}
	valid := encodeInput(t, study, keyring, fixtureSummaries(t, study)[:2], 2)
	var object map[string]json.RawMessage
	if err := json.Unmarshal(valid, &object); err != nil {
		t.Fatal(err)
	}
	object["operator_secret"] = json.RawMessage(`"unexpected"`)
	bad, _ := json.Marshal(object)
	if _, err := Aggregate(bad); err == nil {
		t.Fatal("unknown input field accepted")
	}
	if _, err := Aggregate(append(valid, []byte(` {}`)...)); err == nil {
		t.Fatal("trailing JSON accepted")
	}
}

func TestAggregateStrictlyDecodesNestedConcordiaArtifacts(t *testing.T) {
	study := testStudy()
	keyring, summaries := fixture(t, study)
	input := encodeInput(t, study, keyring, summaries[:2], 2)
	var object map[string]json.RawMessage
	_ = json.Unmarshal(input, &object)
	object["study"] = json.RawMessage(`{"schema":"concordia.study/v1","study_id":"x","metric_name":"m","value_column":"v","decimal_places":0,"min_samples_per_lab":1,"min_labs":2,"extra":true}`)
	bad, _ := json.Marshal(object)
	if _, err := Aggregate(bad); err == nil {
		t.Fatal("unknown nested study field accepted")
	}
}

func testStudy() concordia.StudyDefinition {
	return concordia.StudyDefinition{Schema: concordia.StudySchema, StudyID: "test-study", MetricName: "latency", ValueColumn: "value", DecimalPlaces: 2, Unit: "ms", MinSamplesPerLab: 1, MinLabs: 2}
}

func fixture(t *testing.T, study concordia.StudyDefinition) (concordia.Keyring, []concordia.LabSummary) {
	t.Helper()
	ids := []string{"lab-a", "lab-b", "lab-c"}
	counts := []int64{1, 3, 1}
	sums := []int64{200, 3000, 700}
	keyring := concordia.Keyring{Schema: concordia.KeyringSchema}
	summaries := make([]concordia.LabSummary, 0, len(ids))
	digest, err := study.Digest()
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range ids {
		seed := make([]byte, ed25519.SeedSize)
		seed[0] = byte(i + 1)
		priv := ed25519.NewKeyFromSeed(seed)
		pub := priv.Public().(ed25519.PublicKey)
		keyring.Labs = append(keyring.Labs, concordia.PinnedLabKey{LabID: id, KeyID: concordia.PublicKeyID(pub), PublicKey: base64.StdEncoding.EncodeToString(pub)})
		s := concordia.LabSummary{Schema: concordia.SummarySchema, StudyID: study.StudyID, DefinitionDigest: digest, LabID: id, Count: counts[i], SumScaled: sums[i], DecimalPlaces: study.DecimalPlaces, CreatedAt: "2026-12-13T12:00:00Z"}
		if err := s.Sign(priv); err != nil {
			t.Fatal(err)
		}
		summaries = append(summaries, s)
	}
	return keyring, summaries
}

func fixtureSummaries(t *testing.T, study concordia.StudyDefinition) []concordia.LabSummary {
	_, s := fixture(t, study)
	return s
}

func encodeInput(t *testing.T, study concordia.StudyDefinition, kr concordia.Keyring, summaries []concordia.LabSummary, minLabs int) []byte {
	t.Helper()
	studyJSON, _ := json.Marshal(study)
	keyringJSON, _ := json.Marshal(kr)
	input := map[string]any{"schema": InputSchema, "study": json.RawMessage(studyJSON), "keyring": json.RawMessage(keyringJSON), "summaries": summaries, "min_labs": minLabs}
	wire, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	return wire
}

func TestAggregationPolicyDigestAndVerified(t *testing.T) {
	study := testStudy()
	keyring, summaries := fixture(t, study)
	report := func(input []byte) (string, []byte) {
		t.Helper()
		raw, err := Aggregate(input)
		if err != nil {
			t.Fatal(err)
		}
		var r struct {
			Result struct {
				Digest string `json:"aggregation_sha256"`
			} `json:"result"`
		}
		if err := json.Unmarshal(raw, &r); err != nil {
			t.Fatal(err)
		}
		if len(r.Result.Digest) != 64 {
			t.Fatalf("bad digest: %q", r.Result.Digest)
		}
		return r.Result.Digest, raw
	}
	empty := encodeInput(t, study, keyring, []concordia.LabSummary{}, 2)
	pin, _ := report(empty)
	partial := encodeInput(t, study, keyring, summaries[:1], 2)
	if got, _ := report(partial); got != pin {
		t.Fatal("summary set changed policy")
	}
	complete := encodeInput(t, study, keyring, summaries[:2], 2)
	got, expected := report(complete)
	if got != pin {
		t.Fatal("complete policy changed")
	}
	verified, err := Verified(complete, pin)
	if err != nil || string(verified) != string(expected) {
		t.Fatalf("verified: %v", err)
	}
	if _, err := Verified(empty, pin); err == nil {
		t.Fatal("empty summaries verified")
	}
	if _, err := Verified(partial, pin); err == nil {
		t.Fatal("below threshold verified")
	}
	if _, err := Verified(complete, strings.Repeat("0", 64)); err == nil {
		t.Fatal("wrong pin accepted")
	}
	if got, _ := report(encodeInput(t, study, keyring, summaries[:2], 1)); got != pin {
		t.Fatal("ineffective floor changed policy")
	}
	if got, _ := report(encodeInput(t, study, keyring, summaries[:2], 3)); got == pin {
		t.Fatal("higher lab floor ignored")
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(empty, &object); err != nil {
		t.Fatal(err)
	}
	object["min_samples_per_lab"] = json.RawMessage(`2`)
	moreSamples, _ := json.Marshal(object)
	if got, _ := report(moreSamples); got == pin {
		t.Fatal("higher sample floor ignored")
	}
	reversed := keyring
	reversed.Labs = append([]concordia.PinnedLabKey(nil), keyring.Labs...)
	reversed.Labs[0], reversed.Labs[2] = reversed.Labs[2], reversed.Labs[0]
	if got, _ := report(encodeInput(t, study, reversed, summaries[:2], 2)); got != pin {
		t.Fatal("keyring order changed policy")
	}
	changed := keyring
	changed.Labs = append([]concordia.PinnedLabKey(nil), keyring.Labs...)
	changed.Labs = changed.Labs[:2]
	if got, _ := report(encodeInput(t, study, changed, summaries[:2], 2)); got == pin {
		t.Fatal("removed key did not change policy")
	}
	if _, err := Verified(encodeInput(t, study, changed, summaries[:2], 2), pin); err == nil {
		t.Fatal("changed keyring verified against original pin")
	}
	tampered := append([]concordia.LabSummary(nil), summaries...)
	tampered[0].SumScaled++
	if _, err := Verified(encodeInput(t, study, keyring, tampered[:2], 2), pin); err == nil {
		t.Fatal("tampered signed summary accepted")
	}
	changedStudy := study
	changedStudy.Title = "changed"
	if got, _ := report(encodeInput(t, changedStudy, keyring, []concordia.LabSummary{}, 2)); got == pin {
		t.Fatal("changed study ignored")
	}
}

func TestConcordiaUsage(t *testing.T) {
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "0")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "0")
	t.Setenv("NECTERE_USAGE_DIR", "")
	study := testStudy()
	keyring, summaries := fixture(t, study)
	complete := encodeInput(t, study, keyring, summaries[:2], 2)
	partial := encodeInput(t, study, keyring, summaries[:1], 2)
	report, err := evaluate(complete)
	if err != nil {
		t.Fatal(err)
	}
	pin := report.Result.AggregationSHA256
	summaries[0].SumScaled++
	tampered := encodeInput(t, study, keyring, summaries[:2], 2)
	for _, tc := range []struct {
		name string
		run  func() ([]byte, error)
		ok   bool
	}{
		{"valid aggregate", func() ([]byte, error) { return Aggregate(complete) }, true},
		{"valid partial report", func() ([]byte, error) { return Aggregate(partial) }, true},
		{"tampered aggregate", func() ([]byte, error) { return Aggregate(tampered) }, false},
		{"verified aggregate", func() ([]byte, error) { return Verified(complete, pin) }, true},
		{"threshold not met", func() ([]byte, error) { return Verified(partial, pin) }, false},
		{"pin mismatch", func() ([]byte, error) { return Verified(complete, strings.Repeat("0", 64)) }, false},
		{"tampered proof", func() ([]byte, error) { return Verified(tampered, pin) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := telemetry.Default().Snapshot().Usage
			out, err := tc.run()
			if (err == nil) != tc.ok || (len(out) > 0) != tc.ok {
				t.Fatalf("output length = %d, error = %v, want success %t", len(out), err, tc.ok)
			}
			after := telemetry.Default().Snapshot().Usage
			wantOK, wantError := uint64(0), uint64(1)
			if tc.ok {
				wantOK, wantError = 1, 0
			}
			ok := after["concordia_ok"] - before["concordia_ok"]
			failed := after["concordia_error"] - before["concordia_error"]
			if ok != wantOK || failed != wantError {
				t.Fatalf("Concordia usage delta = (%d, %d), want (%d, %d)", ok, failed, wantOK, wantError)
			}
		})
	}
}
