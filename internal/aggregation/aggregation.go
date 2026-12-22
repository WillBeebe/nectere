// Package aggregation adapts Concordia's verified federated aggregates to
// Nectere's Legatus agent-report/v1 contract.
package aggregation

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/concordia"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

const InputSchema = "nectere.concordia-input/v1"

type agentReport struct {
	Schema  string `json:"schema"`
	Project string `json:"project"`
	Status  string `json:"status"`
	Summary string `json:"summary"`
	Result  result `json:"result"`
}

type result struct {
	AggregationSHA256 string                     `json:"aggregation_sha256"`
	StudyID           string                     `json:"study_id"`
	MetricName        string                     `json:"metric_name"`
	Unit              string                     `json:"unit,omitempty"`
	DefinitionDigest  string                     `json:"definition_digest"`
	ExpectedLabs      []string                   `json:"expected_labs"`
	ReceivedLabs      []string                   `json:"received_labs"`
	MissingLabs       []string                   `json:"missing_labs"`
	MinLabsRequired   int                        `json:"min_labs_required"`
	MinSamplesPerLab  int64                      `json:"min_samples_per_lab"`
	Aggregate         *concordia.AggregateResult `json:"aggregate,omitempty"`
	DifferentialPriv  bool                       `json:"differential_privacy_used"`
	DisclosureNotice  string                     `json:"disclosure_notice"`
}

type inputWire struct {
	Schema           *string           `json:"schema"`
	Study            json.RawMessage   `json:"study"`
	Keyring          json.RawMessage   `json:"keyring"`
	Summaries        []json.RawMessage `json:"summaries"`
	MinLabs          *int              `json:"min_labs,omitempty"`
	MinSamplesPerLab *int64            `json:"min_samples_per_lab,omitempty"`
}

// Aggregate strictly decodes operator input, verifies each signed summary via
// Concordia against the separately pinned keyring, and returns an agent report.
// A valid but incomplete participant set is reported with status "attention";
// malformed, untrusted, or integrity-failing input returns an error.
func Aggregate(input []byte) (_ []byte, err error) {
	defer func() {
		if err != nil {
			telemetry.RecordUsage("concordia_error", 1)
			return
		}
		telemetry.RecordUsage("concordia_ok", 1)
	}()
	report, err := evaluate(input)
	if err != nil {
		return nil, err
	}
	return json.Marshal(report)
}

func evaluate(input []byte) (*agentReport, error) {
	var wire inputWire
	if err := strictDecode(input, &wire); err != nil {
		return nil, fmt.Errorf("aggregation: invalid input JSON: %w", err)
	}
	if wire.Schema == nil || *wire.Schema != InputSchema {
		return nil, fmt.Errorf("aggregation: schema must be %q", InputSchema)
	}
	if len(wire.Study) == 0 || len(wire.Keyring) == 0 || wire.Summaries == nil {
		return nil, errors.New("aggregation: study, keyring, and summaries are required")
	}
	study, err := concordia.DecodeStudyJSON(wire.Study)
	if err != nil {
		return nil, fmt.Errorf("aggregation: study: %w", err)
	}
	keyring, err := concordia.DecodeKeyringJSON(wire.Keyring)
	if err != nil {
		return nil, fmt.Errorf("aggregation: keyring: %w", err)
	}
	summaries := make([]concordia.LabSummary, 0, len(wire.Summaries))
	for i, raw := range wire.Summaries {
		s, err := concordia.DecodeSummaryJSON(raw)
		if err != nil {
			return nil, fmt.Errorf("aggregation: summary %d: %w", i, err)
		}
		summaries = append(summaries, s)
	}
	var opts concordia.AggregateOptions
	if wire.MinLabs != nil {
		opts.MinLabs = *wire.MinLabs
	}
	if wire.MinSamplesPerLab != nil {
		opts.MinSamplesPerLab = *wire.MinSamplesPerLab
	}
	if opts.MinLabs < 0 || opts.MinSamplesPerLab < 0 {
		return nil, errors.New("aggregation: policy floors cannot be negative")
	}

	// Concordia verifies all provided summaries before it returns ErrTooFewLabs.
	// Retain that verified-but-insufficient result as an explicit partial report.
	agg, aggErr := concordia.Aggregate(study, keyring, summaries, opts)
	partial := errors.Is(aggErr, concordia.ErrTooFewLabs)
	if aggErr != nil && !partial {
		return nil, fmt.Errorf("aggregation: Concordia verification failed: %w", aggErr)
	}
	digest, err := study.Digest()
	if err != nil {
		return nil, err
	}
	pinned, err := keyring.ValidateAndMap()
	if err != nil {
		return nil, err
	}
	expected := make([]string, 0, len(pinned))
	for lab := range pinned {
		expected = append(expected, lab)
	}
	// Stable alphabetical participant lists make reports deterministic.
	slices.Sort(expected)
	received := make([]string, 0, len(summaries))
	for _, s := range summaries {
		received = append(received, s.LabID)
	}
	slices.Sort(received)
	got := make(map[string]bool, len(received))
	for _, lab := range received {
		got[lab] = true
	}
	missing := make([]string, 0)
	for _, lab := range expected {
		if !got[lab] {
			missing = append(missing, lab)
		}
	}
	minLabs := study.MinLabs
	if opts.MinLabs > minLabs {
		minLabs = opts.MinLabs
	}
	minSamples := study.MinSamplesPerLab
	if opts.MinSamplesPerLab > minSamples {
		minSamples = opts.MinSamplesPerLab
	}
	// Hash the approved typed policy, independently of the participating summaries.
	// Normalize the keyring to its effective verified keys and deterministic order.
	canonicalKeys := make([]concordia.PinnedLabKey, 0, len(expected))
	for _, lab := range expected {
		pub := pinned[lab]
		canonicalKeys = append(canonicalKeys, concordia.PinnedLabKey{LabID: lab, KeyID: concordia.PublicKeyID(pub), PublicKey: base64.StdEncoding.EncodeToString(pub)})
	}
	policy := struct {
		Study            concordia.StudyDefinition `json:"study"`
		Keyring          concordia.Keyring         `json:"keyring"`
		MinLabs          int                       `json:"min_labs"`
		MinSamplesPerLab int64                     `json:"min_samples_per_lab"`
	}{study, concordia.Keyring{Schema: keyring.Schema, Labs: canonicalKeys}, minLabs, minSamples}
	policyJSON, err := json.Marshal(policy)
	if err != nil {
		return nil, fmt.Errorf("aggregation: encode policy: %w", err)
	}
	hasher := sha256.New()
	hasher.Write([]byte("nectere/aggregation-policy/v1\x00"))
	hasher.Write(policyJSON)
	policyDigest := hex.EncodeToString(hasher.Sum(nil))
	status := "ok"
	var summaryText string
	var aggregate *concordia.AggregateResult
	if partial {
		status = "attention"
		summaryText = fmt.Sprintf("Verified %d of %d lab summaries. At least %d are required to report a mean.", len(received), len(expected), minLabs)
	} else {
		aggregate = &agg
		summaryText = fmt.Sprintf("Verified %d of %d lab summaries. The sample-weighted mean is %s %s across %d samples.", len(received), len(expected), agg.WeightedMeanDecimal, agg.Unit, agg.TotalCount)
		if len(missing) > 0 {
			status = "attention"
		}
	}
	report := agentReport{Schema: "agent-report/v1", Project: "nectere", Status: status, Summary: summaryText, Result: result{
		AggregationSHA256: policyDigest, StudyID: study.StudyID, MetricName: study.MetricName, Unit: study.Unit, DefinitionDigest: digest,
		ExpectedLabs: expected, ReceivedLabs: received, MissingLabs: missing, MinLabsRequired: minLabs,
		MinSamplesPerLab: minSamples, Aggregate: aggregate, DifferentialPriv: false,
		DisclosureNotice: concordia.DisclosureNotice,
	}}
	return &report, nil
}

// Verified returns the exact Aggregate report only when the approved policy
// digest matches and the verified participant threshold has been met.
func Verified(input []byte, policySHA256 string) (_ []byte, err error) {
	defer func() {
		if err != nil {
			telemetry.RecordUsage("concordia_error", 1)
			return
		}
		telemetry.RecordUsage("concordia_ok", 1)
	}()
	report, err := evaluate(input)
	if err != nil {
		return nil, err
	}
	if policySHA256 == "" || report.Result.AggregationSHA256 != policySHA256 {
		return nil, errors.New("aggregation: policy digest mismatch")
	}
	if report.Result.Aggregate == nil {
		return nil, errors.New("aggregation: verified summaries are below the required threshold")
	}
	return json.Marshal(report)
}

// strictDecode rejects duplicate/case-variant keys, unknown fields, invalid
// UTF-8, nulls, excess nesting, and trailing JSON before typed decoding.
func strictDecode(data []byte, dst any) error {
	if !utf8.Valid(data) {
		return errors.New("invalid UTF-8")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if err := validateValue(dec, tok, 0); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("unexpected trailing JSON")
	}
	dec = json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

func validateValue(dec *json.Decoder, tok json.Token, depth int) error {
	if depth > 64 {
		return errors.New("JSON nesting exceeds 64 levels")
	}
	if tok == nil {
		return errors.New("null values are not allowed")
	}
	d, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch d {
	case '{':
		seen := map[string]bool{}
		for dec.More() {
			kt, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := kt.(string)
			if !ok {
				return errors.New("object key must be a string")
			}
			lower := strings.ToLower(key)
			if key != lower || seen[lower] {
				return fmt.Errorf("duplicate or non-lowercase JSON key %q", key)
			}
			seen[lower] = true
			vt, err := dec.Token()
			if err != nil {
				return err
			}
			if err := validateValue(dec, vt, depth+1); err != nil {
				return err
			}
		}
		_, err := dec.Token()
		return err
	case '[':
		for dec.More() {
			vt, err := dec.Token()
			if err != nil {
				return err
			}
			if err := validateValue(dec, vt, depth+1); err != nil {
				return err
			}
		}
		_, err := dec.Token()
		return err
	}
	return nil
}
