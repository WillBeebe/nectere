package htmlexport

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

// VerificationMapSchema identifies a trusted local verification manifest
// produced by an external verifier (such as speculum/reporter) and supplied to
// Legatus out of band. Legatus never trusts verification fields inside the
// untrusted agent-report/v1 JSON itself.
const VerificationMapSchema = "legatus/verification-map/v1"

// VerificationState classifies the cryptographic verification state of an
// agent-report/v1 payload strictly independently of the report's own status.
type VerificationState string

const (
	VerificationCurrent        VerificationState = "current"
	VerificationHistoricalOnly VerificationState = "historical_only"
	VerificationUnsigned       VerificationState = "unsigned"
	VerificationInvalid        VerificationState = "invalid"
	VerificationTrustOutOfDate VerificationState = "trust_out_of_date"
)

// Valid reports whether v is one of the five Phase 2 verification states.
func (v VerificationState) Valid() bool {
	return VerificationValid(fitF5UTF8(string(v), 64))
}

// Label returns a concise uppercase display label for the verification state.
func (v VerificationState) Label() string {
	return VerificationLabel(fitF5UTF8(string(v), 64))
}

// Symbol returns a non-color visual indicator paired with the verification label.
func (v VerificationState) Symbol() string {
	return VerificationSymbol(fitF5UTF8(string(v), 64))
}

// BadgeClass returns the CSS badge class for the verification state.
func (v VerificationState) BadgeClass() string {
	return VerificationBadgeClass(fitF5UTF8(string(v), 64))
}

// AuthorityNote returns an explicit non-ambiguous summary of what the
// verification state does and does not authorize.
func (v VerificationState) AuthorityNote() string {
	return VerificationAuthorityNote(fitF5UTF8(string(v), 64))
}

// ReportVerification holds trusted local verification metadata bound to one
// report's exact raw SHA-256 digest.
type ReportVerification struct {
	State           VerificationState `json:"state"`
	Source          string            `json:"source,omitempty"`
	ReportSHA256    string            `json:"report_sha256,omitempty"`
	ReportSize      int64             `json:"report_size,omitempty"`
	PacketID        string            `json:"packet_id,omitempty"`
	SignerID        string            `json:"signer_id,omitempty"`
	Domain          string            `json:"domain,omitempty"`
	Principal       string            `json:"principal,omitempty"`
	Role            string            `json:"role,omitempty"`
	Scope           string            `json:"scope,omitempty"`
	Audience        string            `json:"audience,omitempty"`
	CheckedHeadSeq  string            `json:"checked_head_sequence,omitempty"`
	CheckedHeadHash string            `json:"checked_head_hash,omitempty"`
	SignedAtUTC     string            `json:"signed_at_utc,omitempty"`
	EarliestUTC     string            `json:"earliest_utc,omitempty"`
	LatestUTC       string            `json:"latest_utc,omitempty"`
	Witnesses       int               `json:"witnesses,omitempty"`
	ProfileSHA256   string            `json:"profile_sha256,omitempty"`
	FailureCode     string            `json:"failure_code,omitempty"`
	Detail          string            `json:"detail,omitempty"`
}

// ShortPacketID returns the first 12 hex characters of PacketID.
func (rv ReportVerification) ShortPacketID() string {
	if len(rv.PacketID) <= 12 {
		return rv.PacketID
	}
	return rv.PacketID[:12]
}

// ShortSignerID returns the first 12 hex characters of SignerID.
func (rv ReportVerification) ShortSignerID() string {
	if len(rv.SignerID) <= 12 {
		return rv.SignerID
	}
	return rv.SignerID[:12]
}

// HasTimeBracket reports whether independent historical bounds are populated.
func (rv ReportVerification) HasTimeBracket() bool {
	return rv.EarliestUTC != "" && rv.LatestUTC != ""
}

// VerificationCounts tallies cryptographic verification states independently of
// report ok/attention/error counts.
type VerificationCounts struct {
	Current        int `json:"current"`
	HistoricalOnly int `json:"historical_only"`
	Unsigned       int `json:"unsigned"`
	Invalid        int `json:"invalid"`
	TrustOutOfDate int `json:"trust_out_of_date"`
}

// VerificationMap is a trusted local manifest associating exact report raw
// SHA-256 digests with verified states.
type VerificationMap struct {
	Schema         string               `json:"schema"`
	GeneratedAtUTC string               `json:"generated_at_utc,omitempty"`
	Entries        []ReportVerification `json:"entries"`
}

// ParseVerificationMap strictly decodes a legatus/verification-map/v1 document.
func ParseVerificationMap(raw []byte) (VerificationMap, error) {
	if !utf8.Valid(raw) {
		return VerificationMap{}, errors.New("verification map contains invalid UTF-8")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return VerificationMap{}, errors.New("verification map is empty")
	}
	if _, err := validateStrictJSON(trimmed, DefaultMaxJSONDepth); err != nil {
		return VerificationMap{}, fmt.Errorf("verification map JSON: %w", err)
	}
	var vm VerificationMap
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&vm); err != nil {
		return VerificationMap{}, fmt.Errorf("decode verification map: %w", err)
	}
	if vm.Schema != VerificationMapSchema {
		return VerificationMap{}, fmt.Errorf("unsupported verification map schema %q (expected %q)", vm.Schema, VerificationMapSchema)
	}
	for i, e := range vm.Entries {
		if !e.State.Valid() {
			return VerificationMap{}, fmt.Errorf("verification map entry %d has invalid state %q", i, e.State)
		}
		if e.ReportSHA256 != "" && !isLowerHex64(e.ReportSHA256) {
			return VerificationMap{}, fmt.Errorf("verification map entry %d has invalid report_sha256 %q", i, e.ReportSHA256)
		}
		if e.ReportSize < 0 {
			return VerificationMap{}, fmt.Errorf("verification map entry %d has negative report_size", i)
		}
	}
	return vm, nil
}

// ReadVerificationMapFile reads and parses a regular local verification map
// file without following symlinks or opening FIFOs/devices.
func ReadVerificationMapFile(path string, maxBytes int64) (VerificationMap, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxInputBytes
	}
	raw, err := openRegularFile(path, maxBytes)
	if err != nil {
		return VerificationMap{}, fmt.Errorf("read verification map %q: %w", path, err)
	}
	return ParseVerificationMap(raw)
}

type verificationIndex struct {
	byDigest map[string][]ReportVerification
	bySource map[string][]ReportVerification
}

func indexVerificationMaps(maps []VerificationMap) verificationIndex {
	idx := verificationIndex{
		byDigest: make(map[string][]ReportVerification),
		bySource: make(map[string][]ReportVerification),
	}
	for _, m := range maps {
		for _, e := range m.Entries {
			if e.ReportSHA256 != "" {
				idx.byDigest[e.ReportSHA256] = append(idx.byDigest[e.ReportSHA256], e)
			}
			if s := strings.TrimSpace(e.Source); s != "" {
				clean := filepath.Clean(s)
				idx.bySource[clean] = append(idx.bySource[clean], e)
			}
		}
	}
	return idx
}

func resolveReportVerification(in Input, rawSHA256 string, sizeBytes int64, source string, idx verificationIndex) ReportVerification {
	if in.Verification != nil {
		return validateMatchedVerification(*in.Verification, rawSHA256, sizeBytes)
	}
	if matches := idx.byDigest[rawSHA256]; len(matches) > 0 {
		first := validateMatchedVerification(matches[0], rawSHA256, sizeBytes)
		for _, other := range matches[1:] {
			v := validateMatchedVerification(other, rawSHA256, sizeBytes)
			if v.State != first.State || v.PacketID != first.PacketID {
				return ReportVerification{
					State:        VerificationInvalid,
					Source:       source,
					ReportSHA256: rawSHA256,
					ReportSize:   sizeBytes,
					FailureCode:  "conflict",
					Detail:       "conflicting verification entries for the same report digest",
				}
			}
		}
		return first
	}
	if s := strings.TrimSpace(source); s != "" {
		clean := filepath.Clean(s)
		if srcMatches := idx.bySource[clean]; len(srcMatches) > 0 {
			for _, m := range srcMatches {
				if m.ReportSHA256 != "" && m.ReportSHA256 != rawSHA256 {
					return ReportVerification{
						State:        VerificationInvalid,
						Source:       source,
						ReportSHA256: rawSHA256,
						ReportSize:   sizeBytes,
						FailureCode:  "digest_mismatch",
						Detail:       "report bytes changed after verification (raw SHA-256 mismatch)",
					}
				}
			}
		}
	}
	return ReportVerification{
		State:        VerificationUnsigned,
		Source:       source,
		ReportSHA256: rawSHA256,
		ReportSize:   sizeBytes,
		Detail:       "no verified signature attached",
	}
}

func validateMatchedVerification(rv ReportVerification, rawSHA256 string, sizeBytes int64) ReportVerification {
	verdict := CheckMatchedVerification(
		rv.State.Valid(),
		fitF5UTF8(rv.ReportSHA256, 128),
		fitF5UTF8(rawSHA256, 128),
		rv.ReportSize,
		sizeBytes,
	)
	switch verdict {
	case "malformed":
		return ReportVerification{
			State:        VerificationInvalid,
			Source:       rv.Source,
			ReportSHA256: rawSHA256,
			ReportSize:   sizeBytes,
			FailureCode:  "malformed",
			Detail:       fmt.Sprintf("unsupported verification state %q", rv.State),
		}
	case "digest_mismatch":
		return ReportVerification{
			State:        VerificationInvalid,
			Source:       rv.Source,
			ReportSHA256: rawSHA256,
			ReportSize:   sizeBytes,
			FailureCode:  "digest_mismatch",
			Detail:       "report bytes do not match verified SHA-256",
		}
	case "size_mismatch":
		return ReportVerification{
			State:        VerificationInvalid,
			Source:       rv.Source,
			ReportSHA256: rawSHA256,
			ReportSize:   sizeBytes,
			FailureCode:  "digest_mismatch",
			Detail:       "report size does not match verified byte count",
		}
	default:
		rv.ReportSHA256 = rawSHA256
		rv.ReportSize = sizeBytes
		return rv
	}
}
