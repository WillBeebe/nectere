package htmlexport

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	EventSchema           = "nexum/event/v1"
	EventDomain           = "nexum/codifiable-event/v1"
	EventSignaturePrefix  = "nex-example/v1/" + EventDomain + "/"
	EventGenesisPrev      = "genesis"
	MaxEventAttrs         = 16
	MaxEventMetrics       = 16
	MaxEventTokenLen      = 96
	MaxEventAttrValueLen  = 256
	MaxEventEnvelopeBytes = 16384
	MaxEventChainLen      = 1024
	MaxActionExpiryItems  = 256
)

// EventChainIssue describes a cryptographic or structural failure inside a signed nexum/event/v1 chain.
type EventChainIssue struct {
	Source    string `json:"source"`
	ChainPath string `json:"chain_path"`
	Index     int    `json:"index,omitempty"`
	Message   string `json:"message"`
}

// ActionExpiryOutcome classifies an evaluated action-expiry or approval-digest pin check.
type ActionExpiryOutcome string

const (
	ActionExpiryExpired ActionExpiryOutcome = "expired"
	ActionExpiryChanged ActionExpiryOutcome = "changed"
	ActionExpiryInvalid ActionExpiryOutcome = "invalid"
)

// ActionExpiryIssue describes an expired, changed, or malformed action-expiry / digest-pin record.
type ActionExpiryIssue struct {
	Source   string              `json:"source"`
	ItemPath string              `json:"item_path"`
	Label    string              `json:"label,omitempty"`
	Status   ActionExpiryOutcome `json:"status"`
	Message  string              `json:"message"`
}

// StrictValidationResult summarizes -strict-events and -at validation across valid ingested reports.
type StrictValidationResult struct {
	CheckedChains         int                 `json:"checked_chains"`
	CheckedEnvelopes      int                 `json:"checked_envelopes"`
	CheckedActionExpiries int                 `json:"checked_action_expiries"`
	EventChainIssues      []EventChainIssue   `json:"event_chain_issues,omitempty"`
	ActionExpiryIssues    []ActionExpiryIssue `json:"action_expiry_issues,omitempty"`
}

// HasFailures reports whether any signed event-chain or action-expiry check failed.
func (r StrictValidationResult) HasFailures() bool {
	return len(r.EventChainIssues) > 0 || len(r.ActionExpiryIssues) > 0
}

// ValidateDashboardEvents evaluates signed nexum/event/v1 event chains and
// action-expiry / approval digest pins across all valid ingested reports at evalAt.
func ValidateDashboardEvents(data DashboardData, evalAt time.Time) StrictValidationResult {
	var out StrictValidationResult
	if evalAt.IsZero() {
		evalAt = time.Now().UTC()
	} else {
		evalAt = evalAt.UTC()
	}
	for _, rep := range data.Reports {
		res := ValidateReportEvents(rep, evalAt)
		out.CheckedChains += res.CheckedChains
		out.CheckedEnvelopes += res.CheckedEnvelopes
		out.CheckedActionExpiries += res.CheckedActionExpiries
		out.EventChainIssues = append(out.EventChainIssues, res.EventChainIssues...)
		out.ActionExpiryIssues = append(out.ActionExpiryIssues, res.ActionExpiryIssues...)
	}
	return out
}

// ValidateReportEvents evaluates a single valid agent-report/v1 report for signed
// nexum/event/v1 chains and action-expiry / approval digest pins at evalAt.
func ValidateReportEvents(rep IngestedReport, evalAt time.Time) StrictValidationResult {
	var out StrictValidationResult
	if evalAt.IsZero() {
		evalAt = time.Now().UTC()
	} else {
		evalAt = evalAt.UTC()
	}
	source := rep.Provenance.Source
	rawResult := bytes.TrimSpace(rep.Report.Result)
	if len(rawResult) == 0 || rawResult[0] != '{' {
		return out
	}

	var topRaw map[string]json.RawMessage
	if err := json.Unmarshal(rawResult, &topRaw); err != nil {
		out.EventChainIssues = append(out.EventChainIssues, EventChainIssue{
			Source:    source,
			ChainPath: "result",
			Message:   fmt.Sprintf("decode result object: %v", err),
		})
		return out
	}

	var eventActionSources []actionExpiryCandidate

	if rawChain, hasChain := topRaw["event_chain"]; hasChain {
		chains, envs, issues := validateEventChainField(source, "result.event_chain", rawChain)
		out.CheckedChains += chains
		out.CheckedEnvelopes += len(envs)
		out.EventChainIssues = append(out.EventChainIssues, issues...)
		for i, env := range envs {
			if len(env.attrs) > 0 || len(env.metrics) > 0 {
				eventActionSources = append(eventActionSources, actionExpiryCandidate{
					path:    fmt.Sprintf("result.event_chain[%d]", i),
					obj:     mergeEventExpiryFields(env.attrs, env.metrics, env.observedAtUnixMs, true),
					require: false,
				})
			}
		}
	}

	if rawEvents, hasEvents := topRaw["events"]; hasEvents {
		chains, envs, extraActionCandidates, issues := validateEventsArrayField(source, "result.events", rawEvents)
		out.CheckedChains += chains
		out.CheckedEnvelopes += len(envs)
		out.EventChainIssues = append(out.EventChainIssues, issues...)
		for i, env := range envs {
			if len(env.attrs) > 0 || len(env.metrics) > 0 {
				eventActionSources = append(eventActionSources, actionExpiryCandidate{
					path:    fmt.Sprintf("result.events[%d]", i),
					obj:     mergeEventExpiryFields(env.attrs, env.metrics, env.observedAtUnixMs, true),
					require: false,
				})
			}
		}
		eventActionSources = append(eventActionSources, extraActionCandidates...)
	}

	// Evaluate action-expiry / approval digest pin items (max 256 per report).
	candidates, extractIssues := collectActionExpiryCandidates(source, rawResult, topRaw, eventActionSources)
	out.ActionExpiryIssues = append(out.ActionExpiryIssues, extractIssues...)
	if len(candidates) > MaxActionExpiryItems {
		out.ActionExpiryIssues = append(out.ActionExpiryIssues, ActionExpiryIssue{
			Source:   source,
			ItemPath: "result",
			Status:   ActionExpiryInvalid,
			Message:  fmt.Sprintf("action-expiry item count %d exceeds %d limit", len(candidates), MaxActionExpiryItems),
		})
		candidates = candidates[:MaxActionExpiryItems]
	}

	for _, c := range candidates {
		out.CheckedActionExpiries++
		if issue := evaluateActionExpiry(source, c.path, c.obj, c.require, evalAt); issue != nil {
			out.ActionExpiryIssues = append(out.ActionExpiryIssues, *issue)
		}
	}

	return out
}

// --- nexum/event/v1 frozen wire representation ---

type nexumEventRecord struct {
	Attrs            map[string]string `json:"attrs,omitempty"`
	Metrics          map[string]int64  `json:"metrics,omitempty"`
	Component        string            `json:"component"`
	Kind             string            `json:"kind"`
	Action           string            `json:"action"`
	Outcome          string            `json:"outcome,omitempty"`
	CodifyTarget     string            `json:"codify_target,omitempty"`
	SubjectDigest    string            `json:"subject_digest,omitempty"`
	PolicyDigest     string            `json:"policy_digest,omitempty"`
	PrevDigest       string            `json:"prev_digest,omitempty"`
	Origin           string            `json:"origin,omitempty"`
	Seq              uint64            `json:"seq,omitempty"`
	ObservedAtUnixMs int64             `json:"observed_at_unix_ms"`
	Count            int64             `json:"count,omitempty"`
}

type nexumEventEnvelope struct {
	Schema    string           `json:"schema"`
	Author    farisPublic      `json:"author"`
	Record    nexumEventRecord `json:"record"`
	Signature []byte           `json:"signature"`
}

type decodedEventMeta struct {
	attrs            map[string]string
	metrics          map[string]int64
	observedAtUnixMs int64
}

func validateEventChainField(source, path string, raw json.RawMessage) (int, []decodedEventMeta, []EventChainIssue) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return 1, nil, []EventChainIssue{{Source: source, ChainPath: path, Message: "empty event_chain"}}
	}
	switch trimmed[0] {
	case '[':
		elems, err := decodeRawArray(trimmed)
		if err != nil {
			return 1, nil, []EventChainIssue{{Source: source, ChainPath: path, Message: err.Error()}}
		}
		metas, issues := verifyEnvelopeChain(source, path, elems, "", "")
		return 1, metas, issues
	case '{':
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return 1, nil, []EventChainIssue{{Source: source, ChainPath: path, Message: fmt.Sprintf("invalid event_chain object: %v", err)}}
		}
		for k := range obj {
			switch k {
			case "schema", "pin_author_id", "author_id", "expected_head", "head_digest", "events", "envelopes":
			default:
				return 1, nil, []EventChainIssue{{Source: source, ChainPath: path, Message: fmt.Sprintf("unexpected event_chain property %q", k)}}
			}
		}
		if rawSchema, ok := obj["schema"]; ok {
			var s string
			if err := decodeStrictString(rawSchema, &s); err != nil || s != EventSchema {
				return 1, nil, []EventChainIssue{{Source: source, ChainPath: path, Message: fmt.Sprintf("event_chain schema must be %q", EventSchema)}}
			}
		}
		pinAuthor, err := resolveOptionalHex64Pair(obj, "pin_author_id", "author_id")
		if err != nil {
			return 1, nil, []EventChainIssue{{Source: source, ChainPath: path, Message: err.Error()}}
		}
		expectedHead, err := resolveOptionalHex64Pair(obj, "expected_head", "head_digest")
		if err != nil {
			return 1, nil, []EventChainIssue{{Source: source, ChainPath: path, Message: err.Error()}}
		}
		rawEvents, hasEvents := obj["events"]
		rawEnvelopes, hasEnvelopes := obj["envelopes"]
		if hasEvents == hasEnvelopes {
			return 1, nil, []EventChainIssue{{Source: source, ChainPath: path, Message: "event_chain object must specify exactly one of \"events\" or \"envelopes\""}}
		}
		arrRaw := rawEvents
		arrPath := path + ".events"
		if hasEnvelopes {
			arrRaw = rawEnvelopes
			arrPath = path + ".envelopes"
		}
		elems, err := decodeRawArray(arrRaw)
		if err != nil {
			return 1, nil, []EventChainIssue{{Source: source, ChainPath: arrPath, Message: err.Error()}}
		}
		metas, issues := verifyEnvelopeChain(source, arrPath, elems, pinAuthor, expectedHead)
		return 1, metas, issues
	default:
		return 1, nil, []EventChainIssue{{Source: source, ChainPath: path, Message: "event_chain must be an array or container object"}}
	}
}

func validateEventsArrayField(source, path string, raw json.RawMessage) (int, []decodedEventMeta, []actionExpiryCandidate, []EventChainIssue) {
	elems, err := decodeRawArray(raw)
	if err != nil {
		return 0, nil, nil, []EventChainIssue{{Source: source, ChainPath: path, Message: fmt.Sprintf("events must be a JSON array: %v", err)}}
	}
	isSignedChain := false
	for _, elem := range elems {
		trimmed := bytes.TrimSpace(elem)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			continue
		}
		var hdr struct {
			Schema string `json:"schema"`
		}
		if json.Unmarshal(trimmed, &hdr) == nil && hdr.Schema == EventSchema {
			isSignedChain = true
			break
		}
	}
	if isSignedChain {
		metas, issues := verifyEnvelopeChain(source, path, elems, "", "")
		return 1, metas, nil, issues
	}

	// Non-nexum domain events: still scan any attrs/metrics objects for action-expiry/digest-pin keys.
	var actionCandidates []actionExpiryCandidate
	for i, elem := range elems {
		trimmed := bytes.TrimSpace(elem)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			continue
		}
		obj, err := decodeNumberMap(trimmed)
		if err != nil {
			continue
		}
		var merged map[string]any
		if recObj, ok := obj["record"].(map[string]any); ok {
			merged = extractActionFieldsFromGenericEvent(recObj)
		} else {
			merged = extractActionFieldsFromGenericEvent(obj)
		}
		if len(merged) > 0 && hasAnyActionExpiryKey(merged) {
			actionCandidates = append(actionCandidates, actionExpiryCandidate{
				path:    fmt.Sprintf("%s[%d]", path, i),
				obj:     merged,
				require: false,
			})
		}
	}
	return 0, nil, actionCandidates, nil
}

func verifyEnvelopeChain(source, path string, elems []json.RawMessage, pinAuthorID, expectedHead string) ([]decodedEventMeta, []EventChainIssue) {
	if len(elems) > MaxEventChainLen {
		return nil, []EventChainIssue{{
			Source:    source,
			ChainPath: path,
			Message:   fmt.Sprintf("event chain length %d exceeds maximum %d", len(elems), MaxEventChainLen),
		}}
	}
	if len(elems) == 0 {
		if expectedHead != "" {
			return nil, []EventChainIssue{{
				Source:    source,
				ChainPath: path,
				Message:   fmt.Sprintf("expected_head %s set on empty event chain", expectedHead),
			}}
		}
		return nil, nil
	}

	metas := make([]decodedEventMeta, 0, len(elems))
	seenDigests := make(map[string]int, len(elems))
	var prevSeq uint64
	var prevDigest string

	for i, elem := range elems {
		env, envDigest, err := parseAndVerifyEnvelope(elem)
		if err != nil {
			return nil, []EventChainIssue{{
				Source:    source,
				ChainPath: path,
				Index:     i,
				Message:   err.Error(),
			}}
		}
		if prevIdx, dup := seenDigests[envDigest]; dup {
			return nil, []EventChainIssue{{
				Source:    source,
				ChainPath: path,
				Index:     i,
				Message:   fmt.Sprintf("duplicate envelope digest %s (already seen at index %d)", envDigest, prevIdx),
			}}
		}
		seenDigests[envDigest] = i

		if pinAuthorID != "" && env.Author.id() != pinAuthorID {
			return nil, []EventChainIssue{{
				Source:    source,
				ChainPath: path,
				Index:     i,
				Message:   fmt.Sprintf("author mismatch: got %s, want pinned %s", env.Author.id(), pinAuthorID),
			}}
		}
		if i == 0 {
			if env.Record.Seq == 0 {
				return nil, []EventChainIssue{{
					Source:    source,
					ChainPath: path,
					Index:     i,
					Message:   "chain[0] seq must be >= 1",
				}}
			}
			if (env.Record.PrevDigest != "" || env.Record.Seq == 1) && env.Record.PrevDigest != EventGenesisPrev {
				return nil, []EventChainIssue{{
					Source:    source,
					ChainPath: path,
					Index:     i,
					Message:   fmt.Sprintf("chain[0] prev_digest must be %q", EventGenesisPrev),
				}}
			}
		} else {
			if prevSeq == math.MaxUint64 {
				return nil, []EventChainIssue{{
					Source:    source,
					ChainPath: path,
					Index:     i,
					Message:   fmt.Sprintf("seq overflow after %d", prevSeq),
				}}
			}
			if env.Record.Seq != prevSeq+1 {
				return nil, []EventChainIssue{{
					Source:    source,
					ChainPath: path,
					Index:     i,
					Message:   fmt.Sprintf("non-sequential seq %d (want %d)", env.Record.Seq, prevSeq+1),
				}}
			}
			if env.Record.PrevDigest != prevDigest {
				return nil, []EventChainIssue{{
					Source:    source,
					ChainPath: path,
					Index:     i,
					Message:   fmt.Sprintf("prev_digest mismatch: got %q, want %q", env.Record.PrevDigest, prevDigest),
				}}
			}
		}

		prevSeq = env.Record.Seq
		prevDigest = envDigest
		metas = append(metas, decodedEventMeta{
			attrs:            env.Record.Attrs,
			metrics:          env.Record.Metrics,
			observedAtUnixMs: env.Record.ObservedAtUnixMs,
		})
	}

	if expectedHead != "" && prevDigest != expectedHead {
		return nil, []EventChainIssue{{
			Source:    source,
			ChainPath: path,
			Index:     len(elems) - 1,
			Message:   fmt.Sprintf("expected_head mismatch: got %s, want %s", prevDigest, expectedHead),
		}}
	}

	return metas, nil
}

func parseAndVerifyEnvelope(raw json.RawMessage) (nexumEventEnvelope, string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nexumEventEnvelope{}, "", errors.New("envelope must be a JSON object")
	}
	if len(trimmed) > MaxEventEnvelopeBytes {
		return nexumEventEnvelope{}, "", fmt.Errorf("envelope exceeds %d bytes (%d)", MaxEventEnvelopeBytes, len(trimmed))
	}

	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &rawMap); err != nil {
		return nexumEventEnvelope{}, "", fmt.Errorf("malformed envelope: %w", err)
	}
	for k := range rawMap {
		switch k {
		case "schema", "author", "record", "signature":
		default:
			return nexumEventEnvelope{}, "", fmt.Errorf("unexpected envelope property %q", k)
		}
	}
	for _, req := range []string{"schema", "author", "record", "signature"} {
		if _, ok := rawMap[req]; !ok {
			return nexumEventEnvelope{}, "", fmt.Errorf("envelope missing required field %q", req)
		}
	}

	var schema string
	if err := decodeStrictString(rawMap["schema"], &schema); err != nil {
		return nexumEventEnvelope{}, "", fmt.Errorf("envelope schema: %w", err)
	}
	if schema != EventSchema {
		return nexumEventEnvelope{}, "", fmt.Errorf("unsupported event schema %q (expected %q)", schema, EventSchema)
	}

	author, err := parseStrictEventAuthor(rawMap["author"])
	if err != nil {
		return nexumEventEnvelope{}, "", err
	}
	rec, err := parseStrictEventRecord(rawMap["record"])
	if err != nil {
		return nexumEventEnvelope{}, "", err
	}

	var sigStr string
	if err := decodeStrictString(rawMap["signature"], &sigStr); err != nil {
		return nexumEventEnvelope{}, "", fmt.Errorf("envelope signature: %w", err)
	}
	sigBytes, err := base64.StdEncoding.Strict().DecodeString(sigStr)
	if err != nil {
		return nexumEventEnvelope{}, "", fmt.Errorf("invalid base64 signature: %w", err)
	}
	if len(sigBytes) != ed25519.SignatureSize {
		return nexumEventEnvelope{}, "", fmt.Errorf("invalid signature length %d (want %d)", len(sigBytes), ed25519.SignatureSize)
	}

	env := nexumEventEnvelope{
		Schema:    EventSchema,
		Author:    author,
		Record:    rec,
		Signature: sigBytes,
	}
	envBytes, err := json.Marshal(env)
	if err != nil {
		return nexumEventEnvelope{}, "", fmt.Errorf("marshal envelope: %w", err)
	}
	if len(envBytes) > MaxEventEnvelopeBytes {
		return nexumEventEnvelope{}, "", fmt.Errorf("envelope exceeds %d bytes (%d)", MaxEventEnvelopeBytes, len(envBytes))
	}

	recBytes, err := json.Marshal(rec)
	if err != nil {
		return nexumEventEnvelope{}, "", fmt.Errorf("marshal record: %w", err)
	}
	recSum := sha256.Sum256(recBytes)
	recHex := hex.EncodeToString(recSum[:])
	msg := []byte(EventSignaturePrefix + recHex)
	if !ed25519.Verify(author.Signing, msg, sigBytes) {
		return nexumEventEnvelope{}, "", errors.New("invalid Ed25519 event signature")
	}

	envSum := sha256.Sum256(envBytes)
	return env, hex.EncodeToString(envSum[:]), nil
}

func parseStrictEventAuthor(raw json.RawMessage) (farisPublic, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return farisPublic{}, errors.New("author must be a JSON object")
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &m); err != nil {
		return farisPublic{}, fmt.Errorf("invalid author: %w", err)
	}
	for k := range m {
		switch k {
		case "signing_key", "encryption_key":
		default:
			return farisPublic{}, fmt.Errorf("unexpected author property %q", k)
		}
	}
	rawSig, okSig := m["signing_key"]
	rawEnc, okEnc := m["encryption_key"]
	if !okSig || !okEnc {
		return farisPublic{}, errors.New("author missing signing_key or encryption_key")
	}
	var sigB64, encB64 string
	if err := decodeStrictString(rawSig, &sigB64); err != nil {
		return farisPublic{}, fmt.Errorf("author signing_key: %w", err)
	}
	if err := decodeStrictString(rawEnc, &encB64); err != nil {
		return farisPublic{}, fmt.Errorf("author encryption_key: %w", err)
	}
	sigKey, err := base64.StdEncoding.Strict().DecodeString(sigB64)
	if err != nil {
		return farisPublic{}, fmt.Errorf("author signing_key base64: %w", err)
	}
	encKey, err := base64.StdEncoding.Strict().DecodeString(encB64)
	if err != nil {
		return farisPublic{}, fmt.Errorf("author encryption_key base64: %w", err)
	}
	pub := farisPublic{Signing: sigKey, Encryption: encKey}
	if err := pub.validate(); err != nil {
		return farisPublic{}, fmt.Errorf("invalid author identity: %w", err)
	}
	return pub, nil
}

func parseStrictEventRecord(raw json.RawMessage) (nexumEventRecord, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nexumEventRecord{}, errors.New("record must be a JSON object")
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &m); err != nil {
		return nexumEventRecord{}, fmt.Errorf("invalid record: %w", err)
	}
	for k := range m {
		switch k {
		case "attrs", "metrics", "component", "kind", "action", "outcome",
			"codify_target", "subject_digest", "policy_digest", "prev_digest",
			"origin", "seq", "observed_at_unix_ms", "count":
		default:
			return nexumEventRecord{}, fmt.Errorf("unexpected record property %q", k)
		}
	}
	for _, req := range []string{"component", "kind", "action", "observed_at_unix_ms"} {
		if _, ok := m[req]; !ok {
			return nexumEventRecord{}, fmt.Errorf("record missing required field %q", req)
		}
	}

	var rec nexumEventRecord
	if err := decodeStrictString(m["component"], &rec.Component); err != nil || !isEventToken(rec.Component) {
		return nexumEventRecord{}, errors.New("invalid record component")
	}
	if err := decodeStrictString(m["kind"], &rec.Kind); err != nil || !isEventToken(rec.Kind) {
		return nexumEventRecord{}, errors.New("invalid record kind")
	}
	if err := decodeStrictString(m["action"], &rec.Action); err != nil || !isEventToken(rec.Action) {
		return nexumEventRecord{}, errors.New("invalid record action")
	}

	if v, ok := m["outcome"]; ok {
		if err := decodeStrictString(v, &rec.Outcome); err != nil || (rec.Outcome != "" && !isEventToken(rec.Outcome)) {
			return nexumEventRecord{}, errors.New("invalid record outcome")
		}
	}
	if v, ok := m["codify_target"]; ok {
		if err := decodeStrictString(v, &rec.CodifyTarget); err != nil || (rec.CodifyTarget != "" && !isEventToken(rec.CodifyTarget)) {
			return nexumEventRecord{}, errors.New("invalid record codify_target")
		}
	}
	if v, ok := m["origin"]; ok {
		if err := decodeStrictString(v, &rec.Origin); err != nil || (rec.Origin != "" && !isEventToken(rec.Origin)) {
			return nexumEventRecord{}, errors.New("invalid record origin")
		}
	}
	if v, ok := m["subject_digest"]; ok {
		if err := decodeStrictString(v, &rec.SubjectDigest); err != nil || (rec.SubjectDigest != "" && !isHex64(rec.SubjectDigest)) {
			return nexumEventRecord{}, errors.New("invalid record subject_digest")
		}
	}
	if v, ok := m["policy_digest"]; ok {
		if err := decodeStrictString(v, &rec.PolicyDigest); err != nil || (rec.PolicyDigest != "" && !isHex64(rec.PolicyDigest)) {
			return nexumEventRecord{}, errors.New("invalid record policy_digest")
		}
	}
	if v, ok := m["prev_digest"]; ok {
		if err := decodeStrictString(v, &rec.PrevDigest); err != nil {
			return nexumEventRecord{}, errors.New("invalid record prev_digest")
		}
		if rec.PrevDigest != "" && rec.PrevDigest != EventGenesisPrev && !isHex64(rec.PrevDigest) {
			return nexumEventRecord{}, errors.New("invalid record prev_digest")
		}
	}

	obsMs, err := decodeStrictInt64(m["observed_at_unix_ms"])
	if err != nil || obsMs < 0 {
		return nexumEventRecord{}, errors.New("record observed_at_unix_ms must be a non-negative integer")
	}
	rec.ObservedAtUnixMs = obsMs

	if v, ok := m["seq"]; ok {
		seq, err := decodeStrictUint64(v)
		if err != nil {
			return nexumEventRecord{}, errors.New("record seq must be a non-negative integer")
		}
		rec.Seq = seq
	}
	if v, ok := m["count"]; ok {
		cnt, err := decodeStrictInt64(v)
		if err != nil || cnt < 0 {
			return nexumEventRecord{}, errors.New("record count must be a non-negative integer")
		}
		rec.Count = cnt
	}

	if rawAttrs, ok := m["attrs"]; ok {
		trimmedAttrs := bytes.TrimSpace(rawAttrs)
		if string(trimmedAttrs) != "null" {
			if len(trimmedAttrs) == 0 || trimmedAttrs[0] != '{' {
				return nexumEventRecord{}, errors.New("record attrs must be an object")
			}
			var rawAttrMap map[string]json.RawMessage
			if err := json.Unmarshal(trimmedAttrs, &rawAttrMap); err != nil {
				return nexumEventRecord{}, fmt.Errorf("invalid record attrs: %w", err)
			}
			if len(rawAttrMap) > MaxEventAttrs {
				return nexumEventRecord{}, fmt.Errorf("record attrs count %d exceeds %d", len(rawAttrMap), MaxEventAttrs)
			}
			rec.Attrs = make(map[string]string, len(rawAttrMap))
			for k, rv := range rawAttrMap {
				if !isEventToken(k) {
					return nexumEventRecord{}, fmt.Errorf("invalid record attr key %q", k)
				}
				var val string
				if err := decodeStrictString(rv, &val); err != nil {
					return nexumEventRecord{}, fmt.Errorf("attr %q: %w", k, err)
				}
				if len(val) > MaxEventAttrValueLen {
					return nexumEventRecord{}, fmt.Errorf("attr %q length %d exceeds %d", k, len(val), MaxEventAttrValueLen)
				}
				if !utf8.ValidString(val) || strings.ContainsAny(val, "\x00\r\n") {
					return nexumEventRecord{}, fmt.Errorf("attr %q contains invalid characters", k)
				}
				rec.Attrs[k] = val
			}
		}
	}

	if rawMetrics, ok := m["metrics"]; ok {
		trimmedMetrics := bytes.TrimSpace(rawMetrics)
		if string(trimmedMetrics) != "null" {
			if len(trimmedMetrics) == 0 || trimmedMetrics[0] != '{' {
				return nexumEventRecord{}, errors.New("record metrics must be an object")
			}
			var rawMetricMap map[string]json.RawMessage
			if err := json.Unmarshal(trimmedMetrics, &rawMetricMap); err != nil {
				return nexumEventRecord{}, fmt.Errorf("invalid record metrics: %w", err)
			}
			if len(rawMetricMap) > MaxEventMetrics {
				return nexumEventRecord{}, fmt.Errorf("record metrics count %d exceeds %d", len(rawMetricMap), MaxEventMetrics)
			}
			rec.Metrics = make(map[string]int64, len(rawMetricMap))
			for k, rv := range rawMetricMap {
				if !isEventToken(k) {
					return nexumEventRecord{}, fmt.Errorf("invalid record metric key %q", k)
				}
				val, err := decodeStrictInt64(rv)
				if err != nil {
					return nexumEventRecord{}, fmt.Errorf("metric %q must be an integer: %w", k, err)
				}
				rec.Metrics[k] = val
			}
		}
	}

	return rec, nil
}

// --- helpers ---

func decodeRawArray(raw json.RawMessage) ([]json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, errors.New("expected JSON array")
	}
	var out []json.RawMessage
	if err := json.Unmarshal(trimmed, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func decodeNumberMap(raw json.RawMessage) (map[string]any, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, errors.New("expected JSON object")
	}
	var m map[string]any
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	if m == nil {
		return nil, errors.New("expected non-null JSON object")
	}
	return m, nil
}

func resolveOptionalHex64Pair(obj map[string]json.RawMessage, primary, alias string) (string, error) {
	var pVal, aVal string
	var hasP, hasA bool
	if raw, ok := obj[primary]; ok {
		if err := decodeStrictString(raw, &pVal); err != nil || !isHex64(pVal) {
			return "", fmt.Errorf("%s must be a 64-character lowercase hex digest", primary)
		}
		hasP = true
	}
	if raw, ok := obj[alias]; ok {
		if err := decodeStrictString(raw, &aVal); err != nil || !isHex64(aVal) {
			return "", fmt.Errorf("%s must be a 64-character lowercase hex digest", alias)
		}
		hasA = true
	}
	if hasP && hasA && pVal != aVal {
		return "", fmt.Errorf("conflicting %s and %s digests", primary, alias)
	}
	if hasP {
		return pVal, nil
	}
	return aVal, nil
}

func decodeStrictInt64(raw json.RawMessage) (int64, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] == '"' || bytes.Equal(trimmed, []byte("null")) {
		return 0, errors.New("must be a JSON integer")
	}
	if bytes.ContainsAny(trimmed, ".eE") {
		return 0, errors.New("must be an exact JSON integer")
	}
	v, err := strconv.ParseInt(string(trimmed), 10, 64)
	if err != nil {
		return 0, err
	}
	return v, nil
}

func decodeStrictUint64(raw json.RawMessage) (uint64, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] == '"' || trimmed[0] == '-' || bytes.Equal(trimmed, []byte("null")) {
		return 0, errors.New("must be a non-negative JSON integer")
	}
	if bytes.ContainsAny(trimmed, ".eE") {
		return 0, errors.New("must be an exact JSON integer")
	}
	v, err := strconv.ParseUint(string(trimmed), 10, 64)
	if err != nil {
		return 0, err
	}
	return v, nil
}

func isLowerAlnumByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
}

func isEventTokenByte(b byte) bool {
	return isLowerAlnumByte(b) || b == '_' || b == '.' || b == ':' || b == '/' || b == '-'
}

func isEventToken(s string) bool {
	if len(s) == 0 || len(s) > MaxEventTokenLen || !isLowerAlnumByte(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !isEventTokenByte(s[i]) {
			return false
		}
	}
	return true
}

func isHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		if !((b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')) {
			return false
		}
	}
	return true
}

// SortStrictValidationIssues orders issues deterministically for stable text/JSON reporting.
func (r *StrictValidationResult) Sort() {
	sort.Slice(r.EventChainIssues, func(i, j int) bool {
		a, b := r.EventChainIssues[i], r.EventChainIssues[j]
		if a.Source != b.Source {
			return a.Source < b.Source
		}
		if a.ChainPath != b.ChainPath {
			return a.ChainPath < b.ChainPath
		}
		return a.Index < b.Index
	})
	sort.Slice(r.ActionExpiryIssues, func(i, j int) bool {
		a, b := r.ActionExpiryIssues[i], r.ActionExpiryIssues[j]
		if a.Source != b.Source {
			return a.Source < b.Source
		}
		return a.ItemPath < b.ItemPath
	})
}
