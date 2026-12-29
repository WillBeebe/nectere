package export

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

var (
	validVerbs = map[string]bool{
		"reset":          true,
		"pointer_enter":  true,
		"pointer_leave":  true,
		"keyboard_focus": true,
		"keyboard_blur":  true,
		"observe":        true,
	}
	validTargets = map[string]bool{
		"none": true,
		"A":    true,
		"B":    true,
	}
	validOwners = map[string]bool{
		"none": true, "A": true, "B": true, "multi": true,
		"other": true, "missing": true, "unknown": true, "unsup": true,
	}
	validChains = map[string]bool{
		"none": true, "A": true, "B": true, "partial": true, "mixed": true,
		"other": true, "missing": true, "unknown": true, "unsup": true,
	}
	validFocuses = map[string]bool{
		"none": true, "A": true, "B": true,
		"other": true, "missing": true, "unknown": true, "unsup": true,
	}
)

// ParseIntent strictly parses and validates a design-intent/v1 JSON payload.
func ParseIntent(data []byte, opts ParseOptions) (Intent, error) {
	if len(data) == 0 {
		return Intent{}, errors.New("empty payload")
	}
	if len(data) > MaxPayloadBytes {
		return Intent{}, fmt.Errorf("payload size %d exceeds max %d bytes", len(data), MaxPayloadBytes)
	}
	if !utf8.Valid(data) {
		return Intent{}, errors.New("payload is not valid UTF-8")
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()

	root, err := readStrictObject(dec)
	if err != nil {
		return Intent{}, fmt.Errorf("invalid JSON: %w", err)
	}
	if tok, err := dec.Token(); err != io.EOF {
		if err != nil {
			return Intent{}, fmt.Errorf("trailing content error: %w", err)
		}
		return Intent{}, fmt.Errorf("unexpected trailing token %v", tok)
	}

	intent, err := decodeIntentObject(root)
	if err != nil {
		return Intent{}, err
	}
	if err := ValidateIntent(intent, opts); err != nil {
		return Intent{}, err
	}
	return intent, nil
}

// ParseIntentBatch parses multiple intents and rejects duplicate intent IDs across the batch.
func ParseIntentBatch(inputs [][]byte, opts ParseOptions) ([]Intent, error) {
	out := make([]Intent, 0, len(inputs))
	seen := make(map[string]int, len(inputs))
	for i, raw := range inputs {
		intent, err := ParseIntent(raw, opts)
		if err != nil {
			return nil, fmt.Errorf("batch item %d: %w", i, err)
		}
		if prev, dup := seen[intent.ID]; dup {
			return nil, fmt.Errorf("duplicate intent id %q at batch indices %d and %d", intent.ID, prev, i)
		}
		seen[intent.ID] = i
		out = append(out, intent)
	}
	return out, nil
}

// ValidateIntent checks structural, vocabulary, clock, and approval invariants.
func ValidateIntent(intent Intent, opts ParseOptions) error {
	if intent.Schema != SchemaVersion {
		return fmt.Errorf("schema must be %q, got %q", SchemaVersion, intent.Schema)
	}
	if !isSafeIdentifier(intent.ID) {
		return fmt.Errorf("invalid safe ASCII identifier id %q", intent.ID)
	}
	if intent.Revision < 1 {
		return fmt.Errorf("revision must be >= 1, got %d", intent.Revision)
	}
	if intent.Scene != SceneTwoDisjointChains {
		return fmt.Errorf("scene must be %q, got %q", SceneTwoDisjointChains, intent.Scene)
	}
	if intent.Clock != ClockVirtualMS {
		return fmt.Errorf("clock must be %q, got %q", ClockVirtualMS, intent.Clock)
	}
	if len(intent.Steps) < 1 || len(intent.Steps) > MaxSteps {
		return fmt.Errorf("steps count must be 1..%d, got %d", MaxSteps, len(intent.Steps))
	}

	var prevAt int32
	for i, st := range intent.Steps {
		if st.AtMs < 0 || st.AtMs > MaxAtMs {
			return fmt.Errorf("step %d: at_ms %d out of range [0..%d]", i, st.AtMs, MaxAtMs)
		}
		if i > 0 && st.AtMs < prevAt {
			return fmt.Errorf("step %d: at_ms %d is less than previous %d", i, st.AtMs, prevAt)
		}
		prevAt = st.AtMs

		if !validVerbs[st.Verb] {
			return fmt.Errorf("step %d: invalid verb %q", i, st.Verb)
		}
		if !validTargets[st.Target] {
			return fmt.Errorf("step %d: invalid target %q", i, st.Target)
		}
		switch st.Verb {
		case "reset", "observe":
			if st.Target != "none" {
				return fmt.Errorf("step %d: verb %q requires target \"none\", got %q", i, st.Verb, st.Target)
			}
		case "pointer_enter", "pointer_leave", "keyboard_focus", "keyboard_blur":
			if st.Target != "A" && st.Target != "B" {
				return fmt.Errorf("step %d: verb %q requires target \"A\" or \"B\", got %q", i, st.Verb, st.Target)
			}
		}

		if err := validateExpect(i, st.Expect); err != nil {
			return err
		}
	}

	return validateApproval(intent, opts)
}

func validateExpect(idx int, ex Expect) error {
	if len(ex.Owner) > 8 || !validOwners[ex.Owner] {
		return fmt.Errorf("step %d: invalid expect.owner %q", idx, ex.Owner)
	}
	if len(ex.Chain) > 8 || !validChains[ex.Chain] {
		return fmt.Errorf("step %d: invalid expect.chain %q", idx, ex.Chain)
	}
	if len(ex.Focus) > 8 || !validFocuses[ex.Focus] {
		return fmt.Errorf("step %d: invalid expect.focus %q", idx, ex.Focus)
	}
	if ex.Sheets < 0 {
		return fmt.Errorf("step %d: expect.sheets must be >= 0, got %d", idx, ex.Sheets)
	}
	return nil
}

func validateApproval(intent Intent, opts ParseOptions) error {
	if intent.ApprovalProof != nil {
		p := intent.ApprovalProof
		if p.Status != "" && p.Status != "approved" {
			return fmt.Errorf("approval.status must be \"approved\", got %q", p.Status)
		}
		if p.Fixture == "" || p.Fixture != intent.ID {
			return fmt.Errorf("approval.fixture %q does not match intent id %q", p.Fixture, intent.ID)
		}
		if p.Revision < 1 || p.Revision != intent.Revision {
			return fmt.Errorf("approval.revision %d does not match intent revision %d", p.Revision, intent.Revision)
		}
		want := CanonicalDigest(intent)
		if !strings.EqualFold(p.Digest, want) || len(p.Digest) != 64 {
			return fmt.Errorf("approval.digest %q does not match canonical digest %q", p.Digest, want)
		}
		return nil
	}

	switch intent.ApprovalMode {
	case "":
		return errors.New("approval is required")
	case ApprovalProposedFixture:
		if !opts.AllowProposedFixture {
			return errors.New("approval \"proposed_fixture\" is rejected in strict mode")
		}
		return nil
	case "approved":
		return errors.New("bare \"approved\" string is rejected; independent approval object binding digest, revision, and fixture is required")
	default:
		return fmt.Errorf("unsupported approval %q", intent.ApprovalMode)
	}
}

func isSafeIdentifier(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if i == 0 {
			if !isAlpha && c != '_' {
				return false
			}
			continue
		}
		if !isAlpha && !isDigit && c != '_' {
			return false
		}
	}
	return true
}

func decodeIntentObject(obj map[string]any) (Intent, error) {
	allowed := map[string]bool{
		"schema": true, "id": true, "revision": true, "approval": true,
		"scene": true, "clock": true, "steps": true,
	}
	for k := range obj {
		if !allowed[k] {
			return Intent{}, fmt.Errorf("unknown root field %q", k)
		}
	}
	for k := range allowed {
		if _, ok := obj[k]; !ok {
			return Intent{}, fmt.Errorf("missing required root field %q", k)
		}
	}

	schema, err := asString(obj["schema"], "schema")
	if err != nil {
		return Intent{}, err
	}
	id, err := asString(obj["id"], "id")
	if err != nil {
		return Intent{}, err
	}
	rev, err := asInt32(obj["revision"], "revision")
	if err != nil {
		return Intent{}, err
	}
	scene, err := asString(obj["scene"], "scene")
	if err != nil {
		return Intent{}, err
	}
	clock, err := asString(obj["clock"], "clock")
	if err != nil {
		return Intent{}, err
	}

	intent := Intent{
		Schema:   schema,
		ID:       id,
		Revision: rev,
		Scene:    scene,
		Clock:    clock,
	}

	switch av := obj["approval"].(type) {
	case string:
		intent.ApprovalMode = av
	case map[string]any:
		proof, err := decodeApprovalObject(av)
		if err != nil {
			return Intent{}, err
		}
		intent.ApprovalProof = proof
	case nil:
		return Intent{}, errors.New("field \"approval\" must not be null")
	default:
		return Intent{}, errors.New("field \"approval\" must be a string or approval object")
	}

	rawSteps, ok := obj["steps"].([]any)
	if !ok {
		return Intent{}, errors.New("field \"steps\" must be a JSON array")
	}
	steps := make([]Step, len(rawSteps))
	for i, item := range rawSteps {
		stepMap, ok := item.(map[string]any)
		if !ok {
			return Intent{}, fmt.Errorf("step %d must be a JSON object", i)
		}
		st, err := decodeStepObject(i, stepMap)
		if err != nil {
			return Intent{}, err
		}
		steps[i] = st
	}
	intent.Steps = steps
	return intent, nil
}

func decodeApprovalObject(obj map[string]any) (*ApprovalProof, error) {
	allowed := map[string]bool{
		"status": true, "digest": true, "revision": true, "fixture": true, "approver": true,
	}
	for k := range obj {
		if !allowed[k] {
			return nil, fmt.Errorf("unknown approval field %q", k)
		}
	}
	for _, req := range []string{"digest", "revision", "fixture"} {
		if _, ok := obj[req]; !ok {
			return nil, fmt.Errorf("missing required approval field %q", req)
		}
	}

	digest, err := asString(obj["digest"], "approval.digest")
	if err != nil {
		return nil, err
	}
	rev, err := asInt32(obj["revision"], "approval.revision")
	if err != nil {
		return nil, err
	}
	fixture, err := asString(obj["fixture"], "approval.fixture")
	if err != nil {
		return nil, err
	}
	proof := &ApprovalProof{
		Digest:   digest,
		Revision: rev,
		Fixture:  fixture,
	}
	if v, ok := obj["status"]; ok {
		s, err := asString(v, "approval.status")
		if err != nil {
			return nil, err
		}
		proof.Status = s
	}
	if v, ok := obj["approver"]; ok {
		a, err := asString(v, "approval.approver")
		if err != nil {
			return nil, err
		}
		if a == "" {
			return nil, errors.New("approval.approver must not be empty")
		}
		proof.Approver = a
	}
	return proof, nil
}

func decodeStepObject(idx int, obj map[string]any) (Step, error) {
	allowed := map[string]bool{"at_ms": true, "verb": true, "target": true, "expect": true}
	for k := range obj {
		if !allowed[k] {
			return Step{}, fmt.Errorf("step %d: unknown field %q", idx, k)
		}
	}
	for k := range allowed {
		if _, ok := obj[k]; !ok {
			return Step{}, fmt.Errorf("step %d: missing required field %q", idx, k)
		}
	}

	atMs, err := asInt32(obj["at_ms"], fmt.Sprintf("step %d at_ms", idx))
	if err != nil {
		return Step{}, err
	}
	verb, err := asString(obj["verb"], fmt.Sprintf("step %d verb", idx))
	if err != nil {
		return Step{}, err
	}
	target, err := asString(obj["target"], fmt.Sprintf("step %d target", idx))
	if err != nil {
		return Step{}, err
	}
	expMap, ok := obj["expect"].(map[string]any)
	if !ok {
		return Step{}, fmt.Errorf("step %d: field \"expect\" must be a JSON object", idx)
	}
	exp, err := decodeExpectObject(idx, expMap)
	if err != nil {
		return Step{}, err
	}
	return Step{AtMs: atMs, Verb: verb, Target: target, Expect: exp}, nil
}

func decodeExpectObject(idx int, obj map[string]any) (Expect, error) {
	allowed := map[string]bool{
		"owner": true, "chain": true, "focus": true,
		"sheets": true, "dimmed": true, "camera_moved": true,
	}
	for k := range obj {
		if !allowed[k] {
			return Expect{}, fmt.Errorf("step %d expect: unknown field %q", idx, k)
		}
	}
	for k := range allowed {
		if _, ok := obj[k]; !ok {
			return Expect{}, fmt.Errorf("step %d expect: missing required field %q", idx, k)
		}
	}

	owner, err := asString(obj["owner"], fmt.Sprintf("step %d expect.owner", idx))
	if err != nil {
		return Expect{}, err
	}
	chain, err := asString(obj["chain"], fmt.Sprintf("step %d expect.chain", idx))
	if err != nil {
		return Expect{}, err
	}
	focus, err := asString(obj["focus"], fmt.Sprintf("step %d expect.focus", idx))
	if err != nil {
		return Expect{}, err
	}
	sheets, err := asInt32(obj["sheets"], fmt.Sprintf("step %d expect.sheets", idx))
	if err != nil {
		return Expect{}, err
	}
	dimmed, err := asBool(obj["dimmed"], fmt.Sprintf("step %d expect.dimmed", idx))
	if err != nil {
		return Expect{}, err
	}
	cameraMoved, err := asBool(obj["camera_moved"], fmt.Sprintf("step %d expect.camera_moved", idx))
	if err != nil {
		return Expect{}, err
	}
	return Expect{
		Owner:       owner,
		Chain:       chain,
		Focus:       focus,
		Sheets:      sheets,
		Dimmed:      dimmed,
		CameraMoved: cameraMoved,
	}, nil
}

func asString(v any, field string) (string, error) {
	if v == nil {
		return "", fmt.Errorf("field %q must not be null", field)
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("field %q must be a string", field)
	}
	return s, nil
}

func asBool(v any, field string) (bool, error) {
	if v == nil {
		return false, fmt.Errorf("field %q must not be null", field)
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("field %q must be a boolean", field)
	}
	return b, nil
}

func asInt32(v any, field string) (int32, error) {
	if v == nil {
		return 0, fmt.Errorf("field %q must not be null", field)
	}
	num, ok := v.(json.Number)
	if !ok {
		return 0, fmt.Errorf("field %q must be an integer", field)
	}
	s := num.String()
	if strings.ContainsAny(s, ".eE") {
		return 0, fmt.Errorf("field %q must be an exact integer without fraction or exponent, got %q", field, s)
	}
	val, err := strconv.ParseInt(s, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("field %q invalid int32 %q: %w", field, s, err)
	}
	return int32(val), nil
}

// readStrictObject reads a JSON object from dec while rejecting duplicate keys.
func readStrictObject(dec *json.Decoder) (map[string]any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, fmt.Errorf("expected '{', got %v", tok)
	}
	return readStrictObjectBody(dec)
}

func readStrictValue(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := tok.(json.Delim); ok {
		switch delim {
		case '{':
			return readStrictObjectBody(dec)
		case '[':
			return readStrictArrayBody(dec)
		default:
			return nil, fmt.Errorf("unexpected delimiter %q", delim)
		}
	}
	return tok, nil
}

func readStrictObjectBody(dec *json.Decoder) (map[string]any, error) {
	m := make(map[string]any)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, fmt.Errorf("expected object key string, got %v", keyTok)
		}
		if _, exists := m[key]; exists {
			return nil, fmt.Errorf("duplicate JSON key %q", key)
		}
		val, err := readStrictValue(dec)
		if err != nil {
			return nil, err
		}
		m[key] = val
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return nil, fmt.Errorf("expected '}', got %v", endTok)
	}
	return m, nil
}

func readStrictArrayBody(dec *json.Decoder) ([]any, error) {
	var arr []any
	for dec.More() {
		val, err := readStrictValue(dec)
		if err != nil {
			return nil, err
		}
		arr = append(arr, val)
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != ']' {
		return nil, fmt.Errorf("expected ']', got %v", endTok)
	}
	if arr == nil {
		arr = []any{}
	}
	return arr, nil
}
