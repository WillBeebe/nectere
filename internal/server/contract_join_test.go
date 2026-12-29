package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/uicontract/export"
	"github.com/WillBeebe/nectere/v2/internal/uicontract/hoverfixture"
	"github.com/WillBeebe/nectere/v2/internal/uicontract/mockprobe"
)

const (
	joinTraceSchema    = "design-trace/v1"
	joinClockVirtualMs = "virtual-ms"
	joinManifestSchema = "ui-contract-pilot-manifest/v1"
)

type joinWireAction struct {
	AtMs   int32  `json:"at_ms"`
	Verb   string `json:"verb"`
	Target string `json:"target"`
}

type joinCapabilities struct {
	Mode        string   `json:"mode"`
	Dimmed      string   `json:"dimmed"`
	CameraMoved string   `json:"camera_moved"`
	Chain       string   `json:"chain"`
	Geometry    string   `json:"geometry"`
	Notes       []string `json:"notes"`
}

type joinObservation struct {
	Owner       *string `json:"owner"`
	Chain       *string `json:"chain"`
	Focus       *string `json:"focus"`
	Sheets      *int32  `json:"sheets"`
	Dimmed      *bool   `json:"dimmed"`
	CameraMoved *bool   `json:"camera_moved"`
}

type joinFrame struct {
	Seq         int             `json:"seq"`
	AtMs        int32           `json:"at_ms"`
	Detail      string          `json:"detail,omitempty"`
	Observation joinObservation `json:"observation"`
}

type joinTrace struct {
	Schema       string           `json:"schema"`
	Surface      string           `json:"surface"`
	Clock        string           `json:"clock"`
	Capabilities joinCapabilities `json:"capabilities"`
	Frames       []joinFrame      `json:"frames"`
}

type Divergence struct {
	Case     string `json:"case"`
	Surface  string `json:"surface"`
	Seq      int    `json:"seq"`
	Field    string `json:"field"`
	Expected string `json:"expected"`
	Observed string `json:"observed"`
}

type SurfaceResult struct {
	Case            string           `json:"case"`
	Surface         string           `json:"surface"`
	Status          string           `json:"status"`
	Conformance     bool             `json:"conformance"`
	StructuralOnly  bool             `json:"structural_only"`
	Capabilities    joinCapabilities `json:"capabilities"`
	FrameCount      int              `json:"frame_count"`
	FirstDivergence *Divergence      `json:"first_divergence,omitempty"`
	Notes           []string         `json:"notes"`
}

type ContractPin struct {
	ID                 string `json:"id"`
	Revision           int32  `json:"revision"`
	Approval           string `json:"approval"`
	ProductionApproved bool   `json:"production_approved"`
	CanonicalDigest    string `json:"canonical_digest"`
	IntentSHA256       string `json:"intent_sha256"`
	FariSHA256         string `json:"fari_sha256"`
	SpecSHA256         string `json:"spec_sha256"`
	GoLibSHA256        string `json:"go_lib_sha256"`
}

type CompilerPin struct {
	FaricConfigured bool              `json:"faric_configured"`
	FaricSHA256     *string           `json:"faric_sha256"`
	Targets         map[string]string `json:"targets"`
}

type MockPin struct {
	Configured bool    `json:"configured"`
	Source     string  `json:"source"`
	SHA256     *string `json:"sha256"`
}

type AdaptersPin struct {
	MockprobeReplaySHA256   string `json:"mockprobe_replay_sha256"`
	MockprobeValidateSHA256 string `json:"mockprobe_validate_sha256"`
	ProductProbeSHA256      string `json:"product_probe_sha256"`
	JoinTestSHA256          string `json:"join_test_sha256"`
}

type EnvironmentPin struct {
	GoVersion        string  `json:"go_version"`
	GOOS             string  `json:"goos"`
	GOARCH           string  `json:"goarch"`
	ChromeConfigured bool    `json:"chrome_configured"`
	ChromeVersion    *string `json:"chrome_version"`
}

type PilotManifest struct {
	Schema           string            `json:"schema"`
	TimestampUTC     string            `json:"timestamp_utc"`
	SourceRevision   string            `json:"source_revision"`
	SourceTree       string            `json:"source_tree"`
	BaseSnapshotNote string            `json:"base_snapshot_note"`
	Contract         ContractPin       `json:"contract"`
	Compiler         CompilerPin       `json:"compiler"`
	Mock             MockPin           `json:"mock"`
	Fixtures         map[string]string `json:"fixtures"`
	Adapters         AdaptersPin       `json:"adapters"`
	Environment      EnvironmentPin    `json:"environment"`
	Results          []SurfaceResult   `json:"results"`
}

// decodeDesignTraceStrict strictly parses and validates a design-trace/v1 payload,
// rejecting duplicate keys at every nesting level, unknown/missing fields, trailing
// tokens, non-integer numeric fields, wrong schema/clock/surface, and frame mismatches.
func decodeDesignTraceStrict(raw []byte, expectedSurface string, actions []joinWireAction) (joinTrace, error) {
	if len(raw) == 0 {
		return joinTrace{}, errors.New("trace payload is empty")
	}
	if !utf8.Valid(raw) {
		return joinTrace{}, errors.New("trace payload is not valid UTF-8")
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	root, err := readJoinStrictObject(dec)
	if err != nil {
		return joinTrace{}, fmt.Errorf("trace JSON invalid: %w", err)
	}
	if tok, err := dec.Token(); err != io.EOF {
		if err != nil {
			return joinTrace{}, fmt.Errorf("trace trailing content error: %w", err)
		}
		return joinTrace{}, fmt.Errorf("unexpected trailing token after trace: %v", tok)
	}

	reqRoot := map[string]bool{
		"schema": true, "surface": true, "clock": true, "capabilities": true, "frames": true,
	}
	if err := checkExactObjectKeys(root, reqRoot, nil, "trace"); err != nil {
		return joinTrace{}, err
	}

	schema, err := joinAsString(root["schema"], "trace.schema")
	if err != nil {
		return joinTrace{}, err
	}
	if schema != joinTraceSchema {
		return joinTrace{}, fmt.Errorf("trace.schema=%q, want %q", schema, joinTraceSchema)
	}

	surface, err := joinAsString(root["surface"], "trace.surface")
	if err != nil {
		return joinTrace{}, err
	}
	if surface != "mock-dom" && surface != "product-svg" {
		return joinTrace{}, fmt.Errorf("trace.surface=%q unsupported", surface)
	}
	if expectedSurface != "" && surface != expectedSurface {
		return joinTrace{}, fmt.Errorf("trace.surface=%q, want %q", surface, expectedSurface)
	}

	clock, err := joinAsString(root["clock"], "trace.clock")
	if err != nil {
		return joinTrace{}, err
	}
	if clock != joinClockVirtualMs {
		return joinTrace{}, fmt.Errorf("trace.clock=%q, want %q", clock, joinClockVirtualMs)
	}

	capObj, ok := root["capabilities"].(map[string]any)
	if !ok {
		return joinTrace{}, errors.New("trace.capabilities must be a JSON object")
	}
	caps, err := decodeJoinCapabilities(capObj)
	if err != nil {
		return joinTrace{}, err
	}

	rawFrames, ok := root["frames"].([]any)
	if !ok {
		return joinTrace{}, errors.New("trace.frames must be a JSON array")
	}
	if len(rawFrames) != len(actions) {
		return joinTrace{}, fmt.Errorf("trace.frames len=%d, want %d", len(rawFrames), len(actions))
	}

	frames := make([]joinFrame, len(rawFrames))
	for i, item := range rawFrames {
		fm, ok := item.(map[string]any)
		if !ok {
			return joinTrace{}, fmt.Errorf("trace.frames[%d] must be a JSON object", i)
		}
		f, err := decodeJoinFrame(i, fm, actions[i].AtMs)
		if err != nil {
			return joinTrace{}, err
		}
		frames[i] = f
	}

	return joinTrace{
		Schema:       schema,
		Surface:      surface,
		Clock:        clock,
		Capabilities: caps,
		Frames:       frames,
	}, nil
}

func decodeJoinCapabilities(obj map[string]any) (joinCapabilities, error) {
	req := map[string]bool{
		"mode": true, "dimmed": true, "camera_moved": true,
		"chain": true, "geometry": true, "notes": true,
	}
	if err := checkExactObjectKeys(obj, req, nil, "trace.capabilities"); err != nil {
		return joinCapabilities{}, err
	}
	mode, err := joinAsString(obj["mode"], "capabilities.mode")
	if err != nil {
		return joinCapabilities{}, err
	}
	if mode != "real-browser" && mode != "dom-shim" {
		return joinCapabilities{}, fmt.Errorf("capabilities.mode=%q unsupported", mode)
	}
	dimmed, err := joinAsString(obj["dimmed"], "capabilities.dimmed")
	if err != nil {
		return joinCapabilities{}, err
	}
	if dimmed != "computed-css" && dimmed != "structural-class" && dimmed != "unsupported" {
		return joinCapabilities{}, fmt.Errorf("capabilities.dimmed=%q unsupported", dimmed)
	}
	cam, err := joinAsString(obj["camera_moved"], "capabilities.camera_moved")
	if err != nil {
		return joinCapabilities{}, err
	}
	if cam != "transform-or-scroll" && cam != "structural-attr" && cam != "unsupported" {
		return joinCapabilities{}, fmt.Errorf("capabilities.camera_moved=%q unsupported", cam)
	}
	chain, err := joinAsString(obj["chain"], "capabilities.chain")
	if err != nil {
		return joinCapabilities{}, err
	}
	if chain != "rendered-edges" && chain != "unsupported" {
		return joinCapabilities{}, fmt.Errorf("capabilities.chain=%q unsupported", chain)
	}
	geom, err := joinAsString(obj["geometry"], "capabilities.geometry")
	if err != nil {
		return joinCapabilities{}, err
	}
	if geom != "real-browser" && geom != "unsupported" {
		return joinCapabilities{}, fmt.Errorf("capabilities.geometry=%q unsupported", geom)
	}
	if obj["notes"] == nil {
		return joinCapabilities{}, errors.New("capabilities.notes must be an array, not null")
	}
	rawNotes, ok := obj["notes"].([]any)
	if !ok {
		return joinCapabilities{}, errors.New("capabilities.notes must be an array")
	}
	notes := make([]string, len(rawNotes))
	for i, n := range rawNotes {
		s, err := joinAsString(n, fmt.Sprintf("capabilities.notes[%d]", i))
		if err != nil {
			return joinCapabilities{}, err
		}
		notes[i] = s
	}
	return joinCapabilities{
		Mode:        mode,
		Dimmed:      dimmed,
		CameraMoved: cam,
		Chain:       chain,
		Geometry:    geom,
		Notes:       notes,
	}, nil
}

func decodeJoinFrame(idx int, obj map[string]any, wantAtMs int32) (joinFrame, error) {
	req := map[string]bool{"seq": true, "at_ms": true, "observation": true}
	opt := map[string]bool{"detail": true}
	if err := checkExactObjectKeys(obj, req, opt, fmt.Sprintf("trace.frames[%d]", idx)); err != nil {
		return joinFrame{}, err
	}

	seq64, err := joinAsExactInt(obj["seq"], fmt.Sprintf("frames[%d].seq", idx))
	if err != nil {
		return joinFrame{}, err
	}
	if seq64 != int64(idx) {
		return joinFrame{}, fmt.Errorf("frames[%d].seq=%d, want %d", idx, seq64, idx)
	}

	at64, err := joinAsExactInt(obj["at_ms"], fmt.Sprintf("frames[%d].at_ms", idx))
	if err != nil {
		return joinFrame{}, err
	}
	if at64 != int64(wantAtMs) {
		return joinFrame{}, fmt.Errorf("frames[%d].at_ms=%d, want %d", idx, at64, wantAtMs)
	}

	var detail string
	if rawDetail, ok := obj["detail"]; ok {
		detail, err = joinAsString(rawDetail, fmt.Sprintf("frames[%d].detail", idx))
		if err != nil {
			return joinFrame{}, err
		}
	}

	obsObj, ok := obj["observation"].(map[string]any)
	if !ok {
		return joinFrame{}, fmt.Errorf("frames[%d].observation must be a JSON object", idx)
	}
	obs, err := decodeJoinObservation(idx, obsObj)
	if err != nil {
		return joinFrame{}, err
	}

	return joinFrame{
		Seq:         idx,
		AtMs:        wantAtMs,
		Detail:      detail,
		Observation: obs,
	}, nil
}

func decodeJoinObservation(idx int, obj map[string]any) (joinObservation, error) {
	req := map[string]bool{
		"owner": true, "chain": true, "focus": true,
		"sheets": true, "dimmed": true, "camera_moved": true,
	}
	if err := checkExactObjectKeys(obj, req, nil, fmt.Sprintf("frames[%d].observation", idx)); err != nil {
		return joinObservation{}, err
	}

	var obs joinObservation
	if v := obj["owner"]; v != nil {
		s, err := joinAsString(v, fmt.Sprintf("frames[%d].observation.owner", idx))
		if err != nil {
			return joinObservation{}, err
		}
		obs.Owner = &s
	}
	if v := obj["chain"]; v != nil {
		s, err := joinAsString(v, fmt.Sprintf("frames[%d].observation.chain", idx))
		if err != nil {
			return joinObservation{}, err
		}
		obs.Chain = &s
	}
	if v := obj["focus"]; v != nil {
		s, err := joinAsString(v, fmt.Sprintf("frames[%d].observation.focus", idx))
		if err != nil {
			return joinObservation{}, err
		}
		obs.Focus = &s
	}
	if v := obj["sheets"]; v != nil {
		n, err := joinAsExactInt(v, fmt.Sprintf("frames[%d].observation.sheets", idx))
		if err != nil {
			return joinObservation{}, err
		}
		if n < 0 || n > int64(int32(^uint32(0)>>1)) {
			return joinObservation{}, fmt.Errorf("frames[%d].observation.sheets=%d out of range", idx, n)
		}
		n32 := int32(n)
		obs.Sheets = &n32
	}
	if v := obj["dimmed"]; v != nil {
		b, ok := v.(bool)
		if !ok {
			return joinObservation{}, fmt.Errorf("frames[%d].observation.dimmed must be boolean or null", idx)
		}
		obs.Dimmed = &b
	}
	if v := obj["camera_moved"]; v != nil {
		b, ok := v.(bool)
		if !ok {
			return joinObservation{}, fmt.Errorf("frames[%d].observation.camera_moved must be boolean or null", idx)
		}
		obs.CameraMoved = &b
	}
	return obs, nil
}

func checkExactObjectKeys(obj map[string]any, req, opt map[string]bool, path string) error {
	for k := range obj {
		if !req[k] && (opt == nil || !opt[k]) {
			return fmt.Errorf("%s: unknown field %q", path, k)
		}
	}
	for k := range req {
		if _, ok := obj[k]; !ok {
			return fmt.Errorf("%s: missing required field %q", path, k)
		}
	}
	return nil
}

func joinAsString(v any, field string) (string, error) {
	if v == nil {
		return "", fmt.Errorf("%s must not be null", field)
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("%s must be a string", field)
	}
	return s, nil
}

func joinAsExactInt(v any, field string) (int64, error) {
	if v == nil {
		return 0, fmt.Errorf("%s must not be null", field)
	}
	num, ok := v.(json.Number)
	if !ok {
		return 0, fmt.Errorf("%s must be a JSON integer", field)
	}
	s := num.String()
	if strings.ContainsAny(s, ".eE+") {
		return 0, fmt.Errorf("%s=%q must be a plain integer without fraction or exponent", field, s)
	}
	val, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s invalid integer %q: %w", field, s, err)
	}
	return val, nil
}

func readJoinStrictObject(dec *json.Decoder) (map[string]any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, fmt.Errorf("expected '{', got %v", tok)
	}
	return readJoinStrictObjectBody(dec)
}

func readJoinStrictValue(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := tok.(json.Delim); ok {
		switch delim {
		case '{':
			return readJoinStrictObjectBody(dec)
		case '[':
			return readJoinStrictArrayBody(dec)
		default:
			return nil, fmt.Errorf("unexpected delimiter %q", delim)
		}
	}
	return tok, nil
}

func readJoinStrictObjectBody(dec *json.Decoder) (map[string]any, error) {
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
		val, err := readJoinStrictValue(dec)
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

func readJoinStrictArrayBody(dec *json.Decoder) ([]any, error) {
	var arr []any
	for dec.More() {
		val, err := readJoinStrictValue(dec)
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

func hasUnsupportedCapability(caps joinCapabilities) bool {
	return caps.Chain == "unsupported" ||
		caps.Dimmed == "unsupported" ||
		caps.CameraMoved == "unsupported"
}

func isStructuralSurface(caps joinCapabilities) bool {
	return caps.Mode == "dom-shim" ||
		caps.Geometry == "unsupported" ||
		caps.Dimmed != "computed-css" ||
		caps.CameraMoved != "transform-or-scroll" ||
		caps.Chain != "rendered-edges"
}

func firstExpectDivergence(caseName, surface string, seq int, exp export.Expect, obs joinObservation) *Divergence {
	if obs.Owner == nil {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "owner", Expected: exp.Owner, Observed: "null"}
	}
	if *obs.Owner != exp.Owner {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "owner", Expected: exp.Owner, Observed: *obs.Owner}
	}
	if obs.Chain == nil {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "chain", Expected: exp.Chain, Observed: "null"}
	}
	if *obs.Chain != exp.Chain {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "chain", Expected: exp.Chain, Observed: *obs.Chain}
	}
	if obs.Focus == nil {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "focus", Expected: exp.Focus, Observed: "null"}
	}
	if *obs.Focus != exp.Focus {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "focus", Expected: exp.Focus, Observed: *obs.Focus}
	}
	if obs.Sheets == nil {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "sheets", Expected: strconv.FormatInt(int64(exp.Sheets), 10), Observed: "null"}
	}
	if *obs.Sheets != exp.Sheets {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "sheets", Expected: strconv.FormatInt(int64(exp.Sheets), 10), Observed: strconv.FormatInt(int64(*obs.Sheets), 10)}
	}
	if obs.Dimmed == nil {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "dimmed", Expected: strconv.FormatBool(exp.Dimmed), Observed: "null"}
	}
	if *obs.Dimmed != exp.Dimmed {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "dimmed", Expected: strconv.FormatBool(exp.Dimmed), Observed: strconv.FormatBool(*obs.Dimmed)}
	}
	if obs.CameraMoved == nil {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "camera_moved", Expected: strconv.FormatBool(exp.CameraMoved), Observed: "null"}
	}
	if *obs.CameraMoved != exp.CameraMoved {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "camera_moved", Expected: strconv.FormatBool(exp.CameraMoved), Observed: strconv.FormatBool(*obs.CameraMoved)}
	}
	return nil
}

func firstNilObservationField(caseName, surface string, seq int, exp export.Expect, obs joinObservation) *Divergence {
	if obs.Owner == nil {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "owner", Expected: exp.Owner, Observed: "null"}
	}
	if obs.Chain == nil {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "chain", Expected: exp.Chain, Observed: "null"}
	}
	if obs.Focus == nil {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "focus", Expected: exp.Focus, Observed: "null"}
	}
	if obs.Sheets == nil {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "sheets", Expected: strconv.FormatInt(int64(exp.Sheets), 10), Observed: "null"}
	}
	if obs.Dimmed == nil {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "dimmed", Expected: strconv.FormatBool(exp.Dimmed), Observed: "null"}
	}
	if obs.CameraMoved == nil {
		return &Divergence{Case: caseName, Surface: surface, Seq: seq, Field: "camera_moved", Expected: strconv.FormatBool(exp.CameraMoved), Observed: "null"}
	}
	return nil
}

type oracleAcceptsFn func(idx int32, obs hoverfixture.Observation) (bool, error)

func expectAcceptsFromSteps(steps []export.Step) oracleAcceptsFn {
	return func(idx int32, obs hoverfixture.Observation) (bool, error) {
		if idx < 0 || int(idx) >= len(steps) {
			return false, nil
		}
		ex := steps[idx].Expect
		ok := obs.Owner == ex.Owner &&
			obs.Chain == ex.Chain &&
			obs.Focus == ex.Focus &&
			obs.Sheets == ex.Sheets &&
			obs.Dimmed == ex.Dimmed &&
			obs.CameraMoved == ex.CameraMoved
		return ok, nil
	}
}

func evaluateTraceAgainstOracle(
	caseName, surfaceName string,
	trace joinTrace,
	steps []export.Step,
	acceptsFn oracleAcceptsFn,
	extraNotes []string,
) (SurfaceResult, error) {
	structuralOnly := isStructuralSurface(trace.Capabilities)
	notes := make([]string, 0, len(trace.Capabilities.Notes)+len(extraNotes))
	notes = append(notes, trace.Capabilities.Notes...)
	notes = append(notes, extraNotes...)

	res := SurfaceResult{
		Case:           caseName,
		Surface:        surfaceName,
		Status:         "pass",
		Conformance:    !structuralOnly,
		StructuralOnly: structuralOnly,
		Capabilities:   trace.Capabilities,
		FrameCount:     len(trace.Frames),
		Notes:          notes,
	}

	// Unsupported required capabilities (e.g. chain=unsupported) classify the surface as unsupported.
	if hasUnsupportedCapability(trace.Capabilities) {
		res.Status = "unsupported"
		res.Conformance = false
		field := "chain"
		if trace.Capabilities.Chain != "unsupported" {
			if trace.Capabilities.Dimmed == "unsupported" {
				field = "dimmed"
			} else {
				field = "camera_moved"
			}
		}
		res.FirstDivergence = &Divergence{
			Case:     caseName,
			Surface:  surfaceName,
			Seq:      0,
			Field:    field,
			Expected: "supported",
			Observed: "unsupported",
		}
		return res, nil
	}

	// Null observation fields always classify the surface as unsupported (never pass or false).
	for i, f := range trace.Frames {
		if div := firstNilObservationField(caseName, surfaceName, i, steps[i].Expect, f.Observation); div != nil {
			res.Status = "unsupported"
			res.Conformance = false
			res.FirstDivergence = div
			return res, nil
		}
	}

	for i, f := range trace.Frames {
		o := f.Observation
		hfObs := hoverfixture.Observation{
			Owner:       *o.Owner,
			Chain:       *o.Chain,
			Focus:       *o.Focus,
			Sheets:      *o.Sheets,
			Dimmed:      *o.Dimmed,
			CameraMoved: *o.CameraMoved,
		}
		ok, err := acceptsFn(int32(i), hfObs)
		if err != nil {
			return SurfaceResult{}, fmt.Errorf("%s/%s frame %d TryAccepts error: %w", caseName, surfaceName, i, err)
		}
		div := firstExpectDivergence(caseName, surfaceName, i, steps[i].Expect, o)
		expMatch := (div == nil)
		if ok != expMatch {
			return SurfaceResult{}, fmt.Errorf("oracle disagreement at %s/%s seq %d: TryAccepts=%v vs intent.Expect=%v (div=%+v)",
				caseName, surfaceName, i, ok, expMatch, div)
		}
		if !ok {
			res.Status = "mismatch"
			res.Conformance = false
			res.FirstDivergence = div
			return res, nil
		}
	}

	return res, nil
}

func verifyManifestPins(a, b PilotManifest) error {
	if err := validateManifestSurfaceInvariants(a); err != nil {
		return fmt.Errorf("manifest a invariant: %w", err)
	}
	if err := validateManifestSurfaceInvariants(b); err != nil {
		return fmt.Errorf("manifest b invariant: %w", err)
	}
	if a.Schema != b.Schema {
		return fmt.Errorf("schema pin changed: %q -> %q", a.Schema, b.Schema)
	}
	if a.SourceRevision != b.SourceRevision || a.SourceTree != b.SourceTree {
		return fmt.Errorf("source pin changed: (%s/%s) -> (%s/%s)", a.SourceRevision, a.SourceTree, b.SourceRevision, b.SourceTree)
	}
	if a.BaseSnapshotNote != b.BaseSnapshotNote {
		return fmt.Errorf("base_snapshot_note pin changed: %q -> %q", a.BaseSnapshotNote, b.BaseSnapshotNote)
	}
	if a.Contract != b.Contract {
		return fmt.Errorf("contract pin changed: %+v -> %+v", a.Contract, b.Contract)
	}
	if a.Compiler.FaricConfigured != b.Compiler.FaricConfigured || ptrStringDiff(a.Compiler.FaricSHA256, b.Compiler.FaricSHA256) {
		return errors.New("compiler pin changed")
	}
	if len(a.Compiler.Targets) != len(b.Compiler.Targets) {
		return errors.New("compiler target count changed")
	}
	for k, va := range a.Compiler.Targets {
		if vb, ok := b.Compiler.Targets[k]; !ok || va != vb {
			return fmt.Errorf("compiler target %q changed: %q -> %q", k, va, vb)
		}
	}
	if a.Mock.Configured != b.Mock.Configured || a.Mock.Source != b.Mock.Source || ptrStringDiff(a.Mock.SHA256, b.Mock.SHA256) {
		return errors.New("mock pin changed")
	}
	if len(a.Fixtures) != len(b.Fixtures) {
		return errors.New("fixture pin count changed")
	}
	for k, va := range a.Fixtures {
		if vb, ok := b.Fixtures[k]; !ok || va != vb {
			return fmt.Errorf("fixture pin %q changed: %q -> %q", k, va, vb)
		}
	}
	if a.Adapters != b.Adapters {
		return fmt.Errorf("adapter pin changed: %+v -> %+v", a.Adapters, b.Adapters)
	}
	if a.Environment.GoVersion != b.Environment.GoVersion ||
		a.Environment.GOOS != b.Environment.GOOS ||
		a.Environment.GOARCH != b.Environment.GOARCH ||
		a.Environment.ChromeConfigured != b.Environment.ChromeConfigured ||
		ptrStringDiff(a.Environment.ChromeVersion, b.Environment.ChromeVersion) {
		return errors.New("environment/chrome pin changed")
	}
	return nil
}

type manifestResultKey struct {
	Case    string
	Surface string
}

var requiredPilotResultKeys = []manifestResultKey{
	{"primary", "product-svg"},
	{"primary", "mock-dom-synthetic-controlled"},
	{"primary", "mock-dom-synthetic-faithful"},
	{"primary", "mock-dom-negative"},
	{"primary", "mock-dom-historical"},
	{"opposite_ordering", "product-svg"},
	{"opposite_ordering", "mock-dom-synthetic-controlled"},
	{"opposite_ordering", "mock-dom-synthetic-faithful"},
}

func validateExecutedCapabilities(caps joinCapabilities) error {
	if caps.Mode != "real-browser" && caps.Mode != "dom-shim" {
		return fmt.Errorf("invalid mode %q", caps.Mode)
	}
	if caps.Dimmed != "computed-css" && caps.Dimmed != "structural-class" && caps.Dimmed != "unsupported" {
		return fmt.Errorf("invalid dimmed %q", caps.Dimmed)
	}
	if caps.CameraMoved != "transform-or-scroll" && caps.CameraMoved != "structural-attr" && caps.CameraMoved != "unsupported" {
		return fmt.Errorf("invalid camera_moved %q", caps.CameraMoved)
	}
	if caps.Chain != "rendered-edges" && caps.Chain != "unsupported" {
		return fmt.Errorf("invalid chain %q", caps.Chain)
	}
	if caps.Geometry != "real-browser" && caps.Geometry != "unsupported" {
		return fmt.Errorf("invalid geometry %q", caps.Geometry)
	}
	return nil
}

func validateManifestSurfaceInvariants(m PilotManifest) error {
	wantFrames32, err := hoverfixture.TryActionCount()
	if err != nil {
		return fmt.Errorf("TryActionCount: %w", err)
	}
	wantFrames := int(wantFrames32)

	if m.Contract.ProductionApproved && m.Contract.Approval != "approved" {
		return fmt.Errorf("contract with approval=%q cannot set production_approved=true", m.Contract.Approval)
	}
	if m.Environment.ChromeConfigured {
		if m.Environment.ChromeVersion == nil || strings.TrimSpace(*m.Environment.ChromeVersion) == "" {
			return errors.New("environment.chrome_configured=true requires non-empty chrome_version")
		}
	}
	if m.Compiler.FaricConfigured {
		if m.Compiler.FaricSHA256 == nil || strings.TrimSpace(*m.Compiler.FaricSHA256) == "" {
			return errors.New("compiler.faric_configured=true requires non-empty faric_sha256")
		}
		for _, tgt := range []string{"eval", "go", "js"} {
			if st := m.Compiler.Targets[tgt]; st == "" || st == "not_run" {
				return fmt.Errorf("compiler.faric_configured=true requires executed target %q, got %q", tgt, st)
			}
		}
	} else {
		for tgt, st := range m.Compiler.Targets {
			if st == "pass" {
				return fmt.Errorf("compiler target %q cannot be pass when faric_configured=false", tgt)
			}
		}
	}
	if m.Mock.Configured {
		if m.Mock.Source != "env:NECTERE_CONTRACT_MOCK" || m.Mock.SHA256 == nil || strings.TrimSpace(*m.Mock.SHA256) == "" {
			return errors.New("mock.configured=true requires source=env:NECTERE_CONTRACT_MOCK and non-empty sha256")
		}
	} else {
		if m.Mock.Source != "none" || m.Mock.SHA256 != nil {
			return errors.New("mock.configured=false requires source=none and nil sha256")
		}
	}

	requiredSet := make(map[manifestResultKey]bool, len(requiredPilotResultKeys))
	for _, k := range requiredPilotResultKeys {
		requiredSet[k] = true
	}
	seen := make(map[manifestResultKey]bool, len(m.Results))

	for i, r := range m.Results {
		key := manifestResultKey{Case: r.Case, Surface: r.Surface}
		if !requiredSet[key] {
			return fmt.Errorf("result[%d] unexpected (%s/%s)", i, r.Case, r.Surface)
		}
		if seen[key] {
			return fmt.Errorf("result[%d] duplicate (%s/%s)", i, r.Case, r.Surface)
		}
		seen[key] = true

		switch r.Status {
		case "pass", "mismatch", "unsupported", "infra_error", "not_run":
		default:
			return fmt.Errorf("result[%d] (%s/%s) invalid status %q", i, r.Case, r.Surface, r.Status)
		}

		isBrowserSurface := strings.HasPrefix(r.Surface, "mock-dom")
		isHistorical := r.Case == "primary" && r.Surface == "mock-dom-historical"

		if r.Status != "pass" && r.Conformance {
			return fmt.Errorf("result[%d] (%s/%s) status %q cannot claim conformance=true", i, r.Case, r.Surface, r.Status)
		}

		if r.Status == "not_run" {
			if !isHistorical || m.Mock.Configured {
				return fmt.Errorf("result[%d] (%s/%s) cannot be not_run under current configuration", i, r.Case, r.Surface)
			}
			if r.FrameCount != 0 || r.FirstDivergence != nil {
				return fmt.Errorf("result[%d] (%s/%s) not_run must have frame_count=0 and nil first_divergence", i, r.Case, r.Surface)
			}
			continue
		}

		if isHistorical && !m.Mock.Configured {
			return fmt.Errorf("result[%d] (%s/%s) cannot have status %q when mock.configured=false", i, r.Case, r.Surface, r.Status)
		}
		if isBrowserSurface && !m.Environment.ChromeConfigured {
			return fmt.Errorf("result[%d] (%s/%s) cannot have executed status %q when chrome_configured=false", i, r.Case, r.Surface, r.Status)
		}

		if r.Status == "pass" || r.Status == "mismatch" || r.Status == "unsupported" {
			if r.FrameCount != wantFrames {
				return fmt.Errorf("result[%d] (%s/%s) frame_count=%d, want %d", i, r.Case, r.Surface, r.FrameCount, wantFrames)
			}
			if err := validateExecutedCapabilities(r.Capabilities); err != nil {
				return fmt.Errorf("result[%d] (%s/%s) capabilities: %w", i, r.Case, r.Surface, err)
			}
			if isBrowserSurface && r.Capabilities.Mode != "real-browser" {
				return fmt.Errorf("result[%d] (%s/%s) browser surface must report mode=real-browser, got %q", i, r.Case, r.Surface, r.Capabilities.Mode)
			}
			if !isBrowserSurface && r.Capabilities.Mode != "dom-shim" {
				return fmt.Errorf("result[%d] (%s/%s) product-svg surface must report mode=dom-shim, got %q", i, r.Case, r.Surface, r.Capabilities.Mode)
			}
		}

		if r.Status == "pass" {
			if r.FirstDivergence != nil {
				return fmt.Errorf("result[%d] (%s/%s) pass cannot carry first_divergence", i, r.Case, r.Surface)
			}
			if hasUnsupportedCapability(r.Capabilities) {
				return fmt.Errorf("result[%d] (%s/%s) pass cannot have unsupported chain/dimmed/camera_moved capability", i, r.Case, r.Surface)
			}
			structural := isStructuralSurface(r.Capabilities)
			if structural {
				if r.Conformance || !r.StructuralOnly {
					return fmt.Errorf("result[%d] (%s/%s) structural/dom-shim surface cannot claim conformance=true or structural_only=false", i, r.Case, r.Surface)
				}
			} else {
				if r.Capabilities.Geometry != "real-browser" || !r.Conformance || r.StructuralOnly {
					return fmt.Errorf("result[%d] (%s/%s) full real-browser pass must set conformance=true and structural_only=false", i, r.Case, r.Surface)
				}
			}
		}

		if r.Status == "mismatch" || r.Status == "unsupported" {
			if r.FirstDivergence == nil {
				return fmt.Errorf("result[%d] (%s/%s) status %q requires non-nil first_divergence", i, r.Case, r.Surface, r.Status)
			}
			d := r.FirstDivergence
			if d.Case != r.Case || d.Surface != r.Surface || d.Seq < 0 || d.Seq >= wantFrames || d.Field == "" {
				return fmt.Errorf("result[%d] (%s/%s) invalid first_divergence %+v", i, r.Case, r.Surface, d)
			}
		}
	}

	for _, k := range requiredPilotResultKeys {
		if !seen[k] {
			return fmt.Errorf("missing required result (%s/%s)", k.Case, k.Surface)
		}
	}
	return nil
}

func sanitizeSnapshotNote(raw string) string {
	if raw == "" {
		return ""
	}
	return "sha256:" + sha256BytesHex([]byte(raw))
}

func strictJSONEqual(got, want any, path string) error {
	switch w := want.(type) {
	case nil:
		if got != nil {
			return fmt.Errorf("%s: got %T, want null", path, got)
		}
		return nil
	case bool:
		g, ok := got.(bool)
		if !ok || g != w {
			return fmt.Errorf("%s: got %v (%T), want %v", path, got, got, w)
		}
		return nil
	case string:
		g, ok := got.(string)
		if !ok || g != w {
			return fmt.Errorf("%s: got %v (%T), want %q", path, got, got, w)
		}
		return nil
	case json.Number:
		g, ok := got.(json.Number)
		if !ok || g.String() != w.String() {
			return fmt.Errorf("%s: got %v (%T), want %s", path, got, got, w.String())
		}
		return nil
	case []any:
		g, ok := got.([]any)
		if !ok {
			return fmt.Errorf("%s: got %T, want array", path, got)
		}
		if len(g) != len(w) {
			return fmt.Errorf("%s: array len %d, want %d", path, len(g), len(w))
		}
		for i := range w {
			if err := strictJSONEqual(g[i], w[i], fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
		return nil
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: got %T, want object", path, got)
		}
		for k := range g {
			if _, ok := w[k]; !ok {
				return fmt.Errorf("%s: unexpected or wrong-case key %q", path, k)
			}
		}
		for k, wv := range w {
			gv, ok := g[k]
			if !ok {
				return fmt.Errorf("%s: missing required key %q", path, k)
			}
			if err := strictJSONEqual(gv, wv, path+"."+k); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("%s: unsupported JSON type %T", path, want)
	}
}

func strictDecodeManifestFile(path string) (PilotManifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return PilotManifest{}, err
	}
	if !utf8.Valid(data) {
		return PilotManifest{}, errors.New("manifest is not valid UTF-8")
	}
	// Parse strictly first to reject duplicate keys at every nesting level and trailing tokens.
	chkDec := json.NewDecoder(bytes.NewReader(data))
	chkDec.UseNumber()
	rawObj, err := readJoinStrictObject(chkDec)
	if err != nil {
		return PilotManifest{}, fmt.Errorf("manifest JSON structure: %w", err)
	}
	if _, err := chkDec.Token(); err != io.EOF {
		return PilotManifest{}, errors.New("manifest has trailing content")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var m PilotManifest
	if err := dec.Decode(&m); err != nil {
		return PilotManifest{}, fmt.Errorf("decode manifest: %w", err)
	}
	// Re-encode typed manifest and verify exact case-sensitive keys, types, non-null, and canonical numbers.
	reenc, err := json.Marshal(m)
	if err != nil {
		return PilotManifest{}, fmt.Errorf("re-encode manifest: %w", err)
	}
	reDec := json.NewDecoder(bytes.NewReader(reenc))
	reDec.UseNumber()
	reObj, err := readJoinStrictObject(reDec)
	if err != nil {
		return PilotManifest{}, fmt.Errorf("parse re-encoded manifest: %w", err)
	}
	if err := strictJSONEqual(rawObj, reObj, "manifest"); err != nil {
		return PilotManifest{}, fmt.Errorf("manifest strict key/type mismatch: %w", err)
	}
	// Non-nullable map/slice fields must not be JSON null (json.Marshal preserves nil as null).
	if m.Compiler.Targets == nil {
		return PilotManifest{}, errors.New("manifest.compiler.targets must not be null")
	}
	if m.Fixtures == nil {
		return PilotManifest{}, errors.New("manifest.fixtures must not be null")
	}
	if m.Results == nil {
		return PilotManifest{}, errors.New("manifest.results must not be null")
	}
	for i, r := range m.Results {
		if r.Notes == nil {
			return PilotManifest{}, fmt.Errorf("manifest.results[%d].notes must not be null", i)
		}
		if r.Capabilities.Notes == nil {
			return PilotManifest{}, fmt.Errorf("manifest.results[%d].capabilities.notes must not be null", i)
		}
	}
	return m, nil
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".manifest-tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// verifyAndWriteManifest enforces surface invariants, compares against any independently
// supplied expected manifest (or pre-existing output manifest when updateExisting is false),
// and only writes outPath atomically after all pin checks succeed.
func verifyAndWriteManifest(manifest PilotManifest, expectedPath, outPath string, updateExisting bool) ([]byte, error) {
	if err := validateManifestSurfaceInvariants(manifest); err != nil {
		return nil, fmt.Errorf("manifest invariant failed: %w", err)
	}
	if expectedPath != "" {
		exp, err := strictDecodeManifestFile(expectedPath)
		if err != nil {
			return nil, fmt.Errorf("load expected manifest: %w", err)
		}
		if err := verifyManifestPins(exp, manifest); err != nil {
			return nil, fmt.Errorf("manifest pin mismatch against expected manifest: %w", err)
		}
	} else if outPath != "" && !updateExisting {
		if _, err := os.Stat(outPath); err == nil {
			prev, err := strictDecodeManifestFile(outPath)
			if err != nil {
				return nil, fmt.Errorf("load existing output manifest before overwrite: %w", err)
			}
			if err := verifyManifestPins(prev, manifest); err != nil {
				return nil, fmt.Errorf("manifest pin mismatch against existing output (set NECTERE_CONTRACT_UPDATE_MANIFEST=1 to update intentionally): %w", err)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("stat output manifest: %w", err)
		}
	}

	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal manifest: %w", err)
	}
	if outPath != "" {
		if err := writeFileAtomic(outPath, manifestBytes, 0o600); err != nil {
			return nil, fmt.Errorf("write manifest atomically: %w", err)
		}
	}
	return manifestBytes, nil
}

func ptrStringDiff(a, b *string) bool {
	if (a == nil) != (b == nil) {
		return true
	}
	if a != nil && *a != *b {
		return true
	}
	return false
}

func sha256BytesHex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func sha256FileHex(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return sha256BytesHex(data), nil
}

func runGitRevParse(args ...string) string {
	cmd := exec.Command("git", args...)
	out, err := cmd.Output()
	if err != nil {
		return "unknown"
	}
	s := strings.TrimSpace(string(out))
	if s == "" {
		return "unknown"
	}
	return s
}

func loadVerifiedPrimaryOracle(t *testing.T) (export.Intent, []joinWireAction, []byte) {
	t.Helper()
	intentPath := filepath.Join("..", "uicontract", "hoverfixture", "hover-focus.intent.json")
	fariPath := filepath.Join("..", "uicontract", "hoverfixture", "hover_focus.fari")
	specPath := filepath.Join("..", "uicontract", "hoverfixture", "hover_focus.fari.spec")

	rawIntent, err := os.ReadFile(intentPath)
	if err != nil {
		t.Fatalf("read intent: %v", err)
	}
	intent, err := export.ParseIntent(rawIntent, export.ParseOptions{})
	if err != nil {
		t.Fatalf("ParseIntent (strict): %v", err)
	}
	if intent.ApprovalProof == nil {
		t.Fatalf("expected primary intent to carry a bound approval proof")
	}
	emitted, err := export.EmitFari(intent, export.EmitOptions{
		ModuleName: "hover_focus",
		Seed:       42,
	})
	if err != nil {
		t.Fatalf("EmitFari: %v", err)
	}
	gotFari, err := os.ReadFile(fariPath)
	if err != nil {
		t.Fatalf("read hover_focus.fari: %v", err)
	}
	if !bytes.Equal(gotFari, []byte(emitted.FariSource)) {
		t.Fatalf("hover_focus.fari does not match deterministic EmitFari output")
	}
	gotSpec, err := os.ReadFile(specPath)
	if err != nil {
		t.Fatalf("read hover_focus.fari.spec: %v", err)
	}
	if !bytes.Equal(gotSpec, []byte(emitted.SpecSource)) {
		t.Fatalf("hover_focus.fari.spec does not match deterministic EmitFari output")
	}

	cnt, err := hoverfixture.TryActionCount()
	if err != nil {
		t.Fatalf("TryActionCount: %v", err)
	}
	if int(cnt) != len(intent.Steps) {
		t.Fatalf("TryActionCount=%d, want %d", cnt, len(intent.Steps))
	}
	actions := make([]joinWireAction, int(cnt))
	for i := 0; i < int(cnt); i++ {
		a, err := hoverfixture.TryActionAt(int32(i))
		if err != nil {
			t.Fatalf("TryActionAt(%d): %v", i, err)
		}
		st := intent.Steps[i]
		if a.AtMs != st.AtMs || a.Verb != st.Verb || a.Target != st.Target {
			t.Fatalf("TryActionAt(%d)=%+v disagrees with intent step %+v", i, a, st)
		}
		actions[i] = joinWireAction{AtMs: a.AtMs, Verb: a.Verb, Target: a.Target}
	}
	actionsJSON, err := json.Marshal(actions)
	if err != nil {
		t.Fatalf("marshal actions-only JSON: %v", err)
	}
	return intent, actions, actionsJSON
}

func joinAsBool(v any, field string) (bool, error) {
	if v == nil {
		return false, fmt.Errorf("%s must not be null", field)
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("%s must be a boolean", field)
	}
	return b, nil
}

func rejectCaseVariantKeys(obj map[string]any, consumed []string, path string) error {
	for k := range obj {
		for _, want := range consumed {
			if k != want && strings.EqualFold(k, want) {
				return fmt.Errorf("%s: key %q is a wrong-case variant of %q", path, k, want)
			}
		}
	}
	return nil
}

func parseFaricTestJSON(out []byte) (map[string]string, error) {
	if len(out) == 0 {
		return nil, errors.New("faric test output is empty")
	}
	if !utf8.Valid(out) {
		return nil, errors.New("faric test output is not valid UTF-8")
	}
	dec := json.NewDecoder(bytes.NewReader(out))
	dec.UseNumber()
	root, err := readJoinStrictObject(dec)
	if err != nil {
		return nil, fmt.Errorf("parse faric test JSON: %w", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("faric test JSON has trailing content")
	}
	if err := rejectCaseVariantKeys(root, []string{"passed", "scenarios", "status"}, "faric"); err != nil {
		return nil, err
	}
	rawPassed, ok := root["passed"]
	if !ok {
		return nil, errors.New("faric test JSON missing required field \"passed\"")
	}
	passed, err := joinAsBool(rawPassed, "faric.passed")
	if err != nil {
		return nil, err
	}
	if !passed {
		return nil, errors.New("faric test reported passed=false")
	}
	if rawStatus, ok := root["status"]; ok {
		st, err := joinAsString(rawStatus, "faric.status")
		if err != nil {
			return nil, err
		}
		if st != "pass" && st != "ok" {
			return nil, fmt.Errorf("faric test reported status=%q", st)
		}
	}
	rawScenarios, ok := root["scenarios"]
	if !ok {
		return nil, errors.New("faric test JSON missing required field \"scenarios\"")
	}
	scenarios, ok := rawScenarios.([]any)
	if !ok {
		return nil, errors.New("faric.scenarios must be a JSON array")
	}
	if len(scenarios) == 0 {
		return nil, errors.New("faric test reported zero scenarios")
	}
	required := []string{"eval", "go", "js"}
	for si, item := range scenarios {
		scPath := fmt.Sprintf("faric.scenarios[%d]", si)
		sc, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%s must be a JSON object", scPath)
		}
		if err := rejectCaseVariantKeys(sc, []string{"name", "scenario", "passed", "target_outcomes"}, scPath); err != nil {
			return nil, err
		}
		scName := ""
		if v, ok := sc["scenario"]; ok {
			s, err := joinAsString(v, scPath+".scenario")
			if err != nil {
				return nil, err
			}
			scName = s
		} else if v, ok := sc["name"]; ok {
			s, err := joinAsString(v, scPath+".name")
			if err != nil {
				return nil, err
			}
			scName = s
		}
		if v, ok := sc["passed"]; ok {
			sp, err := joinAsBool(v, scPath+".passed")
			if err != nil {
				return nil, err
			}
			if !sp {
				return nil, fmt.Errorf("%s (%s) reported passed=false", scPath, scName)
			}
		}
		rawOutcomes, ok := sc["target_outcomes"]
		if !ok {
			return nil, fmt.Errorf("%s (%s) missing required field \"target_outcomes\"", scPath, scName)
		}
		outcomes, ok := rawOutcomes.([]any)
		if !ok {
			return nil, fmt.Errorf("%s.target_outcomes must be a JSON array", scPath)
		}

		scTargets := make(map[string]string, len(required))
		scDigests := make(map[string]string, len(required))
		for ti, oItem := range outcomes {
			toPath := fmt.Sprintf("%s.target_outcomes[%d]", scPath, ti)
			to, ok := oItem.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("%s must be a JSON object", toPath)
			}
			if err := rejectCaseVariantKeys(to, []string{"target", "status", "passed", "canonical_digest"}, toPath); err != nil {
				return nil, err
			}
			rawTarget, ok := to["target"]
			if !ok {
				return nil, fmt.Errorf("%s missing required field \"target\"", toPath)
			}
			target, err := joinAsString(rawTarget, toPath+".target")
			if err != nil {
				return nil, err
			}
			if target == "" {
				return nil, fmt.Errorf("%s has empty target name", toPath)
			}
			if _, dup := scTargets[target]; dup {
				return nil, fmt.Errorf("scenario[%d] has duplicate target outcome %q", si, target)
			}
			rawToPassed, ok := to["passed"]
			if !ok {
				return nil, fmt.Errorf("%s missing required field \"passed\"", toPath)
			}
			toPassed, err := joinAsBool(rawToPassed, toPath+".passed")
			if err != nil {
				return nil, err
			}
			rawToStatus, ok := to["status"]
			if !ok {
				return nil, fmt.Errorf("%s missing required field \"status\"", toPath)
			}
			toStatus, err := joinAsString(rawToStatus, toPath+".status")
			if err != nil {
				return nil, err
			}
			rawDigest, ok := to["canonical_digest"]
			if !ok {
				return nil, fmt.Errorf("%s missing required field \"canonical_digest\"", toPath)
			}
			digest, err := joinAsString(rawDigest, toPath+".canonical_digest")
			if err != nil {
				return nil, err
			}
			if !toPassed || toStatus != "ok" {
				return nil, fmt.Errorf("scenario[%d] (%s) target %q failed: passed=%v status=%q", si, scName, target, toPassed, toStatus)
			}
			if digest == "" {
				return nil, fmt.Errorf("scenario[%d] (%s) target %q has empty canonical_digest", si, scName, target)
			}
			scTargets[target] = "pass"
			scDigests[target] = digest
		}
		for _, want := range required {
			if scTargets[want] != "pass" {
				return nil, fmt.Errorf("scenario[%d] (%s) missing required target %q", si, scName, want)
			}
		}
		if scDigests["eval"] != scDigests["go"] || scDigests["go"] != scDigests["js"] {
			return nil, fmt.Errorf("scenario[%d] (%s) canonical_digest mismatch across targets: %v", si, scName, scDigests)
		}
	}
	return map[string]string{"eval": "pass", "go": "pass", "js": "pass"}, nil
}

func runFaricVerification(t *testing.T, faricBin, specPath, fariPath string) (*string, map[string]string) {
	t.Helper()
	targets := map[string]string{"eval": "not_run", "go": "not_run", "js": "not_run"}
	if faricBin == "" {
		return nil, targets
	}
	resolved, err := exec.LookPath(faricBin)
	if err != nil {
		t.Fatalf("resolve FARIC: %v", err)
	}
	binSum, err := sha256FileHex(resolved)
	if err != nil {
		t.Fatalf("sha256 FARIC: %v", err)
	}

	out, err := exec.Command(resolved, "test", "-experimental-app", "-seed", "42", "-targets", "eval,go,js", "-json", "-spec", specPath, fariPath).CombinedOutput()
	if err != nil {
		t.Fatalf("faric test failed: %v\n%s", err, out)
	}
	parsedTargets, err := parseFaricTestJSON(out)
	if err != nil {
		t.Fatalf("faric test verification failed: %v\n%s", err, out)
	}
	return &binSum, parsedTargets
}

// controlledSyntheticHTML builds a minimal actions-only HTML surface using mockprobe's
// data-contract-* DOM attributes with generic 250ms hover delay, 135ms pointerout bridge,
// immediate focusin open, and immediate focusout close (positive control for Chrome adapter).
func controlledSyntheticHTML() string {
	return `<!doctype html>
<html>
<head>
<meta charset="utf-8">
<title>Controlled Positive Synthetic Contract Fixture</title>
<style>
  .node { display: inline-block; padding: 8px 12px; border: 1px solid #444; }
  .node.show { border-color: #38bdf8; }
  .edge { stroke: #555; }
  .edge.traced { stroke: #38bdf8; }
  [data-contract-sheet] { display: none; width: 120px; height: 40px; }
  [data-contract-sheet].open { display: block; }
</style>
</head>
<body>
<div id="viewport" data-contract-camera style="width:600px;height:400px;overflow:auto;">
  <svg width="400" height="120" viewBox="0 0 400 120">
    <path class="edge" data-contract-edge="A->A1" d="M20 20 L120 20"></path>
    <path class="edge" data-contract-edge="B->B1" d="M20 80 L120 80"></path>
  </svg>
  <button type="button" class="node" data-contract-node="A">A</button>
  <button type="button" class="node" data-contract-node="A1">A1</button>
  <button type="button" class="node" data-contract-node="B">B</button>
  <button type="button" class="node" data-contract-node="B1">B1</button>
  <button type="button" class="node" data-contract-node="sentinel">Sentinel</button>
  <div data-contract-sheet role="tooltip">Sheet</div>
</div>
<script>
(() => {
  let target = null;
  let openTimer = 0;
  let closeTimer = 0;
  const sheet = document.querySelector('[data-contract-sheet]');

  function clearAll() {
    clearTimeout(openTimer);
    clearTimeout(closeTimer);
    target = null;
    document.querySelectorAll('[data-contract-node]').forEach(n => n.classList.remove('show'));
    document.querySelectorAll('[data-contract-edge]').forEach(e => e.classList.remove('traced'));
    sheet.classList.remove('open');
  }

  function openFor(key, delay) {
    clearAll();
    target = key;
    openTimer = setTimeout(() => {
      if (target !== key) return;
      const node = document.querySelector('[data-contract-node="' + key + '"]');
      if (node) node.classList.add('show');
      const edge = document.querySelector('[data-contract-edge="' + key + '->' + key + '1"]');
      if (edge) edge.classList.add('traced');
      sheet.classList.add('open');
    }, delay);
  }

  function scheduleClose() {
    clearTimeout(openTimer);
    clearTimeout(closeTimer);
    closeTimer = setTimeout(clearAll, 135);
  }

  document.addEventListener('pointerover', e => {
    const n = e.target.closest('[data-contract-node]');
    if (n && (n.dataset.contractNode === 'A' || n.dataset.contractNode === 'B')) {
      openFor(n.dataset.contractNode, 250);
    }
  });
  document.addEventListener('pointerout', e => {
    if (e.target.closest('[data-contract-node]')) scheduleClose();
  });
  document.addEventListener('focusin', e => {
    const n = e.target.closest('[data-contract-node]');
    if (n && n.matches(':focus-visible') && (n.dataset.contractNode === 'A' || n.dataset.contractNode === 'B')) {
      openFor(n.dataset.contractNode, 0);
    }
  });
  document.addEventListener('focusout', e => {
    if (e.target.closest('[data-contract-node]')) clearAll();
  });
})();
</script>
</body>
</html>`
}

func oppositeIntentJSON() []byte {
	return []byte(`{
  "schema": "design-intent/v1",
  "id": "focus_during_hover_gap_swapped",
  "revision": 1,
  "approval": "proposed_fixture",
  "scene": "two-disjoint-chains-v1",
  "clock": "virtual-ms",
  "steps": [
    {"at_ms":0,   "verb":"reset",          "target":"none", "expect":{"owner":"none","chain":"none","focus":"none","sheets":0,"dimmed":false,"camera_moved":false}},
    {"at_ms":0,   "verb":"pointer_enter",  "target":"A",    "expect":{"owner":"none","chain":"none","focus":"none","sheets":0,"dimmed":false,"camera_moved":false}},
    {"at_ms":249, "verb":"observe",        "target":"none", "expect":{"owner":"none","chain":"none","focus":"none","sheets":0,"dimmed":false,"camera_moved":false}},
    {"at_ms":250, "verb":"observe",        "target":"none", "expect":{"owner":"A","chain":"A","focus":"none","sheets":1,"dimmed":false,"camera_moved":false}},
    {"at_ms":260, "verb":"pointer_leave",  "target":"A",    "expect":{"owner":"A","chain":"A","focus":"none","sheets":1,"dimmed":false,"camera_moved":false}},
    {"at_ms":340, "verb":"keyboard_focus", "target":"B",    "expect":{"owner":"B","chain":"B","focus":"B","sheets":1,"dimmed":false,"camera_moved":false}},
    {"at_ms":540, "verb":"observe",        "target":"none", "expect":{"owner":"B","chain":"B","focus":"B","sheets":1,"dimmed":false,"camera_moved":false}},
    {"at_ms":550, "verb":"keyboard_blur",  "target":"B",    "expect":{"owner":"none","chain":"none","focus":"none","sheets":0,"dimmed":false,"camera_moved":false}}
  ]
}`)
}

func actionsFromIntent(t *testing.T, intent export.Intent) ([]joinWireAction, []byte) {
	t.Helper()
	actions := make([]joinWireAction, len(intent.Steps))
	for i, st := range intent.Steps {
		actions[i] = joinWireAction{AtMs: st.AtMs, Verb: st.Verb, Target: st.Target}
	}
	b, err := json.Marshal(actions)
	if err != nil {
		t.Fatalf("marshal actions: %v", err)
	}
	return actions, b
}

func runMockprobeAndEval(
	t *testing.T,
	ctx context.Context,
	chrome, htmlPath, caseName, surfaceLabel string,
	actions []joinWireAction,
	actionsJSON []byte,
	steps []export.Step,
	acceptsFn oracleAcceptsFn,
	extraNotes []string,
) SurfaceResult {
	t.Helper()
	rawTrace, err := mockprobe.Replay(ctx, chrome, htmlPath, actionsJSON)
	if err != nil {
		t.Fatalf("%s/%s mockprobe.Replay failed (infra_error): %v", caseName, surfaceLabel, err)
	}
	trace, err := decodeDesignTraceStrict(rawTrace, "mock-dom", actions)
	if err != nil {
		t.Fatalf("%s/%s trace decode failed: %v", caseName, surfaceLabel, err)
	}
	res, err := evaluateTraceAgainstOracle(caseName, surfaceLabel, trace, steps, acceptsFn, extraNotes)
	if err != nil {
		t.Fatalf("%s/%s oracle evaluation failed: %v", caseName, surfaceLabel, err)
	}
	return res
}

func runProductProbeAndEval(
	t *testing.T,
	caseName string,
	actions []joinWireAction,
	actionsJSON []byte,
	steps []export.Step,
	acceptsFn oracleAcceptsFn,
	extraNotes []string,
) SurfaceResult {
	t.Helper()
	rawTrace, err := replayContractProductStrict(actionsJSON)
	if err != nil {
		t.Fatalf("%s/product-svg replayContractProductStrict failed: %v", caseName, err)
	}
	trace, err := decodeDesignTraceStrict(rawTrace, "product-svg", actions)
	if err != nil {
		t.Fatalf("%s/product-svg trace decode failed: %v", caseName, err)
	}
	res, err := evaluateTraceAgainstOracle(caseName, "product-svg", trace, steps, acceptsFn, extraNotes)
	if err != nil {
		t.Fatalf("%s/product-svg oracle evaluation failed: %v", caseName, err)
	}
	return res
}

func TestUIContractPilot(t *testing.T) {
	chrome := os.Getenv("NECTERE_TEST_CHROME")
	mockPath := os.Getenv("NECTERE_CONTRACT_MOCK")
	if mockPath != "" && chrome == "" {
		t.Fatalf("NECTERE_CONTRACT_MOCK is set but NECTERE_TEST_CHROME is empty; cannot ignore requested mock without Chrome")
	}
	if chrome == "" {
		if os.Getenv("NECTERE_CONTRACT_REQUIRE_CHROME") == "1" {
			t.Fatalf("NECTERE_TEST_CHROME unset and NECTERE_CONTRACT_REQUIRE_CHROME=1")
		}
		t.Skip("NECTERE_TEST_CHROME unset; browser-backed mock-dom checks not_run (cannot pass pilot gate)")
	}
	if mockPath == "" && os.Getenv("NECTERE_CONTRACT_REQUIRE_MOCK") == "1" {
		t.Fatalf("NECTERE_CONTRACT_MOCK unset and NECTERE_CONTRACT_REQUIRE_MOCK=1")
	}

	var mockSHA *string
	if mockPath != "" {
		info, err := os.Stat(mockPath)
		if err != nil || info.IsDir() {
			t.Fatalf("NECTERE_CONTRACT_MOCK unreadable (infra_error): %v", err)
		}
		h, err := sha256FileHex(mockPath)
		if err != nil {
			t.Fatalf("sha256 NECTERE_CONTRACT_MOCK (infra_error): %v", err)
		}
		mockSHA = &h
	}

	intent, primaryActions, primaryActionsJSON := loadVerifiedPrimaryOracle(t)
	if bytes.Contains(primaryActionsJSON, []byte(`"expect"`)) {
		t.Fatal("actions-only JSON must never contain expect fields")
	}

	faricBin := os.Getenv("FARIC")
	fariPath := filepath.Join("..", "uicontract", "hoverfixture", "hover_focus.fari")
	specPath := filepath.Join("..", "uicontract", "hoverfixture", "hover_focus.fari.spec")
	faricSHA, compilerTargets := runFaricVerification(t, faricBin, specPath, fariPath)

	chromeVerOut, err := exec.Command(chrome, "--version").Output()
	if err != nil {
		t.Fatalf("chrome --version failed (infra_error): %v", err)
	}
	chromeVer := strings.TrimSpace(string(chromeVerOut))

	controlledHTML := controlledSyntheticHTML()
	// Ensure the controlled synthetic fixture is strictly actions-only with zero baked expectations.
	for _, forbidden := range []string{"focus_during_hover_gap", "249", "340", "540", "550"} {
		if strings.Contains(controlledHTML, forbidden) {
			t.Fatalf("controlled synthetic HTML unexpectedly embeds %q", forbidden)
		}
	}
	controlledPath := filepath.Join(t.TempDir(), "controlled.html")
	if err := os.WriteFile(controlledPath, []byte(controlledHTML), 0o600); err != nil {
		t.Fatalf("write controlled.html: %v", err)
	}
	faithfulPath := filepath.Join("..", "uicontract", "mockprobe", "testdata", "faithful.html")
	brokenPath := filepath.Join("..", "uicontract", "mockprobe", "testdata", "broken.html")

	faithfulSHA, err := sha256FileHex(faithfulPath)
	if err != nil {
		t.Fatalf("sha256 faithful.html: %v", err)
	}
	brokenSHA, err := sha256FileHex(brokenPath)
	if err != nil {
		t.Fatalf("sha256 broken.html: %v", err)
	}
	controlledSHA := sha256BytesHex([]byte(controlledHTML))

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	var results []SurfaceResult

	// 1. primary / product-svg
	resProdPrimary := runProductProbeAndEval(t, "primary", primaryActions, primaryActionsJSON, intent.Steps, hoverfixture.TryAccepts, nil)
	if resProdPrimary.Status != "pass" || !resProdPrimary.StructuralOnly || resProdPrimary.Conformance {
		t.Fatalf("primary/product-svg unexpected result: %+v", resProdPrimary)
	}
	results = append(results, resProdPrimary)

	// 2. primary / mock-dom-synthetic-controlled
	resCtrlPrimary := runMockprobeAndEval(
		t, ctx, chrome, controlledPath, "primary", "mock-dom-synthetic-controlled",
		primaryActions, primaryActionsJSON, intent.Steps, hoverfixture.TryAccepts,
		[]string{"contract-compliant positive-control fixture for real Chrome adapter (immediate clearAll on focusout)"},
	)
	if resCtrlPrimary.Status != "pass" || resCtrlPrimary.StructuralOnly || !resCtrlPrimary.Conformance {
		t.Fatalf("primary/mock-dom-synthetic-controlled unexpected result: %+v", resCtrlPrimary)
	}
	results = append(results, resCtrlPrimary)

	// 3. primary / mock-dom-synthetic-faithful (unmodified faithful.html replicates superseded 135ms focusout delay -> mismatch at seq 7)
	resFaithPrimary := runMockprobeAndEval(
		t, ctx, chrome, faithfulPath, "primary", "mock-dom-synthetic-faithful",
		primaryActions, primaryActionsJSON, intent.Steps, hoverfixture.TryAccepts,
		[]string{"unmodified public replica of historical 135ms focusout delay (superseded by reviewed intent rev 2: 0ms immediate blur-close)"},
	)
	if resFaithPrimary.Status != "mismatch" || resFaithPrimary.Conformance || resFaithPrimary.FirstDivergence == nil ||
		resFaithPrimary.FirstDivergence.Case != "primary" || resFaithPrimary.FirstDivergence.Surface != "mock-dom-synthetic-faithful" ||
		resFaithPrimary.FirstDivergence.Seq != 7 || resFaithPrimary.FirstDivergence.Field != "owner" ||
		resFaithPrimary.FirstDivergence.Expected != "none" || resFaithPrimary.FirstDivergence.Observed != "A" {
		t.Fatalf("primary/mock-dom-synthetic-faithful unexpected result: %+v (div=%+v)", resFaithPrimary, resFaithPrimary.FirstDivergence)
	}
	results = append(results, resFaithPrimary)

	// 4. primary / mock-dom-negative (broken.html must mismatch with exact tuple (1, owner, none, B))
	resBrokenPrimary := runMockprobeAndEval(
		t, ctx, chrome, brokenPath, "primary", "mock-dom-negative",
		primaryActions, primaryActionsJSON, intent.Steps, hoverfixture.TryAccepts,
		[]string{"deliberate negative control fixture"},
	)
	if resBrokenPrimary.Status != "mismatch" || resBrokenPrimary.Conformance || resBrokenPrimary.FirstDivergence == nil ||
		resBrokenPrimary.FirstDivergence.Case != "primary" || resBrokenPrimary.FirstDivergence.Surface != "mock-dom-negative" ||
		resBrokenPrimary.FirstDivergence.Seq != 1 || resBrokenPrimary.FirstDivergence.Field != "owner" ||
		resBrokenPrimary.FirstDivergence.Expected != "none" || resBrokenPrimary.FirstDivergence.Observed != "B" {
		t.Fatalf("primary/mock-dom-negative unexpected result: %+v (div=%+v)", resBrokenPrimary, resBrokenPrimary.FirstDivergence)
	}
	results = append(results, resBrokenPrimary)

	// 5. primary / mock-dom-historical
	if mockPath != "" {
		if wantSHA := strings.ToLower(strings.TrimSpace(os.Getenv("NECTERE_CONTRACT_MOCK_SHA256"))); wantSHA != "" {
			if len(wantSHA) != 64 {
				t.Fatalf("NECTERE_CONTRACT_MOCK_SHA256 must be 64 hex chars, got length %d", len(wantSHA))
			}
			if _, err := hex.DecodeString(wantSHA); err != nil {
				t.Fatalf("NECTERE_CONTRACT_MOCK_SHA256 is not valid hex: %v", err)
			}
			if *mockSHA != wantSHA {
				t.Fatalf("NECTERE_CONTRACT_MOCK sha256=%s does not match NECTERE_CONTRACT_MOCK_SHA256=%s", *mockSHA, wantSHA)
			}
		}
		if *mockSHA == controlledSHA || *mockSHA == brokenSHA || *mockSHA == faithfulSHA {
			t.Fatalf("NECTERE_CONTRACT_MOCK matches a synthetic fixture SHA-256; refusing substitution")
		}
		resHist := runMockprobeAndEval(
			t, ctx, chrome, mockPath, "primary", "mock-dom-historical",
			primaryActions, primaryActionsJSON, intent.Steps, hoverfixture.TryAccepts,
			[]string{"historical external mock replayed via env:NECTERE_CONTRACT_MOCK; 135ms blur-close delay superseded by reviewed intent rev 2 (0ms immediate blur-close)"},
		)
		if os.Getenv("NECTERE_CONTRACT_STRICT_HISTORICAL") == "1" {
			if resHist.Status != "pass" || !resHist.Conformance || resHist.StructuralOnly {
				t.Fatalf("primary/mock-dom-historical failed strict historical check: %+v (div=%+v)", resHist, resHist.FirstDivergence)
			}
		} else {
			if resHist.Status != "mismatch" || resHist.Conformance || resHist.FirstDivergence == nil ||
				resHist.FirstDivergence.Case != "primary" || resHist.FirstDivergence.Surface != "mock-dom-historical" ||
				resHist.FirstDivergence.Seq != 7 || resHist.FirstDivergence.Field != "owner" ||
				resHist.FirstDivergence.Expected != "none" || resHist.FirstDivergence.Observed != "A" {
				t.Fatalf("primary/mock-dom-historical did not match pinned divergence (7,owner,none,A) with conformance=false: %+v (div=%+v)", resHist, resHist.FirstDivergence)
			}
		}
		results = append(results, resHist)
	} else {
		results = append(results, SurfaceResult{
			Case:           "primary",
			Surface:        "mock-dom-historical",
			Status:         "not_run",
			Conformance:    false,
			StructuralOnly: false,
			Capabilities:   joinCapabilities{Notes: []string{}},
			Notes:          []string{"NECTERE_CONTRACT_MOCK unset"},
		})
	}

	// 6. opposite_ordering (A hovered, B focused, identical timings)
	oppIntent, err := export.ParseIntent(oppositeIntentJSON(), export.ParseOptions{AllowProposedFixture: true})
	if err != nil {
		t.Fatalf("ParseIntent opposite: %v", err)
	}
	oppEmitted, err := export.EmitFari(oppIntent, export.EmitOptions{ModuleName: "hover_focus_swapped", Seed: 42, AllowProposedFixture: true})
	if err != nil {
		t.Fatalf("EmitFari opposite: %v", err)
	}
	if faricBin != "" {
		oppDir := t.TempDir()
		oppFari := filepath.Join(oppDir, "opposite.fari")
		oppSpec := filepath.Join(oppDir, "opposite.fari.spec")
		if err := os.WriteFile(oppFari, []byte(oppEmitted.FariSource), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(oppSpec, []byte(oppEmitted.SpecSource), 0o600); err != nil {
			t.Fatal(err)
		}
		runFaricVerification(t, faricBin, oppSpec, oppFari)
	}
	oppActions, oppActionsJSON := actionsFromIntent(t, oppIntent)
	oppAccepts := expectAcceptsFromSteps(oppIntent.Steps)

	resProdOpp := runProductProbeAndEval(t, "opposite_ordering", oppActions, oppActionsJSON, oppIntent.Steps, oppAccepts, nil)
	if resProdOpp.Status != "pass" || !resProdOpp.StructuralOnly || resProdOpp.Conformance {
		t.Fatalf("opposite_ordering/product-svg unexpected result: %+v", resProdOpp)
	}
	results = append(results, resProdOpp)

	resCtrlOpp := runMockprobeAndEval(
		t, ctx, chrome, controlledPath, "opposite_ordering", "mock-dom-synthetic-controlled",
		oppActions, oppActionsJSON, oppIntent.Steps, oppAccepts,
		[]string{"contract-compliant positive-control fixture for real Chrome adapter (immediate clearAll on focusout)"},
	)
	if resCtrlOpp.Status != "pass" || resCtrlOpp.StructuralOnly || !resCtrlOpp.Conformance {
		t.Fatalf("opposite_ordering/mock-dom-synthetic-controlled unexpected result: %+v", resCtrlOpp)
	}
	results = append(results, resCtrlOpp)

	resFaithOpp := runMockprobeAndEval(
		t, ctx, chrome, faithfulPath, "opposite_ordering", "mock-dom-synthetic-faithful",
		oppActions, oppActionsJSON, oppIntent.Steps, oppAccepts,
		[]string{"unmodified public replica of historical 135ms focusout delay"},
	)
	if resFaithOpp.Status != "mismatch" || resFaithOpp.Conformance || resFaithOpp.FirstDivergence == nil ||
		resFaithOpp.FirstDivergence.Case != "opposite_ordering" || resFaithOpp.FirstDivergence.Surface != "mock-dom-synthetic-faithful" ||
		resFaithOpp.FirstDivergence.Seq != 7 || resFaithOpp.FirstDivergence.Field != "owner" ||
		resFaithOpp.FirstDivergence.Expected != "none" || resFaithOpp.FirstDivergence.Observed != "B" {
		t.Fatalf("opposite_ordering/mock-dom-synthetic-faithful unexpected result: %+v (div=%+v)", resFaithOpp, resFaithOpp.FirstDivergence)
	}
	results = append(results, resFaithOpp)

	// Build pinned PilotManifest (without raw local paths or env values).
	intentSHA, err := sha256FileHex(filepath.Join("..", "uicontract", "hoverfixture", "hover-focus.intent.json"))
	if err != nil {
		t.Fatal(err)
	}
	fariSHA, err := sha256FileHex(fariPath)
	if err != nil {
		t.Fatal(err)
	}
	specSHA, err := sha256FileHex(specPath)
	if err != nil {
		t.Fatal(err)
	}
	goLibSHA, err := sha256FileHex(filepath.Join("..", "uicontract", "hoverfixture", "hoverfixture_gen.go"))
	if err != nil {
		t.Fatal(err)
	}
	replaySHA, err := sha256FileHex(filepath.Join("..", "uicontract", "mockprobe", "replay.go"))
	if err != nil {
		t.Fatal(err)
	}
	validateSHA, err := sha256FileHex(filepath.Join("..", "uicontract", "mockprobe", "validate.go"))
	if err != nil {
		t.Fatal(err)
	}
	prodProbeSHA, err := sha256FileHex("contract_probe_test.go")
	if err != nil {
		t.Fatal(err)
	}
	joinTestSHA, err := sha256FileHex("contract_join_test.go")
	if err != nil {
		t.Fatal(err)
	}

	mockSource := "none"
	if mockPath != "" {
		mockSource = "env:NECTERE_CONTRACT_MOCK"
	}

	contractApproval := intent.ApprovalMode
	productionApproved := false
	if intent.ApprovalProof != nil {
		contractApproval = "approved"
		productionApproved = true
	}

	manifest := PilotManifest{
		Schema:           joinManifestSchema,
		TimestampUTC:     time.Now().UTC().Format(time.RFC3339),
		SourceRevision:   runGitRevParse("rev-parse", "HEAD"),
		SourceTree:       runGitRevParse("rev-parse", "HEAD^{tree}"),
		BaseSnapshotNote: sanitizeSnapshotNote(os.Getenv("NECTERE_CONTRACT_SNAPSHOT_NOTE")),
		Contract: ContractPin{
			ID:                 intent.ID,
			Revision:           intent.Revision,
			Approval:           contractApproval,
			ProductionApproved: productionApproved,
			CanonicalDigest:    export.CanonicalDigest(intent),
			IntentSHA256:       intentSHA,
			FariSHA256:         fariSHA,
			SpecSHA256:         specSHA,
			GoLibSHA256:        goLibSHA,
		},
		Compiler: CompilerPin{
			FaricConfigured: faricBin != "",
			FaricSHA256:     faricSHA,
			Targets:         compilerTargets,
		},
		Mock: MockPin{
			Configured: mockPath != "",
			Source:     mockSource,
			SHA256:     mockSHA,
		},
		Fixtures: map[string]string{
			"faithful_html_sha256":   faithfulSHA,
			"broken_html_sha256":     brokenSHA,
			"controlled_html_sha256": controlledSHA,
		},
		Adapters: AdaptersPin{
			MockprobeReplaySHA256:   replaySHA,
			MockprobeValidateSHA256: validateSHA,
			ProductProbeSHA256:      prodProbeSHA,
			JoinTestSHA256:          joinTestSHA,
		},
		Environment: EnvironmentPin{
			GoVersion:        runtime.Version(),
			GOOS:             runtime.GOOS,
			GOARCH:           runtime.GOARCH,
			ChromeConfigured: true,
			ChromeVersion:    &chromeVer,
		},
		Results: results,
	}

	manifestBytes, err := verifyAndWriteManifest(
		manifest,
		os.Getenv("NECTERE_CONTRACT_EXPECTED_MANIFEST"),
		os.Getenv("NECTERE_CONTRACT_MANIFEST_OUT"),
		os.Getenv("NECTERE_CONTRACT_UPDATE_MANIFEST") == "1",
	)
	if err != nil {
		t.Fatalf("manifest verification/write failed: %v", err)
	}
	t.Logf("UI_CONTRACT_PILOT_MANIFEST:\n%s", string(manifestBytes))
}

func makeValidSyntheticTraceJSON(t *testing.T, surface string, actions []joinWireAction, steps []export.Step) []byte {
	t.Helper()
	mode, dimmedCap, camCap, geomCap := "real-browser", "computed-css", "transform-or-scroll", "real-browser"
	if surface == "product-svg" {
		mode, dimmedCap, camCap, geomCap = "dom-shim", "structural-class", "structural-attr", "unsupported"
	}
	frames := make([]joinFrame, len(steps))
	for i, st := range steps {
		ex := st.Expect
		owner, chain, focus := ex.Owner, ex.Chain, ex.Focus
		sheets := ex.Sheets
		dimmed, camMoved := ex.Dimmed, ex.CameraMoved
		frames[i] = joinFrame{
			Seq:  i,
			AtMs: actions[i].AtMs,
			Observation: joinObservation{
				Owner:       &owner,
				Chain:       &chain,
				Focus:       &focus,
				Sheets:      &sheets,
				Dimmed:      &dimmed,
				CameraMoved: &camMoved,
			},
		}
	}
	tr := joinTrace{
		Schema:  joinTraceSchema,
		Surface: surface,
		Clock:   joinClockVirtualMs,
		Capabilities: joinCapabilities{
			Mode:        mode,
			Dimmed:      dimmedCap,
			CameraMoved: camCap,
			Chain:       "rendered-edges",
			Geometry:    geomCap,
			Notes:       []string{},
		},
		Frames: frames,
	}
	b, err := json.Marshal(tr)
	if err != nil {
		t.Fatalf("marshal synthetic trace: %v", err)
	}
	return b
}

func TestUIContractJoin_StrictTraceDecoder(t *testing.T) {
	intent, actions, _ := loadVerifiedPrimaryOracle(t)
	validBytes := makeValidSyntheticTraceJSON(t, "mock-dom", actions, intent.Steps)
	if _, err := decodeDesignTraceStrict(validBytes, "mock-dom", actions); err != nil {
		t.Fatalf("expected valid trace to decode, got: %v", err)
	}

	var base map[string]any
	if err := json.Unmarshal(validBytes, &base); err != nil {
		t.Fatal(err)
	}
	marshal := func(v any) []byte {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	cloneBase := func() map[string]any {
		var m map[string]any
		_ = json.Unmarshal(validBytes, &m)
		return m
	}

	t.Run("missing_frame", func(t *testing.T) {
		m := cloneBase()
		fs := m["frames"].([]any)
		m["frames"] = fs[:len(fs)-1]
		if _, err := decodeDesignTraceStrict(marshal(m), "mock-dom", actions); err == nil {
			t.Fatal("expected error for missing frame")
		}
	})

	t.Run("extra_frame", func(t *testing.T) {
		m := cloneBase()
		fs := m["frames"].([]any)
		m["frames"] = append(fs, fs[len(fs)-1])
		if _, err := decodeDesignTraceStrict(marshal(m), "mock-dom", actions); err == nil {
			t.Fatal("expected error for extra frame")
		}
	})

	t.Run("out_of_order_seq", func(t *testing.T) {
		m := cloneBase()
		fs := m["frames"].([]any)
		fs[1].(map[string]any)["seq"] = 2
		if _, err := decodeDesignTraceStrict(marshal(m), "mock-dom", actions); err == nil {
			t.Fatal("expected error for out-of-order seq")
		}
	})

	t.Run("wrong_at_ms", func(t *testing.T) {
		m := cloneBase()
		fs := m["frames"].([]any)
		fs[2].(map[string]any)["at_ms"] = 248
		if _, err := decodeDesignTraceStrict(marshal(m), "mock-dom", actions); err == nil {
			t.Fatal("expected error for wrong at_ms")
		}
	})

	t.Run("missing_observation_field", func(t *testing.T) {
		m := cloneBase()
		obs := m["frames"].([]any)[0].(map[string]any)["observation"].(map[string]any)
		delete(obs, "camera_moved")
		if _, err := decodeDesignTraceStrict(marshal(m), "mock-dom", actions); err == nil {
			t.Fatal("expected error for missing observation field")
		}
	})

	t.Run("unknown_fields_at_every_level", func(t *testing.T) {
		m1 := cloneBase()
		m1["extra"] = 1
		if _, err := decodeDesignTraceStrict(marshal(m1), "mock-dom", actions); err == nil {
			t.Fatal("expected error for unknown top-level field")
		}

		m2 := cloneBase()
		m2["capabilities"].(map[string]any)["extra_cap"] = "x"
		if _, err := decodeDesignTraceStrict(marshal(m2), "mock-dom", actions); err == nil {
			t.Fatal("expected error for unknown capabilities field")
		}

		m3 := cloneBase()
		m3["frames"].([]any)[0].(map[string]any)["extra_frame"] = true
		if _, err := decodeDesignTraceStrict(marshal(m3), "mock-dom", actions); err == nil {
			t.Fatal("expected error for unknown frame field")
		}

		m4 := cloneBase()
		m4["frames"].([]any)[0].(map[string]any)["observation"].(map[string]any)["extra_obs"] = "x"
		if _, err := decodeDesignTraceStrict(marshal(m4), "mock-dom", actions); err == nil {
			t.Fatal("expected error for unknown observation field")
		}
	})

	t.Run("duplicate_json_keys", func(t *testing.T) {
		dupTop := bytes.Replace(validBytes, []byte(`"schema":"design-trace/v1"`), []byte(`"schema":"design-trace/v1","schema":"design-trace/v1"`), 1)
		if _, err := decodeDesignTraceStrict(dupTop, "mock-dom", actions); err == nil {
			t.Fatal("expected error for duplicate top-level JSON key")
		}
		dupObs := bytes.Replace(validBytes, []byte(`"owner":"none"`), []byte(`"owner":"none","owner":"A"`), 1)
		if _, err := decodeDesignTraceStrict(dupObs, "mock-dom", actions); err == nil {
			t.Fatal("expected error for duplicate nested observation JSON key")
		}
	})

	t.Run("trailing_token_and_malformed_json", func(t *testing.T) {
		if _, err := decodeDesignTraceStrict(append(bytes.Clone(validBytes), []byte(" {}")...), "mock-dom", actions); err == nil {
			t.Fatal("expected error for trailing token")
		}
		if _, err := decodeDesignTraceStrict([]byte(`{"schema":`), "mock-dom", actions); err == nil {
			t.Fatal("expected error for malformed JSON")
		}
	})

	t.Run("wrong_schema_clock_surface", func(t *testing.T) {
		m1 := cloneBase()
		m1["schema"] = "design-trace/v2"
		if _, err := decodeDesignTraceStrict(marshal(m1), "mock-dom", actions); err == nil {
			t.Fatal("expected error for wrong schema")
		}
		m2 := cloneBase()
		m2["clock"] = "wall-ms"
		if _, err := decodeDesignTraceStrict(marshal(m2), "mock-dom", actions); err == nil {
			t.Fatal("expected error for wrong clock")
		}
		m3 := cloneBase()
		m3["surface"] = "product-svg"
		if _, err := decodeDesignTraceStrict(marshal(m3), "mock-dom", actions); err == nil {
			t.Fatal("expected error for wrong surface")
		}
	})
}

func TestUIContractJoin_NullObservationIsUnsupported(t *testing.T) {
	intent, actions, _ := loadVerifiedPrimaryOracle(t)
	validBytes := makeValidSyntheticTraceJSON(t, "mock-dom", actions, intent.Steps)

	for _, field := range []string{"dimmed", "sheets", "owner", "chain"} {
		t.Run(field, func(t *testing.T) {
			var m map[string]any
			if err := json.Unmarshal(validBytes, &m); err != nil {
				t.Fatal(err)
			}
			m["frames"].([]any)[1].(map[string]any)["observation"].(map[string]any)[field] = nil
			raw, _ := json.Marshal(m)
			tr, err := decodeDesignTraceStrict(raw, "mock-dom", actions)
			if err != nil {
				t.Fatalf("null %s must decode so evaluator classifies unsupported, got err: %v", field, err)
			}
			res, err := evaluateTraceAgainstOracle("primary", "mock-dom", tr, intent.Steps, hoverfixture.TryAccepts, nil)
			if err != nil {
				t.Fatalf("evaluateTraceAgainstOracle error: %v", err)
			}
			if res.Status != "unsupported" || res.Conformance {
				t.Fatalf("null %s must classify as unsupported with conformance=false, got %+v", field, res)
			}
			if res.FirstDivergence == nil || res.FirstDivergence.Field != field || res.FirstDivergence.Observed != "null" {
				t.Fatalf("expected FirstDivergence on %s=null, got %+v", field, res.FirstDivergence)
			}
		})
	}
}

func TestUIContractJoin_OracleAndSurfaceEvaluation(t *testing.T) {
	intent, actions, _ := loadVerifiedPrimaryOracle(t)

	t.Run("two_identically_wrong_renderers_both_fail", func(t *testing.T) {
		wrongMockRaw := makeValidSyntheticTraceJSON(t, "mock-dom", actions, intent.Steps)
		wrongProdRaw := makeValidSyntheticTraceJSON(t, "product-svg", actions, intent.Steps)

		mutateFrame5 := func(raw []byte) []byte {
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			obs := m["frames"].([]any)[5].(map[string]any)["observation"].(map[string]any)
			obs["owner"] = "B"
			obs["chain"] = "B"
			b, _ := json.Marshal(m)
			return b
		}

		trMock, err := decodeDesignTraceStrict(mutateFrame5(wrongMockRaw), "mock-dom", actions)
		if err != nil {
			t.Fatal(err)
		}
		trProd, err := decodeDesignTraceStrict(mutateFrame5(wrongProdRaw), "product-svg", actions)
		if err != nil {
			t.Fatal(err)
		}

		resMock, err := evaluateTraceAgainstOracle("primary", "mock-dom", trMock, intent.Steps, hoverfixture.TryAccepts, nil)
		if err != nil {
			t.Fatal(err)
		}
		resProd, err := evaluateTraceAgainstOracle("primary", "product-svg", trProd, intent.Steps, hoverfixture.TryAccepts, nil)
		if err != nil {
			t.Fatal(err)
		}
		if resMock.Status != "mismatch" || resMock.Conformance || resProd.Status != "mismatch" || resProd.Conformance {
			t.Fatalf("two identically wrong renderers must BOTH fail against oracle: mock=%+v prod=%+v", resMock, resProd)
		}
	})

	t.Run("chain_not_equal_owner_divergence", func(t *testing.T) {
		raw := makeValidSyntheticTraceJSON(t, "mock-dom", actions, intent.Steps)
		var m map[string]any
		_ = json.Unmarshal(raw, &m)
		m["frames"].([]any)[5].(map[string]any)["observation"].(map[string]any)["chain"] = "none"
		b, _ := json.Marshal(m)
		tr, err := decodeDesignTraceStrict(b, "mock-dom", actions)
		if err != nil {
			t.Fatal(err)
		}
		res, err := evaluateTraceAgainstOracle("primary", "mock-dom", tr, intent.Steps, hoverfixture.TryAccepts, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res.Status != "mismatch" || res.FirstDivergence == nil ||
			res.FirstDivergence.Seq != 5 || res.FirstDivergence.Field != "chain" ||
			res.FirstDivergence.Expected != "A" || res.FirstDivergence.Observed != "none" {
			t.Fatalf("expected chain divergence at seq 5, got %+v (div=%+v)", res, res.FirstDivergence)
		}
	})

	t.Run("try_accepts_vs_intent_expect_disagreement_fails_closed", func(t *testing.T) {
		raw := makeValidSyntheticTraceJSON(t, "mock-dom", actions, intent.Steps)
		tr, err := decodeDesignTraceStrict(raw, "mock-dom", actions)
		if err != nil {
			t.Fatal(err)
		}
		disagreeFn := func(idx int32, obs hoverfixture.Observation) (bool, error) {
			if idx == 3 {
				return false, nil
			}
			return hoverfixture.TryAccepts(idx, obs)
		}
		if _, err := evaluateTraceAgainstOracle("primary", "mock-dom", tr, intent.Steps, disagreeFn, nil); err == nil {
			t.Fatal("expected fail-closed error when TryAccepts disagrees with intent.Expect")
		}
	})

	t.Run("product_svg_deterministic_negative_control", func(t *testing.T) {
		_, _, actionsJSON := loadVerifiedPrimaryOracle(t)
		rawProd, err := replayContractProductStrict(actionsJSON)
		if err != nil {
			t.Skipf("JS runtime unavailable for product-svg negative control: %v", err)
		}
		var m map[string]any
		if err := json.Unmarshal(rawProd, &m); err != nil {
			t.Fatal(err)
		}
		m["frames"].([]any)[5].(map[string]any)["observation"].(map[string]any)["owner"] = "B"
		mutated, _ := json.Marshal(m)
		tr, err := decodeDesignTraceStrict(mutated, "product-svg", actions)
		if err != nil {
			t.Fatal(err)
		}
		res, err := evaluateTraceAgainstOracle("primary", "product-svg", tr, intent.Steps, hoverfixture.TryAccepts, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res.Status != "mismatch" || res.Conformance || res.FirstDivergence == nil ||
			res.FirstDivergence.Case != "primary" || res.FirstDivergence.Surface != "product-svg" ||
			res.FirstDivergence.Seq != 5 || res.FirstDivergence.Field != "owner" ||
			res.FirstDivergence.Expected != "A" || res.FirstDivergence.Observed != "B" {
			t.Fatalf("negative control mismatch details wrong: %+v (div=%+v)", res, res.FirstDivergence)
		}
	})
}

func makeValidManifestForTest() PilotManifest {
	sha := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	ver := "Google Chrome 159.0"
	browserCaps := joinCapabilities{
		Mode: "real-browser", Dimmed: "computed-css", CameraMoved: "transform-or-scroll",
		Chain: "rendered-edges", Geometry: "real-browser", Notes: []string{},
	}
	shimCaps := joinCapabilities{
		Mode: "dom-shim", Dimmed: "structural-class", CameraMoved: "structural-attr",
		Chain: "rendered-edges", Geometry: "unsupported", Notes: []string{},
	}
	return PilotManifest{
		Schema:         joinManifestSchema,
		TimestampUTC:   "2026-12-28T00:00:00Z",
		SourceRevision: "rev1",
		SourceTree:     "tree1",
		Contract: ContractPin{
			ID: "focus_during_hover_gap", Revision: 1, Approval: "proposed_fixture",
			CanonicalDigest: "cd1", IntentSHA256: "i1", FariSHA256: "f1", SpecSHA256: "s1", GoLibSHA256: "g1",
		},
		Compiler: CompilerPin{
			FaricConfigured: true, FaricSHA256: &sha,
			Targets: map[string]string{"eval": "pass", "go": "pass", "js": "pass"},
		},
		Mock: MockPin{Configured: true, Source: "env:NECTERE_CONTRACT_MOCK", SHA256: &sha},
		Fixtures: map[string]string{
			"faithful_html_sha256":   "fh1",
			"broken_html_sha256":     "bh1",
			"controlled_html_sha256": "ch1",
		},
		Adapters: AdaptersPin{
			MockprobeReplaySHA256: "mr1", MockprobeValidateSHA256: "mv1",
			ProductProbeSHA256: "pp1", JoinTestSHA256: "jt1",
		},
		Environment: EnvironmentPin{
			GoVersion: "go1.27", GOOS: "linux", GOARCH: "amd64",
			ChromeConfigured: true, ChromeVersion: &ver,
		},
		Results: []SurfaceResult{
			{Case: "primary", Surface: "product-svg", Status: "pass", Conformance: false, StructuralOnly: true, Capabilities: shimCaps, FrameCount: 8, Notes: []string{}},
			{Case: "primary", Surface: "mock-dom-synthetic-controlled", Status: "pass", Conformance: true, StructuralOnly: false, Capabilities: browserCaps, FrameCount: 8, Notes: []string{}},
			{Case: "primary", Surface: "mock-dom-synthetic-faithful", Status: "mismatch", Conformance: false, StructuralOnly: false, Capabilities: browserCaps, FrameCount: 8, FirstDivergence: &Divergence{Case: "primary", Surface: "mock-dom-synthetic-faithful", Seq: 7, Field: "owner", Expected: "none", Observed: "A"}, Notes: []string{}},
			{Case: "primary", Surface: "mock-dom-negative", Status: "mismatch", Conformance: false, StructuralOnly: false, Capabilities: browserCaps, FrameCount: 8, FirstDivergence: &Divergence{Case: "primary", Surface: "mock-dom-negative", Seq: 1, Field: "owner", Expected: "none", Observed: "B"}, Notes: []string{}},
			{Case: "primary", Surface: "mock-dom-historical", Status: "mismatch", Conformance: false, StructuralOnly: false, Capabilities: browserCaps, FrameCount: 8, FirstDivergence: &Divergence{Case: "primary", Surface: "mock-dom-historical", Seq: 7, Field: "owner", Expected: "none", Observed: "A"}, Notes: []string{}},
			{Case: "opposite_ordering", Surface: "product-svg", Status: "pass", Conformance: false, StructuralOnly: true, Capabilities: shimCaps, FrameCount: 8, Notes: []string{}},
			{Case: "opposite_ordering", Surface: "mock-dom-synthetic-controlled", Status: "pass", Conformance: true, StructuralOnly: false, Capabilities: browserCaps, FrameCount: 8, Notes: []string{}},
			{Case: "opposite_ordering", Surface: "mock-dom-synthetic-faithful", Status: "mismatch", Conformance: false, StructuralOnly: false, Capabilities: browserCaps, FrameCount: 8, FirstDivergence: &Divergence{Case: "opposite_ordering", Surface: "mock-dom-synthetic-faithful", Seq: 7, Field: "owner", Expected: "none", Observed: "B"}, Notes: []string{}},
		},
	}
}

func TestUIContractJoin_ManifestPinVerification(t *testing.T) {
	m0 := makeValidManifestForTest()
	if err := verifyManifestPins(m0, makeValidManifestForTest()); err != nil {
		t.Fatalf("identical manifests should pass: %v", err)
	}

	// Reject snapshot note leaking raw text; verify deterministic sha256 hashing.
	if got := sanitizeSnapshotNote(""); got != "" {
		t.Fatalf("empty snapshot note = %q, want empty", got)
	}
	secret := "private-user/secret-path-note"
	hashed := sanitizeSnapshotNote(secret)
	if !strings.HasPrefix(hashed, "sha256:") || len(hashed) != 7+64 || strings.Contains(hashed, "private") {
		t.Fatalf("snapshot note was not hashed safely: %q", hashed)
	}

	// Surface & capability invariant mutation tests.
	invariantMutations := []struct {
		name string
		fn   func(*PilotManifest)
	}{
		{"not_run_claims_conformance", func(m *PilotManifest) {
			m.Results[4].Status = "not_run"
			m.Results[4].Conformance = true
		}},
		{"dom_shim_claims_conformance", func(m *PilotManifest) {
			m.Results[0].Conformance = true
		}},
		{"dom_shim_claims_not_structural", func(m *PilotManifest) {
			m.Results[0].StructuralOnly = false
		}},
		{"zero_frame_browser_pass", func(m *PilotManifest) {
			m.Results[1].FrameCount = 0
		}},
		{"browser_pass_with_chrome_disabled", func(m *PilotManifest) {
			m.Environment.ChromeConfigured = false
			m.Environment.ChromeVersion = nil
		}},
		{"chrome_configured_without_version", func(m *PilotManifest) {
			m.Environment.ChromeVersion = nil
		}},
		{"chain_unsupported_on_pass", func(m *PilotManifest) {
			m.Results[1].Capabilities.Chain = "unsupported"
		}},
		{"dimmed_unsupported_on_pass", func(m *PilotManifest) {
			m.Results[0].Capabilities.Dimmed = "unsupported"
		}},
		{"camera_unsupported_on_pass", func(m *PilotManifest) {
			m.Results[1].Capabilities.CameraMoved = "unsupported"
		}},
		{"missing_required_result", func(m *PilotManifest) {
			m.Results = m.Results[:len(m.Results)-1]
		}},
		{"duplicate_result", func(m *PilotManifest) {
			m.Results = append(m.Results, m.Results[0])
		}},
		{"unexpected_result", func(m *PilotManifest) {
			m.Results = append(m.Results, SurfaceResult{Case: "extra", Surface: "mock-dom", Status: "pass", FrameCount: 8})
		}},
		{"historical_not_run_when_mock_configured", func(m *PilotManifest) {
			m.Results[4].Status = "not_run"
			m.Results[4].FrameCount = 0
			m.Results[4].FirstDivergence = nil
		}},
		{"historical_executed_when_mock_unconfigured", func(m *PilotManifest) {
			m.Mock.Configured = false
			m.Mock.Source = "none"
			m.Mock.SHA256 = nil
		}},
		{"faric_configured_with_not_run_target", func(m *PilotManifest) {
			m.Compiler.Targets["js"] = "not_run"
		}},
		{"faric_unconfigured_with_pass_target", func(m *PilotManifest) {
			m.Compiler.FaricConfigured = false
			m.Compiler.FaricSHA256 = nil
		}},
		{"mismatch_missing_first_divergence", func(m *PilotManifest) {
			m.Results[3].FirstDivergence = nil
		}},
		{"pass_with_first_divergence", func(m *PilotManifest) {
			m.Results[1].FirstDivergence = &Divergence{Case: "primary", Surface: "mock-dom-synthetic-controlled", Seq: 0, Field: "owner", Expected: "none", Observed: "A"}
		}},
		{"product_svg_claims_real_browser", func(m *PilotManifest) {
			m.Results[0].Capabilities.Mode = "real-browser"
		}},
		{"mock_dom_claims_dom_shim", func(m *PilotManifest) {
			m.Results[1].Capabilities.Mode = "dom-shim"
		}},
	}
	for _, tc := range invariantMutations {
		t.Run("invariant_"+tc.name, func(t *testing.T) {
			m := makeValidManifestForTest()
			tc.fn(&m)
			if err := validateManifestSurfaceInvariants(m); err == nil {
				t.Fatalf("expected validateManifestSurfaceInvariants to reject %s", tc.name)
			}
		})
	}

	// Evaluator also rejects chain=unsupported on trace even if no observation field is null.
	t.Run("evaluator_rejects_chain_unsupported_capability", func(t *testing.T) {
		intent, actions, _ := loadVerifiedPrimaryOracle(t)
		raw := makeValidSyntheticTraceJSON(t, "mock-dom", actions, intent.Steps)
		var obj map[string]any
		_ = json.Unmarshal(raw, &obj)
		obj["capabilities"].(map[string]any)["chain"] = "unsupported"
		b, _ := json.Marshal(obj)
		tr, err := decodeDesignTraceStrict(b, "mock-dom", actions)
		if err != nil {
			t.Fatal(err)
		}
		res, err := evaluateTraceAgainstOracle("primary", "mock-dom", tr, intent.Steps, hoverfixture.TryAccepts, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res.Status != "unsupported" || res.Conformance {
			t.Fatalf("chain=unsupported must yield unsupported/conformance=false, got %+v", res)
		}
	})

	// Reject changed pins across every category.
	mutations := []struct {
		name string
		fn   func(*PilotManifest)
	}{
		{"contract_digest", func(m *PilotManifest) { m.Contract.CanonicalDigest = "cd2" }},
		{"fari_sha", func(m *PilotManifest) { m.Contract.FariSHA256 = "f2" }},
		{"spec_sha", func(m *PilotManifest) { m.Contract.SpecSHA256 = "s2" }},
		{"go_lib_sha", func(m *PilotManifest) { m.Contract.GoLibSHA256 = "g2" }},
		{"compiler_sha", func(m *PilotManifest) { s := "cafebabe"; m.Compiler.FaricSHA256 = &s }},
		{"compiler_target", func(m *PilotManifest) { m.Compiler.Targets["js"] = "fail" }},
		{"mock_sha", func(m *PilotManifest) { s := "beefdead"; m.Mock.SHA256 = &s }},
		{"fixture_sha", func(m *PilotManifest) { m.Fixtures["faithful_html_sha256"] = "fh2" }},
		{"source_rev", func(m *PilotManifest) { m.SourceRevision = "rev2" }},
		{"snapshot_note_hash", func(m *PilotManifest) { m.BaseSnapshotNote = "sha256:abc" }},
		{"adapter_sha", func(m *PilotManifest) { m.Adapters.ProductProbeSHA256 = "pp2" }},
		{"chrome_ver", func(m *PilotManifest) { v := "Google Chrome 160.0"; m.Environment.ChromeVersion = &v }},
	}
	for _, tc := range mutations {
		t.Run("pin_"+tc.name, func(t *testing.T) {
			m := makeValidManifestForTest()
			tc.fn(&m)
			if err := verifyManifestPins(m0, m); err == nil {
				t.Fatalf("expected verifyManifestPins to detect changed %s", tc.name)
			}
		})
	}

	// Verify pin comparison runs BEFORE overwriting output manifest.
	t.Run("verify_and_write_refuses_overwrite_on_pin_mismatch", func(t *testing.T) {
		dir := t.TempDir()
		expPath := filepath.Join(dir, "expected.json")
		outPath := filepath.Join(dir, "out.json")
		origBytes, err := json.MarshalIndent(m0, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(expPath, origBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(outPath, origBytes, 0o600); err != nil {
			t.Fatal(err)
		}

		drifted := makeValidManifestForTest()
		badSHA := "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
		drifted.Mock.SHA256 = &badSHA

		// Explicit expected manifest rejects drift without touching outPath.
		if _, err := verifyAndWriteManifest(drifted, expPath, outPath, true); err == nil {
			t.Fatal("expected error against mismatched expected manifest")
		}
		after, _ := os.ReadFile(outPath)
		if !bytes.Equal(after, origBytes) {
			t.Fatal("outPath was overwritten despite expected manifest mismatch")
		}

		// Existing outPath rejects drift when updateExisting=false without touching outPath.
		if _, err := verifyAndWriteManifest(drifted, "", outPath, false); err == nil {
			t.Fatal("expected error against existing outPath when updateExisting=false")
		}
		after, _ = os.ReadFile(outPath)
		if !bytes.Equal(after, origBytes) {
			t.Fatal("outPath was overwritten despite existing pin mismatch")
		}

		// Matching pins succeed and refresh timestamp.
		samePins := makeValidManifestForTest()
		samePins.TimestampUTC = "2026-12-29T00:00:00Z"
		if _, err := verifyAndWriteManifest(samePins, expPath, outPath, false); err != nil {
			t.Fatalf("matching pins should succeed: %v", err)
		}
		updated, _ := os.ReadFile(outPath)
		if !bytes.Contains(updated, []byte("2026-12-29T00:00:00Z")) {
			t.Fatal("outPath was not updated on matching pins")
		}
	})

	// Reject case-folding duplicate/override and null/missing fields in baseline manifest without overwriting outPath.
	t.Run("strict_manifest_rejects_case_override_and_null_bool", func(t *testing.T) {
		dir := t.TempDir()
		outPath := filepath.Join(dir, "out.json")
		sentinel := []byte(`{"sentinel":"unchanged"}`)
		origBytes, err := json.MarshalIndent(m0, "", "  ")
		if err != nil {
			t.Fatal(err)
		}

		badCases := []struct {
			name string
			data []byte
		}{
			{
				name: "case_folded_source_revision_override",
				data: bytes.Replace(origBytes,
					[]byte(`"source_revision": "rev1"`),
					[]byte(`"source_revision": "wrong", "SOURCE_REVISION": "rev1"`), 1),
			},
			{
				name: "production_approved_null",
				data: bytes.Replace(origBytes,
					[]byte(`"production_approved": false`),
					[]byte(`"production_approved": null`), 1),
			},
			{
				name: "missing_production_approved",
				data: bytes.Replace(origBytes,
					[]byte("\"production_approved\": false,\n"),
					[]byte(""), 1),
			},
			{
				name: "null_notes_slice",
				data: bytes.Replace(origBytes,
					[]byte(`"notes": []`),
					[]byte(`"notes": null`), 1),
			},
		}
		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				if bytes.Equal(tc.data, origBytes) {
					t.Fatalf("mutation %s did not change baseline bytes", tc.name)
				}
				badExp := filepath.Join(dir, tc.name+".json")
				if err := os.WriteFile(badExp, tc.data, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(outPath, sentinel, 0o600); err != nil {
					t.Fatal(err)
				}
				if _, err := verifyAndWriteManifest(m0, badExp, outPath, true); err == nil {
					t.Fatalf("expected strict manifest decode to reject %s", tc.name)
				}
				after, _ := os.ReadFile(outPath)
				if !bytes.Equal(after, sentinel) {
					t.Fatalf("outPath was overwritten despite invalid baseline %s", tc.name)
				}
			})
		}
	})
}

func TestUIContractJoin_FaricOutputValidation(t *testing.T) {
	validSingle := []byte(`{"passed":true,"scenarios":[{"name":"s0","target_outcomes":[
		{"target":"eval","status":"ok","passed":true,"canonical_digest":"abc"},
		{"target":"go","status":"ok","passed":true,"canonical_digest":"abc"},
		{"target":"js","status":"ok","passed":true,"canonical_digest":"abc"}
	]}]}`)
	if _, err := parseFaricTestJSON(validSingle); err != nil {
		t.Fatalf("validSingle failed: %v", err)
	}

	validMulti := []byte(`{"passed":true,"scenarios":[
		{"name":"s0","target_outcomes":[
			{"target":"eval","status":"ok","passed":true,"canonical_digest":"d1"},
			{"target":"go","status":"ok","passed":true,"canonical_digest":"d1"},
			{"target":"js","status":"ok","passed":true,"canonical_digest":"d1"}
		]},
		{"name":"s1","target_outcomes":[
			{"target":"eval","status":"ok","passed":true,"canonical_digest":"d2"},
			{"target":"go","status":"ok","passed":true,"canonical_digest":"d2"},
			{"target":"js","status":"ok","passed":true,"canonical_digest":"d2"}
		]}
	]}`)
	if _, err := parseFaricTestJSON(validMulti); err != nil {
		t.Fatalf("validMulti failed: %v", err)
	}

	invalid := []struct {
		name string
		raw  string
	}{
		{"empty_scenarios", `{"passed":true,"scenarios":[]}`},
		{"top_level_false", `{"passed":false,"scenarios":[{"name":"s0","target_outcomes":[{"target":"eval","status":"ok","passed":true,"canonical_digest":"a"},{"target":"go","status":"ok","passed":true,"canonical_digest":"a"},{"target":"js","status":"ok","passed":true,"canonical_digest":"a"}]}]}`},
		{"later_scenario_cannot_mask_failed_target", `{"passed":true,"scenarios":[
			{"name":"s0","target_outcomes":[
				{"target":"eval","status":"ok","passed":true,"canonical_digest":"d1"},
				{"target":"go","status":"fail","passed":false,"canonical_digest":"d1"},
				{"target":"js","status":"ok","passed":true,"canonical_digest":"d1"}
			]},
			{"name":"s1","target_outcomes":[
				{"target":"eval","status":"ok","passed":true,"canonical_digest":"d2"},
				{"target":"go","status":"ok","passed":true,"canonical_digest":"d2"},
				{"target":"js","status":"ok","passed":true,"canonical_digest":"d2"}
			]}
		]}`},
		{"later_scenario_cannot_mask_missing_target", `{"passed":true,"scenarios":[
			{"name":"s0","target_outcomes":[
				{"target":"eval","status":"ok","passed":true,"canonical_digest":"d1"},
				{"target":"go","status":"ok","passed":true,"canonical_digest":"d1"}
			]},
			{"name":"s1","target_outcomes":[
				{"target":"eval","status":"ok","passed":true,"canonical_digest":"d2"},
				{"target":"go","status":"ok","passed":true,"canonical_digest":"d2"},
				{"target":"js","status":"ok","passed":true,"canonical_digest":"d2"}
			]}
		]}`},
		{"later_scenario_cannot_mask_digest_mismatch", `{"passed":true,"scenarios":[
			{"name":"s0","target_outcomes":[
				{"target":"eval","status":"ok","passed":true,"canonical_digest":"d1"},
				{"target":"go","status":"ok","passed":true,"canonical_digest":"dX"},
				{"target":"js","status":"ok","passed":true,"canonical_digest":"d1"}
			]},
			{"name":"s1","target_outcomes":[
				{"target":"eval","status":"ok","passed":true,"canonical_digest":"d2"},
				{"target":"go","status":"ok","passed":true,"canonical_digest":"d2"},
				{"target":"js","status":"ok","passed":true,"canonical_digest":"d2"}
			]}
		]}`},
		{"duplicate_target_in_scenario", `{"passed":true,"scenarios":[
			{"name":"s0","target_outcomes":[
				{"target":"eval","status":"ok","passed":true,"canonical_digest":"d1"},
				{"target":"eval","status":"ok","passed":true,"canonical_digest":"d1"},
				{"target":"go","status":"ok","passed":true,"canonical_digest":"d1"},
				{"target":"js","status":"ok","passed":true,"canonical_digest":"d1"}
			]}
		]}`},
		{"empty_digest", `{"passed":true,"scenarios":[
			{"name":"s0","target_outcomes":[
				{"target":"eval","status":"ok","passed":true,"canonical_digest":""},
				{"target":"go","status":"ok","passed":true,"canonical_digest":""},
				{"target":"js","status":"ok","passed":true,"canonical_digest":""}
			]}
		]}`},
		{"duplicate_passed_in_outcome", `{"passed":true,"scenarios":[
			{"name":"s0","target_outcomes":[
				{"target":"eval","status":"ok","passed":false,"passed":true,"canonical_digest":"d1"},
				{"target":"go","status":"ok","passed":true,"canonical_digest":"d1"},
				{"target":"js","status":"ok","passed":true,"canonical_digest":"d1"}
			]}
		]}`},
		{"duplicate_passed_at_root", `{"passed":false,"passed":true,"scenarios":[
			{"name":"s0","target_outcomes":[
				{"target":"eval","status":"ok","passed":true,"canonical_digest":"d1"},
				{"target":"go","status":"ok","passed":true,"canonical_digest":"d1"},
				{"target":"js","status":"ok","passed":true,"canonical_digest":"d1"}
			]}
		]}`},
		{"case_variant_passed_in_outcome", `{"passed":true,"scenarios":[
			{"name":"s0","target_outcomes":[
				{"target":"eval","status":"ok","passed":false,"PASSED":true,"canonical_digest":"d1"},
				{"target":"go","status":"ok","passed":true,"canonical_digest":"d1"},
				{"target":"js","status":"ok","passed":true,"canonical_digest":"d1"}
			]}
		]}`},
		{"null_passed_in_outcome", `{"passed":true,"scenarios":[
			{"name":"s0","target_outcomes":[
				{"target":"eval","status":"ok","passed":null,"canonical_digest":"d1"},
				{"target":"go","status":"ok","passed":true,"canonical_digest":"d1"},
				{"target":"js","status":"ok","passed":true,"canonical_digest":"d1"}
			]}
		]}`},
		{"scenario_passed_false", `{"passed":true,"scenarios":[
			{"scenario":"s0","passed":false,"target_outcomes":[
				{"target":"eval","status":"ok","passed":true,"canonical_digest":"d1"},
				{"target":"go","status":"ok","passed":true,"canonical_digest":"d1"},
				{"target":"js","status":"ok","passed":true,"canonical_digest":"d1"}
			]}
		]}`},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseFaricTestJSON([]byte(tc.raw)); err == nil {
				t.Fatalf("expected parseFaricTestJSON to reject %s", tc.name)
			}
		})
	}
}
