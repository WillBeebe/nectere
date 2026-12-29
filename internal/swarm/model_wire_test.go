package swarm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// This fixture was generated with this same builder against unmodified
// 2f8fe99, before the model/state extraction and Native V3 cutover. All
// canonical sample bytes stay locked 1:1 against testdata/model_wire_2f8fe99.json,
// post-baseline optional fields (MetricOutcome, GatePin) are excluded here and
// checked in TestV3CustodyWireCompatibility, and AccordRecord.{Outcome,SuccessorSpecs}
// lock the V3 type migration (model.AccordOutcome, nex.ProtocolSpecV3).
const (
	v3WireSchemaHash  = "927aa94c2765e674f201e7e0c377581cd16902748417b70f23222d793b690848"
	v3WireRecordCount = 64
)

func TestModelWireCompatibilityWithBaseline(t *testing.T) {
	type wireFixturePayload struct {
		BaselineSHA string                          `json:"baseline_sha"`
		SchemaHash  string                          `json:"schema_hash"`
		RecordCount int                             `json:"record_count"`
		Samples     map[string]historicalWireSample `json:"samples"`
	}
	wantRaw, err := os.ReadFile("testdata/model_wire_2f8fe99.json")
	if err != nil {
		t.Fatal(err)
	}
	var want, got wireFixturePayload
	if err := json.Unmarshal(wantRaw, &want); err != nil {
		t.Fatal(err)
	}
	gotRaw := historicalWireFixture(t)
	if err := json.Unmarshal(gotRaw, &got); err != nil {
		t.Fatal(err)
	}
	if got.BaselineSHA != want.BaselineSHA {
		t.Fatalf("baseline_sha = %q, want %q", got.BaselineSHA, want.BaselineSHA)
	}
	if got.SchemaHash != v3WireSchemaHash || got.RecordCount != v3WireRecordCount {
		t.Fatalf("V3 schema drift detected (got hash=%s count=%d, want hash=%s count=%d)\n%s",
			got.SchemaHash, got.RecordCount, v3WireSchemaHash, v3WireRecordCount, gotRaw)
	}
	if len(got.Samples) != len(want.Samples) {
		t.Fatalf("sample count = %d, want %d", len(got.Samples), len(want.Samples))
	}
	for name, wantSample := range want.Samples {
		gotSample, ok := got.Samples[name]
		if !ok {
			t.Fatalf("missing historical wire sample %q", name)
		}
		if gotSample.Hash != wantSample.Hash || !bytes.Equal(gotSample.JSON, wantSample.JSON) {
			t.Fatalf("historical wire sample %q differs from baseline 2f8fe99:\ngot:  %s (%s)\nwant: %s (%s)",
				name, gotSample.JSON, gotSample.Hash, wantSample.JSON, wantSample.Hash)
		}
	}
}

func TestRequiredMethodWireFormat(t *testing.T) {
	for name, tag := range map[string]string{
		"ReproductionSHA256":   "reproduction_sha256",
		"AggregationSHA256":    "aggregation_sha256",
		"CounterexampleSHA256": "counterexample_sha256",
	} {
		field, ok := reflect.TypeFor[TaskRecord]().FieldByName(name)
		if !ok || field.Type != reflect.TypeFor[string]() || field.Tag.Get("json") != tag+",omitempty" {
			t.Fatalf("unexpected %s field: %+v", name, field)
		}
		pin := nex.Hash(name)
		var rec TaskRecord
		if err := json.Unmarshal([]byte(fmt.Sprintf(`{"%s":"%s"}`, tag, pin)), &rec); err != nil {
			t.Fatal(err)
		}
		if taskMethod(&rec).pin != pin {
			t.Fatalf("lost %s on decode", name)
		}
		raw, err := json.Marshal(rec)
		if err != nil || !bytes.Contains(raw, []byte(fmt.Sprintf(`"%s":"%s"`, tag, pin))) {
			t.Fatalf("lost %s on encode: %s (%v)", name, raw, err)
		}
	}
}

type historicalWireField struct {
	Name, Type, Tag string
	Anonymous       bool
}

type historicalWireSample struct {
	JSON json.RawMessage `json:"json"`
	Hash string          `json:"hash"`
}

// Optional presentation and interaction metadata was added after 2f8fe99.
// Keep the historical sample bytes intact and lock each new tag separately.
func optionalOutcomeFields() map[reflect.Type]map[string]string {
	return map[reflect.Type]map[string]string{
		reflect.TypeFor[AttentionEvent](): {
			"Revision": "revision", "RequestDigest": "request_digest", "DecisionDigest": "decision_digest", "DecisionState": "decision_state",
		},
		reflect.TypeFor[SwarmSnapshot](): {
			"AutoDispatchExplicit": "auto_dispatch_explicit",
			"DeliveryTargets":      "delivery_targets", "GuidedReview": "guided_review",
			"Planner": "planner", "RefinePlan": "refine_plan", "RefinementPasses": "refinement_passes",
		},
		reflect.TypeFor[SwarmSummary](): {"Outcome": "outcome"},
	}
}

func TestOutcomeMetadataWireCompatibility(t *testing.T) {
	for typ, fields := range optionalOutcomeFields() {
		raw, err := json.Marshal(reflect.Zero(typ).Interface())
		if err != nil {
			t.Fatal(err)
		}
		var empty map[string]json.RawMessage
		if err := json.Unmarshal(raw, &empty); err != nil {
			t.Fatal(err)
		}
		for name, tag := range fields {
			f, ok := typ.FieldByName(name)
			if !ok || f.Tag.Get("json") != tag+",omitempty" || empty[tag] != nil {
				t.Fatalf("expected optional %v.%s as %q, got %+v", typ, name, tag, f)
			}
			value := `"sample"`
			switch name {
			case "AutoDispatchExplicit", "GuidedReview", "RefinePlan":
				value = "true"
			case "RefinementPasses":
				value = "3"
			case "DeliveryTargets":
				value = `[{"namespace":"release","target_sha256":"example","required":true}]`
			}
			decoded := reflect.New(typ)
			if err := json.Unmarshal([]byte(fmt.Sprintf(`{"%s":%s}`, tag, value)), decoded.Interface()); err != nil {
				t.Fatal(err)
			}
			enc, err := json.Marshal(decoded.Interface())
			if err != nil || !bytes.Contains(enc, []byte(fmt.Sprintf(`"%s":%s`, tag, value))) {
				t.Fatalf("lost %s on round trip: %v", tag, err)
			}
		}
	}
}

func historicalWireFixture(t *testing.T) []byte {
	optional := optionalOutcomeFields()
	t.Helper()
	// Named Go types intentionally moved packages. Reflection PkgPath is not
	// a preserved API; normalize only those known ownership moves when checking
	// the complete exported field/type/tag closure of these persisted records.
	schema := make(map[string][]historicalWireField)
	var describe func(reflect.Type) string
	describe = func(typ reflect.Type) string {
		if typ.Name() != "" {
			pkg := typ.PkgPath()
			// The v2 module suffix changes Go identity, not the stored record.
			// Keep the original schema hash and every external package path.
			const original = "github.com/WillBeebe/nectere"
			if relative, ok := strings.CutPrefix(pkg, original+"/v2/"); ok {
				pkg = original + "/" + relative
			}
			for _, moved := range []string{"/internal/swarm/model", "/internal/swarm/state", "/internal/lsclient/model", "/internal/worktree/model"} {
				if strings.HasSuffix(pkg, moved) {
					pkg = strings.TrimSuffix(pkg, moved) + strings.TrimSuffix(strings.TrimSuffix(moved, "/model"), "/state")
					break
				}
			}
			name := pkg + "." + typ.Name()
			if typ.Kind() == reflect.Struct {
				if _, seen := schema[name]; !seen {
					schema[name] = nil
					for i := range typ.NumField() {
						field := typ.Field(i)
						if _, ok := optional[typ][field.Name]; ok {
							continue
						}
						// Optional post-baseline fields (verified explicitly in dedicated tests);
						// keep comparing every historical field and sample byte against 2f8fe99.
						if (typ == reflect.TypeFor[TaskRecord]() || typ == reflect.TypeFor[ReviewRecord]()) && field.Name == "ModelGuide" {
							continue
						}
						if typ == reflect.TypeFor[TaskRecord]() && (field.Name == "ClaimModelSHA256" || field.Name == "ReportModelStable") {
							continue
						}
						if typ == reflect.TypeFor[TaskRecord]() && (field.Name == "ReproductionSHA256" || field.Name == "AggregationSHA256" || field.Name == "CounterexampleSHA256" ||
							field.Name == "ReviewSubjectDigest" || field.Name == "ReviewSlotSettlementDigest" || field.Name == "ReviewSlotState" ||
							field.Name == "RecheckTargetClaimID" || field.Name == "RecheckRepairKey" || field.Name == "HeavyComputeExplicit") {
							continue
						}
						if typ == reflect.TypeFor[ReviewRecord]() && (field.Name == "SlotID" || field.Name == "SlotVerdictDigest" || field.Name == "AssignmentEpoch") {
							continue
						}
						if typ == reflect.TypeFor[MemberRecord]() {
							switch field.Name {
							case "ActualTransport",
								"TransportFallback",
								"PinDecision",
								"BlockedOnPkg",
								"BlockedOnTask",
								"BlockedOnMember",
								"ParkedSince",
								"LastPkgProbeAt",
								"MaxWaitSec",
								"RedProbeFailures":
								continue
							}
						}
						if typ == reflect.TypeFor[BlackboardEntry]() && (field.Name == "SignerPublicID" || field.Name == "Signature") {
							continue
						}
						if typ == reflect.TypeFor[DynamicModelPolicy]() {
							switch field.Name {
							case "ExperimentID",
								"ParentMidTaskComlinkEnabled",
								"CacheBreakEvenGate",
								"SingleJumpOnCacheBust",
								"CrossTierEscalation",
								"EscalationAllRoles":
								continue
							}
						}
						if typ == reflect.TypeFor[SwarmSnapshot]() && field.Name == "MetricOutcome" {
							continue
						}
						if typ == reflect.TypeFor[AccordRecord]() && field.Name == "GatePin" {
							continue
						}
						if field.IsExported() {
							schema[name] = append(schema[name], historicalWireField{field.Name, describe(field.Type), string(field.Tag), field.Anonymous})
						}
					}
				}
			}
			return name + ":" + typ.Kind().String()
		}
		switch typ.Kind() {
		case reflect.Pointer:
			return "*" + describe(typ.Elem())
		case reflect.Slice:
			return "[]" + describe(typ.Elem())
		case reflect.Array:
			return fmt.Sprintf("[%d]%s", typ.Len(), describe(typ.Elem()))
		case reflect.Map:
			return "map[" + describe(typ.Key()) + "]" + describe(typ.Elem())
		default:
			return typ.String()
		}
	}
	for _, typ := range []reflect.Type{reflect.TypeFor[SwarmSnapshot](), reflect.TypeFor[BoardEntry](), reflect.TypeFor[BlackboardEntry](), reflect.TypeFor[PendingTaskDep](), reflect.TypeFor[EvidenceProtocolSpec]()} {
		describe(typ)
	}
	samples := make(map[string]historicalWireSample)
	add := func(name string, value any) {
		t.Helper()
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		samples[name] = historicalWireSample{raw, nex.Hash(value)}
	}
	decode := func(name, raw string, value any) {
		t.Helper()
		if err := json.Unmarshal([]byte(raw), value); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		add(name, value)
	}
	add("snapshot_zero", SwarmSnapshot{})
	add("board_zero", BoardEntry{})
	add("blackboard_zero", BlackboardEntry{})
	decode("snapshot_current_fields", `{
		"swarm_id":"swarm","status":"active","placement_policy":"prefer_mesh","paused":true,"archived":true,
		"members":{"worker":{"name":"worker","role":"worker","worktree":{"repo_root":"/repo","path":"/worktree","uri":"file:///worktree","branch":"branch","base_commit":"base"}}},
		"tasks":{"old":{"name":"old","status":"superseded","generation":3,"heavy_compute":true,
			"pending_deps":["upstream"],"superseded_by":["new"],"superseded_from":"previous","bypassed_by_task":"other","bypassed_by_gate":"gate",
			"hold_reason":"review","pre_hold_status":"active","spec_revision":2,"prior_task_ids":["task-v1"],
			"lifecycle_receipt":{"version":1,"swarm_id":"swarm","task_name":"old","task_id":"task-v2","from_status":"active","to_status":"superseded","reason":"replacement","superseded_by":["new"],"actor":"coordinator","authority_pub_id":"authority","timestamp":"2026-12-11T12:00:00Z","signature":"signed"}}},
		"accords":{},"attention":[{"id":"question","questions":[{"question":"Proceed?","options":[{"id":"yes","text":"Yes"}],"isMultiSelect":true,"selectedOptionIds":["yes"],"writeInResponse":"Proceed"}]}]
	}`, &SwarmSnapshot{})
	decode("board", `{"swarm_id":"swarm","seq":7,"kind":"commitment","action":"witness_reviewed","author":"witness","mentions":["coordinator"],"task_name":"task","channel":"task:task","text":"Reviewed <report>","receipt_hash":"receipt","head":"head","meta":{"all_reviewed":"true","dissent":"false"},"timestamp":"2026-12-11T12:00:00Z"}`, &BoardEntry{})
	decode("blackboard", `{"swarm_id":"swarm","seq":2,"id":"finding","kind":"fact","domain":"protocol","files":["internal/swarm/types.go"],"title":"Wire compatibility","body":"Keep tags","status":"active","supersedes_id":"earlier","evidence_ref":"receipt","author":"witness","created_at":"2026-12-11T12:00:00Z","prev_sha256":"previous","entry_sha256":"entry"}`, &BlackboardEntry{})
	decode("dependency_shorthand", `"upstream"`, &PendingTaskDep{})
	decode("dependency_object", `{"input":"source","task_name":"upstream","outcome":"accepted","slot":"report","on_skip":"continue"}`, &PendingTaskDep{})
	decode("evidence_hash", `"`+strings.Repeat("a", 64)+`"`, &EvidenceProtocolSpec{})
	decode("evidence_task", `"Research / audit"`, &EvidenceProtocolSpec{})
	decode("evidence_object", `{"id":"evidence","protocol_id":"protocol","task_name":"task","expected_head":"head","expected_authority":"authority"}`, &EvidenceProtocolSpec{})
	fixture := struct {
		BaselineSHA string                          `json:"baseline_sha"`
		SchemaHash  string                          `json:"schema_hash"`
		RecordCount int                             `json:"record_count"`
		Samples     map[string]historicalWireSample `json:"samples"`
	}{"2f8fe99", nex.Hash(schema), len(schema), samples}
	raw, err := json.MarshalIndent(fixture, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return append(raw, '\n')
}

// Test the new optional wire fields independently of the historical fixture.
// Old snapshots have no guide metadata and continue to produce identical bytes.
func TestModelGuideWireCompatibility(t *testing.T) {
	a := reviewGuide(&MemberRecord{ModelEnum: "review-specialist"}, nil)
	for _, value := range []any{
		TaskRecord{ModelGuide: a, ClaimModelSHA256: nex.Hash("worker"), ReportModelStable: true},
		ReviewRecord{ModelGuide: a},
	} {
		typ := reflect.TypeOf(value)
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		empty, err := json.Marshal(reflect.Zero(typ).Interface())
		if err != nil {
			t.Fatal(err)
		}
		tags := []string{"model_guide"}
		if typ == reflect.TypeFor[TaskRecord]() {
			tags = append(tags, "claim_model_sha256", "report_model_stable")
		}
		for _, tag := range tags {
			token := []byte(fmt.Sprintf(`"%s":`, tag))
			if bytes.Contains(empty, token) || !bytes.Contains(raw, token) {
				t.Fatalf("unexpected optional tag %q on %v", tag, typ)
			}
		}
		copy := reflect.New(typ)
		if err := json.Unmarshal(raw, copy.Interface()); err != nil || !reflect.DeepEqual(copy.Elem().Interface(), value) {
			t.Fatalf("guide round trip on %v: %v", typ, err)
		}
	}
}

func TestRoadmapOptionalWireCompatibility(t *testing.T) {
	ts := time.Date(2026, 12, 19, 8, 0, 0, 0, time.UTC)
	cases := []struct {
		value any
		tags  []string
	}{
		{
			value: BlackboardEntry{SignerPublicID: "pub-123", Signature: []byte("sig-bytes")},
			tags:  []string{"signer_public_id", "signature"},
		},
		{
			value: TaskRecord{RecheckTargetClaimID: "claim-1", RecheckRepairKey: "repair-1", HeavyComputeExplicit: true},
			tags:  []string{"recheck_target_claim_id", "recheck_repair_key", "heavy_compute_explicit"},
		},
		{
			value: MemberRecord{
				BlockedOnPkg:     "./internal/pkg",
				BlockedOnTask:    "t1",
				BlockedOnMember:  "w2",
				ParkedSince:      ts,
				LastPkgProbeAt:   ts,
				MaxWaitSec:       120,
				RedProbeFailures: 2,
			},
			tags: []string{"blocked_on_pkg", "blocked_on_task", "blocked_on_member", "parked_since", "last_pkg_probe_at", "max_wait_sec", "red_probe_failures"},
		},
	}
	for _, tc := range cases {
		typ := reflect.TypeOf(tc.value)
		raw, err := json.Marshal(tc.value)
		if err != nil {
			t.Fatal(err)
		}
		empty, err := json.Marshal(reflect.Zero(typ).Interface())
		if err != nil {
			t.Fatal(err)
		}
		for _, tag := range tc.tags {
			tok := []byte(fmt.Sprintf(`"%s":`, tag))
			if bytes.Contains(empty, tok) || !bytes.Contains(raw, tok) {
				t.Fatalf("unexpected optional tag %q on %v (empty=%s raw=%s)", tag, typ, empty, raw)
			}
		}
		decoded := reflect.New(typ)
		if err := json.Unmarshal(raw, decoded.Interface()); err != nil || !reflect.DeepEqual(decoded.Elem().Interface(), tc.value) {
			t.Fatalf("roadmap wire round trip on %v: err=%v got=%+v want=%+v", typ, err, decoded.Elem().Interface(), tc.value)
		}
	}
}

func TestV3CustodyWireCompatibility(t *testing.T) {
	cases := []struct {
		value any
		tags  []string
	}{
		{
			value: SwarmSnapshot{
				MetricOutcome: &model.MetricRootOutcome{
					Version:  1,
					EndMS:    1700000000000,
					Tasks:    4,
					Accepted: 3,
					Elapsed:  [4]uint64{10, 20, 30, 40},
					Rework:   [4]uint64{1, 0, 0, 0},
				},
			},
			tags: []string{"metric_root_outcome"},
		},
		{
			value: AccordRecord{
				GatePin: &CustodyGatePin{
					RuntimeMode:    "enforce",
					CustodyABI:     "fari4-v1",
					CustodyProfile: "paillier-3072",
					SourceSHA256:   nex.Hash("custody-bin"),
					Privacy:        nex.BallotPrivacyTwoPhaseSealed,
					LocalCustody:   true,
					Provider:       CustodyProviderIdentity{ID: "fari4/native", Revision: "v4", Profile: "ct"},
				},
			},
			tags: []string{"gate_pin"},
		},
		{
			value: ReviewRecord{
				SlotID:            "slot-1",
				SlotVerdictDigest: nex.Hash("verdict"),
				AssignmentEpoch:   2,
			},
			tags: []string{"slot_id", "slot_verdict_digest", "assignment_epoch"},
		},
		{
			value: TaskRecord{
				ReviewSubjectDigest:        nex.Hash("subject"),
				ReviewSlotSettlementDigest: nex.Hash("settlement"),
				ReviewSlotState: &model.ReviewSlotTaskState{
					SubjectDigest: nex.Hash("subject"),
					StageID:       "stage-1",
					Slots: []model.ReviewSlotAssignmentRef{
						{SlotID: "slot-1", CurrentMember: "v1", CurrentEpoch: 1},
					},
				},
			},
			tags: []string{"review_subject_digest", "review_slot_settlement_digest", "review_slot_state"},
		},
	}
	for _, tc := range cases {
		typ := reflect.TypeOf(tc.value)
		raw, err := json.Marshal(tc.value)
		if err != nil {
			t.Fatal(err)
		}
		empty, err := json.Marshal(reflect.Zero(typ).Interface())
		if err != nil {
			t.Fatal(err)
		}
		for _, tag := range tc.tags {
			tok := []byte(fmt.Sprintf(`"%s":`, tag))
			if bytes.Contains(empty, tok) || !bytes.Contains(raw, tok) {
				t.Fatalf("unexpected optional tag %q on %v (empty=%s raw=%s)", tag, typ, empty, raw)
			}
		}
		decoded := reflect.New(typ)
		if err := json.Unmarshal(raw, decoded.Interface()); err != nil || !reflect.DeepEqual(decoded.Elem().Interface(), tc.value) {
			t.Fatalf("v3 custody wire round trip on %v: err=%v got=%+v want=%+v", typ, err, decoded.Elem().Interface(), tc.value)
		}
	}
}
