package compute

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/pactum"
)

func contractTestHash(label string) string {
	sum := sha256.Sum256([]byte(label))
	return hex.EncodeToString(sum[:])
}

func contractTestKeys(t *testing.T) (owner, provider pactum.Keypair, pins map[string]string) {
	t.Helper()
	var ownerSeed, providerSeed [ed25519.SeedSize]byte
	ownerSeed[0] = 0x11
	providerSeed[0] = 0x22
	var err error
	owner, err = pactum.KeypairFromSeed("mac-host", ownerSeed)
	if err != nil {
		t.Fatalf("owner keypair: %v", err)
	}
	provider, err = pactum.KeypairFromSeed("elora-host", providerSeed)
	if err != nil {
		t.Fatalf("provider keypair: %v", err)
	}
	pins = map[string]string{
		owner.PartyID:    owner.PublicKey,
		provider.PartyID: provider.PublicKey,
	}
	return owner, provider, pins
}

func contractTestJob() Job {
	return Job{
		Request: fabrica.ReserveRequest{
			RequestID:       "req-0001",
			Owner:           "mac-host",
			CPUMilli:        2000,
			MemoryMiB:       4096,
			DurationSeconds: 120,
			MaxBudget:       50,
			Packing:         fabrica.PackingBestFit,
			RequiredLabels:  map[string]string{"arch": "arm64"},
			AllowedMachines: []string{"elora-host"},
		},
		TaskID:        contractTestHash("task-1"),
		Generation:    1,
		Provider:      "elora-host",
		Profile:       "go-build-v1",
		Isolation:     Isolated,
		ProfileDigest: contractTestHash("profile-go-build-v1"),
		Outputs:       []string{"out/binary", "out/report.json"},
		MaxCharge:     100,
		Deadline:      time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC),
		Paid: &Allowance{
			Account: "acct-primary",
			Bucket:  "bucket-pro",
			Reset:   time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC),
			Units:   10,
		},
	}
}

func contractTestSignedRequest(t *testing.T, j Job, owner, provider pactum.Keypair, pins map[string]string) Request {
	t.Helper()
	a1, err := Approve(j, owner)
	if err != nil {
		t.Fatalf("Approve(owner): %v", err)
	}
	a2, err := Approve(j, provider)
	if err != nil {
		t.Fatalf("Approve(provider): %v", err)
	}
	agr, err := Bind(j, []pactum.Approval{a1, a2}, pins)
	if err != nil {
		t.Fatalf("Bind: %v", err)
	}
	return Request{
		Job:       j,
		Agreement: agr,
	}
}

// contractSpecFromArgs mirrors comlink-client/internal/agreement.TwoPartyWithTerms
// (and MultiPartyWithTerms) to verify real end-to-end wire compatibility with
// Comlink's agreement_open MCP tool.
func contractSpecFromArgs(t *testing.T, args map[string]any, initiator, worker nex.Public, witnesses ...nex.Public) (nex.ProtocolSpec, string) {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal AgreementArgs: %v", err)
	}
	// Mirror Comlink's pinned MCP SDK v1.4.1 tool argument handling
	// (mcp/tool.go:84-99): decode into map[string]any (float64 numbers) and
	// re-marshal before typed decoding so any numeric precision loss surfaces.
	var mcpMap map[string]any
	if err := json.Unmarshal(raw, &mcpMap); err != nil {
		t.Fatalf("unmarshal AgreementArgs into MCP map[string]any: %v", err)
	}
	wire, err := json.Marshal(mcpMap)
	if err != nil {
		t.Fatalf("remarshal MCP map[string]any: %v", err)
	}
	var in struct {
		Call    string `json:"call"`
		Purpose string `json:"purpose"`
		Outcome string `json:"outcome"`
		Scope   string `json:"scope"`
		Nonce   string `json:"nonce"`
		Terms   struct {
			Version           int      `json:"version"`
			TaskID            string   `json:"task_id"`
			Generation        uint64   `json:"generation"`
			SpecificationHash string   `json:"specification_hash"`
			AcceptanceHash    string   `json:"acceptance_hash"`
			FailurePolicyHash string   `json:"failure_policy_hash"`
			LimitsHash        string   `json:"limits_hash"`
			WorkByHeight      uint64   `json:"work_by_height"`
			ReturnByHeight    uint64   `json:"return_by_height"`
			DissentPolicy     string   `json:"dissent_policy"`
			SuccessArtifacts  []string `json:"success_artifacts"`
			FailureArtifacts  []string `json:"failure_artifacts"`
		} `json:"terms"`
	}
	dec := json.NewDecoder(strings.NewReader(string(wire)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		t.Fatalf("AgreementArgs does not match Comlink agreement_open schema: %v", err)
	}
	grant := func(id string, actor nex.Public, perms ...nex.ProtocolPermission) nex.RoleGrant {
		return nex.RoleGrant{
			ID:                 id,
			Actor:              actor.ID(),
			Label:              id,
			Scope:              in.Scope,
			Permissions:        perms,
			ExpiresAtHeight:    in.Terms.ReturnByHeight,
			LimitsHash:         in.Terms.LimitsHash,
			EvidenceObligation: in.Terms.AcceptanceHash,
		}
	}
	participants := []nex.Public{initiator, worker}
	roles := []nex.RoleGrant{
		grant("initiator", initiator, nex.PermitCommit, nex.PermitDecide, nex.PermitReturn),
		grant("worker", worker, nex.PermitWork, nex.PermitReturn),
	}
	var reqWitnesses []string
	for i, w := range witnesses {
		participants = append(participants, w)
		reqWitnesses = append(reqWitnesses, w.ID())
		roleID := "witness"
		if len(witnesses) > 1 {
			roleID = "witness-" + string(rune('0'+i))
		}
		roles = append(roles, grant(roleID, w, nex.PermitReview))
	}
	spec := nex.ProtocolSpec{
		Version:           in.Terms.Version,
		TaskID:            in.Terms.TaskID,
		Generation:        in.Terms.Generation,
		Nonce:             in.Nonce,
		Purpose:           in.Purpose,
		IntendedOutcome:   in.Outcome,
		Scope:             in.Scope,
		SpecificationHash: in.Terms.SpecificationHash,
		AcceptanceHash:    in.Terms.AcceptanceHash,
		FailurePolicyHash: in.Terms.FailurePolicyHash,
		Initiator:         initiator.ID(),
		Participants:      participants,
		Roles:             roles,
		WorkByHeight:      in.Terms.WorkByHeight,
		ReturnByHeight:    in.Terms.ReturnByHeight,
		RequiredWitnesses: reqWitnesses,
		DissentPolicy:     in.Terms.DissentPolicy,
		Return: nex.ReturnRequirements{
			SuccessArtifacts:   in.Terms.SuccessArtifacts,
			FailureArtifacts:   in.Terms.FailureArtifacts,
			AllowedDisposition: []string{"retry", "continue", "refuse"},
			AllowSuccessors:    true,
		},
		MaxEvents: 32,
	}
	proto, err := nex.NewProtocol(spec)
	if err != nil {
		t.Fatalf("nex.NewProtocol(spec): %v", err)
	}
	return spec, proto.View().ID
}

func contractTestNexPublic(t *testing.T) nex.Public {
	t.Helper()
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity: %v", err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatalf("id.Public: %v", err)
	}
	return pub
}

func TestContractEndToEndAndDeterminism(t *testing.T) {
	owner, provider, pins := contractTestKeys(t)
	j := contractTestJob()

	if err := ValidateJob(j); err != nil {
		t.Fatalf("ValidateJob: %v", err)
	}

	// Deterministic JobDigest across timezone representation and JSON round-trip.
	d1 := JobDigest(j)
	if !contractValidHexSHA256(d1) {
		t.Fatalf("JobDigest = %q, want 64-char lowercase hex sha256", d1)
	}
	pst := time.FixedZone("PST", -8*3600)
	jLocal := j
	jLocal.Deadline = j.Deadline.In(pst)
	paidCopy := *j.Paid
	paidCopy.Reset = paidCopy.Reset.In(pst)
	jLocal.Paid = &paidCopy
	if d2 := JobDigest(jLocal); d2 != d1 {
		t.Fatalf("JobDigest differed across timezone representations: %q != %q", d2, d1)
	}
	wireBytes, err := json.Marshal(j)
	if err != nil {
		t.Fatalf("marshal job: %v", err)
	}
	var jRoundTrip Job
	if err := json.Unmarshal(wireBytes, &jRoundTrip); err != nil {
		t.Fatalf("unmarshal job: %v", err)
	}
	if d3 := JobDigest(jRoundTrip); d3 != d1 {
		t.Fatalf("JobDigest differed after JSON round-trip: %q != %q", d3, d1)
	}

	// Deterministic replayable approvals (no wall clock).
	aOwner1, err := Approve(j, owner)
	if err != nil {
		t.Fatalf("Approve(owner) #1: %v", err)
	}
	aOwner2, err := Approve(jLocal, owner)
	if err != nil {
		t.Fatalf("Approve(owner) #2: %v", err)
	}
	if aOwner1 != aOwner2 {
		t.Fatalf("Approve is not deterministic: %+v != %+v", aOwner1, aOwner2)
	}
	if aOwner1.ApprovedAt != "" {
		t.Fatalf("ApprovedAt = %q, want empty (no wall clock)", aOwner1.ApprovedAt)
	}
	aProv, err := Approve(j, provider)
	if err != nil {
		t.Fatalf("Approve(provider): %v", err)
	}

	// Order-independent Bind.
	agr1, err := Bind(j, []pactum.Approval{aOwner1, aProv}, pins)
	if err != nil {
		t.Fatalf("Bind forward: %v", err)
	}
	agr2, err := Bind(j, []pactum.Approval{aProv, aOwner1}, pins)
	if err != nil {
		t.Fatalf("Bind reversed: %v", err)
	}
	if agr1.AgreementDigest != agr2.AgreementDigest {
		t.Fatalf("Bind digest depended on approval order: %q != %q", agr1.AgreementDigest, agr2.AgreementDigest)
	}

	// VerifyRequest succeeds BEFORE ProtocolID is set.
	req := Request{Job: j, Agreement: agr1}
	if err := VerifyRequest(req, pins); err != nil {
		t.Fatalf("VerifyRequest before agreement_open: %v", err)
	}

	// AgreementArgs matches Comlink agreement_open schema and ignores ProtocolID.
	argsBefore := AgreementArgs("call-123", req)
	terms, ok := argsBefore["terms"].(map[string]any)
	if !ok {
		t.Fatalf("AgreementArgs terms missing or wrong type: %T", argsBefore["terms"])
	}
	if argsBefore["call"] != "call-123" {
		t.Fatalf("call = %v, want call-123", argsBefore["call"])
	}
	if terms["version"] != nex.ProtocolVersionV2 {
		t.Fatalf("version = %v, want %d", terms["version"], nex.ProtocolVersionV2)
	}
	if terms["task_id"] != j.TaskID {
		t.Fatalf("task_id = %v, want %s", terms["task_id"], j.TaskID)
	}
	if terms["generation"] != j.Generation {
		t.Fatalf("generation = %v, want %d", terms["generation"], j.Generation)
	}
	if terms["specification_hash"] != d1 {
		t.Fatalf("specification_hash = %v, want %s", terms["specification_hash"], d1)
	}
	wantLimits := strings.TrimPrefix(agr1.AgreementDigest, "sha256:")
	if terms["limits_hash"] != wantLimits {
		t.Fatalf("limits_hash = %v, want %s", terms["limits_hash"], wantLimits)
	}
	wantWorkBy := uint64(j.Deadline.Unix())
	if terms["work_by_height"] != wantWorkBy {
		t.Fatalf("work_by_height = %v, want %d", terms["work_by_height"], wantWorkBy)
	}
	if terms["return_by_height"] != wantWorkBy+300 {
		t.Fatalf("return_by_height = %v, want %d", terms["return_by_height"], wantWorkBy+300)
	}

	// Real Nexum v2 ProtocolSpec built from AgreementArgs passes CheckProtocol.
	initPub := contractTestNexPublic(t)
	workPub := contractTestNexPublic(t)
	spec, protoID := contractSpecFromArgs(t, argsBefore, initPub, workPub)
	req.ProtocolID = protoID

	// VerifyRequest still succeeds AFTER ProtocolID is set (and AgreementArgs ignores ProtocolID).
	if err := VerifyRequest(req, pins); err != nil {
		t.Fatalf("VerifyRequest after agreement_open: %v", err)
	}
	argsAfter := AgreementArgs("call-123", req)
	b1, _ := json.Marshal(argsBefore)
	b2, _ := json.Marshal(argsAfter)
	if string(b1) != string(b2) {
		t.Fatalf("AgreementArgs depended on ProtocolID:\nbefore=%s\nafter=%s", b1, b2)
	}

	if err := CheckProtocol(req, spec, initPub.ID(), workPub.ID()); err != nil {
		t.Fatalf("CheckProtocol valid two-party: %v", err)
	}

	// Unpinned 3rd-party witness injection must be rejected by two-party CheckProtocol.
	witPub := contractTestNexPublic(t)
	specWit, protoIDWit := contractSpecFromArgs(t, argsBefore, initPub, workPub, witPub)
	reqWit := req
	reqWit.ProtocolID = protoIDWit
	if err := CheckProtocol(reqWit, specWit, initPub.ID(), workPub.ID()); err == nil {
		t.Fatal("CheckProtocol accepted unpinned 3rd-party witness injection")
	}

	// Cooperative job with slash in profile name and no Paid allowance succeeds end-to-end.
	jCoop := j
	jCoop.Profile = "cooperative-go-build/v1"
	jCoop.Isolation = Cooperative
	jCoop.Paid = nil
	jCoop.MaxCharge = 0
	jCoop.Request.MaxBudget = 0
	reqCoop := contractTestSignedRequest(t, jCoop, owner, provider, pins)
	if err := VerifyRequest(reqCoop, pins); err != nil {
		t.Fatalf("VerifyRequest cooperative unpaid: %v", err)
	}
	coopArgs := AgreementArgs("call-coop", reqCoop)
	coopSpec, coopProtoID := contractSpecFromArgs(t, coopArgs, initPub, workPub)
	reqCoop.ProtocolID = coopProtoID
	if err := CheckProtocol(reqCoop, coopSpec, initPub.ID(), workPub.ID()); err != nil {
		t.Fatalf("CheckProtocol cooperative unpaid: %v", err)
	}
}

func TestValidateJobRejectsInvalidFields(t *testing.T) {
	base := contractTestJob()
	cases := []struct {
		name string
		edit func(*Job)
	}{
		{"non_zero_ttl_with_duration", func(j *Job) { j.Request.TTL = 120 * time.Second }},
		{"non_zero_ttl_without_duration", func(j *Job) { j.Request.DurationSeconds = 0; j.Request.TTL = 120 * time.Second }},
		{"zero_duration", func(j *Job) { j.Request.DurationSeconds = 0 }},
		{"negative_duration", func(j *Job) { j.Request.DurationSeconds = -10 }},
		{"empty_request_id", func(j *Job) { j.Request.RequestID = "" }},
		{"padded_request_id", func(j *Job) { j.Request.RequestID = " req-1" }},
		{"control_char_request_id", func(j *Job) { j.Request.RequestID = "req\x001" }},
		{"empty_owner", func(j *Job) { j.Request.Owner = "" }},
		{"empty_provider", func(j *Job) { j.Provider = "" }},
		{"owner_equals_provider", func(j *Job) { j.Provider = j.Request.Owner; j.Request.AllowedMachines = []string{j.Provider} }},
		{"empty_allowed_machines", func(j *Job) { j.Request.AllowedMachines = nil }},
		{"wrong_allowed_machine", func(j *Job) { j.Request.AllowedMachines = []string{"other-host"} }},
		{"multiple_allowed_machines", func(j *Job) { j.Request.AllowedMachines = []string{"elora-host", "mac-host"} }},
		{"excluded_provider", func(j *Job) { j.Request.ExcludedMachines = []string{"elora-host"} }},
		{"zero_resources", func(j *Job) { j.Request.CPUMilli = 0; j.Request.MemoryMiB = 0; j.Request.Accelerators = nil }},
		{"negative_cpu", func(j *Job) { j.Request.CPUMilli = -1 }},
		{"empty_task_id", func(j *Job) { j.TaskID = "" }},
		{"non_hex_task_id", func(j *Job) { j.TaskID = "task-1" }},
		{"uppercase_task_id", func(j *Job) { j.TaskID = strings.ToUpper(j.TaskID) }},
		{"prefixed_task_id", func(j *Job) { j.TaskID = "sha256:" + j.TaskID }},
		{"zero_generation", func(j *Job) { j.Generation = 0 }},
		{"generation_exceeds_mcp_safe_int", func(j *Job) { j.Generation = (uint64(1) << 53) + 1 }},
		{"generation_max_uint64", func(j *Job) { j.Generation = math.MaxUint64 }},
		{"empty_profile", func(j *Job) { j.Profile = "" }},
		{"empty_isolation", func(j *Job) { j.Isolation = "" }},
		{"unknown_isolation", func(j *Job) { j.Isolation = "docker" }},
		{"empty_profile_digest", func(j *Job) { j.ProfileDigest = "" }},
		{"short_profile_digest", func(j *Job) { j.ProfileDigest = "deadbeef" }},
		{"prefixed_profile_digest", func(j *Job) { j.ProfileDigest = "sha256:" + j.ProfileDigest }},
		{"empty_outputs", func(j *Job) { j.Outputs = nil }},
		{"too_many_outputs", func(j *Job) {
			j.Outputs = make([]string, 33)
			for i := range j.Outputs {
				j.Outputs[i] = "out/" + string(rune('a'+i%26)) + string(rune('0'+i/26))
			}
		}},
		{"duplicate_outputs", func(j *Job) { j.Outputs = []string{"out/a", "out/a"} }},
		{"empty_output_entry", func(j *Job) { j.Outputs = []string{""} }},
		{"absolute_output_path", func(j *Job) { j.Outputs = []string{"/etc/passwd"} }},
		{"traversal_output_path", func(j *Job) { j.Outputs = []string{"../secret"} }},
		{"dot_output_path", func(j *Job) { j.Outputs = []string{"."} }},
		{"backslash_output_path", func(j *Job) { j.Outputs = []string{`out\bin`} }},
		{"unclean_output_path", func(j *Job) { j.Outputs = []string{"out//bin"} }},
		{"whitespace_prefixed_basename", func(j *Job) { j.Outputs = []string{"out/ report.json"} }},
		{"whitespace_suffixed_dir_segment", func(j *Job) { j.Outputs = []string{"out /report.json"} }},
		{"whitespace_nested_segment", func(j *Job) { j.Outputs = []string{"out/ sub/report.json"} }},
		{"conflicting_output_ancestor_first", func(j *Job) { j.Outputs = []string{"out/a", "out/a/report.json"} }},
		{"conflicting_output_descendant_first", func(j *Job) { j.Outputs = []string{"out/a/report.json", "out/a"} }},
		{"paid_reset_year_1969", func(j *Job) { p := *j.Paid; p.Reset = time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC); j.Paid = &p }},
		{"paid_reset_year_2201", func(j *Job) { p := *j.Paid; p.Reset = time.Date(2201, 1, 1, 0, 0, 0, 0, time.UTC); j.Paid = &p }},
		{"negative_max_charge", func(j *Job) { j.MaxCharge = -1 }},
		{"request_budget_exceeds_max_charge", func(j *Job) { j.MaxCharge = 25; j.Request.MaxBudget = 50 }},
		{"zero_deadline", func(j *Job) { j.Deadline = time.Time{} }},
		{"deadline_before_min_height", func(j *Job) { j.Deadline = time.Unix(1, 0).UTC() }},
		{"deadline_window_underflows_epoch", func(j *Job) { j.Deadline = time.Unix(60, 0).UTC(); j.Request.DurationSeconds = 120 }},
		{"deadline_year_out_of_range", func(j *Job) { j.Deadline = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC) }},
		{"paid_empty_account", func(j *Job) { p := *j.Paid; p.Account = ""; j.Paid = &p }},
		{"paid_empty_bucket", func(j *Job) { p := *j.Paid; p.Bucket = ""; j.Paid = &p }},
		{"paid_zero_reset", func(j *Job) { p := *j.Paid; p.Reset = time.Time{}; j.Paid = &p }},
		{"paid_zero_units", func(j *Job) { p := *j.Paid; p.Units = 0; j.Paid = &p }},
		{"paid_negative_units", func(j *Job) { p := *j.Paid; p.Units = -5; j.Paid = &p }},
		{"invalid_utf8_required_label_key", func(j *Job) { j.Request.RequiredLabels = map[string]string{"k\xff": "v"} }},
		{"invalid_utf8_required_label_value", func(j *Job) { j.Request.RequiredLabels = map[string]string{"arch": "v\xff"} }},
		{"invalid_utf8_forbidden_label_key", func(j *Job) { j.Request.ForbiddenLabels = map[string]string{"k\xfe": "v"} }},
		{"invalid_utf8_forbidden_label_value", func(j *Job) { j.Request.ForbiddenLabels = map[string]string{"gpu": "v\xfe"} }},
		{"invalid_utf8_accelerator_model", func(j *Job) {
			j.Request.Accelerators = []fabrica.AcceleratorRequirement{{Model: "gpu\xff", Count: 1}}
		}},
		{"invalid_utf8_excluded_machine", func(j *Job) { j.Request.ExcludedMachines = []string{"box\xff"} }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			j := base
			j.Outputs = slices.Clone(base.Outputs)
			j.Request.AllowedMachines = slices.Clone(base.Request.AllowedMachines)
			j.Request.ExcludedMachines = slices.Clone(base.Request.ExcludedMachines)
			if base.Paid != nil {
				p := *base.Paid
				j.Paid = &p
			}
			tc.edit(&j)
			if err := ValidateJob(j); err == nil {
				t.Fatalf("ValidateJob(%s) = nil, want error", tc.name)
			}
		})
	}
}

func TestVerifyRequestTamperAndPinFailures(t *testing.T) {
	owner, provider, pins := contractTestKeys(t)
	j := contractTestJob()
	req := contractTestSignedRequest(t, j, owner, provider, pins)

	// Tamper every single field of Job after binding: VerifyRequest must fail.
	jobTampers := []struct {
		name string
		edit func(*Job)
	}{
		{"request_id", func(x *Job) { x.Request.RequestID += "-x" }},
		{"owner", func(x *Job) { x.Request.Owner = "other-owner" }},
		{"cpu_milli", func(x *Job) { x.Request.CPUMilli++ }},
		{"memory_mib", func(x *Job) { x.Request.MemoryMiB++ }},
		{"duration_seconds", func(x *Job) { x.Request.DurationSeconds++ }},
		{"max_budget", func(x *Job) { x.Request.MaxBudget++ }},
		{"packing", func(x *Job) { x.Request.Packing = fabrica.PackingLowestCost }},
		{"required_labels", func(x *Job) { x.Request.RequiredLabels = map[string]string{"arch": "amd64"} }},
		{"forbidden_labels", func(x *Job) { x.Request.ForbiddenLabels = map[string]string{"gpu": "none"} }},
		{"accelerators", func(x *Job) {
			x.Request.Accelerators = []fabrica.AcceleratorRequirement{{Model: "gpu", Count: 1}}
		}},
		{"excluded_machines", func(x *Job) { x.Request.ExcludedMachines = []string{"other-box"} }},
		{"non_zero_ttl", func(x *Job) { x.Request.TTL = 120 * time.Second }},
		{"task_id", func(x *Job) { x.TaskID = contractTestHash("task-2") }},
		{"generation", func(x *Job) { x.Generation++ }},
		{"provider", func(x *Job) { x.Provider = "other-host"; x.Request.AllowedMachines = []string{"other-host"} }},
		{"profile", func(x *Job) { x.Profile = "go-build-v2" }},
		{"isolation", func(x *Job) { x.Isolation = Cooperative }},
		{"profile_digest", func(x *Job) { x.ProfileDigest = contractTestHash("other-profile") }},
		{"outputs_modify", func(x *Job) { x.Outputs = []string{"out/binary", "out/tampered.json"} }},
		{"outputs_reorder", func(x *Job) { x.Outputs = []string{"out/report.json", "out/binary"} }},
		{"outputs_add", func(x *Job) { x.Outputs = append(slices.Clone(x.Outputs), "out/extra") }},
		{"max_charge", func(x *Job) { x.MaxCharge++ }},
		{"deadline_sec", func(x *Job) { x.Deadline = x.Deadline.Add(time.Second) }},
		{"deadline_ns", func(x *Job) { x.Deadline = x.Deadline.Add(time.Nanosecond) }},
		{"paid_removed", func(x *Job) { x.Paid = nil }},
		{"paid_account", func(x *Job) { p := *x.Paid; p.Account = "acct-evil"; x.Paid = &p }},
		{"paid_bucket", func(x *Job) { p := *x.Paid; p.Bucket = "bucket-other"; x.Paid = &p }},
		{"paid_reset", func(x *Job) { p := *x.Paid; p.Reset = p.Reset.Add(time.Hour); x.Paid = &p }},
		{"paid_units", func(x *Job) { p := *x.Paid; p.Units++; x.Paid = &p }},
	}

	for _, tc := range jobTampers {
		t.Run("job_tamper_"+tc.name, func(t *testing.T) {
			tampered := req
			tampered.Job.Outputs = slices.Clone(req.Job.Outputs)
			tampered.Job.Request.AllowedMachines = slices.Clone(req.Job.Request.AllowedMachines)
			if req.Job.Paid != nil {
				p := *req.Job.Paid
				tampered.Job.Paid = &p
			}
			tc.edit(&tampered.Job)
			if err := VerifyRequest(tampered, pins); err == nil {
				t.Fatalf("VerifyRequest accepted tampered job (%s)", tc.name)
			}
		})
	}

	// Mutating ProtocolID MUST NOT break VerifyRequest.
	withProto := req
	withProto.ProtocolID = contractTestHash("proto-after-open")
	if err := VerifyRequest(withProto, pins); err != nil {
		t.Fatalf("VerifyRequest failed after setting ProtocolID: %v", err)
	}

	// Agreement tampering.
	t.Run("tamper_signature", func(t *testing.T) {
		bad := req
		bad.Agreement.Approvals = slices.Clone(req.Agreement.Approvals)
		bad.Agreement.Approvals[0].Signature = bad.Agreement.Approvals[1].Signature
		if err := VerifyRequest(bad, pins); err == nil {
			t.Fatal("VerifyRequest accepted swapped signature")
		}
	})
	t.Run("tamper_agreement_digest", func(t *testing.T) {
		bad := req
		bad.Agreement.AgreementDigest = "sha256:" + contractTestHash("fake-agreement")
		if err := VerifyRequest(bad, pins); err == nil {
			t.Fatal("VerifyRequest accepted tampered agreement_digest")
		}
	})
	t.Run("tamper_revision", func(t *testing.T) {
		bad := req
		bad.Agreement.Revision = 2
		if err := VerifyRequest(bad, pins); err == nil {
			t.Fatal("VerifyRequest accepted non-1 revision")
		}
	})
	t.Run("wall_clock_approved_at_rejected", func(t *testing.T) {
		prop, err := contractProposal(j)
		if err != nil {
			t.Fatalf("contractProposal: %v", err)
		}
		a1, err := pactum.ApproveProposal(prop, owner, "2026-12-14T00:00:00Z")
		if err != nil {
			t.Fatalf("ApproveProposal with timestamp: %v", err)
		}
		a2, err := Approve(j, provider)
		if err != nil {
			t.Fatalf("Approve(provider): %v", err)
		}
		if _, err := Bind(j, []pactum.Approval{a1, a2}, pins); err == nil {
			t.Fatal("Bind accepted wall-clock approved_at")
		}
		// Even if bound directly via pactum, VerifyRequest must reject non-empty ApprovedAt.
		agr, err := pactum.BindApprovals(prop, []pactum.Approval{a1, a2}, pins, nil)
		if err != nil {
			t.Fatalf("pactum.BindApprovals: %v", err)
		}
		if err := VerifyRequest(Request{Job: j, Agreement: agr}, pins); err == nil {
			t.Fatal("VerifyRequest accepted agreement with wall-clock approved_at")
		}
	})

	// Pinning failures.
	t.Run("missing_pin", func(t *testing.T) {
		if err := VerifyRequest(req, map[string]string{owner.PartyID: owner.PublicKey}); err == nil {
			t.Fatal("VerifyRequest accepted missing provider pin")
		}
	})
	t.Run("noncanonical_base64_pin", func(t *testing.T) {
		badPins := map[string]string{
			owner.PartyID:    owner.PublicKey + "\n",
			provider.PartyID: provider.PublicKey,
		}
		if err := VerifyRequest(req, badPins); err == nil {
			t.Fatal("VerifyRequest accepted non-canonical base64 pin")
		}
	})
	t.Run("reused_signing_key_pin", func(t *testing.T) {
		badPins := map[string]string{
			owner.PartyID:    owner.PublicKey,
			provider.PartyID: owner.PublicKey,
		}
		if err := VerifyRequest(req, badPins); err == nil {
			t.Fatal("VerifyRequest accepted reused signing key pin")
		}
	})
	t.Run("wrong_key_pin", func(t *testing.T) {
		var otherSeed [ed25519.SeedSize]byte
		otherSeed[0] = 0x33
		other, err := pactum.KeypairFromSeed(provider.PartyID, otherSeed)
		if err != nil {
			t.Fatalf("KeypairFromSeed: %v", err)
		}
		badPins := map[string]string{
			owner.PartyID:    owner.PublicKey,
			provider.PartyID: other.PublicKey,
		}
		if err := VerifyRequest(req, badPins); err == nil {
			t.Fatal("VerifyRequest accepted mismatched pinned key")
		}
	})
	t.Run("third_party_approve_rejected", func(t *testing.T) {
		var thirdSeed [ed25519.SeedSize]byte
		thirdSeed[0] = 0x44
		third, err := pactum.KeypairFromSeed("rogue-host", thirdSeed)
		if err != nil {
			t.Fatalf("KeypairFromSeed: %v", err)
		}
		if _, err := Approve(j, third); err == nil {
			t.Fatal("Approve accepted non-party key")
		}
	})
	t.Run("invalid_key_length_pin", func(t *testing.T) {
		badPins := map[string]string{
			owner.PartyID:    base64.StdEncoding.EncodeToString([]byte("short")),
			provider.PartyID: provider.PublicKey,
		}
		if err := VerifyRequest(req, badPins); err == nil {
			t.Fatal("VerifyRequest accepted short ed25519 pin")
		}
	})
}

func TestCheckProtocolTamperMatrix(t *testing.T) {
	owner, provider, pins := contractTestKeys(t)
	j := contractTestJob()
	req := contractTestSignedRequest(t, j, owner, provider, pins)
	args := AgreementArgs("call-999", req)
	initPub := contractTestNexPublic(t)
	workPub := contractTestNexPublic(t)
	otherPub := contractTestNexPublic(t)
	baseSpec, baseProtoID := contractSpecFromArgs(t, args, initPub, workPub)
	req.ProtocolID = baseProtoID

	if err := CheckProtocol(req, baseSpec, initPub.ID(), workPub.ID()); err != nil {
		t.Fatalf("baseline CheckProtocol failed: %v", err)
	}

	// Direct ProtocolID and party ID mismatches.
	if err := CheckProtocol(Request{Job: req.Job, Agreement: req.Agreement}, baseSpec, initPub.ID(), workPub.ID()); err == nil {
		t.Fatal("CheckProtocol accepted empty protocol_id")
	}
	wrongIDReq := req
	wrongIDReq.ProtocolID = contractTestHash("different-protocol-id")
	if err := CheckProtocol(wrongIDReq, baseSpec, initPub.ID(), workPub.ID()); err == nil {
		t.Fatal("CheckProtocol accepted mismatched protocol_id")
	}
	if err := CheckProtocol(req, baseSpec, workPub.ID(), initPub.ID()); err == nil {
		t.Fatal("CheckProtocol accepted swapped initiator/worker IDs")
	}
	if err := CheckProtocol(req, baseSpec, initPub.ID(), initPub.ID()); err == nil {
		t.Fatal("CheckProtocol accepted identical initiator and worker IDs")
	}
	if err := CheckProtocol(req, baseSpec, initPub.ID(), otherPub.ID()); err == nil {
		t.Fatal("CheckProtocol accepted foreign worker ID")
	}
	if err := CheckProtocol(req, baseSpec, otherPub.ID(), workPub.ID()); err == nil {
		t.Fatal("CheckProtocol accepted foreign initiator ID")
	}

	// Tamper every field of ProtocolSpec AND update req.ProtocolID to the
	// tampered spec's real Nexum ID so we prove CheckProtocol checks the actual
	// spec contents, not just the hash equality!
	specTampers := []struct {
		name string
		edit func(*nex.ProtocolSpec)
	}{
		{"version_v1", func(s *nex.ProtocolSpec) { s.Version = nex.ProtocolVersion; s.TaskID = ""; s.Generation = 0 }},
		{"task_id", func(s *nex.ProtocolSpec) { s.TaskID = contractTestHash("other-task") }},
		{"generation", func(s *nex.ProtocolSpec) { s.Generation++ }},
		{"nonce", func(s *nex.ProtocolSpec) { s.Nonce = "req-other" }},
		{"purpose", func(s *nex.ProtocolSpec) { s.Purpose = "compute:tampered" }},
		{"intended_outcome", func(s *nex.ProtocolSpec) { s.IntendedOutcome = "tampered-outcome" }},
		{"scope", func(s *nex.ProtocolSpec) {
			s.Scope = "compute/tampered"
			for i := range s.Roles {
				s.Roles[i].Scope = s.Scope
			}
		}},
		{"specification_hash", func(s *nex.ProtocolSpec) { s.SpecificationHash = contractTestHash("other-spec") }},
		{"acceptance_hash", func(s *nex.ProtocolSpec) {
			s.AcceptanceHash = contractTestHash("other-acceptance")
			for i := range s.Roles {
				s.Roles[i].EvidenceObligation = s.AcceptanceHash
			}
		}},
		{"failure_policy_hash", func(s *nex.ProtocolSpec) { s.FailurePolicyHash = contractTestHash("other-failure") }},
		{"work_by_height", func(s *nex.ProtocolSpec) { s.WorkByHeight++ }},
		{"return_by_height", func(s *nex.ProtocolSpec) {
			s.ReturnByHeight++
			for i := range s.Roles {
				s.Roles[i].ExpiresAtHeight = s.ReturnByHeight
			}
		}},
		{"dissent_policy", func(s *nex.ProtocolSpec) { s.DissentPolicy = "block" }},
		{"success_artifacts_reordered", func(s *nex.ProtocolSpec) {
			s.Return.SuccessArtifacts = []string{"out/report.json", "out/binary"}
		}},
		{"success_artifacts_extra", func(s *nex.ProtocolSpec) {
			s.Return.SuccessArtifacts = append(slices.Clone(s.Return.SuccessArtifacts), "out/sneaky")
		}},
		{"failure_artifacts", func(s *nex.ProtocolSpec) { s.Return.FailureArtifacts = []string{"err"} }},
		{"initiator_role_limits_hash", func(s *nex.ProtocolSpec) { s.Roles[0].LimitsHash = contractTestHash("other-limits") }},
		{"worker_role_limits_hash", func(s *nex.ProtocolSpec) { s.Roles[1].LimitsHash = contractTestHash("other-limits") }},
		{"worker_role_evidence_obligation", func(s *nex.ProtocolSpec) {
			s.Roles[1].EvidenceObligation = contractTestHash("other-obligation")
		}},
		{"worker_role_expires_early", func(s *nex.ProtocolSpec) { s.Roles[1].ExpiresAtHeight = s.WorkByHeight }},
		{"extra_rogue_worker", func(s *nex.ProtocolSpec) {
			s.Participants = append(slices.Clone(s.Participants), otherPub)
			s.Roles = append(slices.Clone(s.Roles), nex.RoleGrant{
				ID:                 "rogue-worker",
				Actor:              otherPub.ID(),
				Label:              "rogue-worker",
				Scope:              s.Scope,
				Permissions:        []nex.ProtocolPermission{nex.PermitWork},
				ExpiresAtHeight:    s.ReturnByHeight,
				LimitsHash:         s.Roles[0].LimitsHash,
				EvidenceObligation: s.AcceptanceHash,
			})
		}},
		{"worker_missing_return_perm", func(s *nex.ProtocolSpec) {
			s.Roles[1].Permissions = []nex.ProtocolPermission{nex.PermitWork}
		}},
		{"unexpected_resources", func(s *nex.ProtocolSpec) {
			s.Resources = []nex.ResourceLimit{{Resource: "gpu", Maximum: 1}}
		}},
		{"allowed_disposition_renegotiate", func(s *nex.ProtocolSpec) {
			s.Return.AllowedDisposition = []string{nex.DispositionRenegotiate}
		}},
		{"allowed_disposition_reordered", func(s *nex.ProtocolSpec) {
			s.Return.AllowedDisposition = []string{nex.DispositionContinue, nex.DispositionRetry, nex.DispositionRefuse}
		}},
		{"allow_successors_disabled", func(s *nex.ProtocolSpec) {
			s.Return.AllowSuccessors = false
		}},
		{"max_events_reduced_to_8", func(s *nex.ProtocolSpec) {
			s.MaxEvents = 8
		}},
		{"max_events_increased_to_64", func(s *nex.ProtocolSpec) {
			s.MaxEvents = 64
		}},
		{"role_id_altered", func(s *nex.ProtocolSpec) {
			s.Roles[1].ID = "worker-alt"
		}},
		{"role_label_altered", func(s *nex.ProtocolSpec) {
			s.Roles[1].Label = "custom-worker"
		}},
		{"role_permissions_reordered", func(s *nex.ProtocolSpec) {
			s.Roles[1].Permissions = []nex.ProtocolPermission{nex.PermitReturn, nex.PermitWork}
		}},
		{"extra_duplicate_worker_role", func(s *nex.ProtocolSpec) {
			dup := s.Roles[1]
			dup.ID = "worker-extra"
			dup.Label = "worker-extra"
			s.Roles = append(s.Roles, dup)
		}},
		{"participants_reordered", func(s *nex.ProtocolSpec) {
			s.Participants = []nex.Public{workPub, initPub}
		}},
		{"non_nil_empty_resources", func(s *nex.ProtocolSpec) {
			s.Resources = []nex.ResourceLimit{}
		}},
		{"non_nil_empty_required_witnesses", func(s *nex.ProtocolSpec) {
			s.RequiredWitnesses = []string{}
		}},
	}

	for _, tc := range specTampers {
		t.Run("spec_tamper_"+tc.name, func(t *testing.T) {
			s := baseSpec
			s.Participants = slices.Clone(baseSpec.Participants)
			s.Roles = slices.Clone(baseSpec.Roles)
			for i := range s.Roles {
				s.Roles[i].Permissions = slices.Clone(s.Roles[i].Permissions)
			}
			s.Return.SuccessArtifacts = slices.Clone(baseSpec.Return.SuccessArtifacts)
			s.Return.FailureArtifacts = slices.Clone(baseSpec.Return.FailureArtifacts)
			s.Return.AllowedDisposition = slices.Clone(baseSpec.Return.AllowedDisposition)

			tc.edit(&s)
			tamperedReq := req
			if proto, err := nex.NewProtocol(s); err == nil {
				tamperedReq.ProtocolID = proto.View().ID
			}
			if err := CheckProtocol(tamperedReq, s, initPub.ID(), workPub.ID()); err == nil {
				t.Fatalf("CheckProtocol accepted tampered spec (%s)", tc.name)
			}
		})
	}

	// Mismatched Agreement bound to a different job must also fail CheckProtocol.
	t.Run("foreign_agreement_in_request", func(t *testing.T) {
		otherJob := j
		otherJob.MaxCharge++
		otherReq := contractTestSignedRequest(t, otherJob, owner, provider, pins)
		badReq := req
		badReq.Agreement = otherReq.Agreement
		if err := CheckProtocol(badReq, baseSpec, initPub.ID(), workPub.ID()); err == nil {
			t.Fatal("CheckProtocol accepted request with foreign agreement")
		}
	})

	// Tampered AgreementDigest in Request must fail CheckProtocol even if spec
	// limits_hash and ProtocolID are updated to match the forged digest.
	t.Run("tampered_agreement_digest_in_request", func(t *testing.T) {
		badReq := req
		fakeHex := contractTestHash("forged-agreement-digest")
		badReq.Agreement.AgreementDigest = "sha256:" + fakeHex
		badArgs := AgreementArgs("call-999", badReq)
		badSpec, badProtoID := contractSpecFromArgs(t, badArgs, initPub, workPub)
		badReq.ProtocolID = badProtoID
		if err := CheckProtocol(badReq, badSpec, initPub.ID(), workPub.ID()); err == nil {
			t.Fatal("CheckProtocol accepted forged agreement_digest")
		}
	})
}

func TestMalformedUTF8CollisionRejected(t *testing.T) {
	owner, provider, pins := contractTestKeys(t)
	initPub := contractTestNexPublic(t)
	workPub := contractTestNexPublic(t)

	// Each case signs a valid Job containing U+FFFD ("\ufffd"), then mutates
	// that exact field to distinct malformed UTF-8 bytes ("\xff" and "\xfe"),
	// which json.Marshal normalizes identically across malformed inputs (and
	// collapses to literal U+FFFD on Go 1.27+). ValidateJob, Approve,
	// VerifyRequest, and CheckProtocol must reject all malformed bytes.
	cases := []struct {
		name string
		set  func(*Job, string)
	}{
		{"required_label_value", func(j *Job, s string) { j.Request.RequiredLabels = map[string]string{"arch": s} }},
		{"required_label_key", func(j *Job, s string) { j.Request.RequiredLabels = map[string]string{s: "arm64"} }},
		{"forbidden_label_value", func(j *Job, s string) { j.Request.ForbiddenLabels = map[string]string{"zone": s} }},
		{"forbidden_label_key", func(j *Job, s string) { j.Request.ForbiddenLabels = map[string]string{s: "blocked"} }},
		{"accelerator_model", func(j *Job, s string) {
			j.Request.Accelerators = []fabrica.AcceleratorRequirement{{Model: "gpu-" + s, Count: 1}}
		}},
		{"excluded_machine", func(j *Job, s string) { j.Request.ExcludedMachines = []string{"host-" + s} }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			validJob := contractTestJob()
			tc.set(&validJob, "\ufffd")
			req := contractTestSignedRequest(t, validJob, owner, provider, pins)
			args := AgreementArgs("call-utf8", req)
			spec, protoID := contractSpecFromArgs(t, args, initPub, workPub)
			req.ProtocolID = protoID
			if err := VerifyRequest(req, pins); err != nil {
				t.Fatalf("baseline VerifyRequest with valid U+FFFD failed: %v", err)
			}

			for _, bad := range []string{"\xff", "\xfe"} {
				badJob := validJob
				tc.set(&badJob, bad)
				if err := ValidateJob(badJob); err == nil {
					t.Fatalf("ValidateJob accepted malformed UTF-8 (%x) in %s", bad, tc.name)
				}
				if _, err := Approve(badJob, owner); err == nil {
					t.Fatalf("Approve accepted malformed UTF-8 (%x) in %s", bad, tc.name)
				}
				badReq := req
				badReq.Job = badJob
				if err := VerifyRequest(badReq, pins); err == nil {
					t.Fatalf("VerifyRequest accepted malformed UTF-8 substitution (%x) in %s", bad, tc.name)
				}
				if err := CheckProtocol(badReq, spec, initPub.ID(), workPub.ID()); err == nil {
					t.Fatalf("CheckProtocol accepted malformed UTF-8 substitution (%x) in %s", bad, tc.name)
				}
			}
		})
	}
}

func TestJobDigestOutOfRangeTimestampsNoPanic(t *testing.T) {
	owner, provider, pins := contractTestKeys(t)
	valid := contractTestJob()
	validDigest := JobDigest(valid)
	req := contractTestSignedRequest(t, valid, owner, provider, pins)

	baseJSON, err := json.Marshal(valid)
	if err != nil {
		t.Fatalf("marshal valid job: %v", err)
	}

	cases := []struct {
		name  string
		field string
		value string
	}{
		{"deadline_utc_year_10000", "deadline", "9999-12-31T23:59:59-01:00"},
		{"deadline_utc_year_neg1", "deadline", "0000-01-01T00:00:00+01:00"},
		{"paid_reset_utc_year_10000", "paid.reset", "9999-12-31T23:59:59-01:00"},
		{"paid_reset_utc_year_neg1", "paid.reset", "0000-01-01T00:00:00+01:00"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var doc map[string]any
			if err := json.Unmarshal(baseJSON, &doc); err != nil {
				t.Fatalf("unmarshal base map: %v", err)
			}
			switch tc.field {
			case "deadline":
				doc["deadline"] = tc.value
			case "paid.reset":
				paidMap, ok := doc["paid"].(map[string]any)
				if !ok {
					t.Fatalf("paid map missing")
				}
				paidMap["reset"] = tc.value
			}
			wire, err := json.Marshal(doc)
			if err != nil {
				t.Fatalf("marshal tampered wire json: %v", err)
			}
			var bad Job
			if tc.field == "paid.reset" {
				if err := json.Unmarshal(wire, &bad); err == nil {
					t.Fatal("accepted out-of-range quota reset on the wire")
				}
				// Direct Go callers can still construct a job without going
				// through the strict quota decoder. Check those callers too.
				bad = valid
				paid := *valid.Paid
				paid.Reset, err = time.Parse(time.RFC3339, tc.value)
				if err != nil {
					t.Fatal(err)
				}
				bad.Paid = &paid
			} else if err := json.Unmarshal(wire, &bad); err != nil {
				t.Fatalf("expected wire timestamp %q to decode via json.Unmarshal, got: %v", tc.value, err)
			}

			got := JobDigest(bad)
			if got != "" {
				t.Fatalf("JobDigest(%s) = %q, want empty string for out-of-range UTC timestamp", tc.name, got)
			}
			if got == validDigest {
				t.Fatalf("JobDigest(%s) collided with valid digest", tc.name)
			}
			args := AgreementArgs("call-oob", Request{Job: bad, Agreement: req.Agreement})
			terms, _ := args["terms"].(map[string]any)
			if terms["specification_hash"] != "" {
				t.Fatalf("AgreementArgs(%s) specification_hash = %v, want empty", tc.name, terms["specification_hash"])
			}
			if err := ValidateJob(bad); err == nil {
				t.Fatalf("ValidateJob(%s) = nil, want error", tc.name)
			}
			if _, err := Approve(bad, owner); err == nil {
				t.Fatalf("Approve(%s) = nil, want error", tc.name)
			}
			if err := VerifyRequest(Request{Job: bad, Agreement: req.Agreement}, pins); err == nil {
				t.Fatalf("VerifyRequest(%s) = nil, want error", tc.name)
			}
		})
	}
}

func TestMCPWireRoundTripExactGenerationAndHeights(t *testing.T) {
	owner, provider, pins := contractTestKeys(t)
	initPub := contractTestNexPublic(t)
	workPub := contractTestNexPublic(t)

	// Maximum exact IEEE-754 float64 integer generation (2^53 = 9007199254740992)
	// and max-range UTC year-9999 deadline must survive MCP map[string]any
	// float64 round-trip and pass CheckProtocol.
	jMax := contractTestJob()
	jMax.Generation = uint64(1) << 53
	jMax.Deadline = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
	reqMax := contractTestSignedRequest(t, jMax, owner, provider, pins)
	if err := VerifyRequest(reqMax, pins); err != nil {
		t.Fatalf("VerifyRequest(max safe generation): %v", err)
	}
	argsMax := AgreementArgs("call-max-gen", reqMax)
	specMax, protoIDMax := contractSpecFromArgs(t, argsMax, initPub, workPub)
	if specMax.Generation != jMax.Generation {
		t.Fatalf("MCP round-trip altered generation: got %d, want %d", specMax.Generation, jMax.Generation)
	}
	wantWorkBy := uint64(jMax.Deadline.Unix())
	if specMax.WorkByHeight != wantWorkBy || specMax.ReturnByHeight != wantWorkBy+300 {
		t.Fatalf("MCP round-trip altered heights: got (%d, %d), want (%d, %d)",
			specMax.WorkByHeight, specMax.ReturnByHeight, wantWorkBy, wantWorkBy+300)
	}
	reqMax.ProtocolID = protoIDMax
	if err := CheckProtocol(reqMax, specMax, initPub.ID(), workPub.ID()); err != nil {
		t.Fatalf("CheckProtocol(max safe generation): %v", err)
	}

	// 2^53 + 1 (9007199254740993) rounds to 9007199254740992 across MCP
	// map[string]any JSON encoding and MUST be rejected before signing/binding.
	jOver := contractTestJob()
	jOver.Generation = (uint64(1) << 53) + 1
	if err := ValidateJob(jOver); err == nil {
		t.Fatal("ValidateJob accepted generation 9007199254740993")
	}
	if _, err := Approve(jOver, owner); err == nil {
		t.Fatal("Approve accepted generation 9007199254740993")
	}
	if err := VerifyRequest(Request{Job: jOver, Agreement: reqMax.Agreement}, pins); err == nil {
		t.Fatal("VerifyRequest accepted generation 9007199254740993")
	}
	if err := CheckProtocol(Request{Job: jOver, Agreement: reqMax.Agreement, ProtocolID: protoIDMax}, specMax, initPub.ID(), workPub.ID()); err == nil {
		t.Fatal("CheckProtocol accepted generation 9007199254740993")
	}
}

func TestOutputFilenameValidationMatchesEvidence(t *testing.T) {
	owner, provider, pins := contractTestKeys(t)
	initPub := contractTestNexPublic(t)
	workPub := contractTestNexPublic(t)
	valid := contractTestJob()
	req := contractTestSignedRequest(t, valid, owner, provider, pins)
	args := AgreementArgs("call-out", req)
	spec, protoID := contractSpecFromArgs(t, args, initPub, workPub)
	req.ProtocolID = protoID

	badOutputs := []string{
		"out/ report.json",
		"out /report.json",
		"out/ sub/report.json",
		"out/report.json ",
		" out/report.json",
		"out/\treport.json",
	}
	for _, out := range badOutputs {
		t.Run(out, func(t *testing.T) {
			j := valid
			j.Outputs = []string{out}
			if err := ValidateJob(j); err == nil {
				t.Fatalf("ValidateJob accepted whitespace-padded output %q", out)
			}
			if _, err := Approve(j, owner); err == nil {
				t.Fatalf("Approve accepted whitespace-padded output %q", out)
			}
			badReq := req
			badReq.Job = j
			if err := VerifyRequest(badReq, pins); err == nil {
				t.Fatalf("VerifyRequest accepted whitespace-padded output %q", out)
			}
			if err := CheckProtocol(badReq, spec, initPub.ID(), workPub.ID()); err == nil {
				t.Fatalf("CheckProtocol accepted whitespace-padded output %q", out)
			}
		})
	}
}

func TestNonCanonicalApprovalSignatureAndKeysRejected(t *testing.T) {
	owner, provider, pins := contractTestKeys(t)
	initPub := contractTestNexPublic(t)
	workPub := contractTestNexPublic(t)
	j := contractTestJob()

	// Non-canonical Keypair public/private keys must be rejected by Approve.
	badPubKey := owner
	badPubKey.PublicKey += "\n"
	if _, err := Approve(j, badPubKey); err == nil {
		t.Fatal("Approve accepted non-canonical keypair public_key")
	}
	badPrivKey := owner
	badPrivKey.PrivateKey += "\n"
	if _, err := Approve(j, badPrivKey); err == nil {
		t.Fatal("Approve accepted non-canonical keypair private_key")
	}

	aOwner, err := Approve(j, owner)
	if err != nil {
		t.Fatalf("Approve(owner): %v", err)
	}
	aProv, err := Approve(j, provider)
	if err != nil {
		t.Fatalf("Approve(provider): %v", err)
	}
	prop, err := contractProposal(j)
	if err != nil {
		t.Fatalf("contractProposal: %v", err)
	}

	sigVariants := []struct {
		name string
		edit func(*pactum.Approval)
	}{
		{"trailing_newline_sig", func(a *pactum.Approval) { a.Signature += "\n" }},
		{"leading_crlf_sig", func(a *pactum.Approval) { a.Signature = "\r\n" + a.Signature }},
		{"embedded_newline_sig", func(a *pactum.Approval) { a.Signature = a.Signature[:16] + "\n" + a.Signature[16:] }},
		{"trailing_newline_pub", func(a *pactum.Approval) { a.PublicKey += "\n" }},
	}

	for _, tc := range sigVariants {
		t.Run(tc.name, func(t *testing.T) {
			badApp := aOwner
			tc.edit(&badApp)
			if _, err := Bind(j, []pactum.Approval{badApp, aProv}, pins); err == nil {
				t.Fatalf("Bind accepted non-canonical approval (%s)", tc.name)
			}
			// Even when Pactum itself binds a newline-suffixed signature (producing a
			// different AgreementDigest for the same bytes), VerifyRequest and
			// CheckProtocol MUST fail closed.
			if agr, err := pactum.BindApprovals(prop, []pactum.Approval{badApp, aProv}, pins, nil); err == nil {
				badReq := Request{Job: j, Agreement: agr}
				if err := VerifyRequest(badReq, pins); err == nil {
					t.Fatalf("VerifyRequest accepted non-canonical approval agreement (%s)", tc.name)
				}
				args := AgreementArgs("call-noncanon", badReq)
				spec, protoID := contractSpecFromArgs(t, args, initPub, workPub)
				badReq.ProtocolID = protoID
				if err := CheckProtocol(badReq, spec, initPub.ID(), workPub.ID()); err == nil {
					t.Fatalf("CheckProtocol accepted non-canonical approval agreement (%s)", tc.name)
				}
			}
		})
	}
}

func TestPaidResetQuotaYearBounds(t *testing.T) {
	owner, provider, pins := contractTestKeys(t)
	base := contractTestJob()

	// Both boundary years [1970, 2200] must be accepted without wall-clock checks.
	for _, tc := range []struct {
		name  string
		reset time.Time
	}{
		{"min_year_1970", time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"max_year_2200", time.Date(2200, 12, 31, 23, 59, 59, 0, time.UTC)},
	} {
		t.Run("accept_"+tc.name, func(t *testing.T) {
			j := base
			p := *base.Paid
			p.Reset = tc.reset
			j.Paid = &p
			if err := ValidateJob(j); err != nil {
				t.Fatalf("ValidateJob(%s) unexpected error: %v", tc.name, err)
			}
			req := contractTestSignedRequest(t, j, owner, provider, pins)
			if err := VerifyRequest(req, pins); err != nil {
				t.Fatalf("VerifyRequest(%s) unexpected error: %v", tc.name, err)
			}
		})
	}

	// Years outside [1970, 2200] (including timezone-shifted UTC 2201) must be rejected.
	minusOne := time.FixedZone("UTC-1", -3600)
	for _, tc := range []struct {
		name  string
		reset time.Time
	}{
		{"below_min_1969", time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC)},
		{"above_max_2201", time.Date(2201, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"tz_shifts_to_utc_2201", time.Date(2200, 12, 31, 23, 59, 59, 0, minusOne)},
	} {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			j := base
			p := *base.Paid
			p.Reset = tc.reset
			j.Paid = &p
			if err := ValidateJob(j); err == nil {
				t.Fatalf("ValidateJob(%s) = nil, want error", tc.name)
			}
			if _, err := Approve(j, owner); err == nil {
				t.Fatalf("Approve(%s) = nil, want error", tc.name)
			}
		})
	}
}

func TestConflictingAncestorDescendantOutputsRejected(t *testing.T) {
	owner, provider, pins := contractTestKeys(t)
	base := contractTestJob()

	// Sibling outputs sharing a non-separator prefix remain valid.
	jSibling := base
	jSibling.Outputs = []string{"out/a", "out/ab"}
	if err := ValidateJob(jSibling); err != nil {
		t.Fatalf("ValidateJob(sibling prefix) unexpected error: %v", err)
	}
	reqSibling := contractTestSignedRequest(t, jSibling, owner, provider, pins)
	if err := VerifyRequest(reqSibling, pins); err != nil {
		t.Fatalf("VerifyRequest(sibling prefix) unexpected error: %v", err)
	}

	// Ancestor/descendant pairs in either order must be rejected.
	for _, tc := range []struct {
		name    string
		outputs []string
	}{
		{"ancestor_then_child", []string{"out/a", "out/a/report.json"}},
		{"child_then_ancestor", []string{"out/a/report.json", "out/a"}},
		{"ancestor_then_deep_descendant", []string{"out/a", "out/a/sub/deep.json"}},
		{"deep_descendant_then_ancestor", []string{"out/a/sub/deep.json", "out/a"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := base
			j.Outputs = tc.outputs
			if err := ValidateJob(j); err == nil {
				t.Fatalf("ValidateJob(%s) = nil, want error", tc.name)
			}
			if _, err := Approve(j, owner); err == nil {
				t.Fatalf("Approve(%s) = nil, want error", tc.name)
			}
		})
	}
}

func TestApprovalRequiresEncodableJob(t *testing.T) {
	owner, provider, pins := contractTestKeys(t)
	valid := contractTestJob()
	signed := contractTestSignedRequest(t, valid, owner, provider, pins)
	for _, account := range []string{"acct+team", "team alpha", "acct-é", "\ufffd"} {
		bad := contractTestJob()
		bad.Paid.Account = account
		if ValidateJob(bad) == nil {
			t.Fatal("invalid paid account accepted")
		}
		if _, err := Approve(bad, owner); err == nil {
			t.Fatal("invalid paid job approved")
		}
		signed.Job = bad
		if err := VerifyRequest(signed, pins); err == nil {
			t.Fatal("accepted changed paid job")
		}
	}
}
