package swarm

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/concordia"
	"github.com/WillBeebe/nectere/v2/internal/aggregation"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Replay fixtures pinned before any dependency change. The study, seeded lab
// keys and signed summaries are deterministic, so these digests must never
// move unless the wire contract is intentionally versioned.
const (
	pinnedAggregationPolicy = "73abba055da798ecea8e8a18b7b764aef324d3e17c91eb9ed99d0d7598fed12a"
	pinnedAggregationMethod = "23f5f2bfb3c59eb6312586770a648821fa66039a44c22c093d25d751dd4f7494"
	pinnedAggregationTerms  = "8ecff347aed5db51290ecb0619905835627ab978ae3fd6847a52094afe2d952c"
	pinnedAggregationReport = "d7d6e83039b1859936e47e3d9f538a6cb417174206eaaea9ef0878e7e064374d"
)

type aggregationReplay struct {
	pin                               string
	input, partial, tampered, rekeyed []byte
}

// aggregationReplayFixture mirrors signedAggregation's deterministic inputs
// without starting a swarm.
func aggregationReplayFixture(t *testing.T) aggregationReplay {
	t.Helper()
	study := concordia.StudyDefinition{Schema: concordia.StudySchema, StudyID: "swarm-study", MetricName: "latency", ValueColumn: "value", DecimalPlaces: 2, Unit: "ms", MinSamplesPerLab: 1, MinLabs: 2}
	definition, err := study.Digest()
	noErr(t, err, "study digest")
	keys := concordia.Keyring{Schema: concordia.KeyringSchema}
	var summaries []concordia.LabSummary
	for i, id := range []string{"lab-a", "lab-b"} {
		seed := make([]byte, ed25519.SeedSize)
		seed[0] = byte(i + 1)
		private := ed25519.NewKeyFromSeed(seed)
		public := private.Public().(ed25519.PublicKey)
		keys.Labs = append(keys.Labs, concordia.PinnedLabKey{LabID: id, KeyID: concordia.PublicKeyID(public), PublicKey: base64.StdEncoding.EncodeToString(public)})
		s := concordia.LabSummary{Schema: concordia.SummarySchema, StudyID: study.StudyID, DefinitionDigest: definition, LabID: id, Count: int64(i + 1), SumScaled: int64((i + 1) * 200), DecimalPlaces: 2, CreatedAt: "2026-12-13T12:00:00Z"}
		noErr(t, s.Sign(private), "sign summary")
		summaries = append(summaries, s)
	}
	encode := func(k concordia.Keyring, rows []concordia.LabSummary) []byte {
		t.Helper()
		raw, err := json.Marshal(map[string]any{"schema": aggregation.InputSchema, "study": study, "keyring": k, "summaries": rows})
		noErr(t, err, "encode input")
		return raw
	}
	staged, err := aggregation.Aggregate(encode(keys, []concordia.LabSummary{}))
	noErr(t, err, "approve policy")
	var report struct {
		Result struct {
			Pin string `json:"aggregation_sha256"`
		} `json:"result"`
	}
	noErr(t, json.Unmarshal(staged, &report), "parse pin")
	tampered := slices.Clone(summaries)
	tampered[0].SumScaled++
	otherSeed := make([]byte, ed25519.SeedSize)
	otherSeed[0] = 3
	otherPub := ed25519.NewKeyFromSeed(otherSeed).Public().(ed25519.PublicKey)
	otherKeys := keys
	otherKeys.Labs = append(slices.Clone(keys.Labs), concordia.PinnedLabKey{LabID: "lab-c", KeyID: concordia.PublicKeyID(otherPub), PublicKey: base64.StdEncoding.EncodeToString(otherPub)})
	return aggregationReplay{
		pin:      report.Result.Pin,
		input:    encode(keys, summaries),
		partial:  encode(keys, summaries[:1]),
		tampered: encode(keys, tampered),
		rekeyed:  encode(otherKeys, summaries),
	}
}

func sha256Hex(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }

func TestAggregationProviderPinnedDigests(t *testing.T) {
	fx := aggregationReplayFixture(t)
	wantEq(t, fx.pin, pinnedAggregationPolicy, "policy digest")
	m := taskMethod(&TaskRecord{AggregationSHA256: fx.pin})
	wantEq(t, m.slot, aggregationSlot, "slot")
	wantTrue(t, m.agg != nil, "aggregation task has no provider")
	wantEq(t, m.agg.methodDomain(), "nectere/concordia/v1", "binding")
	wantEq(t, m.hash(), nex.Hash([2]string{"nectere/concordia/v1", fx.pin}), "method hash formula")
	wantEq(t, m.hash(), pinnedAggregationMethod, "method hash")
	terms := taskAcceptanceHash(&TaskRecord{AggregationSHA256: fx.pin, AcceptanceCriteria: "Require the signed study result"})
	wantEq(t, terms, nex.Hash([4]string{"nex/required-method/v1", nex.Hash("Require the signed study result"), pinnedAggregationMethod, aggregationSlot}), "terms formula")
	wantEq(t, terms, pinnedAggregationTerms, "acceptance hash")
	// Reproduction tasks never receive the aggregation provider.
	wantTrue(t, taskMethod(&TaskRecord{ReproductionSHA256: fx.pin}).agg == nil, "reproduction got aggregation provider")
	wantTrue(t, taskMethod(&TaskRecord{}).agg == nil, "plain task got aggregation provider")
}

func TestAggregationProviderParityAndReplay(t *testing.T) {
	fx := aggregationReplayFixture(t)
	legacy, err := aggregation.Verified(fx.input, fx.pin)
	noErr(t, err, "legacy verify")
	wantEq(t, sha256Hex(legacy), pinnedAggregationReport, "report bytes")
	p := builtinAggregationProvider()
	for i := range 3 {
		got, err := verifyAggregation(p, fx.input, fx.pin)
		noErr(t, err, "provider verify")
		wantTrue(t, bytes.Equal(got, legacy), "replay %d differs from built-in Concordia", i)
	}
	// Both paths reject the same invalid proofs.
	for name, proof := range map[string][]byte{"partial": fx.partial, "tampered": fx.tampered, "rekeyed": fx.rekeyed} {
		_, legacyErr := aggregation.Verified(proof, fx.pin)
		_, err := verifyAggregation(p, proof, fx.pin)
		wantTrue(t, legacyErr != nil && err != nil, "%s accepted (legacy=%v provider=%v)", name, legacyErr, err)
	}

	// The report path stores the exact proof and derived output bytes.
	arts, err := OpenArtifactStore(t.TempDir())
	noErr(t, err, "artifact store")
	m := taskMethod(&TaskRecord{AggregationSHA256: fx.pin})
	out, err := m.report(arts, string(fx.input), time.Now())
	noErr(t, err, "report")
	primary, err := arts.GetVerified(out.Primary)
	noErr(t, err, "read primary")
	wantTrue(t, bytes.Equal(primary, legacy), "primary output differs")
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
	p := builtinAggregationProvider()
	expected, err := verifyAggregation(p, fx.input, fx.pin)
	noErr(t, err, "verify")
	read := func(b []byte) func() ([]byte, error) { return func() ([]byte, error) { return b, nil } }
	noErr(t, checkAggregationAcceptance(p, fx.input, fx.pin, read(expected)), "accept")

	_, err = verifyAggregation(nil, fx.input, fx.pin)
	wantTrue(t, errors.Is(err, errNoAggregationProvider), "nil provider: %v", err)
	wantEq(t, aggregationMethodHash(nil, fx.pin), "", "nil provider method hash")
	wantErr(t, checkAggregationAcceptance(nil, fx.input, fx.pin, read(expected)))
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
}

// Acceptance re-derives the output from the signed, reviewed proof. A proof
// that verifies to the same aggregate but has different bytes is still rejected.
func TestAggregationProviderAcceptanceReplay(t *testing.T) {
	fx := aggregationReplayFixture(t)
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
	_, err = verifyAggregation(builtinAggregationProvider(), padded, fx.pin)
	noErr(t, err, "padded proof still verifies")
	wantErr(t, checkMethodAcceptance(ls, withArtifact(aggregationSlot, padded), now), "missing signed aggregation method")
	// A substituted output fails the byte comparison.
	wantErr(t, checkMethodAcceptance(ls, withArtifact("output", []byte(`{"schema":"agent-report/v1"}`)), now), "does not match verified aggregate")
	// Missing evidence slot declaration.
	noSlot := cloneTask(reported)
	noSlot.Outputs = []string{"output"}
	wantErr(t, checkMethodAcceptance(ls, noSlot, now), "missing required aggregation slots")
	// The original reviewed record still resolves.
	f.review("reviewer", "aggregate", false, "checked signed aggregate")
	final := f.resolve("aggregate", "accept", "verified")
	wantEq(t, final.Outcome, nex.TaskAccepted, "outcome")
}
