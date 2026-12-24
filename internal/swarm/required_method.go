package swarm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/reproduction"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	reproductionSlot   = "reproduction"
	aggregationSlot    = "aggregation"
	counterexampleSlot = "counterexample"
)

// A task has at most one required method. Its primary output is derived by
// the server, and the second slot carries the reviewed evidence. Aggregation
// and counterexample tasks carry the provider selected for them; there is no
// global override for aggregation.
type requiredMethod struct {
	slot, pin string
	agg       aggregationProvider
	cex       counterexampleProvider
}

func taskMethod(t *TaskRecord) requiredMethod {
	if t.ReproductionSHA256 != "" {
		return requiredMethod{slot: reproductionSlot, pin: t.ReproductionSHA256}
	}
	if t.AggregationSHA256 != "" {
		return requiredMethod{slot: aggregationSlot, pin: t.AggregationSHA256, agg: defaultAggregationProvider()}
	}
	if t.CounterexampleSHA256 != "" {
		return requiredMethod{slot: counterexampleSlot, pin: t.CounterexampleSHA256, cex: defaultCounterexampleProvider()}
	}
	return requiredMethod{}
}

func (r CreateTaskRequest) methodCount() int {
	count := 0
	for _, pin := range [...]string{r.ReproductionSHA256, r.AggregationSHA256, r.CounterexampleSHA256} {
		if pin != "" {
			count++
		}
	}
	return count
}

func (r CreateTaskRequest) methodOutputs(outputs []string, now time.Time) ([]string, error) {
	if r.methodCount() > 1 {
		return nil, errors.New("reproduction, aggregation and counterexample checks require separate tasks")
	}
	m := taskMethod(&TaskRecord{
		ReproductionSHA256: r.ReproductionSHA256, AggregationSHA256: r.AggregationSHA256,
		CounterexampleSHA256: r.CounterexampleSHA256,
	})
	if m.slot == "" {
		return outputs, nil
	}
	if !isHex64(m.pin) {
		return nil, fmt.Errorf("%s_sha256 requires a lowercase SHA-256 policy digest", m.slot)
	}
	if m.slot == reproductionSlot {
		if err := reproduction.CheckPolicy(os.Getenv("NECTERE_REPRODUCTION_DIR"), m.pin, now); err != nil {
			return nil, fmt.Errorf("cannot load reproduction policy: %w", err)
		}
	}
	if m.slot == aggregationSlot {
		if _, err := checkExternalConcordiaBin(os.Getenv(concordiaBinEnv)); err != nil {
			return nil, fmt.Errorf("cannot configure aggregation verifier: %w", err)
		}
	}
	if len(outputs) != 1 || sanitizeName(outputs[0]) == m.slot {
		return nil, fmt.Errorf("declare one primary artifact slot, %q is reserved for server-generated evidence", m.slot)
	}
	return append(slices.Clone(outputs), m.slot), nil
}

func (m requiredMethod) hash() string {
	switch m.slot {
	case reproductionSlot:
		return nex.Hash([2]string{"nectere/testis-speculum/v1", m.pin})
	case aggregationSlot:
		return aggregationMethodHash(m.agg, m.pin)
	case counterexampleSlot:
		return counterexampleMethodHash(m.cex, m.pin)
	default:
		return ""
	}
}

func taskAcceptanceHash(t *TaskRecord) string {
	criteria := nex.Hash(t.AcceptanceCriteria)
	m := taskMethod(t)
	if m.slot == "" {
		return criteria
	}
	return nex.Hash([4]string{"nex/required-method/v1", criteria, m.hash(), m.slot})
}

// Only operator-staged files or signed inputs in the submission are read.
// No worker may select a path or write directly to the evidence slot.
func (m requiredMethod) report(arts *ArtifactStore, content string, now time.Time) (lifecycle.ReportArtifacts, error) {
	var out lifecycle.ReportArtifacts
	var proof []byte
	var err error
	switch m.slot {
	case reproductionSlot:
		dir := os.Getenv("NECTERE_REPRODUCTION_DIR")
		proof, err = reproduction.Proof(dir, m.pin, now)
		if err == nil {
			out.Primary, err = reproduction.PublishOutput(context.Background(), dir, m.pin, arts.Directory(), proof, content)
		}
	case aggregationSlot, counterexampleSlot:
		proof = []byte(content)
		var report []byte
		if m.slot == counterexampleSlot {
			report, err = verifyCounterexampleWith(m.cex, proof, m.pin)
		} else {
			report, err = verifyAggregation(m.agg, proof, m.pin)
		}
		if err == nil {
			out.Primary, err = arts.Put(report, "application/json")
		}
	default:
		return out, errors.New("unrecognized required method")
	}
	if err != nil {
		return out, fmt.Errorf("verify %s: %w", m.slot, err)
	}
	ref, err := arts.Put(proof, "application/json")
	if err != nil {
		return out, err
	}
	out.StagedArtifacts = map[string]nex.ArtifactRef{m.slot: ref}
	out.AdditionalArtifacts = out.StagedArtifacts
	return out, nil
}

// Check the signed policy and the exact reviewed inputs and outputs again
// before acceptance, including auto-settlement and witness replacement.
func checkMethodAcceptance(ls *liveSwarm, task *TaskRecord, now time.Time) error {
	m := taskMethod(task)
	if len(task.Outputs) != 2 || task.Outputs[1] != m.slot {
		return fmt.Errorf("missing required %s slots", m.slot)
	}
	ref := task.Artifacts[m.slot]
	proof, err := ls.artifacts.GetVerified(ref)
	if err != nil {
		return fmt.Errorf("read %s evidence: %w", m.slot, err)
	}
	output := task.Artifacts[task.Outputs[0]]
	switch m.slot {
	case reproductionSlot:
		rechecked, err := reproduction.Proof(os.Getenv("NECTERE_REPRODUCTION_DIR"), m.pin, now)
		if err != nil {
			return fmt.Errorf("revalidate reproduction: %w", err)
		}
		if !bytes.Equal(rechecked, proof) {
			return errors.New("reproduction proof changed since review")
		}
		expected, err := reproduction.VerifiedOutput(rechecked)
		if err != nil {
			return err
		}
		if output.Digest != expected.SHA256 || output.Size != uint64(expected.Size) {
			return errors.New("task output does not match reproduced artifact")
		}
		f, err := os.Open(filepath.Join(ls.artifacts.Directory(), output.Digest))
		if err != nil {
			return err
		}
		defer f.Close()
		if err := output.Verify(f); err != nil {
			return fmt.Errorf("verify reproduction output: %w", err)
		}
	case aggregationSlot:
		if err := checkAggregationAcceptance(m.agg, proof, m.pin, func() ([]byte, error) {
			return ls.artifacts.GetVerified(output)
		}); err != nil {
			return err
		}
	case counterexampleSlot:
		expected, err := verifyCounterexampleWith(m.cex, proof, m.pin)
		if err != nil {
			return fmt.Errorf("revalidate counterexample: %w", err)
		}
		actual, err := ls.artifacts.GetVerified(output)
		if err != nil {
			return err
		}
		if !bytes.Equal(actual, expected) {
			return errors.New("task output does not match the verified Instantia result")
		}
	default:
		return errors.New("unrecognized required method")
	}
	stores, _, release, err := ls.residency.Acquire()
	if err != nil {
		return err
	}
	defer release()
	if m.hash() == "" {
		return fmt.Errorf("missing %s method binding", m.slot)
	}
	if stores.Goals == nil {
		return errors.New("goal store unavailable")
	}
	taskSpec, err := stores.Goals.Task(ls.aggregate.NexumGoalID(), task.TaskID)
	if err != nil {
		return err
	}
	if taskSpec.AcceptanceHash != taskAcceptanceHash(task) {
		return errors.New("verification terms differ from the signed task")
	}
	rawSpec, rawTranscript, _, _, err := stores.Protocols.ExportSignedBytes(task.ProtocolID)
	if err != nil {
		return err
	}
	if len(rawTranscript) == 0 {
		return fmt.Errorf("missing signed %s method or reviewed output", m.slot)
	}
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	if err != nil {
		return err
	}
	specDigest, err := spec.Digest()
	if err != nil {
		return err
	}
	exec, err := nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
	if err != nil {
		return err
	}
	if err := nex.VerifyProtocolV3Transcript(spec, exec); err != nil {
		return err
	}
	trDigest, err := nex.ComputeProtocolV3TranscriptDigest(spec, exec)
	if err != nil {
		return err
	}
	if task.ProtocolHead != "" && trDigest != task.ProtocolHead {
		return fmt.Errorf("missing signed %s method or reviewed output", m.slot)
	}
	var stageReport *nex.StageReport
	for i := range exec.Stages {
		if exec.Stages[i].Report != nil && (exec.Stages[i].StageID == "work" || stageReport == nil) {
			stageReport = exec.Stages[i].Report
			if exec.Stages[i].StageID == "work" {
				break
			}
		}
	}
	if stageReport == nil || stageReport.ProtocolID != task.ProtocolID || stageReport.SpecDigest != specDigest || task.ReportOutcome != nex.WorkCompleted {
		return fmt.Errorf("missing signed %s method or reviewed output", m.slot)
	}
	if task.Lease != nil && task.Lease.WorkerID != "" && stageReport.WorkerID != task.Lease.WorkerID {
		return fmt.Errorf("missing signed %s method or reviewed output", m.slot)
	}
	var inputs []nex.NamedArtifact
	for _, dep := range task.PinnedDeps {
		depRaw, dErr := ls.artifacts.GetByDigest(dep.Digest)
		if dErr != nil {
			return fmt.Errorf("verify pinned upstream input %q (%s): %w", dep.Input, dep.Digest, dErr)
		}
		inputs = append(inputs, nex.NamedArtifact{
			Name: dep.Input,
			Ref:  nex.ArtifactRef{Digest: dep.Digest, Size: uint64(len(depRaw)), MediaType: "text/markdown"},
		})
	}
	evidence := []string{output.Digest}
	outputs := []nex.NamedArtifact{{Name: task.Outputs[0], Ref: output}}
	if ref.Digest != "" {
		outputs = append(outputs, nex.NamedArtifact{Name: m.slot, Ref: ref})
		if !slices.Contains(evidence, ref.Digest) {
			evidence = append(evidence, ref.Digest)
		}
	}
	var claims []string
	if len(task.ChildSwarmIDs) > 0 || len(task.Artifacts) > 0 {
		childIDs := slices.Clone(task.ChildSwarmIDs)
		seenChild := make(map[string]bool, len(childIDs))
		for _, cid := range childIDs {
			if cid != "" {
				seenChild[cid] = true
			}
		}
		var extraChildIDs []string
		for slot := range task.Artifacts {
			if cid, ok := strings.CutPrefix(slot, "child_rollup:"); ok && cid != "" && !seenChild[cid] {
				seenChild[cid] = true
				extraChildIDs = append(extraChildIDs, cid)
			}
		}
		slices.Sort(extraChildIDs)
		childIDs = append(childIDs, extraChildIDs...)
		hasChildRollups := false
		for _, cid := range childIDs {
			if cid == "" {
				continue
			}
			slotName := "child_rollup:" + cid
			if rRef, ok := task.Artifacts[slotName]; ok && rRef.Digest != "" {
				hasChildRollups = true
				outputs = append(outputs, nex.NamedArtifact{Name: slotName, Ref: rRef})
				if !slices.Contains(evidence, rRef.Digest) {
					evidence = append(evidence, rRef.Digest)
				}
				claims = append(claims, rRef.Digest)
				if raw, rErr := ls.artifacts.GetVerified(rRef); rErr == nil {
					var rollup ChildSwarmProofRollup
					if json.Unmarshal(raw, &rollup) == nil {
						if len(rollup.DelegationGrantHash) == 64 {
							claims = append(claims, rollup.DelegationGrantHash)
						}
						if len(rollup.DescendantWorkersDigest) == 64 {
							claims = append(claims, rollup.DescendantWorkersDigest)
						}
					}
				}
			}
			archSlot := "remote_proof_archive:" + cid
			if archRef, ok := task.Artifacts[archSlot]; ok && archRef.Digest != "" {
				hasChildRollups = true
				outputs = append(outputs, nex.NamedArtifact{Name: archSlot, Ref: archRef})
				if !slices.Contains(evidence, archRef.Digest) {
					evidence = append(evidence, archRef.Digest)
				}
			}
		}
		if hasChildRollups {
			claims = sortUniqueStrings(claims)
		}
	}
	if srRef, ok := task.Artifacts["streaming_report"]; ok && srRef.Digest != "" && task.StreamingRootDigest != "" {
		outputs = append(outputs, nex.NamedArtifact{Name: "streaming_report", Ref: srRef})
		if !slices.Contains(evidence, srRef.Digest) {
			evidence = append(evidence, srRef.Digest)
		}
		claims = append(claims, task.StreamingRootDigest)
	}
	if vrRef, ok := task.Artifacts[VerifyReceiptSlotName]; ok && vrRef.Digest != "" {
		if vrRaw, vErr := ls.artifacts.GetVerified(vrRef); vErr == nil {
			if vr, pErr := ParseReportVerifyReceipt(vrRaw); pErr == nil {
				outputs = append(outputs, nex.NamedArtifact{Name: VerifyReceiptSlotName, Ref: vrRef})
				if !slices.Contains(evidence, vrRef.Digest) {
					evidence = append(evidence, vrRef.Digest)
				}
				claims = append(claims, vrRef.Digest)
				if isHex64(vr.ReceiptDigest) {
					claims = append(claims, vr.ReceiptDigest)
				}
				claims = sortUniqueStrings(claims)
			}
		}
	}
	if qrRef, ok := task.Artifacts[SpeculumQuorumSlotName]; ok && qrRef.Digest != "" {
		if qrRaw, qErr := ls.artifacts.GetVerified(qrRef); qErr == nil {
			if _, pErr := ParseSpeculumQuorumReceipt(qrRaw); pErr == nil {
				outputs = append(outputs, nex.NamedArtifact{Name: SpeculumQuorumSlotName, Ref: qrRef})
				if !slices.Contains(evidence, qrRef.Digest) {
					evidence = append(evidence, qrRef.Digest)
				}
				claims = append(claims, qrRef.Digest)
				claims = sortUniqueStrings(claims)
			}
		}
	}
	var attCopy *nex.ExecutionAttestation
	if task.ReportAttestation != nil {
		cp := *task.ReportAttestation
		attCopy = &cp
	}
	expectedDigest := nex.Hash(struct {
		Outcome     nex.WorkOutcome           `json:"outcome"`
		ReasonHash  string                    `json:"reason_hash"`
		Evidence    []string                  `json:"evidence,omitempty"`
		Manifest    *nex.EvidenceManifest     `json:"manifest,omitempty"`
		Attestation *nex.ExecutionAttestation `json:"attestation,omitempty"`
	}{
		Outcome:     nex.WorkCompleted,
		ReasonHash:  nex.Hash(stageReport.Summary),
		Evidence:    evidence,
		Manifest:    &nex.EvidenceManifest{Inputs: inputs, Outputs: outputs, Claims: claims, MethodHash: m.hash()},
		Attestation: attCopy,
	})
	if stageReport.Digest != expectedDigest {
		return fmt.Errorf("missing signed %s method or reviewed output", m.slot)
	}
	return nil
}
