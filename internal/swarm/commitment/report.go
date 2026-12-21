package commitment

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ReportArtifactStore exposes only content-addressed report storage. The store
// verifies pinned content on reads; it cannot access the mutable swarm state.
type ReportArtifactStore interface {
	Put(content []byte, mediaType string) (nex.ArtifactRef, error)
	GetByDigest(digest string) ([]byte, error)
}

type ReportAdapter struct {
	Stores    *backend.NexumStores
	Artifacts ReportArtifactStore
	Signer    Signer
}

// ReportPayloadV3 carries prepared, detached V3 stage deliverable metadata prior
// to protocol store recording.
type ReportPayloadV3 struct {
	StageID     string                    `json:"stage_id"`
	Outcome     nex.WorkOutcome           `json:"outcome"`
	Summary     string                    `json:"summary,omitempty"`
	ReasonHash  string                    `json:"reason_hash"`
	Digest      string                    `json:"digest"`
	Evidence    []string                  `json:"evidence,omitempty"`
	Manifest    *nex.EvidenceManifest     `json:"manifest,omitempty"`
	Attestation *nex.ExecutionAttestation `json:"attestation,omitempty"`
}

// ReportReceiptV3 is returned once the native V3 transcript containing the
// signed StageReport is durably persisted in ProtocolV3Store.
type ReportReceiptV3 struct {
	TaskName     string
	ProtocolID   string
	Generation   uint64
	Height       uint64
	ProtocolHead string
	StageID      string
	Report       nex.StageReport
	Payload      ReportPayloadV3
}

func (a ReportAdapter) StoreContribution(slot, content, mediaType string) (nex.ArtifactRef, error) {
	if a.Artifacts == nil {
		return nex.ArtifactRef{}, fmt.Errorf("report adapter requires artifact storage")
	}
	ref, err := a.Artifacts.Put([]byte(content), mediaType)
	if err != nil {
		return nex.ArtifactRef{}, fmt.Errorf("store contribution slot %q: %w", slot, err)
	}
	return ref, nil
}

// StoreArtifacts preserves the original primary-then-sorted-secondary write
// order. A failure may leave immutable blobs; it never commits a report.
func (a ReportAdapter) StoreArtifacts(in lifecycle.ReportArtifactCommand) (lifecycle.ReportArtifacts, error) {
	if a.Artifacts == nil {
		return lifecycle.ReportArtifacts{}, fmt.Errorf("report adapter requires artifact storage")
	}
	primary, err := a.Artifacts.Put([]byte(in.Content), in.MediaType)
	if err != nil {
		return lifecycle.ReportArtifacts{}, fmt.Errorf("store artifact: %w", err)
	}
	out := lifecycle.ReportArtifacts{Primary: primary, StagedArtifacts: maps.Clone(in.StagedArtifacts), AdditionalArtifacts: make(map[string]nex.ArtifactRef, len(in.AdditionalSlots))}
	if out.StagedArtifacts == nil {
		out.StagedArtifacts = make(map[string]nex.ArtifactRef)
	}
	for _, name := range slices.Sorted(maps.Keys(in.AdditionalSlots)) {
		ref, err := a.Artifacts.Put([]byte(in.AdditionalSlots[name]), in.MediaType)
		if err != nil {
			return lifecycle.ReportArtifacts{}, fmt.Errorf("store additional slot %q: %w", name, err)
		}
		out.StagedArtifacts[name] = ref
		out.AdditionalArtifacts[name] = ref
	}
	return out, nil
}

// PrepareReportV3 verifies pinned inputs and builds the native V3 payload before
// acquiring protocol stores, preserving the original failure order.
func (a ReportAdapter) PrepareReportV3(in lifecycle.ReportCommit) (ReportPayloadV3, error) {
	if a.Artifacts == nil {
		return ReportPayloadV3{}, fmt.Errorf("report adapter requires artifact storage")
	}
	var inputs []nex.NamedArtifact
	for _, dep := range in.PinnedDependencies {
		raw, err := a.Artifacts.GetByDigest(dep.Digest)
		if err != nil {
			return ReportPayloadV3{}, fmt.Errorf("verify pinned upstream input %q (%s): %w", dep.Input, dep.Digest, err)
		}
		inputs = append(inputs, nex.NamedArtifact{Name: dep.Input, Ref: nex.ArtifactRef{Digest: dep.Digest, Size: uint64(len(raw)), MediaType: "text/markdown"}})
	}
	evidence := []string{in.Artifacts.Primary.Digest}
	outputs := make([]nex.NamedArtifact, 0, 1+len(in.AllowedSlots)+len(in.ExtraOutputs))
	outputs = append(outputs, nex.NamedArtifact{Name: in.Slot, Ref: in.Artifacts.Primary})
	emitted := map[string]bool{in.Slot: true}
	appendSlot := func(name string) {
		if emitted[name] {
			return
		}
		if ref, exists := in.Artifacts.StagedArtifacts[name]; exists && ref.Digest != "" {
			outputs = append(outputs, nex.NamedArtifact{Name: name, Ref: ref})
			if !slices.Contains(evidence, ref.Digest) {
				evidence = append(evidence, ref.Digest)
			}
			emitted[name] = true
		}
	}
	for _, name := range in.AllowedSlots {
		appendSlot(name)
	}
	for _, name := range slices.Sorted(maps.Keys(in.Artifacts.AdditionalArtifacts)) {
		appendSlot(name)
	}
	for _, digest := range in.ExtraEvidence {
		if digest != "" && !slices.Contains(evidence, digest) {
			evidence = append(evidence, digest)
		}
	}
	outputs = append(outputs, in.ExtraOutputs...)
	summary := in.Summary
	if strings.TrimSpace(summary) == "" {
		summary = in.Purpose
	}
	method := in.MethodHash
	if method == "" {
		method = nex.Hash("nectere-swarm-worker")
	}
	manifest := &nex.EvidenceManifest{Inputs: inputs, Outputs: outputs, Claims: slices.Clone(in.ManifestClaims), MethodHash: method}
	reasonHash := nex.Hash(summary)
	payload := ReportPayloadV3{
		StageID:    "work",
		Outcome:    in.Outcome,
		Summary:    summary,
		ReasonHash: reasonHash,
		Evidence:   evidence,
		Manifest:   manifest,
	}
	if in.Attestation != nil {
		att := *in.Attestation
		payload.Attestation = &att
	}
	payload.Digest = nex.Hash(struct {
		Outcome     nex.WorkOutcome           `json:"outcome"`
		ReasonHash  string                    `json:"reason_hash"`
		Evidence    []string                  `json:"evidence,omitempty"`
		Manifest    *nex.EvidenceManifest     `json:"manifest,omitempty"`
		Attestation *nex.ExecutionAttestation `json:"attestation,omitempty"`
	}{
		Outcome:     payload.Outcome,
		ReasonHash:  payload.ReasonHash,
		Evidence:    payload.Evidence,
		Manifest:    payload.Manifest,
		Attestation: payload.Attestation,
	})
	return payload, nil
}

// CommitPreparedReportV3 signs a StageReport and records a native V3
// ProtocolV3Transcript in ProtocolV3Store using the scoped signer.
func (a ReportAdapter) CommitPreparedReportV3(in lifecycle.ReportCommit, payload ReportPayloadV3) (ReportReceiptV3, error) {
	if a.Stores == nil || a.Stores.Protocols == nil || a.Signer == nil {
		return ReportReceiptV3{}, fmt.Errorf("report adapter requires protocols and scoped signer")
	}
	signerV3, ok := a.Signer.(SignerV3)
	if !ok {
		return ReportReceiptV3{}, fmt.Errorf("report adapter requires V3 signer capability")
	}
	payload = cloneReportPayloadV3(payload)
	rawSpec, rawTranscript, _, rawSoD, err := a.Stores.Protocols.ExportSignedBytes(in.ProtocolID)
	if err != nil {
		return ReportReceiptV3{}, fmt.Errorf("export V3 spec %q: %w", in.ProtocolID, err)
	}
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	if err != nil {
		return ReportReceiptV3{}, fmt.Errorf("decode V3 spec %q: %w", in.ProtocolID, err)
	}
	specDigest, err := spec.Digest()
	if err != nil {
		return ReportReceiptV3{}, fmt.Errorf("digest V3 spec %q: %w", in.ProtocolID, err)
	}
	stageID := payload.StageID
	if stageID == "" && len(spec.Stages) > 0 {
		stageID = spec.Stages[0].ID
	}
	modelFamily := ""
	if payload.Attestation != nil {
		modelFamily = strings.ToLower(strings.TrimSpace(payload.Attestation.ProviderFamily))
	}
	submittedAt := max(int64(in.Height), 1)
	signedReport, err := signerV3.SignStageReport(nex.StageReport{
		ProtocolID:  in.ProtocolID,
		SpecDigest:  specDigest,
		StageID:     stageID,
		WorkerID:    in.Worker.ID(),
		ModelFamily: modelFamily,
		Digest:      payload.Digest,
		Summary:     payload.Summary,
		SubmittedAt: submittedAt,
	})
	if err != nil {
		return ReportReceiptV3{}, fmt.Errorf("sign StageReport: %w", err)
	}

	var exec nex.ProtocolV3Transcript
	if len(rawTranscript) > 0 {
		exec, err = nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
		if err != nil {
			return ReportReceiptV3{}, fmt.Errorf("decode V3 transcript %q: %w", in.ProtocolID, err)
		}
	} else {
		exec = nex.ProtocolV3Transcript{ProtocolID: in.ProtocolID}
	}
	var sodProof *nex.CausalSoDProofBundle
	if len(rawSoD) > 0 {
		var dec nex.CausalSoDProofBundle
		if err := nex.DecodeStrictJSON(rawSoD, nex.MaxWireBundleBytes, &dec); err == nil {
			sodProof = &dec
		}
	}
	stageIdx := slices.IndexFunc(exec.Stages, func(se nex.StageExecution) bool { return se.StageID == stageID })
	if stageIdx >= 0 {
		exec.Stages[stageIdx].Report = &signedReport
	} else {
		exec.Stages = append(exec.Stages, nex.StageExecution{
			StageID: stageID,
			Report:  &signedReport,
		})
	}
	idx, err := a.Stores.Protocols.RecordTranscript(in.ProtocolID, exec, sodProof, nex.TrustedSoDContextV3{})
	if err != nil {
		return ReportReceiptV3{}, fmt.Errorf("nexum ProtocolV3Store.RecordTranscript(report): %w", err)
	}
	return ReportReceiptV3{
		TaskName:     in.TaskName,
		ProtocolID:   in.ProtocolID,
		Generation:   in.Expected.Generation,
		Height:       in.Height,
		ProtocolHead: idx.TranscriptDigest,
		StageID:      stageID,
		Report:       cloneStageReport(signedReport),
		Payload:      cloneReportPayloadV3(payload),
	}, nil
}

func cloneStageReport(r nex.StageReport) nex.StageReport {
	r.Signature = slices.Clone(r.Signature)
	return r
}

func cloneReportPayloadV3(p ReportPayloadV3) ReportPayloadV3 {
	p.Evidence = slices.Clone(p.Evidence)
	if p.Manifest != nil {
		m := *p.Manifest
		m.Inputs = slices.Clone(m.Inputs)
		m.Outputs = slices.Clone(m.Outputs)
		m.Claims = slices.Clone(m.Claims)
		p.Manifest = &m
	}
	if p.Attestation != nil {
		att := *p.Attestation
		p.Attestation = &att
	}
	return p
}
