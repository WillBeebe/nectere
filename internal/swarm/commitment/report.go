package commitment

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nectere/internal/swarm/state/backend"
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

// PrepareReport verifies pinned inputs and builds the payload before the
// facade acquires protocol stores, preserving the original failure order.
func (a ReportAdapter) PrepareReport(in lifecycle.ReportCommit) (nex.WorkReport, error) {
	if a.Artifacts == nil {
		return nex.WorkReport{}, fmt.Errorf("report adapter requires artifact storage")
	}
	var inputs []nex.NamedArtifact
	for _, dep := range in.PinnedDependencies {
		raw, err := a.Artifacts.GetByDigest(dep.Digest)
		if err != nil {
			return nex.WorkReport{}, fmt.Errorf("verify pinned upstream input %q (%s): %w", dep.Input, dep.Digest, err)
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
	report := nex.WorkReport{
		Outcome: in.Outcome, Stage: "report-" + in.TaskName, ReasonHash: nex.Hash(summary), Evidence: evidence,
		Manifest: &nex.EvidenceManifest{Inputs: inputs, Outputs: outputs, Claims: slices.Clone(in.ManifestClaims), MethodHash: method},
	}
	if in.Attestation != nil {
		att := *in.Attestation
		report.Attestation = &att
	}
	return report, nil
}

// CommitPreparedReport signs and appends a previously prepared payload using
// already leased protocol stores. It does not acquire aggregate-owned stores.
// Artifact writes, streaming records and the Nexum append retain their separate
// durability boundaries; a failed commit does not roll those writes back.
func (a ReportAdapter) CommitPreparedReport(in lifecycle.ReportCommit, report nex.WorkReport) (lifecycle.ReportReceipt, error) {
	if a.Stores == nil || a.Stores.Protocols == nil || a.Signer == nil {
		return lifecycle.ReportReceipt{}, fmt.Errorf("report adapter requires protocols and scoped signer")
	}
	report = cloneReport(report)
	// Legacy protocols can have no declared resources. Preserve their empty
	// report resource list and the existing best-effort export behavior.
	if bundle, err := a.Stores.Protocols.Export(in.ProtocolID); err == nil && len(bundle.Spec.Resources) > 0 {
		report.Resources = make([]nex.ResourceUse, 0, len(bundle.Spec.Resources))
		for _, limit := range bundle.Spec.Resources {
			used := uint64(0)
			if limit.Resource == "tokens" {
				used = min(in.TokenTotal, limit.Maximum)
			}
			report.Resources = append(report.Resources, nex.ResourceUse{Resource: limit.Resource, Used: used})
		}
	}
	cmd, err := a.Stores.Protocols.Prepare(in.ProtocolID, in.Worker.ID(), "worker", in.Scope, "report", model.SanitizeName(fmt.Sprintf("report-%s-g%d", in.TaskName, in.Expected.Generation)), in.Height)
	if err != nil {
		return lifecycle.ReportReceipt{}, err
	}
	cmd.Report = &report
	signature, err := a.Signer.SignDomain("protocol", cmd)
	if err != nil {
		return lifecycle.ReportReceipt{}, err
	}
	head, err := a.Stores.Protocols.Apply(in.ProtocolID, cmd, signature, in.Height)
	if err != nil {
		return lifecycle.ReportReceipt{}, fmt.Errorf("nexum ProtocolStore.Apply(report): %w", err)
	}
	return lifecycle.ReportReceipt{TaskName: in.TaskName, ProtocolID: in.ProtocolID, Generation: in.Expected.Generation, Height: in.Height, Report: cloneReport(report), ProtocolHead: head}, nil
}

// Keep both the prepared input and the returned receipt detached from the
// command handed to the protocol store, including any in-memory store cache.
func cloneReport(report nex.WorkReport) nex.WorkReport {
	report.Evidence = slices.Clone(report.Evidence)
	report.Resources = slices.Clone(report.Resources)
	report.BreachClaims = slices.Clone(report.BreachClaims)
	if report.Manifest != nil {
		manifest := *report.Manifest
		manifest.Inputs = slices.Clone(manifest.Inputs)
		manifest.Outputs = slices.Clone(manifest.Outputs)
		manifest.Claims = slices.Clone(manifest.Claims)
		report.Manifest = &manifest
	}
	if report.Attestation != nil {
		attestation := *report.Attestation
		report.Attestation = &attestation
	}
	return report
}
