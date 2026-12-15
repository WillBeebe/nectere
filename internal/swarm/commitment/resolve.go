package commitment

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type ResolveProtocols interface {
	Transact(string, uint64, ...nex.ProtocolStep) (nex.ProtocolView, error)
	View(string) (nex.ProtocolView, error)
}

type ResolveCoordination interface {
	Finalize(nex.TaskLease, string, uint64) (nex.TaskResult, error)
	ExportHandoffRaw(nex.ClaimRequest, []byte) (nex.TaskHandoff, error)
}

type ResolveArtifacts interface {
	Put([]byte, string) (nex.ArtifactRef, error)
}

type ClaimReader interface {
	Claim(string) (nex.ClaimRequest, []byte, bool)
}

type TaskCompleter interface {
	CompleteTask(string, nex.TaskOutcome, string) ([]string, error)
}

// ResolveAdapter receives already leased stores and operation-scoped signing
// capabilities. The facade owns reservations, locks and store release.
type ResolveAdapter struct {
	Protocols    ResolveProtocols
	Coordination ResolveCoordination
	Artifacts    ResolveArtifacts
	Claims       ClaimReader
	Complete     TaskCompleter
	// Called after the signed settlement and handoff pin check.
	Observe                       func(nex.TaskHandoff, string, string)
	Coordinator, Worker, Resolver Signer
}

func (a ResolveAdapter) CommitResolve(req lifecycle.ResolveCommit) (lifecycle.ResolveReceipt, error) {
	var receipt lifecycle.ResolveReceipt
	if a.Protocols == nil || a.Coordination == nil || a.Claims == nil {
		return receipt, fmt.Errorf("resolve adapter requires protocol, coordination and claim stores")
	}
	if req.Outcome == "incomplete" || req.CloseIncomplete {
		if a.Coordinator == nil {
			return receipt, fmt.Errorf("coordinator incomplete signer missing")
		}
		receipt.FinalizeHeight = req.ReturnByHeight
		var arts []nex.NamedArtifact
		var evidence []string
		slots := make([]string, 0, len(req.Artifacts))
		for slot := range req.Artifacts {
			slots = append(slots, slot)
		}
		sort.Strings(slots)
		for _, slot := range slots {
			ref := req.Artifacts[slot]
			arts = append(arts, nex.NamedArtifact{Name: slot, Ref: ref})
			evidence = append(evidence, ref.Digest)
		}
		if len(arts) == 0 && strings.TrimSpace(req.PartialNote) != "" {
			if a.Artifacts == nil {
				return receipt, fmt.Errorf("incomplete partial note requires artifact store")
			}
			ref, err := a.Artifacts.Put([]byte(req.PartialNote), "text/markdown")
			if err != nil {
				return lifecycle.ResolveReceipt{}, err
			}
			slot := "partial"
			if len(req.FailureOutputs) > 0 {
				slot = req.FailureOutputs[0]
			}
			receipt.AddedPartialSlot, receipt.AddedPartialRef = slot, ref
			arts = append(arts, nex.NamedArtifact{Name: slot, Ref: ref})
			evidence = append(evidence, ref.Digest)
		}
		payload := &nex.IncompleteReturn{ReasonHash: nex.Hash(resolveNonEmpty(req.Reason, "closed incomplete at deadline")), Evidence: evidence, Artifacts: arts}
		view, err := a.Protocols.Transact(req.ProtocolID, receipt.FinalizeHeight, func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
			cmd := nex.ProtocolCommand{ProtocolID: req.ProtocolID, Head: view.Head, Actor: req.CoordinatorID,
				GrantID: "owner", Scope: req.Scope, Action: "incomplete",
				RequestID: model.SanitizeName(fmt.Sprintf("incomplete-%s-g%d", req.TaskName, req.Expected.Generation)),
				Height:    receipt.FinalizeHeight, Incomplete: payload}
			sig, err := a.Coordinator.SignDomain("protocol", cmd)
			return cmd, sig, err == nil, err
		})
		if err != nil {
			return lifecycle.ResolveReceipt{}, fmt.Errorf("nexum ProtocolStore.Transact(incomplete): %w", err)
		}
		receipt.FinalHead = view.Head
		if view.Incomplete != nil {
			receipt.IncompleteObligations = slices.Clone(view.Incomplete.MissingObligations)
		} else if view, err := a.Protocols.View(req.ProtocolID); err == nil && view.Incomplete != nil {
			receipt.IncompleteObligations = slices.Clone(view.Incomplete.MissingObligations)
		}
	} else {
		if a.Resolver == nil || a.Worker == nil {
			return receipt, fmt.Errorf("resolve and return signers required")
		}
		h := req.AttemptHeight
		if h >= req.ReturnByHeight {
			h = req.ReturnByHeight - 1
		}
		payload := &nex.Resolution{ReportHash: req.ReportHash, Outcome: req.Outcome, ReasonHash: nex.Hash(resolveNonEmpty(req.Reason, "coordinator resolution"))}
		targetSlots, disposition := req.Outputs, req.Disposition
		if req.Outcome != "accept" {
			targetSlots = req.FailureOutputs
			if disposition == "" {
				disposition = "retry"
			}
		} else if disposition == "" {
			disposition = "continue"
		}
		evidence := make([]string, 0, len(req.Artifacts))
		for _, ref := range req.Artifacts {
			evidence = append(evidence, ref.Digest)
		}
		sort.Strings(evidence)
		var arts []nex.ReturnArtifact
		for _, slot := range targetSlots {
			digest := req.PrimaryDigest
			if ref, exists := req.Artifacts[slot]; exists {
				digest = ref.Digest
			}
			if digest != "" {
				restriction := "Verify SHA-256 digest before downstream reuse"
				if req.Outcome != "accept" {
					restriction = "Rejected attempt partial evidence only"
				}
				arts = append(arts, nex.ReturnArtifact{ID: slot, Commitment: digest, ReuseRestrictions: restriction})
			}
		}
		view, err := a.Protocols.Transact(req.ProtocolID, h,
			func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
				cmd := nex.ProtocolCommand{ProtocolID: req.ProtocolID, Head: view.Head, Actor: req.ResolverID,
					GrantID: req.ResolverGrant, Scope: req.Scope, Action: "resolve",
					RequestID: model.SanitizeName(fmt.Sprintf("resolve-%s-g%d", req.TaskName, req.Expected.Generation)),
					Height:    h, Resolution: payload}
				sig, err := a.Resolver.SignDomain("protocol", cmd)
				return cmd, sig, err == nil, err
			},
			func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
				merged := slices.Clone(evidence)
				var resources []nex.ResourceUse
				if view.Report != nil {
					merged = append(merged, view.Report.Evidence...)
					resources = slices.Clone(view.Report.Resources)
				}
				cmd := nex.ProtocolCommand{ProtocolID: req.ProtocolID, Head: view.Head, Actor: req.WorkerID,
					GrantID: "worker", Scope: req.Scope, Action: "return",
					RequestID: model.SanitizeName(fmt.Sprintf("return-%s-g%d", req.TaskName, req.Expected.Generation)),
					Height:    h, Return: &nex.ReturnManifest{
						ResolutionHash: nex.Hash(payload), ReviewsHash: nex.Hash(view.Reviews),
						Evidence: resolveUniqueStrings(merged), Artifacts: arts, Resources: resources,
						Uncertainty:     resolveUncertainty(resolveNonEmpty(req.Reason, "resolved under Nectere Nexum Swarm")),
						SafeAssumptions: []string{"Executed under Nectere Two-Plane Nexum kernel"},
						Disposition:     disposition, SuccessorSpecs: slices.Clone(req.SuccessorSpecs)}}
				sig, err := a.Worker.SignDomain("protocol", cmd)
				return cmd, sig, err == nil, err
			})
		if err != nil {
			if errors.Is(err, nex.ErrOperationConflict) {
				existing, viewErr := a.Protocols.View(req.ProtocolID)
				if viewErr == nil && existing.Phase == "complete" && existing.Resolution != nil && existing.Return != nil &&
					existing.Resolution.Outcome == req.Outcome && existing.Resolution.ReportHash == req.ReportHash &&
					existing.Return.Disposition == disposition {
					view = existing
					if existing.Height > h {
						h = existing.Height
					}
					err = nil
				}
			}
			if err != nil {
				return lifecycle.ResolveReceipt{}, fmt.Errorf("nexum ProtocolStore.Transact(resolve+return): %w", err)
			}
		}
		receipt.FinalHead, receipt.FinalizeHeight = view.Head, h
	}
	result, err := a.Coordination.Finalize(req.Lease, receipt.FinalHead, receipt.FinalizeHeight)
	if err != nil {
		return lifecycle.ResolveReceipt{}, fmt.Errorf("nexum CoordinationStore.Finalize(%q): %w", req.TaskName, err)
	}
	if a.Complete != nil && req.Outcome != "incomplete" && req.TaskID != "" {
		// Preserve the existing best-effort sharded projection. The authoritative
		// result is finalized above; this extraction does not change retry policy.
		_, _ = a.Complete.CompleteTask(req.TaskID, result.Outcome, nex.Hash(result))
	}
	if claim, sig, ok := a.Claims.Claim(req.ProtocolID); ok {
		handoff, err := a.Coordination.ExportHandoffRaw(claim, sig)
		if err != nil {
			return lifecycle.ResolveReceipt{}, fmt.Errorf("nexum ExportHandoffRaw(%q): %w", req.TaskName, err)
		}
		if handoff.Task.ID() != req.TaskID || nex.Hash(handoff.Result) != nex.Hash(result) {
			return lifecycle.ResolveReceipt{}, fmt.Errorf("nexum ExportHandoffRaw(%q) pin mismatch", req.TaskName)
		}
		if a.Observe != nil {
			a.Observe(handoff, req.TaskID, nex.Hash(result))
		}
	}
	receipt.Result = result
	return receipt, nil
}

func resolveNonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}

func resolveUniqueStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	seen := make(map[string]bool, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

func resolveUncertainty(s string) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if len(s) <= 180 {
		return s
	}
	cut := 180
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
