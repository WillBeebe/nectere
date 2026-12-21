package commitment

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

// RecoverResolveReceipt reconstructs exactly the existing signed V3 terminal
// binding. Only a missing coordination finalization may be resumed after the
// terminal V3 evidence bundle is cryptographically verified offline.
func RecoverResolveReceipt(protocols *nex.ProtocolV3Store, coordination *nex.CoordinationStore, artifacts interface{ GetByDigest(string) ([]byte, error) }, claims ClaimReader, in lifecycle.ResolveCommit, observe func(nex.TaskHandoffV3, string, string)) (lifecycle.ResolveReceipt, error) {
	if protocols == nil || coordination == nil || artifacts == nil || claims == nil {
		return lifecycle.ResolveReceipt{}, fmt.Errorf("settlement recovery requires receipt stores")
	}
	if _, _, ok := claims.Claim(in.ProtocolID); !ok {
		return lifecycle.ResolveReceipt{}, fmt.Errorf("settlement recovery requires original signed claim")
	}
	bundle, err := protocols.ExportBundle(in.ProtocolID)
	if err != nil {
		return lifecycle.ResolveReceipt{}, fmt.Errorf("settlement recovery V3 bundle unavailable: %w", err)
	}
	if _, err := nex.VerifyProtocolV3EvidenceBundle(bundle, nex.ProtocolV3EvidencePins{
		ExpectedProtocolID: in.ProtocolID,
		ExpectedAuthority:  bundle.Authority.ID(),
	}); err != nil {
		return lifecycle.ResolveReceipt{}, err
	}
	if bundle.Terminal.Generation != in.Expected.Generation {
		return lifecycle.ResolveReceipt{}, fmt.Errorf("settlement recovery generation mismatch")
	}
	if in.Outcome == "incomplete" || in.CloseIncomplete {
		wantReasonHash := nex.Hash(resolveNonEmpty(in.Reason, "closed incomplete at deadline"))
		if bundle.Terminal.Outcome != nex.TaskIncomplete || bundle.Terminal.ReasonHash != wantReasonHash {
			return lifecycle.ResolveReceipt{}, fmt.Errorf("settlement recovery incomplete binding mismatch")
		}
	} else {
		wantOutcome := nex.TaskAccepted
		wantDisp := resolveNonEmpty(in.Disposition, nex.DispositionContinue)
		if in.Outcome != "accept" {
			wantOutcome = nex.TaskRejected
			wantDisp = resolveNonEmpty(in.Disposition, nex.DispositionRetry)
		}
		wantReasonHash := nex.Hash(resolveNonEmpty(in.Reason, "coordinator resolution"))
		if bundle.Terminal.Outcome != wantOutcome ||
			bundle.Terminal.ResolutionOutcome != in.Outcome ||
			bundle.Terminal.Disposition != wantDisp ||
			bundle.Terminal.ReasonHash != wantReasonHash {
			return lifecycle.ResolveReceipt{}, fmt.Errorf("settlement recovery terminal binding mismatch")
		}
	}
	replay := &resolveReplayV3{bundle: bundle}
	coord := resolveReplayCoordV3{store: coordination, replay: replay}
	receipt := lifecycle.ResolveReceipt{
		FinalHead:      mustTerminalDigest(bundle.Terminal),
		FinalizeHeight: bundle.Terminal.FinalizedAtHeight,
	}
	if bundle.Terminal.Outcome == nex.TaskIncomplete {
		receipt.IncompleteObligations = resolveMissingReviewers(bundle.Spec, bundle.Transcript)
	}
	res, err := coord.Finalize(in.Lease, receipt.FinalHead, receipt.FinalizeHeight)
	if err != nil {
		return lifecycle.ResolveReceipt{}, fmt.Errorf("nexum CoordinationStore.Finalize(%q): %w", in.TaskName, err)
	}
	if v3Claims, ok := claims.(ClaimV3ProofReader); ok {
		if claimV3, found := v3Claims.ClaimV3(in.ProtocolID); found {
			handoff, err := coord.ExportHandoffV3(claimV3, receipt.FinalHead, nex.TrustedSoDContextV3{})
			if err != nil {
				return lifecycle.ResolveReceipt{}, fmt.Errorf("nexum ExportHandoffV3(%q): %w", in.TaskName, err)
			}
			if handoff.Task.ID() != in.TaskID || nex.Hash(handoff.Result) != nex.Hash(res) {
				return lifecycle.ResolveReceipt{}, fmt.Errorf("nexum ExportHandoffV3(%q) pin mismatch", in.TaskName)
			}
			if observe != nil {
				observe(handoff, in.TaskID, nex.Hash(res))
			}
		}
	}
	_ = resolveArtifactReader{artifacts}
	receipt.Result = res
	return receipt, nil
}

func mustTerminalDigest(b nex.TaskTerminalBindingV3) string {
	d, _ := b.Digest()
	return d
}

type resolveReplayV3 struct {
	bundle nex.ProtocolV3EvidenceBundle
}

type resolveReplayCoordV3 struct {
	store  *nex.CoordinationStore
	replay *resolveReplayV3
}

func (r resolveReplayCoordV3) Finalize(lease nex.TaskLease, head string, height uint64) (nex.TaskResult, error) {
	if mustTerminalDigest(r.replay.bundle.Terminal) != head || r.replay.bundle.Terminal.FinalizedAtHeight > height {
		return nex.TaskResult{}, fmt.Errorf("settlement finalization requires verified V3 terminal binding")
	}
	result, err := r.store.Result(lease.GoalID, lease.TaskID, lease.ProtocolID)
	if errors.Is(err, nex.ErrNotFound) {
		result, err = r.store.Finalize(lease, head, height)
	}
	if err != nil {
		return nex.TaskResult{}, err
	}
	if !nex.TaskLeasesEqual(result.Lease, lease) || result.Head != head {
		return nex.TaskResult{}, fmt.Errorf("settlement finalized result binding mismatch")
	}
	return result, nil
}

func (r resolveReplayCoordV3) ExportHandoffV3(claim nex.TaskClaimV3, expectedHead string, sodCtx nex.TrustedSoDContextV3) (nex.TaskHandoffV3, error) {
	return r.store.ExportHandoffV3(claim, expectedHead, sodCtx)
}

type resolveArtifactReader struct {
	store interface{ GetByDigest(string) ([]byte, error) }
}

func (r resolveArtifactReader) Put(content []byte, mediaType string) (nex.ArtifactRef, error) {
	digest := sha256.Sum256(content)
	encoded := hex.EncodeToString(digest[:])
	stored, err := r.store.GetByDigest(encoded)
	if err != nil {
		return nex.ArtifactRef{}, err
	}
	if !bytes.Equal(stored, content) {
		return nex.ArtifactRef{}, fmt.Errorf("settlement partial artifact mismatch")
	}
	return nex.ArtifactRef{Digest: encoded, Size: uint64(len(content)), MediaType: mediaType}, nil
}
