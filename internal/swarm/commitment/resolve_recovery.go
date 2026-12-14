package commitment

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

// RecoverResolveReceipt reconstructs exactly the existing signed terminal
// sequence. Only a missing coordination finalization may be resumed, after the
// entire terminal protocol prefix has been cryptographically verified. It never
// signs or appends a protocol command, including a partially completed sequence.
func RecoverResolveReceipt(protocols *nex.ProtocolStore, coordination *nex.CoordinationStore, artifacts interface{ GetByDigest(string) ([]byte, error) }, claims ClaimReader, in lifecycle.ResolveCommit, observe func(nex.TaskHandoff, string, string)) (lifecycle.ResolveReceipt, error) {
	if protocols == nil || coordination == nil || artifacts == nil || claims == nil {
		return lifecycle.ResolveReceipt{}, fmt.Errorf("settlement recovery requires receipt stores")
	}
	if _, _, ok := claims.Claim(in.ProtocolID); !ok {
		return lifecycle.ResolveReceipt{}, fmt.Errorf("settlement recovery requires original signed claim")
	}
	bundle, err := protocols.Export(in.ProtocolID)
	if err != nil {
		return lifecycle.ResolveReceipt{}, err
	}
	if bundle.Spec.Generation != in.Expected.Generation {
		return lifecycle.ResolveReceipt{}, fmt.Errorf("settlement recovery generation mismatch")
	}
	index := -1
	for i, event := range bundle.Events {
		if event.ReceiptHash == in.Expected.ProtocolHead {
			index = i + 1
			break
		}
	}
	if index < 0 {
		return lifecycle.ResolveReceipt{}, fmt.Errorf("settlement recovery precondition head missing")
	}
	view, err := nex.VerifyProtocolBundle(nex.ProtocolBundle{Spec: bundle.Spec, Events: bundle.Events[:index]}, in.ProtocolID, in.Expected.ProtocolHead)
	if err != nil {
		return lifecycle.ResolveReceipt{}, err
	}
	replay := &resolveReplay{bundle: bundle, index: index, view: view}
	adapter := ResolveAdapter{Observe: observe, Protocols: replay, Coordination: resolveResultReader{store: coordination, replay: replay}, Artifacts: resolveArtifactReader{artifacts}, Claims: claims,
		Coordinator: resolveReplayBuilder{}, Worker: resolveReplayBuilder{}, Resolver: resolveReplayBuilder{}}
	return adapter.CommitResolve(in)
}

// ResolveAdapter supplies the canonical command construction. This capability
// deliberately has no private key and emits no signature; resolveReplay only
// accepts commands already present with a valid stored signature.
type resolveReplayBuilder struct{}

func (resolveReplayBuilder) SignDomain(domain string, _ any) ([]byte, error) {
	if domain != "protocol" {
		return nil, fmt.Errorf("unexpected replay domain")
	}
	return nil, nil
}

type resolveReplay struct {
	bundle   nex.ProtocolBundle
	index    int
	view     nex.ProtocolView
	terminal bool
}

func (r *resolveReplay) View(id string) (nex.ProtocolView, error) {
	if id != r.view.ID {
		return nex.ProtocolView{}, fmt.Errorf("replay protocol mismatch")
	}
	return r.view, nil
}
func (r *resolveReplay) Transact(id string, height uint64, steps ...nex.ProtocolStep) (nex.ProtocolView, error) {
	for _, step := range steps {
		if r.index >= len(r.bundle.Events) {
			return nex.ProtocolView{}, fmt.Errorf("settlement terminal sequence is incomplete; signed retry disabled")
		}
		cmd, _, apply, err := step(r.view)
		if err != nil {
			return nex.ProtocolView{}, err
		}
		event := r.bundle.Events[r.index]
		if !apply || id != r.view.ID || height != cmd.Height || nex.Hash(cmd) != nex.Hash(event.Command) {
			return nex.ProtocolView{}, fmt.Errorf("settlement recovery signed command binding mismatch")
		}
		r.index++
		view, err := nex.VerifyProtocolBundle(nex.ProtocolBundle{Spec: r.bundle.Spec, Events: r.bundle.Events[:r.index]}, id, event.ReceiptHash)
		if err != nil {
			return nex.ProtocolView{}, err
		}
		r.view = view
	}
	r.terminal = r.view.Phase == "complete" || r.view.Phase == "incomplete"
	if !r.terminal {
		return nex.ProtocolView{}, fmt.Errorf("settlement recovery protocol is not terminal")
	}
	return r.view, nil
}

type resolveResultReader struct {
	store  *nex.CoordinationStore
	replay *resolveReplay
}

func (r resolveResultReader) Finalize(lease nex.TaskLease, head string, height uint64) (nex.TaskResult, error) {
	if !r.replay.terminal || r.replay.view.Head != head || r.replay.view.Height > height {
		return nex.TaskResult{}, fmt.Errorf("settlement finalization requires verified terminal transcript")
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
func (r resolveResultReader) ExportHandoffRaw(claim nex.ClaimRequest, sig []byte) (nex.TaskHandoff, error) {
	return r.store.ExportHandoffRaw(claim, sig)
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
