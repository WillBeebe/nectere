package swarm

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/latent"
)

// LatentSwarmSnapshot is the JSON inspection view of Rung 2 latent state for a swarm.
type LatentSwarmSnapshot struct {
	SwarmID       string                `json:"swarm_id,omitempty"`
	ActiveRung    uint64                `json:"active_rung"`
	PolicySHA256  string                `json:"policy_sha256"`
	RoadmapSHA256 string                `json:"roadmap_sha256"`
	Roadmap       []latent.RoadmapEntry `json:"roadmap"`
	Edges         []latent.TaintEdge    `json:"edges,omitempty"`
	ActorTaints   map[string][]string   `json:"actor_taints,omitempty"`
	KVStats       *latent.KVBrokerStats `json:"kv_stats,omitempty"`
}

type pendingLatentMeta struct {
	kind         latent.Kind
	packetDigest string
}

func memberLatentFingerprint(mem *MemberRecord) string {
	if mem == nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelLabel, mem.ModelRequested))))
}

func (ls *liveSwarm) ensureLatentTaintLocked() *latent.TaintRegistry {
	if ls.latentTaint == nil {
		ls.latentTaint = latent.NewTaintRegistry()
	}
	return ls.latentTaint
}

func (ls *liveSwarm) ensureLatentKVLocked() *latent.KVBroker {
	if ls.latentKV == nil {
		ls.latentKV = latent.NewKVBroker(latent.DefaultKVBrokerMaxBytes)
	}
	return ls.latentKV
}

func (ls *liveSwarm) closeLatentKVLocked() {
	if ls.latentKV != nil {
		ls.latentKV.DeleteSwarm("")
	}
}

func peersHaveReviewRelationLocked(ls *liveSwarm, nameA, nameB string) bool {
	snap := ls.snapshotLocked()
	if snap == nil {
		return false
	}
	for _, tk := range snap.Tasks {
		if tk == nil {
			continue
		}
		for _, rv := range tk.Reviews {
			if (tk.Assignee == nameA && rv.Witness == nameB) || (tk.Assignee == nameB && rv.Witness == nameA) {
				return true
			}
		}
	}
	return false
}

// checkFariLatentLocked enforces Fari 2 transfer_allow and token_bounds policies
// fail-closed whenever a nex_fari send carries the 0xfe4c/0xfe41 latent prefix.
func checkFariLatentLocked(
	ls *liveSwarm,
	me, peer *MemberRecord,
	req FariRequest,
	tokens []uint16,
	session, recipient RemoteFariSession,
) (*pendingLatentMeta, error) {
	if !latent.IsLatentTokens(tokens) {
		return nil, nil
	}
	var hdr latent.Header
	var err error
	if req.Kind == "part" {
		hdr, err = latent.DecodeHeader(tokens)
	} else {
		var pkt latent.Packet
		pkt, err = latent.Decode(tokens)
		hdr = pkt.Header
	}
	if err != nil {
		return nil, err
	}
	fpA := memberLatentFingerprint(me)
	fpB := memberLatentFingerprint(peer)
	if hdr.Flags&latent.FlagModelPinned != 0 && fpA != "" && hdr.ModelDigest8 != latent.ModelDigestPrefix(fpA) {
		return nil, fmt.Errorf("%w: packet model digest does not match sender checkpoint %q", latent.ErrLatentPolicyDenied, fpA)
	}
	sameHost := session.SessionID == "" && recipient.SessionID == "" &&
		strings.TrimSpace(me.ComlinkPeer) == strings.TrimSpace(peer.ComlinkPeer)
	totalTokens := uint64(latent.HeaderTokens) + uint64(hdr.PayloadLen)
	if _, err := latent.CheckTransfer(latent.TransferCheckInput{
		SenderRole:      me.Role,
		PeerRole:        peer.Role,
		PayloadKind:     hdr.Kind.String(),
		SameModelFP:     fpA != "" && fpA == fpB,
		SameHost:        sameHost,
		TokenCount:      totalTokens,
		AlreadyReviewed: peersHaveReviewRelationLocked(ls, me.Name, peer.Name),
		RungLevel:       latent.ActiveRungLevel,
	}); err != nil {
		return nil, err
	}
	// Pre-check taint cap fail-closed so we never deliver a frame we cannot record.
	if ls.latentTaint != nil {
		if len(ls.latentTaint.TaintIDs(me.PublicID)) >= 64 || len(ls.latentTaint.TaintIDs(peer.PublicID)) >= 64 {
			return nil, fmt.Errorf("%w: participant reached latent taint ID limit (64)", latent.ErrLatentTaintViolation)
		}
	}
	return &pendingLatentMeta{
		kind:         hdr.Kind,
		packetDigest: latent.PacketTokensDigest(tokens),
	}, nil
}

func (ls *liveSwarm) recordLatentTaintLocked(senderPubID, peerPubID string, meta *pendingLatentMeta, frameID string) {
	if meta == nil {
		return
	}
	ref := nonEmpty(frameID, meta.packetDigest)
	taintID := latent.CanonicalTaintID(ls.swarmID, ref)
	_ = ls.ensureLatentTaintLocked().Record(senderPubID, peerPubID, taintID, meta.kind.String(), meta.packetDigest)
}

func (ls *liveSwarm) checkLatentOversightLocked(stageID, candidatePubID, role, writerPubID string) error {
	if ls == nil || ls.latentTaint == nil || candidatePubID == "" || writerPubID == "" {
		return nil
	}
	return ls.latentTaint.CheckOversight(stageID, candidatePubID, role, []string{writerPubID})
}

// LatentProbes returns the Manager's advisory-only hidden-state ProbeStore.
func (m *Manager) LatentProbes() *latent.ProbeStore {
	if m == nil {
		return nil
	}
	return m.latentProbes
}

// IngestLatentProbe scores (when Hidden is supplied) and records a probe advisory.
func (m *Manager) IngestLatentProbe(in latent.ProbeEvalInput) (latent.ProbeAdvisory, error) {
	if m == nil || m.latentProbes == nil {
		return latent.ProbeAdvisory{}, errors.New("latent: probe store unavailable")
	}
	return m.latentProbes.Ingest(in)
}

// SetLatentProbeConfig updates the probe gate mode (off | shadow | advisory) and min_samples.
func (m *Manager) SetLatentProbeConfig(cfg latent.ProbeGateConfig) error {
	if m == nil || m.latentProbes == nil {
		return errors.New("latent: probe store unavailable")
	}
	return m.latentProbes.SetConfig(cfg)
}

// SetLatentProbeModel installs a SHA-256-verified ridge probe model for hidden-vector scoring.
func (m *Manager) SetLatentProbeModel(model *latent.ProbeModel) error {
	if m == nil || m.latentProbes == nil {
		return errors.New("latent: probe store unavailable")
	}
	return m.latentProbes.SetModel(model)
}

// LatentProbeSnapshot returns aggregate counters and recent advisories from the ProbeStore.
func (m *Manager) LatentProbeSnapshot(swarmID string, limit int) latent.ProbeStoreSnapshot {
	if m == nil {
		return (*latent.ProbeStore)(nil).Snapshot(swarmID, limit)
	}
	return m.latentProbes.Snapshot(swarmID, limit)
}

// LatentTaintSnapshot returns the codified Fari roadmap and (when swarmID is set)
// the live swarm's latent taint graph and same-host KV broker stats.
func (m *Manager) LatentTaintSnapshot(swarmID string) (LatentSwarmSnapshot, error) {
	out := LatentSwarmSnapshot{
		SwarmID:       strings.TrimSpace(swarmID),
		ActiveRung:    latent.ActiveRungLevel,
		PolicySHA256:  latent.PolicySourceSHA256(),
		RoadmapSHA256: latent.RoadmapSourceSHA256(),
		Roadmap:       latent.RoadmapSnapshot(),
	}
	if out.SwarmID == "" {
		return out, nil
	}
	if m == nil {
		return out, errors.New("nil swarm manager")
	}
	ls, err := m.getLiveShallow(out.SwarmID)
	if err != nil {
		return out, err
	}
	ls.mu.RLock()
	reg := ls.latentTaint
	kv := ls.latentKV
	ls.mu.RUnlock()
	edges, actors := reg.Snapshot()
	if edges == nil {
		edges = []latent.TaintEdge{}
	}
	out.Edges = edges
	out.ActorTaints = actors
	if kv != nil {
		st := kv.Stats()
		out.KVStats = &st
	} else {
		st := latent.KVBrokerStats{MaxBytes: latent.DefaultKVBrokerMaxBytes}
		out.KVStats = &st
	}
	return out, nil
}

// AreLatentTainted reports whether memberA and memberB (by name or public ID)
// share a direct or transitive latent taint equivalence class in swarmID.
func (m *Manager) AreLatentTainted(swarmID, memberA, memberB string) bool {
	if m == nil {
		return false
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return false
	}
	ls.mu.RLock()
	reg := ls.latentTaint
	idA := memberA
	idB := memberB
	if ma := ls.aggregate.Member(memberA); ma != nil && ma.PublicID != "" {
		idA = ma.PublicID
	}
	if mb := ls.aggregate.Member(memberB); mb != nil && mb.PublicID != "" {
		idB = mb.PublicID
	}
	ls.mu.RUnlock()
	return reg.AreTainted(idA, idB)
}

// PutLatentKV stores a same-host KV slice for an active worker and returns both its
// metadata and a compact single-frame Fari v1 kv_ref packet ready for Manager.Fari.
func (m *Manager) PutLatentKV(swarmID, callerConvID, modelFP string, seqLen uint32, data []byte) (latent.KVEntryMeta, []uint16, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return latent.KVEntryMeta{}, nil, err
	}
	ls.mu.Lock()
	me := ls.aggregate.Member(caller)
	if me == nil || me.ConversationID != callerConvID || !ls.active.Load() {
		ls.mu.Unlock()
		return latent.KVEntryMeta{}, nil, errors.New("latent: active verified member required")
	}
	if me.Role != RoleWorker {
		ls.mu.Unlock()
		return latent.KVEntryMeta{}, nil, fmt.Errorf("%w: only workers may publish KV slices (role=%q)", latent.ErrLatentPolicyDenied, me.Role)
	}
	if strings.TrimSpace(modelFP) == "" {
		modelFP = memberLatentFingerprint(me)
	}
	senderPubID := me.PublicID
	sid := ls.swarmID
	broker := ls.ensureLatentKVLocked()
	ls.mu.Unlock()

	dataSum := sha256.Sum256(data)
	taintID := latent.CanonicalTaintID(sid, "kv:"+senderPubID+":"+hex.EncodeToString(dataSum[:]))
	meta, err := broker.Put(sid, senderPubID, taintID, modelFP, seqLen, data)
	if err != nil {
		return latent.KVEntryMeta{}, nil, err
	}
	words, err := latent.EncodeKVRef(latent.KVRefPayload{
		DigestHex: meta.DigestHex,
		ByteSize:  meta.ByteSize,
		SeqLen:    meta.SeqLen,
	})
	if err != nil {
		return latent.KVEntryMeta{}, nil, err
	}
	toks, err := latent.Encode(latent.Packet{
		Header: latent.Header{
			Version:         latent.PacketVersion,
			Kind:            latent.KindKVRef,
			Flags:           latent.FlagCoalitionTaint | latent.FlagModelPinned,
			ModelDigest8:    latent.ModelDigestPrefix(modelFP),
			CoalitionDigest: latent.CoalitionDigestPrefix(meta.TaintID),
			LayerIndex:      0xffff,
		},
		Payload: words,
	})
	if err != nil {
		return latent.KVEntryMeta{}, nil, err
	}
	return meta, toks, nil
}

// GetLatentKV fetches a same-host KV slice for an active worker after verifying
// model checkpoint match and recording symmetric latent taint BEFORE releasing bytes.
func (m *Manager) GetLatentKV(swarmID, callerConvID, modelFP, digestHex string) ([]byte, latent.KVEntryMeta, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, latent.KVEntryMeta{}, err
	}
	ls.mu.Lock()
	me := ls.aggregate.Member(caller)
	if me == nil || me.ConversationID != callerConvID || !ls.active.Load() {
		ls.mu.Unlock()
		return nil, latent.KVEntryMeta{}, errors.New("latent: active verified member required")
	}
	if me.Role != RoleWorker {
		ls.mu.Unlock()
		return nil, latent.KVEntryMeta{}, fmt.Errorf("%w: only workers may read KV slices (role=%q)", latent.ErrLatentPolicyDenied, me.Role)
	}
	if strings.TrimSpace(modelFP) == "" {
		modelFP = memberLatentFingerprint(me)
	}
	callerPubID := me.PublicID
	sid := ls.swarmID
	broker := ls.latentKV
	ls.mu.Unlock()

	if broker == nil {
		return nil, latent.KVEntryMeta{}, errors.New("latent: kv slice not found")
	}
	data, meta, err := broker.Get(sid, modelFP, digestHex)
	if err != nil {
		return nil, latent.KVEntryMeta{}, err
	}
	if callerPubID != meta.SenderID {
		ls.mu.Lock()
		reg := ls.ensureLatentTaintLocked()
		ls.mu.Unlock()
		if err := reg.Record(meta.SenderID, callerPubID, meta.TaintID, latent.KindKVRef.String(), meta.DigestHex); err != nil {
			// Wipe before returning on taint-recording failure (fail closed).
			clear(data)
			return nil, latent.KVEntryMeta{}, err
		}
	}
	return slices.Clone(data), meta, nil
}
