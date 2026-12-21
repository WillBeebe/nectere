package lineage

import (
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/proof"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

func DefaultRecursionPolicy() RecursionPolicy {
	return RecursionPolicy{
		MaxDepth:             DefaultMaxRecursionDepth,
		MaxChildrenPerNode:   DefaultMaxChildrenPerNode,
		MaxActiveSwarms:      DefaultMaxActiveSwarmsPerTree,
		MaxTreeMembers:       DefaultMaxTreeMembers,
		MaxConcurrentActive:  DefaultMaxConcurrentActive,
		MaxCostTierRank:      0,
		DefaultChildShareBps: DefaultChildBudgetShareBps,
		IdleTTLSeconds:       DefaultIdleTTLSeconds,
		TTLSeconds:           DefaultChildTTLSeconds,
		AllowParallelBranch:  false,
	}
}

func ClampRecursionPolicy(p RecursionPolicy) RecursionPolicy {
	out := p
	if out.MaxDepth <= 0 {
		out.MaxDepth = DefaultMaxRecursionDepth
	} else if out.MaxDepth > HardMaxRecursionDepth {
		out.MaxDepth = HardMaxRecursionDepth
	}
	if out.MaxChildrenPerNode <= 0 {
		out.MaxChildrenPerNode = DefaultMaxChildrenPerNode
	} else if out.MaxChildrenPerNode > HardMaxChildrenPerNode {
		out.MaxChildrenPerNode = HardMaxChildrenPerNode
	}
	if out.MaxActiveSwarms <= 0 {
		out.MaxActiveSwarms = DefaultMaxActiveSwarmsPerTree
	} else if out.MaxActiveSwarms > HardMaxActiveSwarmsPerTree {
		out.MaxActiveSwarms = HardMaxActiveSwarmsPerTree
	}
	if out.MaxTreeMembers <= 0 {
		out.MaxTreeMembers = DefaultMaxTreeMembers
	} else if out.MaxTreeMembers > HardMaxTreeMembers {
		out.MaxTreeMembers = HardMaxTreeMembers
	}
	if out.MaxConcurrentActive <= 0 {
		out.MaxConcurrentActive = DefaultMaxConcurrentActive
	} else if out.MaxConcurrentActive > HardMaxConcurrentActive {
		out.MaxConcurrentActive = HardMaxConcurrentActive
	}
	if out.MaxCostTierRank < 0 {
		out.MaxCostTierRank = 0
	} else if out.MaxCostTierRank > 4 {
		out.MaxCostTierRank = 4
	}
	if out.DefaultChildShareBps > 10000 {
		out.DefaultChildShareBps = 10000
	}
	if out.IdleTTLSeconds < 0 {
		out.IdleTTLSeconds = 0
	} else if out.IdleTTLSeconds == 0 {
		out.IdleTTLSeconds = DefaultIdleTTLSeconds
	}
	if out.TTLSeconds < 0 {
		out.TTLSeconds = 0
	}
	return out
}

func EffectiveRecursionPolicy(p *RecursionPolicy) RecursionPolicy {
	if p == nil {
		return DefaultRecursionPolicy()
	}
	return ClampRecursionPolicy(*p)
}

func NarrowRecursionPolicy(parent, requested RecursionPolicy) RecursionPolicy {
	p := ClampRecursionPolicy(parent)
	out := p

	if requested.MaxDepth > 0 && requested.MaxDepth < out.MaxDepth {
		out.MaxDepth = requested.MaxDepth
	}
	if requested.MaxChildrenPerNode > 0 && requested.MaxChildrenPerNode < out.MaxChildrenPerNode {
		out.MaxChildrenPerNode = requested.MaxChildrenPerNode
	}
	if requested.MaxActiveSwarms > 0 && requested.MaxActiveSwarms < out.MaxActiveSwarms {
		out.MaxActiveSwarms = requested.MaxActiveSwarms
	}
	if requested.MaxTreeMembers > 0 && requested.MaxTreeMembers < out.MaxTreeMembers {
		out.MaxTreeMembers = requested.MaxTreeMembers
	}
	if requested.MaxConcurrentActive > 0 && requested.MaxConcurrentActive < out.MaxConcurrentActive {
		out.MaxConcurrentActive = requested.MaxConcurrentActive
	}
	if requested.MaxCostTierRank > 0 {
		reqRank := requested.MaxCostTierRank
		if reqRank > 4 {
			reqRank = 4
		}
		if out.MaxCostTierRank == 0 || reqRank < out.MaxCostTierRank {
			out.MaxCostTierRank = reqRank
		}
	}
	if requested.DefaultChildShareBps > 0 {
		reqBps := requested.DefaultChildShareBps
		if reqBps > 10000 {
			reqBps = 10000
		}
		if out.DefaultChildShareBps == 0 || reqBps < out.DefaultChildShareBps {
			out.DefaultChildShareBps = reqBps
		}
	}
	if requested.IdleTTLSeconds > 0 && (out.IdleTTLSeconds == 0 || requested.IdleTTLSeconds < out.IdleTTLSeconds) {
		out.IdleTTLSeconds = requested.IdleTTLSeconds
	}
	if requested.TTLSeconds > 0 {
		if out.TTLSeconds == 0 || requested.TTLSeconds < out.TTLSeconds {
			out.TTLSeconds = requested.TTLSeconds
		}
	}
	out.AllowParallelBranch = p.AllowParallelBranch && requested.AllowParallelBranch
	return out
}

func DelegationGrantPreimage(g DelegationGrant) DelegationGrant {
	pre := g
	pre.SignatureHex = ""
	pre.PathEnvelope = slices.Clone(g.PathEnvelope)
	return pre
}

func DelegationGrantHash(g DelegationGrant) string {
	return nex.Hash(g)
}

func VerifyDelegationGrant(g *DelegationGrant, expectedParentPub *nex.Public, now time.Time) (retErr error) {
	start := time.Now()
	defer func() {
		emitLineageCryptoOutcome("delegation_verify", time.Since(start), retErr == nil)
	}()
	if g == nil {
		return errors.New("delegation grant is nil")
	}
	if g.Version != 1 {
		return fmt.Errorf("unsupported delegation grant version %d", g.Version)
	}
	if len(g.Nonce) != 32 {
		return fmt.Errorf("invalid delegation grant nonce length %d (want 32 hex chars)", len(g.Nonce))
	}
	if _, err := hex.DecodeString(g.Nonce); err != nil {
		return fmt.Errorf("invalid delegation grant nonce hex: %w", err)
	}
	if g.RootSwarmID == "" || g.ParentSwarmID == "" || g.ParentGoalID == "" ||
		g.ParentTaskID == "" || g.ChildSwarmID == "" || g.DelegatePubID == "" ||
		g.ParentAuthority == "" || g.IssuedAtUTC == "" || g.SignatureHex == "" {
		return errors.New("delegation grant missing required identity or lineage fields")
	}
	if g.ParentGeneration == 0 {
		return errors.New("delegation grant parent_generation must be >= 1")
	}
	if g.Depth < 1 || g.Depth > HardMaxRecursionDepth {
		return fmt.Errorf("delegation grant depth %d out of range [1..%d]", g.Depth, HardMaxRecursionDepth)
	}
	if g.Depth == 1 && g.ParentSwarmID != g.RootSwarmID {
		return fmt.Errorf("depth-1 delegation grant parent_swarm_id=%q != root_swarm_id=%q", g.ParentSwarmID, g.RootSwarmID)
	}
	if err := g.ParentAuthorityPub.Validate(); err != nil {
		return fmt.Errorf("invalid parent_authority_pub: %w", err)
	}
	if g.ParentAuthorityPub.ID() != g.ParentAuthority {
		return fmt.Errorf("delegation grant parent_authority %s does not match parent_authority_pub.ID() %s",
			g.ParentAuthority, g.ParentAuthorityPub.ID())
	}
	if expectedParentPub != nil && g.ParentAuthorityPub.ID() != expectedParentPub.ID() {
		return fmt.Errorf("delegation grant authority %s does not match expected parent authority %s",
			g.ParentAuthorityPub.ID(), expectedParentPub.ID())
	}
	issuedAt, err := time.Parse(time.RFC3339Nano, g.IssuedAtUTC)
	if err != nil {
		return fmt.Errorf("invalid delegation grant issued_at_utc: %w", err)
	}
	if g.ExpiresAtUTC != "" {
		expAt, err := time.Parse(time.RFC3339Nano, g.ExpiresAtUTC)
		if err != nil {
			return fmt.Errorf("invalid delegation grant expires_at_utc: %w", err)
		}
		if expAt.Before(issuedAt) {
			return errors.New("delegation grant expires_at_utc precedes issued_at_utc")
		}
		if !now.IsZero() && now.After(expAt) {
			return fmt.Errorf("delegation grant expired at %s", g.ExpiresAtUTC)
		}
	}
	if g.Policy.MaxDepth > HardMaxRecursionDepth || g.Policy.MaxChildrenPerNode > HardMaxChildrenPerNode ||
		g.Policy.MaxActiveSwarms > HardMaxActiveSwarmsPerTree || g.Policy.MaxTreeMembers > HardMaxTreeMembers ||
		g.Policy.MaxConcurrentActive > HardMaxConcurrentActive || g.Policy.DefaultChildShareBps > 10000 {
		return errors.New("delegation grant recursion policy exceeds hard ceilings")
	}
	if g.Depth > g.Policy.MaxDepth && g.Policy.MaxDepth > 0 {
		return fmt.Errorf("delegation grant depth %d exceeds policy max_depth %d", g.Depth, g.Policy.MaxDepth)
	}
	if len(g.PathEnvelope) > 0 {
		if _, err := workspace.ValidatePathEnvelope(g.PathEnvelope, nil); err != nil {
			return fmt.Errorf("delegation grant path_envelope invalid: %w", err)
		}
	}
	sigBytes, err := hex.DecodeString(g.SignatureHex)
	if err != nil {
		return fmt.Errorf("invalid delegation grant signature hex: %w", err)
	}
	pre := DelegationGrantPreimage(*g)
	if err := nex.Verify(g.ParentAuthorityPub, DelegationGrantDomain, pre, sigBytes); err != nil {
		return fmt.Errorf("delegation grant Ed25519 signature verification failed: %w", err)
	}
	return nil
}

func VerifyGrantChain(chain []DelegationGrant, leaf *DelegationGrant, rootPub *nex.Public, now time.Time) error {
	if leaf == nil {
		return errors.New("leaf delegation grant is nil")
	}
	links := make([]DelegationGrant, 0, len(chain)+1)
	links = append(links, chain...)
	if len(links) == 0 || links[len(links)-1].ChildSwarmID != leaf.ChildSwarmID {
		links = append(links, *leaf)
	} else if DelegationGrantHash(links[len(links)-1]) != DelegationGrantHash(*leaf) {
		return errors.New("grant_chain tail does not match leaf delegation grant")
	}
	if len(links) != leaf.Depth {
		return fmt.Errorf("grant_chain length %d does not match leaf depth %d", len(links), leaf.Depth)
	}
	for i := range links {
		cur := &links[i]
		var expectedPub *nex.Public
		if i == 0 {
			expectedPub = rootPub
		}
		if err := VerifyDelegationGrant(cur, expectedPub, now); err != nil {
			return fmt.Errorf("grant_chain[%d] (child=%s): %w", i, cur.ChildSwarmID, err)
		}
		if cur.Depth != i+1 {
			return fmt.Errorf("grant_chain[%d] depth=%d want %d", i, cur.Depth, i+1)
		}
		if cur.RootSwarmID != leaf.RootSwarmID {
			return fmt.Errorf("grant_chain[%d] root_swarm_id=%q != %q", i, cur.RootSwarmID, leaf.RootSwarmID)
		}
		if i == 0 && cur.ParentSwarmID != cur.RootSwarmID {
			return fmt.Errorf("grant_chain[0] parent_swarm_id=%q != root_swarm_id=%q", cur.ParentSwarmID, cur.RootSwarmID)
		}
		if i > 0 {
			prev := &links[i-1]
			if cur.ParentSwarmID != prev.ChildSwarmID {
				return fmt.Errorf("grant_chain[%d] parent_swarm_id=%q != prev child %q", i, cur.ParentSwarmID, prev.ChildSwarmID)
			}
			if cur.ParentAuthority != prev.DelegatePubID {
				return fmt.Errorf("grant_chain[%d] parent_authority=%s != prev delegate %s", i, cur.ParentAuthority, prev.DelegatePubID)
			}
			if len(prev.PathEnvelope) > 0 {
				if len(cur.PathEnvelope) == 0 {
					return fmt.Errorf("grant_chain[%d] dropped parent path_envelope %v", i, prev.PathEnvelope)
				}
				if _, err := workspace.ValidatePathEnvelope(cur.PathEnvelope, prev.PathEnvelope); err != nil {
					return fmt.Errorf("grant_chain[%d] path_envelope widens parent: %w", i, err)
				}
			}
			if cur.Policy.MaxDepth > prev.Policy.MaxDepth ||
				cur.Policy.MaxChildrenPerNode > prev.Policy.MaxChildrenPerNode ||
				cur.Policy.MaxActiveSwarms > prev.Policy.MaxActiveSwarms ||
				cur.Policy.MaxTreeMembers > prev.Policy.MaxTreeMembers ||
				cur.Policy.MaxConcurrentActive > prev.Policy.MaxConcurrentActive ||
				(prev.Policy.MaxCostTierRank > 0 && (cur.Policy.MaxCostTierRank == 0 || cur.Policy.MaxCostTierRank > prev.Policy.MaxCostTierRank)) ||
				(!prev.Policy.AllowParallelBranch && cur.Policy.AllowParallelBranch) {
				return fmt.Errorf("grant_chain[%d] widens parent recursion policy", i)
			}
		}
	}
	return nil
}

func RollupPreimage(r ChildSwarmProofRollup) ChildSwarmProofRollup {
	cp := r
	cp.SignatureHex = ""
	return cp
}

func SortUniqueStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, dup := seen[s]; !dup {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

func ComputeDescendantWorkersDigest(sortedPubIDs []string) string {
	if sortedPubIDs == nil {
		sortedPubIDs = []string{}
	}
	return nex.Hash(sortedPubIDs)
}

func PopulateChildRollupDescendantWorkers(rollup *ChildSwarmProofRollup, sortedPubs []string, stores ...*ArtifactStore) error {
	if rollup == nil {
		return errors.New("child rollup is nil")
	}
	if len(sortedPubs) > MaxDescendantWorkersV2Count {
		return fmt.Errorf("descendant workers (%d) exceeds v2 ceiling %d", len(sortedPubs), MaxDescendantWorkersV2Count)
	}
	rawPubs, err := json.Marshal(sortedPubs)
	if err != nil {
		return fmt.Errorf("marshal descendant worker pub IDs: %w", err)
	}
	rollup.DescendantWorkerCount = len(sortedPubs)
	rollup.DescendantWorkersDigest = ComputeDescendantWorkersDigest(sortedPubs)
	if len(sortedPubs) <= HardMaxTreeMembers && len(rawPubs) <= maxDescendantWorkersJSONBytes {
		rollup.Version = 1
		rollup.DescendantWorkerPubIDs = sortedPubs
		rollup.DescendantWorkersArtifactSHA256 = ""
		rollup.DescendantWorkersEncoding = ""
		return nil
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(rawPubs); err != nil {
		_ = gz.Close()
		return fmt.Errorf("gzip descendant worker pub IDs: %w", err)
	}
	if err := gz.Close(); err != nil {
		return fmt.Errorf("finalize gzip descendant worker pub IDs: %w", err)
	}
	var digest string
	stored := 0
	for _, st := range stores {
		if st == nil {
			continue
		}
		ref, err := st.Put(buf.Bytes(), "application/gzip")
		if err != nil {
			return fmt.Errorf("store v2 descendant workers artifact: %w", err)
		}
		digest = ref.Digest
		stored++
	}
	if stored == 0 {
		return errors.New("child rollup v2 requires an ArtifactStore for >64 KiB descendant worker pub IDs")
	}
	rollup.Version = 2
	rollup.DescendantWorkerPubIDs = nil
	rollup.DescendantWorkersArtifactSHA256 = digest
	rollup.DescendantWorkersEncoding = ChildRollupWorkersEncodingGzipJSON
	return nil
}

func DecodeDescendantWorkersArtifact(rollup *ChildSwarmProofRollup, stores ...*ArtifactStore) ([]string, error) {
	if rollup.DescendantWorkersEncoding != ChildRollupWorkersEncodingGzipJSON {
		return nil, fmt.Errorf("unsupported child rollup v2 descendant_workers_encoding %q", rollup.DescendantWorkersEncoding)
	}
	if strings.TrimSpace(rollup.DescendantWorkersArtifactSHA256) == "" {
		return nil, errors.New("child rollup v2 missing descendant_workers_artifact_sha256")
	}
	if len(rollup.DescendantWorkerPubIDs) > 0 {
		return nil, errors.New("child rollup v2 must omit inline descendant_worker_pub_ids")
	}
	var compressed []byte
	var lastErr error
	found := false
	for _, st := range stores {
		if st == nil {
			continue
		}
		data, err := st.GetByDigest(rollup.DescendantWorkersArtifactSHA256)
		if err == nil {
			compressed = data
			found = true
			break
		}
		lastErr = err
	}
	if !found {
		if lastErr != nil {
			return nil, fmt.Errorf("load child rollup v2 descendant workers artifact %s: %w", rollup.DescendantWorkersArtifactSHA256, lastErr)
		}
		return nil, fmt.Errorf("child rollup v2 descendant workers artifact %s unavailable (no ArtifactStore supplied)", rollup.DescendantWorkersArtifactSHA256)
	}
	gz, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, fmt.Errorf("open child rollup v2 gzip artifact: %w", err)
	}
	raw, err := io.ReadAll(io.LimitReader(gz, MaxDescendantWorkersDecompressedBytes+1))
	closeErr := gz.Close()
	if err != nil {
		return nil, fmt.Errorf("read child rollup v2 gzip artifact: %w", err)
	}
	if len(raw) > MaxDescendantWorkersDecompressedBytes {
		return nil, fmt.Errorf("child rollup v2 descendant workers exceeds %d byte decompressed cap", MaxDescendantWorkersDecompressedBytes)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("verify child rollup v2 gzip trailer: %w", closeErr)
	}
	var pubs []string
	if err := json.Unmarshal(raw, &pubs); err != nil {
		return nil, fmt.Errorf("decode child rollup v2 descendant worker pub IDs: %w", err)
	}
	if len(pubs) > MaxDescendantWorkersV2Count {
		return nil, fmt.Errorf("child rollup v2 descendant_worker_pub_ids (%d) exceeds ceiling (%d)", len(pubs), MaxDescendantWorkersV2Count)
	}
	return pubs, nil
}

func VerifyChildSwarmProofRollup(rollup *ChildSwarmProofRollup, childCoordPub nex.Public) error {
	_, err := VerifyChildSwarmProofRollupWithArtifacts(rollup, childCoordPub)
	return err
}

func VerifyChildSwarmProofRollupWithArtifacts(rollup *ChildSwarmProofRollup, childCoordPub nex.Public, stores ...*ArtifactStore) ([]string, error) {
	if rollup == nil {
		return nil, errors.New("child rollup is nil")
	}
	if rollup.ChildSwarmID == "" || rollup.ChildGoalID == "" || rollup.ChildPlanHead == "" || rollup.SignatureHex == "" {
		return nil, errors.New("child rollup missing required fields")
	}
	var pubs []string
	switch rollup.Version {
	case 1:
		if rollup.DescendantWorkersArtifactSHA256 != "" || rollup.DescendantWorkersEncoding != "" {
			return nil, errors.New("child rollup v1 must not carry v2 artifact pointer fields")
		}
		if len(rollup.DescendantWorkerPubIDs) > HardMaxTreeMembers {
			return nil, fmt.Errorf("child rollup descendant_worker_pub_ids (%d) exceeds max_tree_members (%d)", len(rollup.DescendantWorkerPubIDs), HardMaxTreeMembers)
		}
		rawPubs, err := json.Marshal(rollup.DescendantWorkerPubIDs)
		if err != nil || len(rawPubs) > maxDescendantWorkersJSONBytes {
			return nil, fmt.Errorf("child rollup descendant_worker_pub_ids exceeds 64 KiB cap (%d bytes)", len(rawPubs))
		}
		pubs = rollup.DescendantWorkerPubIDs
	case 2:
		var err error
		pubs, err = DecodeDescendantWorkersArtifact(rollup, stores...)
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unsupported child rollup version %d", rollup.Version)
	}
	if !slices.IsSorted(pubs) {
		return nil, errors.New("child rollup descendant_worker_pub_ids must be sorted")
	}
	for i := 1; i < len(pubs); i++ {
		if pubs[i] == pubs[i-1] {
			return nil, errors.New("child rollup descendant_worker_pub_ids contains duplicate entry")
		}
	}
	if rollup.DescendantWorkerCount != len(pubs) {
		return nil, fmt.Errorf("child rollup descendant_worker_count %d != len(pub_ids) %d", rollup.DescendantWorkerCount, len(pubs))
	}
	wantDigest := ComputeDescendantWorkersDigest(pubs)
	if rollup.DescendantWorkersDigest != wantDigest {
		return nil, fmt.Errorf("child rollup descendant_workers_digest mismatch: got %s want %s", rollup.DescendantWorkersDigest, wantDigest)
	}
	sigBytes, err := hex.DecodeString(rollup.SignatureHex)
	if err != nil {
		return nil, fmt.Errorf("child rollup invalid signature hex: %w", err)
	}
	pre := RollupPreimage(*rollup)
	if err := nex.Verify(childCoordPub, ChildRollupDomain, pre, sigBytes); err != nil {
		return nil, fmt.Errorf("child rollup Ed25519 signature verification failed: %w", err)
	}
	return pubs, nil
}

func DecodeRemoteChildProofArchive(gzBytes []byte) (*RemoteChildProofArchive, error) {
	gzr, err := gzip.NewReader(bytes.NewReader(gzBytes))
	if err != nil {
		return nil, fmt.Errorf("gunzip RemoteChildProofArchive: %w", err)
	}
	defer gzr.Close()
	limited := io.LimitReader(gzr, maxRemoteArchiveDecompressedBytes+1)
	plain, err := io.ReadAll(limited)
	if err != nil {
		return nil, fmt.Errorf("read RemoteChildProofArchive: %w", err)
	}
	if len(plain) > maxRemoteArchiveDecompressedBytes {
		return nil, errors.New("RemoteChildProofArchive exceeds 64 MiB decompressed limit")
	}
	var arch RemoteChildProofArchive
	if err := json.Unmarshal(plain, &arch); err != nil {
		return nil, fmt.Errorf("unmarshal RemoteChildProofArchive: %w", err)
	}
	if arch.Version != 1 {
		return nil, fmt.Errorf("unsupported RemoteChildProofArchive version %d", arch.Version)
	}
	return &arch, nil
}

func VerifyRollupGoalPlanCoverage(plan nex.GoalPlan, rollup *ChildSwarmProofRollup) error {
	handoffByTaskID := make(map[string]RollupHandoffRef, len(rollup.DirectLeafHandoffs))
	for _, h := range rollup.DirectLeafHandoffs {
		handoffByTaskID[h.TaskID] = h
	}
	accordByID := make(map[string]RollupAccordRef, len(rollup.AccordBundles))
	for _, a := range rollup.AccordBundles {
		accordByID[a.AccordID] = a
	}

	isPruned := rollup.ChildStatus == SwarmStatusPruned
	for _, rev := range plan.Revisions {
		for _, ts := range rev.Revision.Tasks {
			tid := ts.ID()
			ho, ok := handoffByTaskID[tid]
			if !ok {
				if isPruned {
					continue
				}
				return fmt.Errorf("unfinalized task %s registered in child GoalPlan missing from rollup DirectLeafHandoffs", tid)
			}
			if !isPruned && ho.Outcome != nex.TaskAccepted && ho.Outcome != nex.TaskIncomplete {
				return fmt.Errorf("child task %s has non-accepted outcome %s in non-pruned child swarm", tid, ho.Outcome)
			}
		}
		for _, g := range rev.Revision.Gates {
			if _, ok := accordByID[g.AccordID]; !ok && !isPruned {
				return fmt.Errorf("unfinalized AccordGate %q (%s) registered in child GoalPlan missing from rollup AccordBundles", g.ID, g.AccordID)
			}
		}
	}
	return nil
}

func CheckCrossTreeDisjointness(snap *SwarmSnapshot, rollup *ChildSwarmProofRollup, ancWitPubs, ancWitConvs map[string]bool) error {
	var pubs []string
	if rollup != nil {
		pubs = rollup.DescendantWorkerPubIDs
	}
	return CheckCrossTreeDisjointnessWithPubs(snap, rollup, pubs, ancWitPubs, ancWitConvs)
}

func CheckCrossTreeDisjointnessWithPubs(snap *SwarmSnapshot, rollup *ChildSwarmProofRollup, rollupPubs []string, ancWitPubs, ancWitConvs map[string]bool) error {
	if len(ancWitPubs) == 0 && len(ancWitConvs) == 0 {
		return nil
	}
	if rollup != nil {
		if len(rollupPubs) == 0 {
			rollupPubs = rollup.DescendantWorkerPubIDs
		}
		for _, pub := range rollupPubs {
			if ancWitPubs[pub] {
				return fmt.Errorf("cross-tree witness independence violation: ancestor witness PublicID %s acted as descendant worker", pub)
			}
		}
		for _, conv := range rollup.DescendantWorkerConvIDs {
			if ancWitConvs[conv] {
				return fmt.Errorf("cross-tree witness independence violation: ancestor witness ConversationID %s acted as descendant worker", conv)
			}
		}
	}
	if snap != nil {
		for _, mem := range snap.Members {
			if mem == nil || mem.Role == RoleVerifier {
				continue
			}
			if ancWitPubs[mem.PublicID] {
				return fmt.Errorf("cross-tree witness independence violation: member @%s PublicID %s is an ancestor witness", mem.Name, mem.PublicID)
			}
			if ancWitConvs[mem.ConversationID] {
				return fmt.Errorf("cross-tree witness independence violation: member @%s ConversationID %s is an ancestor witness", mem.Name, mem.ConversationID)
			}
		}
	}
	return nil
}

func CollectSubLeaseDelegatorEdges(snap *SwarmSnapshot, stageID string) []nex.SubLeaseEdge {
	if snap == nil {
		return nil
	}
	cleanStage := strings.TrimSpace(stageID)
	seen := make(map[string]bool)
	var edges []nex.SubLeaseEdge
	addEdge := func(childID, delegatorID, sid string) {
		c := strings.TrimSpace(childID)
		d := strings.TrimSpace(delegatorID)
		if c == "" || d == "" || c == d {
			return
		}
		key := c + "|" + d + "|" + sid
		if seen[key] {
			return
		}
		seen[key] = true
		edges = append(edges, nex.SubLeaseEdge{
			ChildActorID:     c,
			DelegatorActorID: d,
			StageID:          sid,
		})
	}

	var immediateParentDelegator string
	if lin := snap.Lineage; lin != nil {
		// Ordered multi-hop delegation chain: GrantChain[i-1].DelegatePubID -> GrantChain[i].DelegatePubID.
		// Note: GrantChain[0].ParentAuthority is the root @coordinator (not a worker), so chain starts at index 0's DelegatePubID.
		for i := 1; i < len(lin.GrantChain); i++ {
			prev := strings.TrimSpace(lin.GrantChain[i-1].DelegatePubID)
			cur := strings.TrimSpace(lin.GrantChain[i].DelegatePubID)
			if prev != "" && cur != "" {
				addEdge(cur, prev, cleanStage)
			}
		}
		if len(lin.GrantChain) > 0 {
			immediateParentDelegator = strings.TrimSpace(lin.GrantChain[len(lin.GrantChain)-1].DelegatePubID)
		}
		if lin.ParentLease != nil {
			pw := strings.TrimSpace(lin.ParentLease.ParentWorkerID)
			if pw != "" {
				if immediateParentDelegator == "" {
					immediateParentDelegator = pw
				}
				for _, anc := range lin.ParentLease.AncestorWorkers {
					addEdge(pw, anc, cleanStage)
				}
			}
		}
		if immediateParentDelegator == "" {
			immediateParentDelegator = strings.TrimSpace(lin.ParentCoordinatorID)
		}
		if immediateParentDelegator != "" && lin.ParentLease != nil {
			for _, anc := range lin.ParentLease.AncestorWorkers {
				addEdge(immediateParentDelegator, anc, cleanStage)
			}
		}
	}

	// Connect every worker-like member in this swarm to the immediate parent delegator.
	if immediateParentDelegator != "" {
		memberNames := make([]string, 0, len(snap.Members))
		for name := range snap.Members {
			memberNames = append(memberNames, name)
		}
		sort.Strings(memberNames)
		for _, name := range memberNames {
			mem := snap.Members[name]
			if mem == nil || mem.Role == RoleVerifier || mem.Role == RoleCoordinator {
				continue
			}
			if strings.TrimSpace(mem.PublicID) != "" {
				addEdge(mem.PublicID, immediateParentDelegator, cleanStage)
			}
		}
	}

	// Connect task-level lease SubLease refs cleanly.
	taskNames := make([]string, 0, len(snap.TaskOrder))
	taskNames = append(taskNames, snap.TaskOrder...)
	for tn := range snap.Tasks {
		if !slices.Contains(taskNames, tn) {
			taskNames = append(taskNames, tn)
		}
	}
	sort.Strings(taskNames)
	for _, tn := range taskNames {
		t := snap.Tasks[tn]
		if t == nil || t.Lease == nil || t.Lease.ParentLease == nil {
			continue
		}
		pl := t.Lease.ParentLease
		workerID := strings.TrimSpace(t.Lease.WorkerID)
		if workerID == "" {
			if am := snap.Members[t.Assignee]; am != nil {
				workerID = strings.TrimSpace(am.PublicID)
			}
		}
		targetStage := cleanStage
		if workerID != "" && pl.ParentWorkerID != "" {
			addEdge(workerID, pl.ParentWorkerID, targetStage)
		}
		for _, anc := range pl.AncestorWorkers {
			if pl.ParentWorkerID != "" {
				addEdge(pl.ParentWorkerID, anc, targetStage)
			} else if workerID != "" {
				addEdge(workerID, anc, targetStage)
			}
		}
	}

	return edges
}

type ChildSwarmProofRollup = model.ChildSwarmProofRollup

const DefaultChildBudgetShareBps = model.DefaultChildBudgetShareBps
const DefaultChildTTLSeconds = model.DefaultChildTTLSeconds
const DefaultIdleTTLSeconds = model.DefaultIdleTTLSeconds
const DefaultMaxActiveSwarmsPerTree = model.DefaultMaxActiveSwarmsPerTree
const DefaultMaxChildrenPerNode = model.DefaultMaxChildrenPerNode
const DefaultMaxConcurrentActive = model.DefaultMaxConcurrentActive
const DefaultMaxRecursionDepth = model.DefaultMaxRecursionDepth
const DefaultMaxTreeMembers = model.DefaultMaxTreeMembers

type DelegationGrant = model.DelegationGrant

const HardMaxActiveSwarmsPerTree = model.HardMaxActiveSwarmsPerTree
const HardMaxChildrenPerNode = model.HardMaxChildrenPerNode
const HardMaxConcurrentActive = model.HardMaxConcurrentActive
const HardMaxRecursionDepth = model.HardMaxRecursionDepth
const HardMaxTreeMembers = model.HardMaxTreeMembers

type RecursionPolicy = model.RecursionPolicy
type RemoteChildProofArchive = model.RemoteChildProofArchive

const RoleCoordinator = model.RoleCoordinator
const RoleVerifier = model.RoleVerifier

type RollupAccordRef = model.RollupAccordRef
type RollupHandoffRef = model.RollupHandoffRef
type SwarmSnapshot = model.SwarmSnapshot

const SwarmStatusPruned = model.SwarmStatusPruned

type ArtifactStore = proof.ArtifactStore

const DelegationGrantDomain = "nectere/delegation/v1"
const ChildRollupDomain = "nectere/rollup/v1"
const maxDescendantWorkersJSONBytes = 64 * 1024
const ChildRollupWorkersEncodingGzipJSON = "gzip+json"
const MaxDescendantWorkersV2Count = 65536
const MaxDescendantWorkersDecompressedBytes = 8 << 20
const maxRemoteArchiveDecompressedBytes = 64 << 20

func emitLineageCryptoOutcome(action string, d time.Duration, ok bool) {
	outcome := "error"
	if ok {
		outcome = "ok"
	}
	telemetry.Default().Emit(telemetry.Event{Component: "nexum", Action: action, Outcome: outcome, DurationMs: max(0, d.Milliseconds())})
}
