package execagents

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"runtime"
	"slices"
	"strings"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	childRollupDomain            = "nectere/rollup/v1"
	sealedRationaleHashDomain    = "nectere/sealed-rationale/v1"
	taskLifecycleReceiptDomain   = "nectere.task_lifecycle.v1"
	maxRollupV1Members           = 1000
	maxRollupV1JSONBytes         = 64 << 10 // 64 KiB inline v1 cap
	maxRollupV2DecompressedBytes = 4 << 20  // 4 MiB zip-bomb guard
)

// ComputeSealedRationaleHash matches swarm.ComputeSealedRationaleHash identically.
func ComputeSealedRationaleHash(salt32Hex, text string) string {
	return nex.Hash(struct {
		Domain string `json:"domain"`
		Salt   string `json:"salt"`
		Text   string `json:"text"`
	}{
		Domain: sealedRationaleHashDomain,
		Salt:   salt32Hex,
		Text:   text,
	})
}

// VerifyTaskHandoffInputs verifies a batch of Nexum TaskHandoffV3s in parallel via
// nex.VerifyTaskHandoffV3 (cached per handoff SHA-256 + expected IDs).
func VerifyTaskHandoffInputs(inputs []TaskHandoffVerifyInput, workers int) []ProofCheckItem {
	n := len(inputs)
	if n == 0 {
		return nil
	}
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers > 64 {
		workers = 64
	}
	if workers < 1 {
		workers = 1
	}

	keys := make([]string, n)
	sizes := make([]int64, n)
	runParallelJobs(n, workers, func(i int) {
		if d, sz, ok := verifierCanonicalDigest(inputs[i].Handoff); ok {
			keys[i] = verifierCacheKey("pv_task_handoff/v3", []byte(d), []byte(inputs[i].ExpectedTaskID), []byte(inputs[i].ExpectedResultHash))
			sizes[i] = sz
		}
	})

	results := make([]nex.TaskResult, n)
	var missIdx []int
	for i := range n {
		if keys[i] != "" {
			if raw, ok := defaultVerifierProofCache.get(keys[i]); ok {
				if cachedRes, ok := raw.(nex.TaskResult); ok {
					cachedRes.Artifacts = slices.Clone(cachedRes.Artifacts)
					results[i] = cachedRes
					continue
				}
			}
		}
		missIdx = append(missIdx, i)
	}

	missErrs := make(map[int]error)
	if len(missIdx) > 0 {
		perErrs := make([]error, len(missIdx))
		perRes := make([]nex.TaskResult, len(missIdx))
		runParallelJobs(len(missIdx), workers, func(j int) {
			idx := missIdx[j]
			res, _, err := nex.VerifyTaskHandoffV3(inputs[idx].Handoff, nex.TaskHandoffV3Pins{
				ExpectedTaskID:     inputs[idx].ExpectedTaskID,
				ExpectedResultHash: inputs[idx].ExpectedResultHash,
			})
			if err != nil {
				perErrs[j] = err
				return
			}
			perRes[j] = res
		})
		for j, idx := range missIdx {
			if perErrs[j] != nil {
				missErrs[idx] = perErrs[j]
				continue
			}
			results[idx] = perRes[j]
			if keys[idx] != "" {
				stored := perRes[j]
				stored.Artifacts = slices.Clone(stored.Artifacts)
				defaultVerifierProofCache.put(keys[idx], stored, sizes[idx]+256)
			}
		}
	}

	out := make([]ProofCheckItem, n)
	runParallelJobs(n, workers, func(i int) {
		in := inputs[i]
		name := firstNonEmpty(in.Name, in.ExpectedTaskID, fmt.Sprintf("handoff_%d", i+1))
		item := ProofCheckItem{Kind: "task_handoff", Name: name}
		if err := missErrs[i]; err != nil {
			item.Error = err.Error()
			out[i] = item
			return
		}
		res := results[i]
		if err := verifyOptionalArtifactBytes(res.Artifacts, in.ArtifactBytesBase64); err != nil {
			item.Error = err.Error()
			out[i] = item
			return
		}
		item.Verified = true
		item.Detail = fmt.Sprintf("outcome=%s artifacts=%d", res.Outcome, len(res.Artifacts))
		out[i] = item
	})
	return out
}

func verifyOptionalArtifactBytes(artifacts []nex.TaskArtifact, supplied map[string]string) error {
	if len(supplied) == 0 {
		return nil
	}
	bySlot := make(map[string]string, len(artifacts))
	byDigest := make(map[string]bool, len(artifacts))
	for _, a := range artifacts {
		bySlot[a.Slot] = a.Digest
		byDigest[a.Digest] = true
	}
	for key, b64 := range supplied {
		raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
		if err != nil {
			return fmt.Errorf("artifact %q invalid base64: %w", key, err)
		}
		sum := sha256.Sum256(raw)
		gotDigest := hex.EncodeToString(sum[:])
		if wantDigest, ok := bySlot[key]; ok {
			if gotDigest != wantDigest {
				return fmt.Errorf("artifact slot %q sha256 mismatch: got %s want %s", key, gotDigest, wantDigest)
			}
			continue
		}
		if byDigest[key] {
			if gotDigest != key {
				return fmt.Errorf("artifact digest %s mismatch: got %s", key, gotDigest)
			}
			continue
		}
		return fmt.Errorf("artifact %q not referenced in verified TaskResult", key)
	}
	return nil
}

type verifiedAccordCacheSummary struct {
	Phase   nex.AccordPhase
	Privacy nex.BallotPrivacy
}

// VerifyAccordBundleInput verifies one Nexum V3AccordExportBundle offline via nex.VerifyV3AccordBundle.
func VerifyAccordBundleInput(name string, in AccordBundleVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "accord_bundle", Name: name}
	var summary verifiedAccordCacheSummary
	var verified bool
	var cacheKey string
	var cacheCost int64
	if d, sz, ok := verifierCanonicalDigest(in.Bundle); ok {
		cacheKey = verifierCacheKey("pv_accord_bundle/v3", []byte(d), []byte(in.ExpectedAccordID), []byte(in.ExpectedHead))
		cacheCost = sz + 256
		if raw, hit := defaultVerifierProofCache.get(cacheKey); hit {
			if cached, ok := raw.(verifiedAccordCacheSummary); ok {
				summary = cached
				verified = true
			}
		}
	}
	if !verified {
		res, err := nex.VerifyV3AccordBundle(in.Bundle, in.ExpectedAccordID, in.ExpectedHead, nex.TrustedSoDContextV3{})
		if err != nil {
			item.Error = err.Error()
			return item
		}
		summary = verifiedAccordCacheSummary{Phase: res.Phase, Privacy: res.Privacy}
		if cacheKey != "" {
			defaultVerifierProofCache.put(cacheKey, summary, cacheCost)
		}
	}
	if wantPolicy := strings.TrimSpace(in.ExpectedPolicyHash); wantPolicy != "" {
		gotPolicy := accordExportPolicyHash(in.Bundle)
		if gotPolicy != wantPolicy {
			item.Error = fmt.Sprintf("policy_hash mismatch: got %s want %s", gotPolicy, wantPolicy)
			return item
		}
	}
	item.Verified = true
	item.Detail = fmt.Sprintf("phase=%s privacy=%s", summary.Phase, summary.Privacy)
	return item
}

// VerifyChildRollupInput verifies a ChildSwarmProofRollup offline (v1 inline or
// v2 gzip+json artifact, sorted unique descendant worker pub IDs, digest parity,
// Ed25519 signature over "nectere/rollup/v1", and optional cross-tree witness disjointness).
func VerifyChildRollupInput(name string, in ChildRollupVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "child_rollup", Name: name}
	r := in.Rollup
	if strings.TrimSpace(r.ChildSwarmID) == "" || strings.TrimSpace(r.ChildGoalID) == "" ||
		strings.TrimSpace(r.ChildPlanHead) == "" || strings.TrimSpace(r.SignatureHex) == "" {
		item.Error = "child rollup missing required fields"
		return item
	}
	if err := in.ChildCoordinatorPub.Validate(); err != nil {
		item.Error = fmt.Sprintf("invalid child coordinator public key: %v", err)
		return item
	}

	var pubs []string
	switch r.Version {
	case 1:
		if r.DescendantWorkersArtifactSHA256 != "" || r.DescendantWorkersEncoding != "" {
			item.Error = "child rollup v1 must not carry v2 artifact pointer fields"
			return item
		}
		if len(r.DescendantWorkerPubIDs) > maxRollupV1Members {
			item.Error = fmt.Sprintf("child rollup v1 descendant_worker_pub_ids (%d) exceeds cap (%d)", len(r.DescendantWorkerPubIDs), maxRollupV1Members)
			return item
		}
		rawPubs, err := json.Marshal(r.DescendantWorkerPubIDs)
		if err != nil || len(rawPubs) > maxRollupV1JSONBytes {
			item.Error = fmt.Sprintf("child rollup v1 descendant_worker_pub_ids exceeds 64 KiB cap (%d bytes)", len(rawPubs))
			return item
		}
		pubs = r.DescendantWorkerPubIDs

	case 2:
		if r.DescendantWorkersEncoding != "gzip+json" || strings.TrimSpace(r.DescendantWorkersArtifactSHA256) == "" {
			item.Error = "child rollup v2 requires gzip+json encoding and descendant_workers_artifact_sha256"
			return item
		}
		rawGzip, err := base64.StdEncoding.DecodeString(strings.TrimSpace(in.DescendantWorkersArtifactGzipB64))
		if err != nil || len(rawGzip) == 0 {
			item.Error = "child rollup v2 missing or invalid descendant_workers_artifact_gzip_base64"
			return item
		}
		sum := sha256.Sum256(rawGzip)
		gotSHA := hex.EncodeToString(sum[:])
		if gotSHA != strings.ToLower(strings.TrimSpace(r.DescendantWorkersArtifactSHA256)) {
			item.Error = fmt.Sprintf("child rollup v2 artifact sha256 mismatch: got %s want %s", gotSHA, r.DescendantWorkersArtifactSHA256)
			return item
		}
		gz, err := gzip.NewReader(bytes.NewReader(rawGzip))
		if err != nil {
			item.Error = fmt.Sprintf("child rollup v2 invalid gzip: %v", err)
			return item
		}
		lr := &io.LimitedReader{R: gz, N: maxRollupV2DecompressedBytes + 1}
		decErr := json.NewDecoder(lr).Decode(&pubs)
		var drainErr error
		if decErr == nil {
			_, drainErr = io.Copy(io.Discard, lr)
		}
		_ = gz.Close()
		if lr.N <= 0 {
			item.Error = fmt.Sprintf("child rollup v2 exceeds decompressed cap (%d bytes)", maxRollupV2DecompressedBytes)
			return item
		}
		if decErr != nil {
			item.Error = fmt.Sprintf("child rollup v2 invalid pub IDs JSON: %v", decErr)
			return item
		}
		if drainErr != nil {
			item.Error = fmt.Sprintf("child rollup v2 decompress error: %v", drainErr)
			return item
		}

	default:
		item.Error = fmt.Sprintf("unsupported child rollup version %d", r.Version)
		return item
	}

	if !slices.IsSorted(pubs) {
		item.Error = "child rollup descendant_worker_pub_ids must be sorted"
		return item
	}
	for i := 1; i < len(pubs); i++ {
		if pubs[i] == pubs[i-1] {
			item.Error = "child rollup descendant_worker_pub_ids contains duplicate entry"
			return item
		}
	}
	if r.DescendantWorkerCount != len(pubs) {
		item.Error = fmt.Sprintf("descendant_worker_count %d != len(pub_ids) %d", r.DescendantWorkerCount, len(pubs))
		return item
	}
	digestInput := pubs
	if digestInput == nil {
		digestInput = []string{}
	}
	wantDigest := nex.Hash(digestInput)
	if r.DescendantWorkersDigest != wantDigest {
		item.Error = fmt.Sprintf("descendant_workers_digest mismatch: got %s want %s", r.DescendantWorkersDigest, wantDigest)
		return item
	}

	sigBytes, err := hex.DecodeString(r.SignatureHex)
	if err != nil {
		item.Error = fmt.Sprintf("invalid signature hex: %v", err)
		return item
	}
	pre := r
	pre.SignatureHex = ""
	if err := nex.Verify(in.ChildCoordinatorPub, childRollupDomain, pre, sigBytes); err != nil {
		item.Error = fmt.Sprintf("Ed25519 signature verification failed: %v", err)
		return item
	}

	// Cross-tree witness independence check when ancestor witnesses are supplied.
	if len(in.AncestorWitnessPubIDs) > 0 {
		anc := make(map[string]bool, len(in.AncestorWitnessPubIDs))
		for _, p := range in.AncestorWitnessPubIDs {
			anc[strings.TrimSpace(p)] = true
		}
		for _, wp := range pubs {
			if anc[wp] {
				item.Error = fmt.Sprintf("cross-tree SoD violation: descendant worker %s is also an ancestor witness", wp)
				return item
			}
		}
	}

	item.Verified = true
	item.Detail = fmt.Sprintf("v%d child=%s workers=%d handoffs=%d", r.Version, r.ChildSwarmID, len(pubs), len(r.DirectLeafHandoffs))
	return item
}

// VerifyReleasedRationalesInput checks salted rationale commitment integrity
// and sealed-ballot anonymity invariants offline.
func VerifyReleasedRationalesInput(name string, in ReleasedRationalesVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "released_rationales", Name: name}
	if len(in.Rationales) > 0 && in.ParticipatingCount < 2 {
		item.Error = fmt.Sprintf("anonymity violation: released %d rationales with participating_count=%d (<2)", len(in.Rationales), in.ParticipatingCount)
		return item
	}

	committed := make(map[string]int, len(in.CommittedHashes))
	for _, h := range in.CommittedHashes {
		if t := strings.TrimSpace(h); t != "" {
			committed[t]++
		}
	}

	for idx, r := range in.Rationales {
		if !r.Verified {
			item.Error = fmt.Sprintf("rationale[%d] marked verified=false", idx)
			return item
		}
		if !in.RevealRationaleAuthors {
			// Anonymous release invariant: author, rationale_hash, and salt MUST all be omitted.
			if strings.TrimSpace(r.Author) != "" || strings.TrimSpace(r.RationaleHash) != "" || strings.TrimSpace(r.Salt) != "" {
				item.Error = fmt.Sprintf("rationale[%d] leaks identity/salt metadata while reveal_rationale_authors=false", idx)
				return item
			}
			continue
		}
		// Revealed mode: verify 32-byte salt + domain-separated salted hash commitment.
		if strings.TrimSpace(r.Salt) == "" || strings.TrimSpace(r.RationaleHash) == "" {
			item.Error = fmt.Sprintf("rationale[%d] missing salt or rationale_hash", idx)
			return item
		}
		gotHash := ComputeSealedRationaleHash(r.Salt, r.Text)
		if gotHash != r.RationaleHash {
			item.Error = fmt.Sprintf("rationale[%d] salted hash mismatch: got %s want %s", idx, gotHash, r.RationaleHash)
			return item
		}
		// Reject unsalted preimage hashes if salt wasn't actually mixed.
		if r.RationaleHash == nex.Hash(r.Text) {
			item.Error = fmt.Sprintf("rationale[%d] uses unsalted rationale hash", idx)
			return item
		}
		if len(committed) > 0 {
			if committed[r.RationaleHash] <= 0 {
				item.Error = fmt.Sprintf("rationale[%d] hash %s not found in committed sealed ballots (or duplicate)", idx, r.RationaleHash)
				return item
			}
			committed[r.RationaleHash]--
		}
	}

	item.Verified = true
	item.Detail = fmt.Sprintf("verified=%d reveal_authors=%v", len(in.Rationales), in.RevealRationaleAuthors)
	return item
}

// VerifyEvidenceProtocolInput verifies one Nexum ProtocolV3EvidenceBundle offline via
// nex.VerifyProtocolV3EvidenceBundle with canonical caching.
func VerifyEvidenceProtocolInput(name string, in EvidenceProtocolVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "evidence_protocol", Name: name}
	expectedAuth := strings.TrimSpace(in.ExpectedAuthority)
	expectedHead := strings.TrimSpace(in.ExpectedHead)
	if expectedAuth == "" && expectedHead == "" {
		item.Error = "evidence_protocol verification requires independent expected_authority or expected_head pin"
		return item
	}
	if expectedAuth == "" {
		// Fallback to self-asserted authority is allowed only when pinned to an independent ExpectedHead.
		expectedAuth = in.Bundle.Authority.ID()
	}
	var phase string
	var verified bool
	var cacheKey string
	var cacheCost int64
	if d, sz, ok := verifierCanonicalDigest(in.Bundle); ok {
		cacheKey = verifierCacheKey("pv_evidence_protocol/v3", []byte(d), []byte(in.ExpectedProtocolID), []byte(expectedAuth), []byte(expectedHead))
		cacheCost = sz + 128
		if raw, hit := defaultVerifierProofCache.get(cacheKey); hit {
			if p, ok := raw.(string); ok {
				phase = p
				verified = true
			}
		}
	}
	if !verified {
		fact, err := nex.VerifyProtocolV3EvidenceBundle(in.Bundle, nex.ProtocolV3EvidencePins{
			ExpectedProtocolID: in.ExpectedProtocolID,
			ExpectedAuthority:  expectedAuth,
			ExpectedHead:       expectedHead,
		})
		if err != nil {
			item.Error = err.Error()
			return item
		}
		phase = fact.ProtocolPhase
		if cacheKey != "" {
			defaultVerifierProofCache.put(cacheKey, phase, cacheCost)
		}
	}
	item.Verified = true
	item.Detail = fmt.Sprintf("phase=%s", phase)
	return item
}

// VerifyTaskLifecycleReceiptInput verifies one signed TaskLifecycleReceipt
// offline under taskLifecycleReceiptDomain using strictly the caller-supplied
// external trust anchor map (never self-claimed bundle authorities).
func VerifyTaskLifecycleReceiptInput(name string, in LifecycleReceiptVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "task_lifecycle", Name: name}
	r := in.Receipt
	if len(in.TrustedAuthorities) == 0 {
		item.Error = "offline lifecycle receipt verification requires explicit non-empty trusted_lifecycle_authorities"
		return item
	}
	if r.Version != 1 {
		item.Error = fmt.Sprintf("unsupported lifecycle receipt version %d", r.Version)
		return item
	}
	if strings.TrimSpace(r.SwarmID) == "" || strings.TrimSpace(r.TaskName) == "" ||
		strings.TrimSpace(r.FromStatus) == "" || strings.TrimSpace(r.Actor) == "" {
		item.Error = "lifecycle receipt missing required identity or transition fields"
		return item
	}
	if wantSwarm := strings.TrimSpace(in.ExpectedSwarmID); wantSwarm != "" && r.SwarmID != wantSwarm {
		item.Error = fmt.Sprintf("lifecycle receipt swarm_id %q does not match bundle %q", r.SwarmID, wantSwarm)
		return item
	}
	switch r.ToStatus {
	case "skipped", "cancelled", "superseded", "bypassed":
	default:
		item.Error = fmt.Sprintf("invalid lifecycle receipt to_status %q", r.ToStatus)
		return item
	}
	if r.ToStatus == "superseded" && len(r.SupersededBy) == 0 {
		item.Error = "superseded lifecycle receipt requires non-empty superseded_by"
		return item
	}
	if r.Timestamp.IsZero() {
		item.Error = "lifecycle receipt missing timestamp"
		return item
	}
	if err := r.AuthorityPub.Validate(); err != nil {
		item.Error = fmt.Sprintf("invalid lifecycle receipt authority_pub: %v", err)
		return item
	}
	if r.AuthorityPubID == "" || r.AuthorityPub.ID() != r.AuthorityPubID {
		item.Error = fmt.Sprintf("lifecycle receipt authority_pub_id %q does not match authority_pub.ID() %q", r.AuthorityPubID, r.AuthorityPub.ID())
		return item
	}
	trustedPub, ok := in.TrustedAuthorities[r.AuthorityPubID]
	if !ok {
		item.Error = fmt.Sprintf("lifecycle receipt signer @%s (%s) is not in trusted authority set", r.Actor, r.AuthorityPubID)
		return item
	}
	if err := trustedPub.Validate(); err != nil {
		item.Error = fmt.Sprintf("invalid trusted authority key %q: %v", r.AuthorityPubID, err)
		return item
	}
	if trustedPub.ID() != r.AuthorityPubID ||
		!slices.Equal(trustedPub.Signing, r.AuthorityPub.Signing) ||
		!slices.Equal(trustedPub.Encryption, r.AuthorityPub.Encryption) {
		item.Error = fmt.Sprintf("lifecycle receipt authority_pub for %s does not match trusted authority key", r.AuthorityPubID)
		return item
	}
	sigHex := strings.TrimSpace(r.Signature)
	if sigHex == "" {
		item.Error = "lifecycle receipt missing signature"
		return item
	}
	sig, err := hex.DecodeString(sigHex)
	if err != nil || len(sig) == 0 {
		item.Error = fmt.Sprintf("invalid lifecycle receipt signature hex: %v", err)
		return item
	}
	pre := r
	pre.Signature = ""
	pre.SupersededBy = slices.Clone(r.SupersededBy)
	if err := nex.Verify(trustedPub, taskLifecycleReceiptDomain, pre, sig); err != nil {
		item.Error = fmt.Sprintf("lifecycle receipt signature verification failed: %v", err)
		return item
	}
	item.Verified = true
	item.Detail = fmt.Sprintf("transition=%s->%s actor=%s", r.FromStatus, r.ToStatus, r.Actor)
	return item
}
