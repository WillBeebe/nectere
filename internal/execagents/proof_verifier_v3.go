package execagents

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/WillBeebe/nexum/v3/nex"
)

func resolveVerifierAuthoritySet(set *nex.AuthoritySet, members []nex.AuthorityMember) (nex.AuthoritySet, error) {
	if set != nil && len(set.Members) > 0 {
		out, err := nex.NewAuthoritySet(set.Members)
		if err != nil {
			return nex.AuthoritySet{}, err
		}
		return out, nil
	}
	if len(members) > 0 {
		out, err := nex.NewAuthoritySet(members)
		if err != nil {
			return nex.AuthoritySet{}, err
		}
		return out, nil
	}
	return nex.AuthoritySet{}, errors.New("missing authority_set / authority_members for anchored or epoch verification")
}

// VerifyCausalSoDInput checks a Nexum v3 CausalSoDProofBundle offline (zero private keys).
func VerifyCausalSoDInput(name string, in CausalSoDVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "causal_sod", Name: name}
	if len(in.Bundle.Actors) == 0 && len(in.Bundle.Stages) == 0 {
		item.Error = "empty causal SoD proof bundle: missing actors and stages"
		return item
	}
	if in.MinActors > 0 && len(in.Bundle.Actors) < in.MinActors {
		item.Error = fmt.Sprintf("actor count %d < min_actors %d", len(in.Bundle.Actors), in.MinActors)
		return item
	}
	if in.MinStages > 0 && len(in.Bundle.Stages) < in.MinStages {
		item.Error = fmt.Sprintf("stage count %d < min_stages %d", len(in.Bundle.Stages), in.MinStages)
		return item
	}
	var cacheKey string
	var cacheCost int64
	cached := false
	if d, sz, ok := verifierCanonicalDigest(in.Bundle); ok {
		cacheKey = verifierCacheKey("pv_causal_sod/v1", []byte(d))
		cacheCost = sz + 128
		_, cached = defaultVerifierProofCache.get(cacheKey)
	}
	if !cached {
		if err := nex.VerifyCausalSoDProof(in.Bundle); err != nil {
			item.Error = err.Error()
			return item
		}
		if cacheKey != "" {
			defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
		}
	}
	item.Verified = true
	item.Detail = fmt.Sprintf("actors=%d stages=%d edges=%d", len(in.Bundle.Actors), len(in.Bundle.Stages), len(in.Bundle.Edges))
	return item
}

func verifyTwoPhaseCommonPins(
	spec nex.TwoPhaseSealedAccordSpec,
	freeze *nex.FreezeOptionsCommitment,
	expectedAccordID, expectedSpecDigest, expectedFreezeDigest string,
) (string, error) {
	if expectedAccordID != "" && spec.AccordID != expectedAccordID {
		return "", fmt.Errorf("accord_id mismatch: got %q want %q", spec.AccordID, expectedAccordID)
	}
	sd, err := spec.SpecDigest()
	if err != nil {
		return "", fmt.Errorf("compute spec_digest: %w", err)
	}
	specDigestHex := hex.EncodeToString(sd[:])
	if expectedSpecDigest != "" && specDigestHex != expectedSpecDigest {
		return "", fmt.Errorf("spec_digest mismatch: got %s want %s", specDigestHex, expectedSpecDigest)
	}
	if expectedFreezeDigest != "" {
		if freeze == nil {
			return "", errors.New("missing freeze commitment for expected_freeze_commitment_digest")
		}
		if freeze.CommitmentDigest != expectedFreezeDigest {
			return "", fmt.Errorf("freeze_commitment_digest mismatch: got %s want %s", freeze.CommitmentDigest, expectedFreezeDigest)
		}
	}
	return specDigestHex, nil
}

// VerifyTwoPhaseSealedAccordInput checks a Nexum v3 TwoPhaseSealedAccordBundle offline.
func VerifyTwoPhaseSealedAccordInput(name string, in TwoPhaseSealedAccordVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "two_phase_sealed_accord", Name: name}
	var cacheKey string
	var cacheCost int64
	cached := false
	if d, sz, ok := verifierCanonicalDigest(in.Bundle); ok {
		cacheKey = verifierCacheKey("pv_v3_two_phase_sealed/v1", []byte(d), []byte(in.Bundle.Spec.AccordID))
		cacheCost = sz + 128
		_, cached = defaultVerifierProofCache.get(cacheKey)
	}
	if !cached {
		if err := nex.VerifyTwoPhaseSealedAccord(in.Bundle); err != nil {
			item.Error = err.Error()
			return item
		}
		if cacheKey != "" {
			defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
		}
	}
	if _, err := verifyTwoPhaseCommonPins(
		in.Bundle.Spec,
		in.Bundle.Freeze,
		in.ExpectedAccordID,
		in.ExpectedSpecDigest,
		in.ExpectedFreezeCommitmentDigest,
	); err != nil {
		item.Error = err.Error()
		return item
	}
	if in.RequireTallied && in.Bundle.Tally == nil {
		item.Error = "missing tally while require_tallied=true"
		return item
	}
	if in.ExpectedWinningOptionID != "" {
		if in.Bundle.Tally == nil {
			item.Error = "missing tally for expected_winning_option_id"
			return item
		}
		if in.Bundle.Tally.WinningOptionID != in.ExpectedWinningOptionID {
			item.Error = fmt.Sprintf("winning_option_id mismatch: got %q want %q", in.Bundle.Tally.WinningOptionID, in.ExpectedWinningOptionID)
			return item
		}
	}
	winner := ""
	if in.Bundle.Tally != nil {
		winner = in.Bundle.Tally.WinningOptionID
	}
	item.Verified = true
	item.Detail = fmt.Sprintf("accord_id=%s proposals=%d ballots=%d winner=%q tallied=%v",
		in.Bundle.Spec.AccordID, len(in.Bundle.Proposals), len(in.Bundle.Ballots), winner, in.Bundle.Tally != nil)
	return item
}

// VerifyTwoPhaseThresholdAccordInput checks a Nexum v3 TwoPhaseThresholdAccordBundle
// (and optional CertifiedCheckpoint anchor) offline.
func VerifyTwoPhaseThresholdAccordInput(name string, in TwoPhaseThresholdAccordVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "two_phase_threshold_accord", Name: name}
	if in.AnchoredCheckpoint != nil {
		authSet, err := resolveVerifierAuthoritySet(in.AuthoritySet, in.AuthorityMembers)
		if err != nil {
			item.Error = err.Error()
			return item
		}
		var cacheKey string
		var cacheCost int64
		cached := false
		d1, s1, ok1 := verifierCanonicalDigest(authSet)
		d2, s2, ok2 := verifierCanonicalDigest(in.Bundle)
		d3, s3, ok3 := verifierCanonicalDigest(in.AnchoredCheckpoint)
		if ok1 && ok2 && ok3 {
			cacheKey = verifierCacheKey("pv_v3_anchored_threshold/v1",
				[]byte(d1), []byte(d2), []byte(d3),
				[]byte(in.AnchoredCheckpoint.Commit.ClusterID),
				[]byte(fmt.Sprintf("%d:%s", in.AnchoredCheckpoint.Commit.Height, in.AnchoredCheckpoint.Commit.StateRoot)),
			)
			cacheCost = s1 + s2 + s3 + 128
			_, cached = defaultVerifierProofCache.get(cacheKey)
		}
		if !cached {
			if err := nex.VerifyAnchoredTwoPhaseThresholdAccord(authSet, in.Bundle, *in.AnchoredCheckpoint); err != nil {
				item.Error = err.Error()
				return item
			}
			if cacheKey != "" {
				defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
			}
		}
	} else {
		var cacheKey string
		var cacheCost int64
		cached := false
		if d, sz, ok := verifierCanonicalDigest(in.Bundle); ok {
			cacheKey = verifierCacheKey("pv_v3_threshold/v1", []byte(d), []byte(in.Bundle.Accord.Spec.AccordID))
			cacheCost = sz + 128
			_, cached = defaultVerifierProofCache.get(cacheKey)
		}
		if !cached {
			if err := nex.VerifyTwoPhaseThresholdAccord(in.Bundle); err != nil {
				item.Error = err.Error()
				return item
			}
			if cacheKey != "" {
				defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
			}
		}
	}
	if _, err := verifyTwoPhaseCommonPins(
		in.Bundle.Accord.Spec,
		in.Bundle.Accord.Freeze,
		in.ExpectedAccordID,
		in.ExpectedSpecDigest,
		in.ExpectedFreezeCommitmentDigest,
	); err != nil {
		item.Error = err.Error()
		return item
	}
	tt := in.Bundle.ThresholdTally
	if tt == nil {
		item.Error = "missing threshold_tally"
		return item
	}
	if in.ExpectedWinningOptionID != "" && tt.WinningOptionID != in.ExpectedWinningOptionID {
		item.Error = fmt.Sprintf("winning_option_id mismatch: got %q want %q", tt.WinningOptionID, in.ExpectedWinningOptionID)
		return item
	}
	if in.ExpectedTallyDigest != "" && tt.TallyDigest != in.ExpectedTallyDigest {
		item.Error = fmt.Sprintf("tally_digest mismatch: got %s want %s", tt.TallyDigest, in.ExpectedTallyDigest)
		return item
	}
	item.Verified = true
	item.Detail = fmt.Sprintf("accord_id=%s partials=%d winner=%q anchored=%v",
		in.Bundle.Accord.Spec.AccordID, len(tt.PartialDecryptions), tt.WinningOptionID, in.AnchoredCheckpoint != nil)
	return item
}

// VerifyStreamingWorkReportInput checks a Nexum v3 StreamingWorkReport offline.
func VerifyStreamingWorkReportInput(name string, in StreamingWorkReportVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "streaming_work_report", Name: name}
	if in.Report == nil {
		item.Error = "nil streaming work report"
		return item
	}
	if err := in.WorkerPub.Validate(); err != nil {
		item.Error = fmt.Sprintf("invalid worker_pub: %v", err)
		return item
	}
	if in.ExpectedTaskID != "" && in.Report.TaskID != in.ExpectedTaskID {
		item.Error = fmt.Sprintf("task_id mismatch: got %q want %q", in.Report.TaskID, in.ExpectedTaskID)
		return item
	}
	if in.ExpectedGeneration > 0 && in.Report.Generation != in.ExpectedGeneration {
		item.Error = fmt.Sprintf("generation mismatch: got %d want %d", in.Report.Generation, in.ExpectedGeneration)
		return item
	}
	if in.ExpectedSealedRoot != "" && in.Report.SealedRootDigest != in.ExpectedSealedRoot {
		item.Error = fmt.Sprintf("sealed_root_digest mismatch: got %s want %s", in.Report.SealedRootDigest, in.ExpectedSealedRoot)
		return item
	}
	if in.MinCheckpoints > 0 && len(in.Report.Checkpoints) < in.MinCheckpoints {
		item.Error = fmt.Sprintf("checkpoint count %d < min_checkpoints %d", len(in.Report.Checkpoints), in.MinCheckpoints)
		return item
	}

	var authSet nex.AuthoritySet
	if in.AnchoredCheckpoint != nil {
		var err error
		authSet, err = resolveVerifierAuthoritySet(in.AuthoritySet, in.AuthorityMembers)
		if err != nil {
			item.Error = err.Error()
			return item
		}
	}
	var cacheKey string
	var cacheCost int64
	cached := false
	if dRep, s1, ok1 := verifierCanonicalDigest(in.Report); ok1 {
		var dAuth, dCP string
		var s2, s3 int64
		okAnch := true
		if in.AnchoredCheckpoint != nil {
			dAuth, s2, okAnch = verifierCanonicalDigest(authSet)
			if okAnch {
				dCP, s3, okAnch = verifierCanonicalDigest(in.AnchoredCheckpoint)
			}
		}
		if okAnch {
			strictB := byte('0')
			if in.Strict {
				strictB = '1'
			}
			var genBuf [8]byte
			binary.LittleEndian.PutUint64(genBuf[:], in.Report.Generation)
			cacheKey = verifierCacheKey("pv_streaming_report/v1",
				[]byte(in.Report.SealedRootDigest),
				in.Report.SealSignature,
				[]byte(in.Report.TaskID),
				genBuf[:],
				[]byte(in.WorkerPub.ID()),
				[]byte{strictB},
				[]byte(dRep),
				[]byte(dAuth),
				[]byte(dCP),
			)
			cacheCost = s1 + s2 + s3 + 128
			_, cached = defaultVerifierProofCache.get(cacheKey)
		}
	}
	if !cached {
		if in.AnchoredCheckpoint != nil {
			if err := nex.VerifyAnchoredStreamingWorkReport(authSet, in.WorkerPub, in.Report, *in.AnchoredCheckpoint); err != nil {
				item.Error = err.Error()
				return item
			}
		} else if in.Strict {
			if err := nex.VerifyStreamingWorkReportStrict(in.WorkerPub, in.Report); err != nil {
				item.Error = err.Error()
				return item
			}
		} else {
			if err := nex.VerifyStreamingWorkReport(in.WorkerPub, in.Report); err != nil {
				item.Error = err.Error()
				return item
			}
		}
		if cacheKey != "" {
			defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
		}
	}

	if len(in.ChunkBytesBase64) > 0 {
		bySeq := make(map[uint64]nex.WorkCheckpoint, len(in.Report.Checkpoints))
		for _, cp := range in.Report.Checkpoints {
			bySeq[cp.Seq] = cp
		}
		for seq, b64 := range in.ChunkBytesBase64 {
			cp, ok := bySeq[seq]
			if !ok {
				item.Error = fmt.Sprintf("chunk seq %d missing from streaming report", seq)
				return item
			}
			raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
			if err != nil {
				item.Error = fmt.Sprintf("chunk seq %d invalid base64: %v", seq, err)
				return item
			}
			sum := sha256.Sum256(raw)
			gotDigest := hex.EncodeToString(sum[:])
			if gotDigest != cp.ChunkSHA256 {
				item.Error = fmt.Sprintf("chunk seq %d sha256 mismatch: got %s want %s", seq, gotDigest, cp.ChunkSHA256)
				return item
			}
		}
	}

	item.Verified = true
	item.Detail = fmt.Sprintf("task_id=%s gen=%d checkpoints=%d sealed=%v strict=%v anchored=%v",
		in.Report.TaskID, in.Report.Generation, len(in.Report.Checkpoints), in.Report.Sealed, in.Strict || in.AnchoredCheckpoint != nil, in.AnchoredCheckpoint != nil)
	return item
}

// VerifyProtocolV3TranscriptInput checks a Nexum v3 ProtocolV3Transcript offline,
// optionally binding a CausalSoDProofBundle through CausalSoDGraph + CausalSoDValidator
// and/or verifying an AuthoritySet CertifiedCheckpoint anchor.
func VerifyProtocolV3TranscriptInput(name string, in ProtocolV3TranscriptVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "protocol_v3_transcript", Name: name}
	spec := in.Spec
	if in.ExpectedProtocolID != "" {
		if spec.ProtocolID != in.ExpectedProtocolID || in.Transcript.ProtocolID != in.ExpectedProtocolID {
			item.Error = fmt.Sprintf("protocol_id mismatch: spec=%q transcript=%q want=%q", spec.ProtocolID, in.Transcript.ProtocolID, in.ExpectedProtocolID)
			return item
		}
	}

	hasCausalSoD := false
	if in.CausalSoD != nil {
		if len(in.CausalSoD.Actors) == 0 && len(in.CausalSoD.Stages) == 0 {
			item.Error = "empty causal_sod bundle on protocol_v3_transcript"
			return item
		}
		graph, err := nex.NewCausalSoDGraph(in.CausalSoD.Actors, in.CausalSoD.Stages, in.CausalSoD.Edges, in.CausalSoD.Policy)
		if err != nil {
			item.Error = fmt.Sprintf("construct CausalSoDGraph: %v", err)
			return item
		}
		spec.SoDValidator = nex.NewCausalSoDValidator(graph)
		hasCausalSoD = true
	} else if _, ok := spec.SoDValidator.(*nex.CausalSoDValidator); ok {
		hasCausalSoD = true
	}

	var authSet nex.AuthoritySet
	if in.AnchoredCheckpoint != nil {
		var err error
		authSet, err = resolveVerifierAuthoritySet(in.AuthoritySet, in.AuthorityMembers)
		if err != nil {
			item.Error = err.Error()
			return item
		}
	}
	var cacheKey string
	var cacheCost int64
	cached := false
	sodBundle := in.CausalSoD
	okValidator := true
	if sodBundle == nil && spec.SoDValidator != nil {
		if cv, ok := spec.SoDValidator.(*nex.CausalSoDValidator); ok && cv != nil && cv.Graph() != nil {
			if exported, expErr := cv.Graph().ExportProofBundle(); expErr == nil {
				sodBundle = &exported
			} else {
				okValidator = false
			}
		} else {
			okValidator = false
		}
	}
	if okValidator {
		dSpec, s1, ok1 := verifierCanonicalDigest(spec)
		dTr, s2, ok2 := verifierCanonicalDigest(in.Transcript)
		dSoD, s3, ok3 := verifierCanonicalDigest(sodBundle)
		if ok1 && ok2 && ok3 {
			var dAuth, dCP string
			var s4, s5 int64
			okAnch := true
			if in.AnchoredCheckpoint != nil {
				dAuth, s4, okAnch = verifierCanonicalDigest(authSet)
				if okAnch {
					dCP, s5, okAnch = verifierCanonicalDigest(in.AnchoredCheckpoint)
				}
			}
			if okAnch {
				cacheKey = verifierCacheKey("pv_protocol_v3_transcript/v1",
					[]byte(spec.ProtocolID),
					[]byte(in.Transcript.ProtocolID),
					[]byte(dSpec),
					[]byte(dTr),
					[]byte(dSoD),
					[]byte(dAuth),
					[]byte(dCP),
				)
				cacheCost = s1 + s2 + s3 + s4 + s5 + 128
				_, cached = defaultVerifierProofCache.get(cacheKey)
			}
		}
	}
	if !cached {
		if in.AnchoredCheckpoint != nil {
			if err := nex.VerifyAnchoredProtocolV3Transcript(authSet, spec, in.Transcript, *in.AnchoredCheckpoint); err != nil {
				item.Error = err.Error()
				return item
			}
		} else if cv, ok := spec.SoDValidator.(*nex.CausalSoDValidator); ok {
			if err := cv.VerifyTranscriptAndProof(spec, in.Transcript); err != nil {
				item.Error = err.Error()
				return item
			}
		} else {
			if err := nex.VerifyProtocolV3Transcript(spec, in.Transcript); err != nil {
				item.Error = err.Error()
				return item
			}
		}
		if cacheKey != "" {
			defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
		}
	}

	item.Verified = true
	item.Detail = fmt.Sprintf("protocol_id=%s stages=%d transitions=%d causal_sod=%v anchored=%v",
		spec.ProtocolID, len(in.Transcript.Stages), len(in.Transcript.Transitions), hasCausalSoD, in.AnchoredCheckpoint != nil)
	return item
}

// VerifyEpochChainInput verifies a QuorumCertificate, EpochCommit chain/subchain,
// and/or CertifiedCheckpoints against the supplied AuthoritySet offline.
func VerifyEpochChainInput(name string, in EpochChainVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "epoch_chain", Name: name}
	authSet, err := resolveVerifierAuthoritySet(in.AuthoritySet, in.AuthorityMembers)
	if err != nil {
		item.Error = err.Error()
		return item
	}
	if in.QuorumCert == nil && len(in.Commits) == 0 && len(in.Checkpoints) == 0 {
		item.Error = "empty epoch chain input: supply quorum_cert, commits, or checkpoints"
		return item
	}

	var cacheKey string
	var cacheCost int64
	cached := false
	dAuth, s1, ok1 := verifierCanonicalDigest(authSet)
	dQC, s2, ok2 := verifierCanonicalDigest(in.QuorumCert)
	dCM, s3, ok3 := verifierCanonicalDigest(in.Commits)
	dCP, s4, ok4 := verifierCanonicalDigest(in.Checkpoints)
	if ok1 && ok2 && ok3 && ok4 {
		var hBuf [8]byte
		binary.LittleEndian.PutUint64(hBuf[:], in.StartHeight)
		cacheKey = verifierCacheKey("pv_epoch_chain/v1",
			[]byte(dAuth),
			[]byte(dQC),
			[]byte(dCM),
			[]byte(dCP),
			[]byte(in.AnchorPrevHash),
			hBuf[:],
		)
		cacheCost = s1 + s2 + s3 + s4 + 128
		_, cached = defaultVerifierProofCache.get(cacheKey)
	}

	tailStateRoot := ""
	if in.QuorumCert != nil {
		if !cached {
			if err := nex.VerifyQuorumCertificate(authSet, *in.QuorumCert); err != nil {
				item.Error = err.Error()
				return item
			}
		}
		if in.ExpectedClusterID != "" && in.QuorumCert.ClusterID != in.ExpectedClusterID {
			item.Error = fmt.Sprintf("quorum_cert cluster_id mismatch: got %q want %q", in.QuorumCert.ClusterID, in.ExpectedClusterID)
			return item
		}
		tailStateRoot = in.QuorumCert.StateRoot
	}

	if len(in.Commits) > 0 {
		if !cached {
			if in.AnchorPrevHash != "" || in.StartHeight > 0 {
				if err := nex.VerifyEpochSubchain(authSet, in.AnchorPrevHash, in.StartHeight, in.Commits); err != nil {
					item.Error = err.Error()
					return item
				}
			} else {
				if err := nex.VerifyEpochChain(authSet, in.Commits); err != nil {
					item.Error = err.Error()
					return item
				}
			}
		}
		for i, c := range in.Commits {
			if in.ExpectedClusterID != "" && c.ClusterID != in.ExpectedClusterID {
				item.Error = fmt.Sprintf("commit[%d] cluster_id mismatch: got %q want %q", i, c.ClusterID, in.ExpectedClusterID)
				return item
			}
		}
		tailStateRoot = in.Commits[len(in.Commits)-1].StateRoot
	}

	if len(in.Checkpoints) > 0 {
		if !cached {
			if err := nex.VerifyReplicatedCheckpoints(authSet, in.Checkpoints); err != nil {
				item.Error = err.Error()
				return item
			}
		}
		for i, cp := range in.Checkpoints {
			if in.ExpectedClusterID != "" && cp.Commit.ClusterID != in.ExpectedClusterID {
				item.Error = fmt.Sprintf("checkpoint[%d] cluster_id mismatch: got %q want %q", i, cp.Commit.ClusterID, in.ExpectedClusterID)
				return item
			}
		}
		tailStateRoot = in.Checkpoints[len(in.Checkpoints)-1].Commit.StateRoot
	}
	if !cached && cacheKey != "" {
		defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
	}

	if in.ExpectedStateRoot != "" && tailStateRoot != in.ExpectedStateRoot {
		item.Error = fmt.Sprintf("state_root mismatch: got %q want %q", tailStateRoot, in.ExpectedStateRoot)
		return item
	}

	item.Verified = true
	item.Detail = fmt.Sprintf("authorities=%d commits=%d checkpoints=%d has_qc=%v subchain=%v",
		len(authSet.Members), len(in.Commits), len(in.Checkpoints), in.QuorumCert != nil, in.AnchorPrevHash != "" || in.StartHeight > 0)
	return item
}
