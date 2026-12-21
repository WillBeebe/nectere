package reproduction

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	"github.com/WillBeebe/speculum"
)

const (
	capsuleEvidenceFile            = "capsule-evidence.json"
	capsuleEvidenceUnavailableFile = "capsule-evidence-unavailable.json"
	capsuleEvidenceMismatchFile    = "capsule-evidence-nonreproduced.json"
	stagedCapsuleFilename          = "capsule.speculum"
)

// StageCapsuleOptions configures atomic staging of a declarative Speculum
// ReproductionSpec, signed .faris receipts, optional .speculum capsule, and
// optional approved deliverable artifact.
type StageCapsuleOptions struct {
	Spec         ReproductionSpec
	Input        *CapsulePolicyInput
	ArtifactPath string
	Now          time.Time
	TransferOpts portus.Options
}

type stagedReceiptRef struct {
	BuilderID      string `json:"builder_id"`
	ReceiptFile    string `json:"receipt_file"`
	ReceiptSHA256  string `json:"receipt_sha256"`
	DetachedFile   string `json:"detached_file,omitempty"`
	DetachedSHA256 string `json:"detached_sha256,omitempty"`
}

type stagedCapsuleEvidence struct {
	Schema               string             `json:"schema"`
	CapsuleFile          string             `json:"capsule_file,omitempty"`
	CapsuleSHA256        string             `json:"capsule_sha256,omitempty"`
	Receipts             []stagedReceiptRef `json:"receipts,omitempty"`
	SealerKeys           []nex.Public       `json:"sealer_keys,omitempty"`
	Revocations          []RevocationRecord `json:"revocations,omitempty"`
	RevocationKeys       []nex.Public       `json:"revocation_keys,omitempty"`
	StaleReason          string             `json:"stale_reason,omitempty"`
	Indeterminate        bool               `json:"indeterminate,omitempty"`
	OwnerPublished       bool               `json:"owner_published,omitempty"`
	OwnerSHA256          string             `json:"owner_sha256,omitempty"`
	OwnerSize            int64              `json:"owner_size,omitempty"`
	AgreedArtifactSHA256 string             `json:"agreed_artifact_sha256,omitempty"`
	AgreedArtifactSize   int64              `json:"agreed_artifact_size,omitempty"`
}

// StageCapsule stores a validated declarative ReproductionSpec policy and, when
// opts.Input != nil, verifies and atomically publishes its .speculum capsule,
// signed .faris receipts, and approved output artifact before committing the
// immutable visibility record (capsule-evidence.json).
//
// Visibility invariant: Proof(dir, digest, now) returns os.ErrNotExist until
// every referenced file (policy.json, capsule.speculum, receipts/*, owner) is
// durably written, re-verified from disk, and capsule-evidence.json is linked.
// Interrupted runs before that point leave no visible proof and recover safely
// when retried with identical inputs.
func StageCapsule(ctx context.Context, dir string, opts StageCapsuleOptions) (out StageResult, err error) {
	if opts.Input != nil {
		defer func() { recordVerification(err == nil) }()
	}
	spec := opts.Spec
	if spec.Schema == "" {
		spec.Schema = ReproductionSpecSchema
	}
	if spec.Quorum.N == 0 && len(spec.Builders) > 0 {
		spec.Quorum.N = len(spec.Builders)
	}
	if err := spec.Validate(); err != nil {
		return out, err
	}
	effMPHash, err := spec.EffectiveMethodPolicySHA256()
	if err != nil {
		return out, err
	}
	specCopy := spec
	p := Policy{
		Method:             spec.Method,
		MethodPolicyJSON:   spec.MethodPolicy,
		MethodPolicySHA256: effMPHash,
		MaxAgeSeconds:      spec.Evidence.MaxAgeSeconds,
		Spec:               &specCopy,
	}
	pb, err := json.Marshal(p)
	if err != nil {
		return out, err
	}
	out.Schema = ReproductionReceiptSchema
	out.ReproductionSHA256 = digestBytes(pb)
	out.Method = spec.Method
	out.MethodPolicySHA256 = effMPHash

	path, err := stagePath(dir, out.ReproductionSHA256)
	if err != nil {
		return out, err
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return out, err
	}
	if err := writeOnce(filepath.Join(path, "policy.json"), pb); err != nil {
		return out, err
	}
	if opts.Input == nil {
		return out, nil
	}

	now := opts.Now
	if now.IsZero() {
		now = opts.Input.Now
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	evalInput := *opts.Input
	evalInput.Now = now
	eval := EvaluateCapsulePolicy(spec, evalInput)
	populateStageResult(&out, &eval)

	// Hard security failures fail closed before publishing any staged artifacts.
	switch eval.Verdict {
	case VerdictRevoked:
		return out, fmt.Errorf("%w: %s", ErrRevoked, firstIssueDetail(eval.Issues, "revoked"))
	case VerdictExpired:
		return out, fmt.Errorf("%w: %s", ErrExpired, firstIssueDetail(eval.Issues, "expired"))
	case VerdictUnverifiable:
		return out, fmt.Errorf("%w: %s", ErrNotReproduced, firstIssueDetail(eval.Issues, "unverifiable"))
	}

	stagedEv := stagedCapsuleEvidence{
		Schema:         "nectere/staged-capsule-evidence/v1",
		SealerKeys:     evalInput.SealerKeys,
		Revocations:    evalInput.Revocations,
		RevocationKeys: evalInput.RevocationKeys,
		StaleReason:    evalInput.StaleReason,
		Indeterminate:  evalInput.Indeterminate,
	}

	// Stage immutable .speculum capsule bytes when supplied.
	var capsuleBytes []byte
	if len(evalInput.CapsuleBytes) > 0 || evalInput.CapsulePath != "" {
		capsuleBytes, err = readCapsuleInputBytes(evalInput.CapsuleBytes, evalInput.CapsulePath)
		if err != nil {
			return out, err
		}
		if err := writeOnce(filepath.Join(path, stagedCapsuleFilename), capsuleBytes); err != nil {
			return out, err
		}
		stagedEv.CapsuleFile = stagedCapsuleFilename
		stagedEv.CapsuleSHA256 = digestBytes(capsuleBytes)
	}

	// Stage immutable signed .faris receipts (sorted by builder_id for determinism).
	if len(evalInput.Receipts) > 0 {
		receiptsDir := filepath.Join(path, "receipts")
		if err := os.MkdirAll(receiptsDir, 0o700); err != nil {
			return out, err
		}
		sortedSubs := append([]BuilderReceiptInput(nil), evalInput.Receipts...)
		slices.SortFunc(sortedSubs, func(a, b BuilderReceiptInput) int {
			return strings.Compare(a.BuilderID, b.BuilderID)
		})
		for idx, sub := range sortedSubs {
			if len(sub.ReceiptBytes) == 0 {
				continue
			}
			rHash := digestBytes(sub.ReceiptBytes)
			relFile := filepath.Join("receipts", fmt.Sprintf("%03d_%s.faris", idx, rHash[:12]))
			if err := writeOnce(filepath.Join(path, relFile), sub.ReceiptBytes); err != nil {
				return out, err
			}
			ref := stagedReceiptRef{
				BuilderID:     sub.BuilderID,
				ReceiptFile:   relFile,
				ReceiptSHA256: rHash,
			}
			if len(sub.DetachedPayload) > 0 {
				dHash := digestBytes(sub.DetachedPayload)
				detRel := filepath.Join("receipts", fmt.Sprintf("%03d_%s.payload", idx, dHash[:12]))
				if err := writeOnce(filepath.Join(path, detRel), sub.DetachedPayload); err != nil {
					return out, err
				}
				ref.DetachedFile = detRel
				ref.DetachedSHA256 = dHash
			}
			stagedEv.Receipts = append(stagedEv.Receipts, ref)
		}
	}

	// Publish approved deliverable to staged "owner" via resumable Portus transfer
	// BEFORE committing capsule-evidence.json.
	if eval.Verdict == VerdictReproduced && eval.Allowed {
		srcPath := opts.ArtifactPath
		if srcPath == "" {
			for _, sub := range evalInput.Receipts {
				if sub.ArtifactPath != "" {
					srcPath = sub.ArtifactPath
					break
				}
			}
		}
		switch {
		case srcPath != "":
			fd, hashErr := speculum.HashFile(srcPath)
			if hashErr != nil {
				return out, hashErr
			}
			if eval.AgreedArtifactSHA256 != "" && fd.SHA256 != eval.AgreedArtifactSHA256 {
				return out, fmt.Errorf("%w: artifact file digest %s disagrees with agreed %s", ErrTampered, fd.SHA256, eval.AgreedArtifactSHA256)
			}
			if err := publish(ctx, srcPath, filepath.Join(path, "owner"), fd, opts.TransferOpts); err != nil {
				return out, err
			}
			stagedEv.OwnerPublished = true
			stagedEv.OwnerSHA256 = fd.SHA256
			stagedEv.OwnerSize = fd.Size
			stagedEv.AgreedArtifactSHA256 = fd.SHA256
			stagedEv.AgreedArtifactSize = fd.Size
		case stagedEv.CapsuleFile != "":
			capDigest := speculum.FileDigest{SHA256: stagedEv.CapsuleSHA256, Size: int64(len(capsuleBytes))}
			if err := publish(ctx, filepath.Join(path, stagedCapsuleFilename), filepath.Join(path, "owner"), capDigest, opts.TransferOpts); err != nil {
				return out, err
			}
			stagedEv.OwnerPublished = true
			stagedEv.OwnerSHA256 = capDigest.SHA256
			stagedEv.OwnerSize = capDigest.Size
			stagedEv.AgreedArtifactSHA256 = firstNonEmptyStr(eval.AgreedArtifactSHA256, capDigest.SHA256)
			if eval.AgreedArtifactSize > 0 {
				stagedEv.AgreedArtifactSize = eval.AgreedArtifactSize
			} else if eval.AgreedArtifactSHA256 == "" {
				stagedEv.AgreedArtifactSize = capDigest.Size
			}
		default:
			stagedEv.AgreedArtifactSHA256 = eval.AgreedArtifactSHA256
			stagedEv.AgreedArtifactSize = eval.AgreedArtifactSize
		}
	}

	// Re-verify strictly from published bytes on disk before committing visibility.
	diskEval, err := reverifyStagedCapsule(spec, path, stagedEv, now)
	if err != nil {
		return out, err
	}
	populateStageResult(&out, &diskEval)

	evBytes, err := json.Marshal(stagedEv)
	if err != nil {
		return out, err
	}
	evFile := capsuleEvidenceFile
	switch diskEval.Verdict {
	case VerdictReproduced:
		evFile = capsuleEvidenceFile
	case VerdictUnavailable:
		evFile = capsuleEvidenceUnavailableFile
	default:
		evFile = capsuleEvidenceMismatchFile
	}
	if err := writeOnce(filepath.Join(path, evFile), evBytes); err != nil {
		return out, err
	}

	if diskEval.Verdict != VerdictReproduced || !diskEval.Allowed {
		if diskEval.Verdict == VerdictSignedMismatch {
			return out, fmt.Errorf("%w: %w: %s", ErrNotReproduced, ErrDisagreement, diskEval.Verdict)
		}
		return out, fmt.Errorf("%w: %s", ErrNotReproduced, diskEval.Verdict)
	}
	return out, nil
}

func proofCapsule(p Policy, path string, now time.Time) ([]byte, error) {
	if p.Spec == nil {
		return nil, errors.New("reproduction: staged policy missing ReproductionSpec")
	}
	raw, err := os.ReadFile(filepath.Join(path, capsuleEvidenceFile))
	if err != nil {
		return nil, err
	}
	var stagedEv stagedCapsuleEvidence
	if err := decodeStrictJSON(raw, &stagedEv); err != nil {
		return nil, fmt.Errorf("reproduction: invalid staged capsule evidence: %w", err)
	}
	eval, err := reverifyStagedCapsule(*p.Spec, path, stagedEv, now)
	if err != nil {
		return nil, err
	}
	if eval.Verdict != VerdictReproduced || !eval.Allowed {
		return nil, fmt.Errorf("%w: %s", ErrNotReproduced, eval.Verdict)
	}
	agreedSHA := firstNonEmptyStr(stagedEv.AgreedArtifactSHA256, eval.AgreedArtifactSHA256)
	agreedSize := stagedEv.AgreedArtifactSize
	if agreedSize == 0 {
		agreedSize = eval.AgreedArtifactSize
	}
	publishedSHA := firstNonEmptyStr(stagedEv.OwnerSHA256, agreedSHA)
	publishedSize := stagedEv.OwnerSize
	if !stagedEv.OwnerPublished {
		publishedSize = agreedSize
	}
	rec := receipt{
		Schema:               ReproductionReceiptSchema,
		Method:               eval.Method,
		MethodPolicySHA256:   eval.MethodPolicySHA256,
		CapsuleSHA256:        eval.CapsuleSHA256,
		Verdict:              eval.Verdict,
		DistinctOperators:    eval.DistinctOperators,
		DistinctHosts:        eval.DistinctHosts,
		AgreeingCount:        eval.AgreeingCount,
		AgreedArtifactSHA256: agreedSHA,
		AgreedArtifactSize:   agreedSize,
		PublishedSHA256:      publishedSHA,
		PublishedSize:        publishedSize,
		Policy:               p,
		Evidence:             Evidence{CapsuleSHA256: stagedEv.CapsuleSHA256},
		Evaluation:           &eval,
	}
	return json.Marshal(rec)
}

func reverifyStagedCapsule(spec ReproductionSpec, path string, ev stagedCapsuleEvidence, now time.Time) (CapsulePolicyEvaluation, error) {
	diskInput := CapsulePolicyInput{
		SealerKeys:     ev.SealerKeys,
		Revocations:    ev.Revocations,
		RevocationKeys: ev.RevocationKeys,
		StaleReason:    ev.StaleReason,
		Indeterminate:  ev.Indeterminate,
		Now:            now,
	}
	if ev.CapsuleFile != "" {
		if err := validateCapsuleRelPath(ev.CapsuleFile); err != nil {
			return CapsulePolicyEvaluation{}, err
		}
		cb, err := os.ReadFile(filepath.Join(path, ev.CapsuleFile))
		if err != nil {
			return CapsulePolicyEvaluation{}, err
		}
		if digestBytes(cb) != ev.CapsuleSHA256 {
			return CapsulePolicyEvaluation{}, fmt.Errorf("%w: staged capsule.speculum digest mismatch", ErrTampered)
		}
		diskInput.CapsuleBytes = cb
	}
	for _, ref := range ev.Receipts {
		if err := validateCapsuleRelPath(ref.ReceiptFile); err != nil {
			return CapsulePolicyEvaluation{}, err
		}
		rb, err := os.ReadFile(filepath.Join(path, ref.ReceiptFile))
		if err != nil {
			return CapsulePolicyEvaluation{}, err
		}
		if digestBytes(rb) != ref.ReceiptSHA256 {
			return CapsulePolicyEvaluation{}, fmt.Errorf("%w: staged receipt %q digest mismatch", ErrTampered, ref.ReceiptFile)
		}
		sub := BuilderReceiptInput{
			BuilderID:    ref.BuilderID,
			ReceiptBytes: rb,
		}
		if ref.DetachedFile != "" {
			if err := validateCapsuleRelPath(ref.DetachedFile); err != nil {
				return CapsulePolicyEvaluation{}, err
			}
			db, err := os.ReadFile(filepath.Join(path, ref.DetachedFile))
			if err != nil {
				return CapsulePolicyEvaluation{}, err
			}
			if digestBytes(db) != ref.DetachedSHA256 {
				return CapsulePolicyEvaluation{}, fmt.Errorf("%w: staged detached payload %q digest mismatch", ErrTampered, ref.DetachedFile)
			}
			sub.DetachedPayload = db
		}
		diskInput.Receipts = append(diskInput.Receipts, sub)
	}

	eval := EvaluateCapsulePolicy(spec, diskInput)

	if ev.OwnerPublished {
		ownerDigest, err := speculum.HashFile(filepath.Join(path, "owner"))
		if err != nil {
			return eval, err
		}
		wantSHA := firstNonEmptyStr(ev.OwnerSHA256, ev.AgreedArtifactSHA256, ev.CapsuleSHA256)
		wantSize := ev.OwnerSize
		if ownerDigest.SHA256 != wantSHA || (wantSize > 0 && ownerDigest.Size != wantSize) {
			return eval, fmt.Errorf("%w: staged owner artifact differs from verified digest", ErrTampered)
		}
	}
	return eval, nil
}

func populateStageResult(out *StageResult, eval *CapsulePolicyEvaluation) {
	out.Schema = ReproductionReceiptSchema
	out.Method = eval.Method
	out.MethodPolicySHA256 = eval.MethodPolicySHA256
	out.CapsuleSHA256 = eval.CapsuleSHA256
	out.Verdict = eval.Verdict
	out.DistinctOperators = eval.DistinctOperators
	out.DistinctHosts = eval.DistinctHosts
	out.AgreeingCount = eval.AgreeingCount
	out.Action = eval.Action
	out.Evaluation = eval
}

func firstIssueDetail(issues []PolicyIssue, fallback string) string {
	if len(issues) > 0 && issues[0].Detail != "" {
		return issues[0].Detail
	}
	return fallback
}
