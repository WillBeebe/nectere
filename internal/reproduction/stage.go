package reproduction

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	"github.com/WillBeebe/speculum"
	specwitness "github.com/WillBeebe/speculum/witness"
)

var ErrNotReproduced = errors.New("reproduction: verification did not reproduce")

type StageResult struct {
	Schema             string                   `json:"schema,omitempty"`
	ReproductionSHA256 string                   `json:"reproduction_sha256"`
	Method             string                   `json:"method,omitempty"`
	MethodPolicySHA256 string                   `json:"method_policy_sha256,omitempty"`
	CapsuleSHA256      string                   `json:"capsule_sha256,omitempty"`
	Verdict            string                   `json:"verdict,omitempty"`
	DistinctOperators  int                      `json:"distinct_operators,omitempty"`
	DistinctHosts      int                      `json:"distinct_hosts,omitempty"`
	AgreeingCount      int                      `json:"agreeing_count,omitempty"`
	Action             string                   `json:"action,omitempty"`
	Result             *specwitness.Result           `json:"result,omitempty"`
	Evaluation         *CapsulePolicyEvaluation `json:"evaluation,omitempty"`
}

type receipt struct {
	Schema               string                   `json:"schema,omitempty"`
	Method               string                   `json:"method,omitempty"`
	MethodPolicySHA256   string                   `json:"method_policy_sha256,omitempty"`
	CapsuleSHA256        string                   `json:"capsule_sha256,omitempty"`
	Verdict              string                   `json:"verdict,omitempty"`
	DistinctOperators    int                      `json:"distinct_operators,omitempty"`
	DistinctHosts        int                      `json:"distinct_hosts,omitempty"`
	AgreeingCount        int                      `json:"agreeing_count,omitempty"`
	AgreedArtifactSHA256 string                   `json:"agreed_artifact_sha256,omitempty"`
	AgreedArtifactSize   int64                    `json:"agreed_artifact_size,omitempty"`
	PublishedSHA256      string                   `json:"published_sha256,omitempty"`
	PublishedSize        int64                    `json:"published_size,omitempty"`
	Policy               Policy                   `json:"policy"`
	Evidence             Evidence                 `json:"evidence"`
	Result               specwitness.Result            `json:"result"`
	Evaluation           *CapsulePolicyEvaluation `json:"evaluation,omitempty"`
}

func digestBytes(b []byte) string { sum := sha256.Sum256(b); return hex.EncodeToString(sum[:]) }
func stagePath(dir, digest string) (string, error) {
	if dir == "" {
		return "", errors.New("reproduction: staging directory is required")
	}
	if err := speculum.ValidateSHA256(digest); err != nil {
		return "", fmt.Errorf("reproduction: invalid policy digest: %w", err)
	}
	return filepath.Join(dir, digest), nil
}

// writeOnce publishes an immutable file and accepts identical retries.
func writeOnce(path string, b []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".reproduction-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if err := f.Chmod(0600); err != nil {
		f.Close()
		return err
	}
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Link(name, path); err == nil {
		return nil
	}
	if !errors.Is(err, os.ErrExist) {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("reproduction: existing record is not a regular file")
	}
	old, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !bytes.Equal(old, b) {
		return errors.New("reproduction: existing record differs")
	}
	return nil
}

func loadPolicy(dir, digest string, now time.Time) (Policy, string, error) {
	var p Policy
	path, err := stagePath(dir, digest)
	if err != nil {
		return p, "", err
	}
	b, err := os.ReadFile(filepath.Join(path, "policy.json"))
	if err != nil {
		return p, "", err
	}
	if digestBytes(b) != digest {
		return p, "", errors.New("reproduction: policy digest mismatch")
	}
	if err := json.Unmarshal(b, &p); err != nil {
		return p, "", err
	}
	if err := ValidatePolicy(p, now); err != nil {
		return p, "", err
	}
	return p, path, nil
}

// CheckPolicy revalidates the immutable policy, its signed request and lifetime.
func CheckPolicy(dir, digest string, now time.Time) error {
	_, _, err := loadPolicy(dir, digest, now)
	return err
}

func publish(ctx context.Context, src, dst string, approval speculum.FileDigest, opts portus.Options) error {
	f, err := os.Open(src)
	if err != nil {
		return err
	}
	defer f.Close()
	result, err := portus.Transfer(ctx, f, dst, portus.Approval{SHA256: approval.SHA256, Size: approval.Size}, opts)
	if errors.Is(err, os.ErrExist) {
		actual, hashErr := speculum.HashFile(dst)
		if hashErr != nil {
			telemetry.RecordUsage("portus_publish_error", 1)
			return hashErr
		}
		if actual != approval {
			telemetry.RecordUsage("portus_publish_error", 1)
			return errors.New("reproduction: existing staged artifact differs")
		}
		return nil
	}
	if err != nil {
		telemetry.RecordUsage("portus_publish_error", 1)
		return err
	}
	if result.AlreadyPublished {
		return nil
	}
	telemetry.RecordUsage("portus_publish_ok", 1)
	if result.ResumedBytes > 0 {
		telemetry.RecordUsage("portus_resumed_ok", 1)
		telemetry.RecordUsage("portus_resumed_bytes", uint64(result.ResumedBytes))
	}
	return nil
}

// Stage stores a validated policy and, when supplied, verifies and publishes
// its evidence and local artifacts. Repeating an interrupted stage is safe.
func Stage(ctx context.Context, dir string, p Policy, e *Evidence, ownerPath, witnessPath string, now time.Time, opts portus.Options) (out StageResult, err error) {
	// Count the caller's request once, across both checks of the bytes.
	if e != nil {
		defer func() { recordVerification(err == nil) }()
	}
	if err := ValidatePolicy(p, now); err != nil {
		return out, err
	}
	b, err := json.Marshal(p)
	if err != nil {
		return out, err
	}
	out.ReproductionSHA256 = digestBytes(b)
	path, err := stagePath(dir, out.ReproductionSHA256)
	if err != nil {
		return out, err
	}
	if err := os.MkdirAll(path, 0700); err != nil {
		return out, err
	}
	if err := writeOnce(filepath.Join(path, "policy.json"), b); err != nil {
		return out, err
	}
	if e == nil {
		return out, nil
	}
	result, err := verify(p, *e, ownerPath, witnessPath, now)
	out.Result = &result
	if err != nil {
		return out, err
	}
	job, err := open(p, now)
	if err != nil {
		return out, err
	}
	owner, err := job.Verify(specwitness.Owner, e.Owner, now)
	if err != nil {
		return out, err
	}
	if err := publish(ctx, ownerPath, filepath.Join(path, "owner"), owner, opts); err != nil {
		return out, err
	}
	if e.Witness != nil {
		witness, err := job.Verify(specwitness.Witness, e.Witness, now)
		if err != nil {
			return out, err
		}
		if err := publish(ctx, witnessPath, filepath.Join(path, "witness"), witness, opts); err != nil {
			return out, err
		}
	}
	// Verify again against the published bytes, not just the supplied source paths.
	result, err = verify(p, *e, filepath.Join(path, "owner"), filepath.Join(path, "witness"), now)
	out.Result = &result
	if err != nil {
		return out, err
	}
	eb, err := json.Marshal(e)
	if err != nil {
		return out, err
	}
	evidenceName := "evidence.json"
	if result.Verdict == "unavailable" {
		evidenceName = "evidence-unavailable.json"
	}
	if err := writeOnce(filepath.Join(path, evidenceName), eb); err != nil {
		return out, err
	}
	if result.Verdict != "reproduced" {
		return out, fmt.Errorf("%w: %s", ErrNotReproduced, result.Verdict)
	}
	return out, nil
}

// VerifiedOutput returns the approval for the exact bytes covered by a Proof.
// Its input must come from Proof, never from an unverified worker payload.
func VerifiedOutput(proof []byte) (speculum.FileDigest, error) {
	var r receipt
	if err := json.Unmarshal(proof, &r); err != nil {
		return speculum.FileDigest{}, err
	}
	if r.Evaluation != nil {
		sha := firstNonEmptyStr(r.PublishedSHA256, r.AgreedArtifactSHA256)
		size := r.PublishedSize
		if r.PublishedSHA256 == "" {
			size = r.AgreedArtifactSize
		}
		if r.Verdict != VerdictReproduced || r.Evaluation.Verdict != VerdictReproduced || !r.Evaluation.Allowed ||
			speculum.ValidateSHA256(sha) != nil || size < 0 {
			return speculum.FileDigest{}, ErrNotReproduced
		}
		return speculum.FileDigest{SHA256: sha, Size: size}, nil
	}
	if r.Result.Verdict != "reproduced" || r.Result.OwnerSHA256 != r.Result.WitnessSHA256 ||
		speculum.ValidateSHA256(r.Result.OwnerSHA256) != nil || r.Result.Size < 0 {
		return speculum.FileDigest{}, ErrNotReproduced
	}
	return speculum.FileDigest{SHA256: r.Result.OwnerSHA256, Size: r.Result.Size}, nil
}

// PublishOutput copies the approved binary to the local swarm artifact store.
// Workers supply a digest, never a filename or a destination.
func PublishOutput(ctx context.Context, dir, pin, store string, proof []byte, content string) (nex.ArtifactRef, error) {
	d, err := VerifiedOutput(proof)
	if err != nil {
		return nex.ArtifactRef{}, err
	}
	if content != "sha256:"+d.SHA256 {
		return nex.ArtifactRef{}, errors.New("reproduction: report content must be sha256:<reproduced artifact digest>")
	}
	path, err := stagePath(dir, pin)
	if err != nil {
		return nex.ArtifactRef{}, err
	}
	if err := publish(ctx, filepath.Join(path, "owner"), filepath.Join(store, d.SHA256), d, portus.Options{}); err != nil {
		return nex.ArtifactRef{}, err
	}
	return nex.ArtifactRef{Digest: d.SHA256, Size: uint64(d.Size), MediaType: "application/octet-stream"}, nil
}

// Proof returns a deterministic receipt only after rechecking all stored bytes.
func Proof(dir, digest string, now time.Time) (proof []byte, err error) {
	defer func() { recordVerification(err == nil) }()
	p, path, err := loadPolicy(dir, digest, now)
	if err != nil {
		return nil, err
	}
	if p.isCapsuleOnlyPolicy() {
		return proofCapsule(p, path, now)
	}
	if _, statErr := os.Stat(filepath.Join(path, capsuleEvidenceFile)); statErr == nil && p.Spec != nil {
		return proofCapsule(p, path, now)
	}
	f, err := os.Open(filepath.Join(path, "evidence.json"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var e Evidence
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&e); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("reproduction: trailing evidence content")
	}
	r, err := verify(p, e, filepath.Join(path, "owner"), filepath.Join(path, "witness"), now)
	if err != nil {
		return nil, err
	}
	if r.Verdict != "reproduced" {
		return nil, fmt.Errorf("%w: %s", ErrNotReproduced, r.Verdict)
	}
	method := firstNonEmptyStr(p.Method, MethodByte)
	return json.Marshal(receipt{
		Schema:               ReproductionReceiptSchema,
		Method:               method,
		MethodPolicySHA256:   p.MethodPolicySHA256,
		CapsuleSHA256:        e.CapsuleSHA256,
		Verdict:              r.Verdict,
		AgreedArtifactSHA256: r.OwnerSHA256,
		AgreedArtifactSize:   r.Size,
		Policy:               p,
		Evidence:             e,
		Result:               r,
	})
}
