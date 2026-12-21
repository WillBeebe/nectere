package reproduction

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum"
)

// BuilderReceiptInput supplies one pinned builder's signed .faris receipt and
// optional local artifact path for EvaluateCapsulePolicy.
type BuilderReceiptInput struct {
	BuilderID       string `json:"builder_id"`
	ReceiptBytes    []byte `json:"receipt_bytes,omitempty"`
	DetachedPayload []byte `json:"detached_payload,omitempty"`
	ArtifactPath    string `json:"artifact_path,omitempty"`
}

// CapsulePolicyInput carries the signed receipts, optional .speculum capsule,
// revocations, and clock evaluated against a ReproductionSpec.
type CapsulePolicyInput struct {
	Receipts       []BuilderReceiptInput `json:"receipts,omitempty"`
	CapsuleBytes   []byte                `json:"capsule_bytes,omitempty"`
	CapsulePath    string                `json:"capsule_path,omitempty"`
	SealerKeys     []nex.Public          `json:"sealer_keys,omitempty"`
	Revocations    []RevocationRecord    `json:"revocations,omitempty"`
	RevocationKeys []nex.Public          `json:"revocation_keys,omitempty"`
	StaleReason    string                `json:"stale_reason,omitempty"`
	Indeterminate  bool                  `json:"indeterminate,omitempty"`
	RequireFiles   bool                  `json:"require_files,omitempty"`
	Now            time.Time             `json:"now,omitempty"`
}

// BuilderEvaluation records per-builder verification, independence, and
// lifecycle outcomes inside CapsulePolicyEvaluation.
type BuilderEvaluation struct {
	BuilderID       string        `json:"builder_id"`
	Role            string        `json:"role"`
	SignerID        string        `json:"signer_id"`
	OperatorID      string        `json:"operator_id,omitempty"`
	HostID          string        `json:"host_id,omitempty"`
	IsolationDomain string        `json:"isolation_domain,omitempty"`
	ReceiptSHA256   string        `json:"receipt_sha256,omitempty"`
	Verified        bool          `json:"verified"`
	Submitted       bool          `json:"submitted"`
	Revoked         bool          `json:"revoked,omitempty"`
	Expired         bool          `json:"expired,omitempty"`
	ArtifactSHA256  string        `json:"artifact_sha256,omitempty"`
	MethodDigest    string        `json:"method_digest,omitempty"`
	EquivalenceKey  string        `json:"equivalence_key,omitempty"`
	Issues          []PolicyIssue `json:"issues,omitempty"`
}

// CapsulePolicyEvaluation is the deterministic outcome of EvaluateCapsulePolicy,
// mapping all 8 lifecycle verdicts, anti-Sybil independence counters, retained
// receipt digests, and OnDisagreement action semantics.
type CapsulePolicyEvaluation struct {
	Schema                string                     `json:"schema"`
	Verdict               string                     `json:"verdict"`
	Status                string                     `json:"status"`
	Action                string                     `json:"action"`
	Allowed               bool                       `json:"allowed"`
	EscalationRequired    bool                       `json:"escalation_required,omitempty"`
	Recorded              bool                       `json:"recorded,omitempty"`
	Method                string                     `json:"method"`
	MethodPolicySHA256    string                     `json:"method_policy_sha256,omitempty"`
	SourceRevision        string                     `json:"source_revision,omitempty"`
	RecipeDigest          string                     `json:"recipe_digest,omitempty"`
	CapsuleSHA256         string                     `json:"capsule_sha256,omitempty"`
	AgreedArtifactSHA256  string                     `json:"agreed_artifact_sha256,omitempty"`
	AgreedArtifactSize    int64                      `json:"agreed_artifact_size,omitempty"`
	K                     int                        `json:"k"`
	N                     int                        `json:"n"`
	ValidCount            int                        `json:"valid_count"`
	AgreeingCount         int                        `json:"agreeing_count"`
	DistinctIdentities    int                        `json:"distinct_identities"`
	DistinctOperators     int                        `json:"distinct_operators"`
	DistinctHosts         int                        `json:"distinct_hosts"`
	AgreeingBuilders      []string                   `json:"agreeing_builders,omitempty"`
	DisagreeingBuilders   []string                   `json:"disagreeing_builders,omitempty"`
	UnavailableBuilders   []string                   `json:"unavailable_builders,omitempty"`
	RetainedReceiptHashes []string                   `json:"retained_receipt_hashes,omitempty"`
	Capsule               *CapsuleVerificationResult `json:"capsule,omitempty"`
	Builders              []BuilderEvaluation        `json:"builders,omitempty"`
	Issues                []PolicyIssue              `json:"issues,omitempty"`
}

// EvaluateCapsulePolicy evaluates signed .faris builder receipts and/or a
// .speculum capsule against a declarative ReproductionSpec. It enforces pinned
// keys, k-of-n quorum, explicit operator/host independence (never inferring
// operators or hosts from keys), method equivalence, revocations, expiry,
// staleness, evidence encryption/retention, and OnDisagreement policy actions.
func EvaluateCapsulePolicy(spec ReproductionSpec, input CapsulePolicyInput) CapsulePolicyEvaluation {
	out := CapsulePolicyEvaluation{
		Schema:         ReproductionReceiptSchema,
		Verdict:        VerdictUnverifiable,
		Status:         ReportStatusForVerdict(VerdictUnverifiable),
		Action:         ActionFail,
		Method:         spec.Method,
		SourceRevision: spec.SourceRevision,
		RecipeDigest:   spec.RecipeDigest,
		K:              spec.Quorum.K,
		N:              spec.EffectiveN(),
	}
	finalize := func(verdict string, issues ...PolicyIssue) CapsulePolicyEvaluation {
		out.Verdict = verdict
		out.Status = ReportStatusForVerdict(verdict)
		out.Issues = append(out.Issues, issues...)
		applyAction(&out, spec.OnDisagreement)
		return out
	}

	if err := spec.Validate(); err != nil {
		return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonPolicyInvalid, Detail: err.Error()})
	}
	effMPHash, err := spec.EffectiveMethodPolicySHA256()
	if err != nil {
		return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonPolicyInvalid, Detail: err.Error()})
	}
	out.MethodPolicySHA256 = effMPHash

	now := input.Now
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	revKeys := mergePublicKeys(spec.RevocationKeys, input.RevocationKeys)
	var activeRevs []RevocationRecord
	for idx, rec := range input.Revocations {
		eff, err := VerifyRevocation(rec, revKeys)
		if err != nil {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonSignatureInvalid, Detail: fmt.Sprintf("revocation[%d]: %v", idx, err)})
		}
		if !now.Before(eff) {
			activeRevs = append(activeRevs, rec)
		}
	}

	var capRes *CapsuleVerificationResult
	if len(input.CapsuleBytes) > 0 || input.CapsulePath != "" {
		sealerKeys := mergePublicKeys(spec.SealerKeys, input.SealerKeys)
		if len(sealerKeys) == 0 {
			for _, b := range spec.Builders {
				sealerKeys = append(sealerKeys, b.Key)
			}
		}
		cr, capErr := VerifyCapsule(CapsuleVerifyOptions{
			CapsulePath:                input.CapsulePath,
			CapsuleBytes:               input.CapsuleBytes,
			SealerKeys:                 sealerKeys,
			Revocations:                input.Revocations,
			RevocationKeys:             revKeys,
			ExpectedMethod:             spec.Method,
			ExpectedMethodPolicySHA256: effMPHash,
			ExpectedSourceRevision:     spec.SourceRevision,
			ExpectedRecipeDigest:       spec.RecipeDigest,
			MaxAgeSeconds:              spec.Evidence.MaxAgeSeconds,
			RequireEncrypted:           spec.Evidence.Encrypted,
			RequireRetainable:          spec.Evidence.RetainReceipts,
			StaleReason:                input.StaleReason,
			Now:                        now,
		})
		capRes = &cr
		out.Capsule = capRes
		out.CapsuleSHA256 = cr.CapsuleSHA256
		if len(cr.ActiveRevocations) > 0 {
			activeRevs = append(activeRevs, cr.ActiveRevocations...)
		}
		if out.SourceRevision == "" {
			out.SourceRevision = cr.SourceRevision
		}
		if out.RecipeDigest == "" {
			out.RecipeDigest = cr.RecipeDigest
		}
		if out.MethodPolicySHA256 == "" {
			out.MethodPolicySHA256 = cr.MethodPolicySHA256
		}
		if capErr != nil {
			switch cr.Verdict {
			case VerdictRevoked:
				return finalize(VerdictRevoked, cr.Issues...)
			case VerdictExpired:
				if revDetail, revoked := checkSpecBuildersRevoked(spec, activeRevs, cr.AgreedArtifactSHA256, cr.RecipeDigest, cr.CapsuleSHA256); revoked {
					return finalize(VerdictRevoked, PolicyIssue{Code: ReasonRevoked, Detail: revDetail})
				}
				return finalize(VerdictExpired, cr.Issues...)
			default:
				return finalize(VerdictUnverifiable, cr.Issues...)
			}
		}
	}

	if len(input.Receipts) == 0 {
		if capRes != nil {
			return evaluateCapsuleOnlyPolicy(spec, *capRes, input, activeRevs, out)
		}
		for _, b := range spec.Builders {
			out.UnavailableBuilders = append(out.UnavailableBuilders, b.BuilderID)
		}
		return finalize(VerdictUnavailable, PolicyIssue{Code: ReasonUnavailable, Detail: "no builder receipts or capsule submitted"})
	}

	builderByID := make(map[string]BuilderSpec, len(spec.Builders))
	for _, b := range spec.Builders {
		builderByID[b.BuilderID] = b
	}
	subByID := make(map[string]BuilderReceiptInput, len(input.Receipts))
	for i, sub := range input.Receipts {
		if sub.BuilderID == "" {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, Detail: fmt.Sprintf("receipts[%d] missing builder_id", i)})
		}
		if _, known := builderByID[sub.BuilderID]; !known {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: sub.BuilderID, Detail: fmt.Sprintf("unknown builder %q not pinned in spec", sub.BuilderID)})
		}
		if _, dup := subByID[sub.BuilderID]; dup {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: sub.BuilderID, Detail: fmt.Sprintf("duplicate receipt submission for builder %q", sub.BuilderID)})
		}
		subByID[sub.BuilderID] = sub
	}

	numTol, statTol, err := parseMethodTolerances(spec.MethodPolicy)
	if err != nil {
		return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonPolicyInvalid, Detail: err.Error()})
	}

	type verifiedBuilder struct {
		pin     BuilderSpec
		receipt VerifiedCapsuleReceipt
		eval    BuilderEvaluation
	}
	var (
		validBuilders     []verifiedBuilder
		revokedCount      int
		expiredCount      int
		ownerRevoked      bool
		ownerExpired      bool
		staleReason       = strings.TrimSpace(input.StaleReason)
		hasInconclusive   = input.Indeterminate
		commonSource      = out.SourceRevision
		commonRecipe      = out.RecipeDigest
		commonMPHash      = out.MethodPolicySHA256
		openArtifactInfos []os.FileInfo
	)

	for _, b := range spec.Builders {
		role := firstNonEmptyStr(b.Role, "witness")
		sub, submitted := subByID[b.BuilderID]
		if !submitted || len(sub.ReceiptBytes) == 0 {
			if submitted && sub.ArtifactPath != "" {
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: b.BuilderID, Detail: "artifact_path supplied without signed .faris receipt"})
			}
			out.UnavailableBuilders = append(out.UnavailableBuilders, b.BuilderID)
			out.Builders = append(out.Builders, BuilderEvaluation{
				BuilderID:       b.BuilderID,
				Role:            role,
				SignerID:        b.Key.ID(),
				OperatorID:      b.OperatorID,
				HostID:          b.HostID,
				IsolationDomain: b.IsolationDomain,
				Submitted:       false,
			})
			continue
		}

		vr, vErr := VerifyCapsuleReceipt(sub.ReceiptBytes, b.Key, CapsuleReceiptOptions{
			DetachedPayload:            sub.DetachedPayload,
			Now:                        now,
			ExpectedMethod:             spec.Method,
			ExpectedMethodPolicySHA256: effMPHash,
			ExpectedSourceRevision:     spec.SourceRevision,
			ExpectedRecipeDigest:       spec.RecipeDigest,
			MaxAgeSeconds:              spec.Evidence.MaxAgeSeconds,
			RequireEncrypted:           spec.Evidence.Encrypted,
			RequireRetainable:          spec.Evidence.RetainReceipts,
			Revocations:                input.Revocations,
			RevocationKeys:             revKeys,
		})

		if vr.BuilderID != "" && vr.BuilderID != b.BuilderID {
			return finalize(VerdictUnverifiable, PolicyIssue{
				Code:      ReasonInputMismatch,
				BuilderID: b.BuilderID,
				Detail:    fmt.Sprintf("signed receipt builder_id %q disagrees with pinned %q", vr.BuilderID, b.BuilderID),
			})
		}

		// Reconcile explicit OperatorID and HostID (signed receipt vs pinned spec).
		// Contradictions fail closed; missing values are NEVER inferred from keys.
		effOp, opErr := reconcileExplicitID("operator_id", b.OperatorID, vr.OperatorID)
		if opErr != nil {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInsufficientIndependence, BuilderID: b.BuilderID, Detail: opErr.Error()})
		}
		effHost, hostErr := reconcileExplicitID("host_id", b.HostID, vr.HostID)
		if hostErr != nil {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInsufficientIndependence, BuilderID: b.BuilderID, Detail: hostErr.Error()})
		}
		effDom, domErr := reconcileExplicitID("isolation_domain", b.IsolationDomain, vr.IsolationDomain)
		if domErr != nil {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: b.BuilderID, Detail: domErr.Error()})
		}

		be := BuilderEvaluation{
			BuilderID:       b.BuilderID,
			Role:            role,
			SignerID:        b.Key.ID(),
			OperatorID:      effOp,
			HostID:          effHost,
			IsolationDomain: effDom,
			ReceiptSHA256:   vr.ReceiptSHA256,
			Submitted:       true,
			ArtifactSHA256:  vr.ArtifactSHA256,
			MethodDigest:    vr.MethodDigest,
			Issues:          vr.Issues,
		}

		if vErr != nil {
			switch {
			case errors.Is(vErr, ErrRevoked):
				be.Revoked = true
				revokedCount++
				if role == "owner" {
					ownerRevoked = true
				}
				out.Builders = append(out.Builders, be)
				continue
			case errors.Is(vErr, ErrExpired):
				be.Expired = true
				expiredCount++
				if role == "owner" {
					ownerExpired = true
				}
				out.Builders = append(out.Builders, be)
				continue
			default:
				out.Builders = append(out.Builders, be)
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonSignatureInvalid, BuilderID: b.BuilderID, Detail: vErr.Error()})
			}
		}

		if commonSource == "" {
			commonSource = vr.SourceRevision
		} else if vr.SourceRevision != "" && vr.SourceRevision != commonSource {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: b.BuilderID, Detail: "builder source_revision disagrees with peer builders"})
		}
		if commonRecipe == "" {
			commonRecipe = vr.RecipeDigest
		} else if vr.RecipeDigest != "" && vr.RecipeDigest != commonRecipe {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: b.BuilderID, Detail: "builder recipe_digest disagrees with peer builders"})
		}
		if commonMPHash == "" {
			commonMPHash = vr.MethodPolicySHA256
		} else if vr.MethodPolicySHA256 != "" && vr.MethodPolicySHA256 != commonMPHash {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonMethodMismatch, BuilderID: b.BuilderID, Detail: "builder method_policy_sha256 disagrees with peer builders"})
		}
		if capRes != nil && vr.CapsuleSHA256 != "" && vr.CapsuleSHA256 != capRes.CapsuleSHA256 && vr.CapsuleSHA256 != capRes.ManifestSHA256 {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonCapsuleInvalid, BuilderID: b.BuilderID, Detail: "receipt capsule_sha256 disagrees with supplied .speculum capsule"})
		}

		if isTargetRevoked(activeRevs, vr.ArtifactSHA256, commonRecipe, firstNonEmptyStr(vr.CapsuleSHA256, out.CapsuleSHA256), b.Key) {
			be.Revoked = true
			revokedCount++
			if role == "owner" {
				ownerRevoked = true
			}
			be.Issues = append(be.Issues, PolicyIssue{Code: ReasonRevoked, BuilderID: b.BuilderID, Detail: "builder or target revoked"})
			out.Builders = append(out.Builders, be)
			continue
		}

		if input.RequireFiles && sub.ArtifactPath == "" {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: b.BuilderID, Detail: "require_files=true but artifact_path omitted"})
		}
		if sub.ArtifactPath != "" {
			info, err := os.Lstat(sub.ArtifactPath)
			if err != nil || !info.Mode().IsRegular() {
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: b.BuilderID, Detail: "artifact_path must be an existing regular file"})
			}
			for _, prev := range openArtifactInfos {
				if os.SameFile(prev, info) {
					return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInsufficientIndependence, BuilderID: b.BuilderID, Detail: "two builders referenced the same local artifact file"})
				}
			}
			openArtifactInfos = append(openArtifactInfos, info)
			actualDigest, err := speculum.HashFile(sub.ArtifactPath)
			if err != nil {
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: b.BuilderID, Detail: err.Error()})
			}
			if vr.ArtifactSHA256 == "" || actualDigest.SHA256 != vr.ArtifactSHA256 {
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: b.BuilderID, Detail: "local artifact file SHA-256 disagrees with signed receipt"})
			}
			if vr.ArtifactSize > 0 && actualDigest.Size != vr.ArtifactSize {
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: b.BuilderID, Detail: "local artifact file size disagrees with signed receipt"})
			}
			vr.ArtifactSize = actualDigest.Size
		}

		eqKey, eqErr := builderEquivalenceKey(spec.Method, vr)
		if eqErr != nil {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonMethodFailed, BuilderID: b.BuilderID, Detail: eqErr.Error()})
		}
		be.EquivalenceKey = eqKey
		be.Verified = true

		if vr.StaleReason != "" && staleReason == "" {
			staleReason = vr.StaleReason
		}
		if vr.Verdict == VerdictStale && staleReason == "" {
			staleReason = "builder receipt marked stale"
		}
		if vr.Indeterminate || vr.Verdict == VerdictInconclusive {
			hasInconclusive = true
		}
		if vr.Verdict == VerdictUnverifiable {
			out.Builders = append(out.Builders, be)
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonMethodFailed, BuilderID: b.BuilderID, Detail: "builder receipt reported unverifiable"})
		}

		if spec.Evidence.RetainReceipts {
			out.RetainedReceiptHashes = append(out.RetainedReceiptHashes, vr.ReceiptSHA256)
		}
		out.Builders = append(out.Builders, be)
		validBuilders = append(validBuilders, verifiedBuilder{pin: b, receipt: vr, eval: be})
	}

	out.SourceRevision = commonSource
	out.RecipeDigest = commonRecipe
	out.MethodPolicySHA256 = commonMPHash
	out.ValidCount = len(validBuilders)
	slices.Sort(out.RetainedReceiptHashes)

	// Precedence 1: Revoked.
	if ownerRevoked || (revokedCount > 0 && out.N-revokedCount < out.K) || isGlobalTargetRevoked(activeRevs, commonRecipe, out.CapsuleSHA256) {
		return finalize(VerdictRevoked, PolicyIssue{Code: ReasonRevoked, Detail: "verified revocation invalidated target, owner, or quorum capacity"})
	}

	// Precedence 2: Expired.
	if ownerExpired || (expiredCount > 0 && out.N-revokedCount-expiredCount < out.K) {
		return finalize(VerdictExpired, PolicyIssue{Code: ReasonExpired, Detail: "expired receipts dropped available builders below quorum k"})
	}

	// Precedence 3: Stale.
	if staleReason != "" || (capRes != nil && capRes.Verdict == VerdictStale) {
		if staleReason == "" {
			staleReason = "capsule marked stale"
		}
		return finalize(VerdictStale, PolicyIssue{Code: ReasonStale, Detail: staleReason})
	}

	// Precedence 4: Equivalence clustering across valid builders.
	// Metric-tolerance methods (numerical, statistical) use exact pairwise
	// compatibility + pivoted Bron-Kerbosch maximal cliques so no qualifying
	// >= K independent clique can be shadowed by an earlier vertex or by a
	// non-independent same-size clique.
	type cluster struct {
		key     string
		members []verifiedBuilder
	}
	var clusters []cluster
	var indeterminatePair bool

	insufficientSamples := make([]bool, len(validBuilders))
	if spec.Method == MethodStatistical && statTol != nil && statTol.MinSamples > 0 {
		for i, vb := range validBuilders {
			if len(vb.receipt.StatMetrics) > 0 && vb.receipt.StatSampleCount < statTol.MinSamples {
				insufficientSamples[i] = true
				hasInconclusive = true
			}
		}
	}

	if len(validBuilders) > 0 {
		if spec.Method == MethodNumerical || spec.Method == MethodStatistical {
			n := len(validBuilders)
			adj := make([][]bool, n)
			initialP := make([]int, 0, n)
			for i := 0; i < n; i++ {
				adj[i] = make([]bool, n)
				if !insufficientSamples[i] {
					initialP = append(initialP, i)
				}
			}
			for i := 0; i < n; i++ {
				if insufficientSamples[i] {
					continue
				}
				for j := i + 1; j < n; j++ {
					if insufficientSamples[j] {
						continue
					}
					eq, indet, err := buildersEquivalent(spec.Method, validBuilders[i].receipt, validBuilders[j].receipt, numTol, statTol)
					if err != nil {
						return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonMethodFailed, BuilderID: validBuilders[j].pin.BuilderID, Detail: err.Error()})
					}
					if indet {
						indeterminatePair = true
					}
					if eq {
						adj[i][j] = true
						adj[j][i] = true
					}
				}
			}
			const maxMaximalCliques = 16384
			cliques, err := enumerateMaximalCliques(initialP, adj, maxMaximalCliques)
			if err != nil {
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonMethodFailed, Detail: err.Error()})
			}
			for _, idxs := range cliques {
				members := make([]verifiedBuilder, len(idxs))
				ids := make([]string, len(idxs))
				for k, idx := range idxs {
					members[k] = validBuilders[idx]
					ids[k] = validBuilders[idx].pin.BuilderID
				}
				slices.Sort(ids)
				clusters = append(clusters, cluster{
					key:     strings.Join(ids, ","),
					members: members,
				})
			}
		} else {
			byKey := make(map[string][]verifiedBuilder)
			for _, vb := range validBuilders {
				k := vb.eval.EquivalenceKey
				byKey[k] = append(byKey[k], vb)
			}
			for k, members := range byKey {
				clusters = append(clusters, cluster{key: k, members: members})
			}
		}
	}

	slices.SortFunc(clusters, func(a, b cluster) int {
		if len(a.members) != len(b.members) {
			if len(a.members) > len(b.members) {
				return -1
			}
			return 1
		}
		return strings.Compare(a.key, b.key)
	})

	evalClusterIndependence := func(members []verifiedBuilder) (distinctIDs, distinctOps, distinctHosts int, issues []PolicyIssue) {
		idSet := make(map[string]struct{}, len(members))
		opSet := make(map[string]struct{}, len(members))
		hostSet := make(map[string]struct{}, len(members))
		missingOp, missingHost := 0, 0
		for _, m := range members {
			if m.eval.SignerID != "" {
				idSet[m.eval.SignerID] = struct{}{}
			}
			if m.eval.OperatorID != "" {
				opSet[m.eval.OperatorID] = struct{}{}
			} else {
				missingOp++
			}
			if m.eval.HostID != "" {
				hostSet[m.eval.HostID] = struct{}{}
			} else {
				missingHost++
			}
		}
		distinctIDs = len(idSet)
		distinctOps = len(opSet)
		distinctHosts = len(hostSet)

		reqIDs := 1
		if spec.Independence.DistinctIdentities || out.K >= 2 {
			reqIDs = out.K
		}
		reqOps := spec.Independence.EffectiveMinOperators(out.K)
		reqHosts := spec.Independence.EffectiveMinHosts(out.K)

		if distinctIDs < reqIDs {
			issues = append(issues, PolicyIssue{
				Code:   ReasonSameIdentity,
				Detail: fmt.Sprintf("agreeing cluster has %d distinct signing identities, need %d", distinctIDs, reqIDs),
			})
		}
		if reqOps > 0 {
			if missingOp > 0 {
				issues = append(issues, PolicyIssue{
					Code:   ReasonInsufficientIndependence,
					Detail: fmt.Sprintf("%d agreeing builder(s) lack explicit operator_id evidence (distinct keys never imply distinct operators)", missingOp),
				})
			}
			if distinctOps < reqOps {
				code := ReasonInsufficientIndependence
				if missingOp == 0 && distinctOps < len(members) {
					code = ReasonSameOperator
				}
				issues = append(issues, PolicyIssue{
					Code:   code,
					Detail: fmt.Sprintf("agreeing cluster has %d distinct operator_id(s), need at least %d", distinctOps, reqOps),
				})
			}
		}
		if reqHosts > 0 {
			if missingHost > 0 {
				issues = append(issues, PolicyIssue{
					Code:   ReasonInsufficientIndependence,
					Detail: fmt.Sprintf("%d agreeing builder(s) lack explicit host_id evidence (distinct keys never imply distinct hosts)", missingHost),
				})
			}
			if distinctHosts < reqHosts {
				code := ReasonInsufficientIndependence
				if missingHost == 0 && distinctHosts < len(members) {
					code = ReasonSameHost
				}
				issues = append(issues, PolicyIssue{
					Code:   code,
					Detail: fmt.Sprintf("agreeing cluster has %d distinct host_id(s), need at least %d", distinctHosts, reqHosts),
				})
			}
		}
		return distinctIDs, distinctOps, distinctHosts, issues
	}

	populateClusterSummary := func(chosen cluster, distinctIDs, distinctOps, distinctHosts int) {
		inChosen := make(map[string]struct{}, len(chosen.members))
		out.AgreeingCount = len(chosen.members)
		out.AgreeingBuilders = nil
		out.DisagreeingBuilders = nil
		for _, m := range chosen.members {
			inChosen[m.pin.BuilderID] = struct{}{}
			out.AgreeingBuilders = append(out.AgreeingBuilders, m.pin.BuilderID)
		}
		for _, vb := range validBuilders {
			if _, ok := inChosen[vb.pin.BuilderID]; !ok {
				out.DisagreeingBuilders = append(out.DisagreeingBuilders, vb.pin.BuilderID)
			}
		}
		out.DistinctIdentities = distinctIDs
		out.DistinctOperators = distinctOps
		out.DistinctHosts = distinctHosts
	}

	var bestCluster *cluster
	if len(clusters) > 0 {
		// Scan all >= K maximal cliques to find the highest-ranked clique that
		// satisfies independence; only fail independence if NO >= K clique passes.
		var (
			qualifyingIdx = -1
			qualIDs       int
			qualOps       int
			qualHosts     int
			firstKIndErr  []PolicyIssue
			firstKIDs     int
			firstKOps     int
			firstKHosts   int
		)
		for ci := range clusters {
			if len(clusters[ci].members) < out.K {
				break
			}
			dIDs, dOps, dHosts, indIssues := evalClusterIndependence(clusters[ci].members)
			if len(indIssues) == 0 {
				qualifyingIdx = ci
				qualIDs, qualOps, qualHosts = dIDs, dOps, dHosts
				break
			}
			if firstKIndErr == nil {
				firstKIndErr = indIssues
				firstKIDs, firstKOps, firstKHosts = dIDs, dOps, dHosts
			}
		}

		if qualifyingIdx >= 0 {
			bestCluster = &clusters[qualifyingIdx]
			populateClusterSummary(*bestCluster, qualIDs, qualOps, qualHosts)
			if input.Indeterminate {
				return finalize(VerdictInconclusive, PolicyIssue{Code: ReasonInconclusive, Detail: "evaluation marked indeterminate"})
			}
			if bestCluster.members[0].receipt.ArtifactSHA256 != "" {
				out.AgreedArtifactSHA256 = bestCluster.members[0].receipt.ArtifactSHA256
				out.AgreedArtifactSize = bestCluster.members[0].receipt.ArtifactSize
			}
			if capRes != nil && capRes.AgreedArtifactSHA256 != "" && out.AgreedArtifactSHA256 != "" && capRes.AgreedArtifactSHA256 != out.AgreedArtifactSHA256 {
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonCapsuleInvalid, Detail: "agreed builder artifact digest disagrees with supplied capsule verdict"})
			}
			if isTargetRevoked(activeRevs, out.AgreedArtifactSHA256, commonRecipe, out.CapsuleSHA256, nex.Public{}) {
				return finalize(VerdictRevoked, PolicyIssue{Code: ReasonRevoked, Detail: "agreed artifact or recipe is revoked"})
			}
			return finalize(VerdictReproduced)
		}

		if firstKIndErr != nil {
			bestCluster = &clusters[0]
			populateClusterSummary(*bestCluster, firstKIDs, firstKOps, firstKHosts)
			return finalize(VerdictUnverifiable, firstKIndErr...)
		}

		bestCluster = &clusters[0]
		dIDs, dOps, dHosts, _ := evalClusterIndependence(bestCluster.members)
		populateClusterSummary(*bestCluster, dIDs, dOps, dHosts)
	}

	unsubmitted := len(out.UnavailableBuilders)
	largest := 0
	if bestCluster != nil {
		largest = len(bestCluster.members)
	}
	if hasInconclusive || indeterminatePair {
		return finalize(VerdictInconclusive, PolicyIssue{Code: ReasonInconclusive, Detail: "indeterminate verification result without quorum consensus"})
	}
	if len(clusters) >= 2 && largest+unsubmitted < out.K {
		if len(clusters) >= 3 && len(clusters[0].members) == len(clusters[1].members) && len(clusters[1].members) == len(clusters[2].members) {
			return finalize(VerdictInconclusive, PolicyIssue{Code: ReasonInconclusive, Detail: "multi-way builder split with no quorum consensus"})
		}
		return finalize(VerdictSignedMismatch, PolicyIssue{Code: ReasonSignedMismatch, Detail: "independent signed builder receipts disagree and cannot reach quorum k"})
	}
	if out.ValidCount >= out.K {
		return finalize(VerdictInconclusive, PolicyIssue{Code: ReasonInconclusive, Detail: "quorum builders responded without reaching k-agreement"})
	}
	return finalize(VerdictUnavailable, PolicyIssue{Code: ReasonUnavailable, Detail: fmt.Sprintf("only %d valid builder receipt(s) available; quorum requires %d", out.ValidCount, out.K)})
}

func evaluateCapsuleOnlyPolicy(spec ReproductionSpec, cr CapsuleVerificationResult, input CapsulePolicyInput, activeRevs []RevocationRecord, out CapsulePolicyEvaluation) CapsulePolicyEvaluation {
	finalize := func(verdict string, issues ...PolicyIssue) CapsulePolicyEvaluation {
		out.Verdict = verdict
		out.Status = ReportStatusForVerdict(verdict)
		out.Issues = append(out.Issues, issues...)
		applyAction(&out, spec.OnDisagreement)
		return out
	}

	out.AgreedArtifactSHA256 = cr.AgreedArtifactSHA256
	if spec.Evidence.RetainReceipts && cr.CapsuleSHA256 != "" {
		out.RetainedReceiptHashes = []string{cr.CapsuleSHA256}
	}

	// Never promote an unverifiable capsule.
	if cr.Verdict == VerdictUnverifiable {
		return finalize(VerdictUnverifiable, cr.Issues...)
	}

	// Evaluate active revocations against pinned spec.Builders (both signer_id
	// and ed25519_sha256) and global capsule/recipe/artifact targets BEFORE
	// returning expired/stale/reproduced so revoked > expired > stale always holds.
	revokedByID := make(map[string]bool, len(spec.Builders))
	revokedCount := 0
	ownerRevoked := false
	for _, b := range spec.Builders {
		if isTargetRevoked(activeRevs, cr.AgreedArtifactSHA256, cr.RecipeDigest, cr.CapsuleSHA256, b.Key) {
			revokedByID[b.BuilderID] = true
			revokedCount++
			if firstNonEmptyStr(b.Role, "witness") == "owner" {
				ownerRevoked = true
			}
		}
	}
	if ownerRevoked || (revokedCount > 0 && out.N-revokedCount < out.K) ||
		isGlobalTargetRevoked(activeRevs, cr.RecipeDigest, cr.CapsuleSHA256) ||
		isTargetRevoked(activeRevs, cr.AgreedArtifactSHA256, cr.RecipeDigest, cr.CapsuleSHA256, nex.Public{}) {
		return finalize(VerdictRevoked, PolicyIssue{Code: ReasonRevoked, Detail: "verified revocation invalidated capsule target, owner, or quorum capacity"})
	}

	if input.Indeterminate && cr.Verdict == VerdictReproduced {
		return finalize(VerdictInconclusive, PolicyIssue{Code: ReasonInconclusive, Detail: "evaluation marked indeterminate"})
	}
	if cr.Verdict != VerdictReproduced {
		return finalize(cr.Verdict, cr.Issues...)
	}

	// Cross-check capsule policy/quorum.json against pinned spec when present.
	specByID := make(map[string]BuilderSpec, len(spec.Builders))
	specBySigner := make(map[string]BuilderSpec, len(spec.Builders))
	for _, b := range spec.Builders {
		specByID[b.BuilderID] = b
		specBySigner[b.Key.ID()] = b
	}

	qpByID := make(map[string]QuorumMemberPin)
	if cr.QuorumPolicy != nil {
		if cr.QuorumPolicy.K < out.K {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonQuorumNotMet, Detail: fmt.Sprintf("capsule policy/quorum.json k %d < required spec k %d", cr.QuorumPolicy.K, out.K)})
		}
		if out.K >= 2 && (spec.Independence.DistinctIdentities || out.K >= 2) && !cr.QuorumPolicy.RequireDistinctKeys {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonSameIdentity, Detail: "capsule policy/quorum.json does not enforce require_distinct_keys"})
		}
		if reqOps := spec.Independence.EffectiveMinOperators(out.K); reqOps > 0 && cr.QuorumPolicy.MinDistinctOperators < reqOps {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInsufficientIndependence, Detail: fmt.Sprintf("capsule policy/quorum.json min_distinct_operators %d < required %d", cr.QuorumPolicy.MinDistinctOperators, reqOps)})
		}
		if reqHosts := spec.Independence.EffectiveMinHosts(out.K); reqHosts > 0 && cr.QuorumPolicy.MinDistinctHosts < reqHosts {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInsufficientIndependence, Detail: fmt.Sprintf("capsule policy/quorum.json min_distinct_hosts %d < required %d", cr.QuorumPolicy.MinDistinctHosts, reqHosts)})
		}
		matchedQP := 0
		for _, qpPin := range cr.QuorumPolicy.Builders {
			qpByID[qpPin.BuilderID] = qpPin
			if specPin, ok := specByID[qpPin.BuilderID]; ok {
				if qpPin.Key.ID() != specPin.Key.ID() || speculum.Ed25519Fingerprint(qpPin.Key.Signing) != speculum.Ed25519Fingerprint(specPin.Key.Signing) {
					return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonSignatureInvalid, BuilderID: qpPin.BuilderID, Detail: "capsule policy/quorum.json key disagrees with pinned spec builder key"})
				}
				if _, err := reconcileExplicitID("operator_id", specPin.OperatorID, qpPin.OperatorID); err != nil {
					return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInsufficientIndependence, BuilderID: qpPin.BuilderID, Detail: err.Error()})
				}
				if _, err := reconcileExplicitID("host_id", specPin.HostID, qpPin.HostID); err != nil {
					return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInsufficientIndependence, BuilderID: qpPin.BuilderID, Detail: err.Error()})
				}
				matchedQP++
			}
		}
		if matchedQP < out.K {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonQuorumNotMet, Detail: fmt.Sprintf("capsule policy/quorum.json pins only %d builder(s) matching spec.builders, need %d", matchedQP, out.K)})
		}
	}

	if cr.AgreeingCount > 0 && cr.AgreeingCount < out.K {
		return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonQuorumNotMet, Detail: fmt.Sprintf("capsule agreeing_count %d < required quorum k %d", cr.AgreeingCount, out.K)})
	}
	if cr.K > 0 && cr.K < out.K {
		return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonQuorumNotMet, Detail: fmt.Sprintf("capsule quorum k %d < required spec k %d", cr.K, out.K)})
	}

	// Fail closed when verdict/comparison.json omits per-builder entries: NEVER
	// trust uncorroborated self-reported summary counts.
	if len(cr.ComparisonBuilders) == 0 {
		return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonQuorumNotMet, Detail: "capsule verdict/comparison.json lacks per-builder records to verify against pinned spec builders"})
	}

	isPairwiseReport := cr.Manifest != nil && cr.Manifest.ReportSchema == ComparisonReportSchema
	seenBuilder := make(map[string]struct{}, len(cr.ComparisonBuilders))
	ids := make(map[string]struct{})
	ops := make(map[string]struct{})
	hosts := make(map[string]struct{})
	missingOp, missingHost, verifiedCount := 0, 0, 0

	for _, cb := range cr.ComparisonBuilders {
		var (
			pinned BuilderSpec
			ok     bool
		)
		if isPairwiseReport {
			if cb.SignerID == "" {
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonSignatureInvalid, BuilderID: cb.BuilderID, Detail: "capsule pairwise comparison builder missing signer_id"})
			}
			pinned, ok = specBySigner[cb.SignerID]
			if !ok {
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: cb.BuilderID, Detail: fmt.Sprintf("capsule comparison signer %q is not pinned in spec.builders", cb.SignerID)})
			}
		} else {
			pinned, ok = specByID[cb.BuilderID]
			if !ok {
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: cb.BuilderID, Detail: fmt.Sprintf("capsule comparison builder %q is not pinned in spec.builders", cb.BuilderID)})
			}
			if cb.SignerID == "" || cb.SignerID != pinned.Key.ID() {
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonSignatureInvalid, BuilderID: pinned.BuilderID, Detail: fmt.Sprintf("capsule comparison signer %q disagrees with pinned builder key %q", cb.SignerID, pinned.Key.ID())})
			}
		}
		if cb.SignerEd25519SHA256 != "" && cb.SignerEd25519SHA256 != speculum.Ed25519Fingerprint(pinned.Key.Signing) {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonSignatureInvalid, BuilderID: pinned.BuilderID, Detail: "capsule comparison signer_ed25519_sha256 disagrees with pinned builder key"})
		}
		if _, dup := seenBuilder[pinned.BuilderID]; dup {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInputMismatch, BuilderID: pinned.BuilderID, Detail: fmt.Sprintf("duplicate capsule comparison entry for builder %q", pinned.BuilderID)})
		}
		seenBuilder[pinned.BuilderID] = struct{}{}

		effOp, opErr := reconcileExplicitID("operator_id", pinned.OperatorID, cb.OperatorID)
		if opErr != nil {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInsufficientIndependence, BuilderID: pinned.BuilderID, Detail: opErr.Error()})
		}
		effHost, hostErr := reconcileExplicitID("host_id", pinned.HostID, cb.HostID)
		if hostErr != nil {
			return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInsufficientIndependence, BuilderID: pinned.BuilderID, Detail: hostErr.Error()})
		}
		if qpPin, hasQP := qpByID[pinned.BuilderID]; hasQP {
			if effOp, opErr = reconcileExplicitID("operator_id", effOp, qpPin.OperatorID); opErr != nil {
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInsufficientIndependence, BuilderID: pinned.BuilderID, Detail: opErr.Error()})
			}
			if effHost, hostErr = reconcileExplicitID("host_id", effHost, qpPin.HostID); hostErr != nil {
				return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonInsufficientIndependence, BuilderID: pinned.BuilderID, Detail: hostErr.Error()})
			}
		}

		builderRevoked := cb.Revoked || revokedByID[pinned.BuilderID]
		be := BuilderEvaluation{
			BuilderID:       pinned.BuilderID,
			Role:            firstNonEmptyStr(pinned.Role, cb.Role, "witness"),
			SignerID:        pinned.Key.ID(),
			OperatorID:      effOp,
			HostID:          effHost,
			IsolationDomain: pinned.IsolationDomain,
			Submitted:       true,
			Verified:        cb.Verified && !builderRevoked && !cb.Expired,
			Revoked:         builderRevoked,
			Expired:         cb.Expired,
		}
		out.Builders = append(out.Builders, be)

		if !be.Verified {
			continue
		}
		verifiedCount++
		out.AgreeingBuilders = append(out.AgreeingBuilders, pinned.BuilderID)
		ids[pinned.Key.ID()] = struct{}{}
		if effOp != "" {
			ops[effOp] = struct{}{}
		} else {
			missingOp++
		}
		if effHost != "" {
			hosts[effHost] = struct{}{}
		} else {
			missingHost++
		}
	}

	out.DistinctIdentities = len(ids)
	out.DistinctOperators = len(ops)
	out.DistinctHosts = len(hosts)
	out.ValidCount = verifiedCount
	out.AgreeingCount = verifiedCount

	if revokedCount > 0 && verifiedCount < out.K {
		return finalize(VerdictRevoked, PolicyIssue{Code: ReasonRevoked, Detail: fmt.Sprintf("revocations dropped verified capsule builders to %d, need %d", verifiedCount, out.K)})
	}
	if verifiedCount < out.K {
		return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonQuorumNotMet, Detail: fmt.Sprintf("capsule has %d verified pinned builders, need %d", verifiedCount, out.K)})
	}
	reqIDs := 1
	if spec.Independence.DistinctIdentities || out.K >= 2 {
		reqIDs = out.K
	}
	if len(ids) < reqIDs {
		return finalize(VerdictUnverifiable, PolicyIssue{Code: ReasonSameIdentity, Detail: fmt.Sprintf("capsule builders have %d distinct identities, need %d", len(ids), reqIDs)})
	}
	if reqOps := spec.Independence.EffectiveMinOperators(out.K); reqOps > 0 {
		if missingOp > 0 || len(ops) < reqOps {
			code := ReasonInsufficientIndependence
			if missingOp == 0 && len(ops) < verifiedCount {
				code = ReasonSameOperator
			}
			return finalize(VerdictUnverifiable, PolicyIssue{Code: code, Detail: fmt.Sprintf("capsule has %d distinct operator_id(s) (missing=%d), need %d", len(ops), missingOp, reqOps)})
		}
	}
	if reqHosts := spec.Independence.EffectiveMinHosts(out.K); reqHosts > 0 {
		if missingHost > 0 || len(hosts) < reqHosts {
			code := ReasonInsufficientIndependence
			if missingHost == 0 && len(hosts) < verifiedCount {
				code = ReasonSameHost
			}
			return finalize(VerdictUnverifiable, PolicyIssue{Code: code, Detail: fmt.Sprintf("capsule has %d distinct host_id(s) (missing=%d), need %d", len(hosts), missingHost, reqHosts)})
		}
	}
	return finalize(VerdictReproduced)
}

func checkSpecBuildersRevoked(spec ReproductionSpec, activeRevs []RevocationRecord, artifactSHA, recipeDigest, capsuleSHA string) (string, bool) {
	if len(activeRevs) == 0 {
		return "", false
	}
	if isGlobalTargetRevoked(activeRevs, recipeDigest, capsuleSHA) || isTargetRevoked(activeRevs, artifactSHA, recipeDigest, capsuleSHA, nex.Public{}) {
		return "verified revocation invalidated capsule target, artifact, or recipe", true
	}
	revokedCount := 0
	ownerRevoked := false
	for _, b := range spec.Builders {
		if isTargetRevoked(activeRevs, artifactSHA, recipeDigest, capsuleSHA, b.Key) {
			revokedCount++
			if firstNonEmptyStr(b.Role, "witness") == "owner" {
				ownerRevoked = true
			}
		}
	}
	if ownerRevoked || (revokedCount > 0 && spec.Quorum.N-revokedCount < spec.Quorum.K) {
		return "verified revocation invalidated pinned owner or dropped builder capacity below quorum k", true
	}
	return "", false
}

func applyAction(out *CapsulePolicyEvaluation, onDisagreement string) {
	if out.Verdict == VerdictReproduced {
		out.Action = ActionAllow
		out.Allowed = true
		return
	}
	out.Allowed = false
	switch out.Verdict {
	case VerdictUnverifiable, VerdictExpired, VerdictRevoked:
		out.Action = ActionFail
		return
	}
	switch onDisagreement {
	case DisagreementEscalate:
		out.Action = ActionEscalate
		out.EscalationRequired = true
	case DisagreementRecord:
		out.Action = ActionRecord
		out.Recorded = true
	default:
		out.Action = ActionFail
	}
}

func reconcileExplicitID(field, pinned, signed string) (string, error) {
	if pinned != "" && signed != "" && pinned != signed {
		return "", fmt.Errorf("signed receipt %s %q disagrees with pinned %q", field, signed, pinned)
	}
	if signed != "" {
		return signed, nil
	}
	return pinned, nil
}

func builderEquivalenceKey(method string, vr VerifiedCapsuleReceipt) (string, error) {
	switch method {
	case MethodByte:
		if speculum.ValidateSHA256(vr.ArtifactSHA256) != nil {
			return "", errors.New("byte verification requires valid artifact_sha256 in signed receipt")
		}
		if vr.MethodDigest != "" && vr.MethodDigest != vr.ArtifactSHA256 {
			return "", errors.New("byte method_digest disagrees with artifact_sha256")
		}
		return vr.ArtifactSHA256, nil
	case MethodNumerical:
		if len(vr.NumericMetrics) > 0 {
			raw, err := json.Marshal(vr.NumericMetrics)
			if err != nil {
				return "", err
			}
			return "num:" + digestBytes(raw), nil
		}
		if speculum.ValidateSHA256(vr.MethodDigest) != nil {
			return "", errors.New("numerical verification requires numeric_metrics or valid method_digest")
		}
		return vr.MethodDigest, nil
	case MethodStatistical:
		if len(vr.StatMetrics) > 0 {
			raw, err := json.Marshal(vr.StatMetrics)
			if err != nil {
				return "", err
			}
			return "stat:" + digestBytes(raw), nil
		}
		if speculum.ValidateSHA256(vr.MethodDigest) != nil {
			return "", errors.New("statistical verification requires stat_metrics or valid method_digest")
		}
		return vr.MethodDigest, nil
	default:
		if speculum.ValidateSHA256(vr.MethodDigest) != nil {
			return "", fmt.Errorf("%s verification requires valid method_digest", method)
		}
		return vr.MethodDigest, nil
	}
}

type numericalTolSpec struct {
	MaxAbsError float64 `json:"max_abs_error"`
	MaxRelError float64 `json:"max_rel_error"`
}

type statisticalTolSpec struct {
	MinSamples          int     `json:"min_samples"`
	MaxDelta            float64 `json:"max_delta"`
	IndeterminateMargin float64 `json:"indeterminate_margin"`
}

func parseMethodTolerances(raw json.RawMessage) (*numericalTolSpec, *statisticalTolSpec, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil, nil
	}
	var wrap struct {
		Numerical   *numericalTolSpec   `json:"numerical"`
		Statistical *statisticalTolSpec `json:"statistical"`
	}
	if err := json.Unmarshal(raw, &wrap); err != nil {
		return nil, nil, err
	}
	if wrap.Numerical != nil {
		if wrap.Numerical.MaxAbsError < 0 || wrap.Numerical.MaxRelError < 0 ||
			math.IsNaN(wrap.Numerical.MaxAbsError) || math.IsNaN(wrap.Numerical.MaxRelError) ||
			math.IsInf(wrap.Numerical.MaxAbsError, 0) || math.IsInf(wrap.Numerical.MaxRelError, 0) {
			return nil, nil, errors.New("invalid numerical tolerances")
		}
	}
	if wrap.Statistical != nil {
		if wrap.Statistical.MinSamples < 0 || wrap.Statistical.MaxDelta < 0 || wrap.Statistical.IndeterminateMargin < 0 ||
			math.IsNaN(wrap.Statistical.MaxDelta) || math.IsNaN(wrap.Statistical.IndeterminateMargin) ||
			math.IsInf(wrap.Statistical.MaxDelta, 0) || math.IsInf(wrap.Statistical.IndeterminateMargin, 0) {
			return nil, nil, errors.New("invalid statistical tolerances")
		}
	}
	return wrap.Numerical, wrap.Statistical, nil
}

func buildersEquivalent(method string, a, b VerifiedCapsuleReceipt, numTol *numericalTolSpec, statTol *statisticalTolSpec) (equivalent, indeterminate bool, err error) {
	switch method {
	case MethodNumerical:
		if len(a.NumericMetrics) > 0 || len(b.NumericMetrics) > 0 {
			if len(a.NumericMetrics) != len(b.NumericMetrics) {
				return false, false, nil
			}
			tolAbs, tolRel := 0.0, 0.0
			if numTol != nil {
				tolAbs, tolRel = numTol.MaxAbsError, numTol.MaxRelError
			}
			mapB := make(map[string]float64, len(b.NumericMetrics))
			for _, m := range b.NumericMetrics {
				if _, dup := mapB[m.Name]; dup {
					return false, false, fmt.Errorf("duplicate numeric metric %q", m.Name)
				}
				mapB[m.Name] = m.Value
			}
			seenA := make(map[string]struct{}, len(a.NumericMetrics))
			for _, ma := range a.NumericMetrics {
				if _, dup := seenA[ma.Name]; dup {
					return false, false, fmt.Errorf("duplicate numeric metric %q", ma.Name)
				}
				seenA[ma.Name] = struct{}{}
				vb, ok := mapB[ma.Name]
				if !ok {
					return false, false, nil
				}
				if math.IsNaN(ma.Value) || math.IsInf(ma.Value, 0) || math.IsNaN(vb) || math.IsInf(vb, 0) {
					return false, false, fmt.Errorf("non-finite numeric metric %q", ma.Name)
				}
				if ma.Value == vb {
					continue
				}
				diff := math.Abs(ma.Value - vb)
				scale := math.Max(math.Abs(ma.Value), math.Abs(vb))
				bound := tolAbs + tolRel*scale
				if math.IsNaN(diff) || math.IsInf(diff, 0) || math.IsNaN(bound) || math.IsInf(bound, 0) || diff > bound {
					return false, false, nil
				}
			}
			return true, false, nil
		}
	case MethodStatistical:
		if len(a.StatMetrics) > 0 || len(b.StatMetrics) > 0 {
			if len(a.StatMetrics) != len(b.StatMetrics) {
				return false, false, nil
			}
			maxDelta, margin := 0.0, 0.0
			if statTol != nil {
				maxDelta, margin = statTol.MaxDelta, statTol.IndeterminateMargin
			}
			mapB := make(map[string]float64, len(b.StatMetrics))
			for _, m := range b.StatMetrics {
				if _, dup := mapB[m.Name]; dup {
					return false, false, fmt.Errorf("duplicate statistical metric %q", m.Name)
				}
				mapB[m.Name] = m.Value
			}
			seenA := make(map[string]struct{}, len(a.StatMetrics))
			sawIndet := false
			for _, ma := range a.StatMetrics {
				if _, dup := seenA[ma.Name]; dup {
					return false, false, fmt.Errorf("duplicate statistical metric %q", ma.Name)
				}
				seenA[ma.Name] = struct{}{}
				vb, ok := mapB[ma.Name]
				if !ok {
					return false, false, nil
				}
				if math.IsNaN(ma.Value) || math.IsInf(ma.Value, 0) || math.IsNaN(vb) || math.IsInf(vb, 0) {
					return false, false, fmt.Errorf("non-finite statistical metric %q", ma.Name)
				}
				if ma.Value == vb {
					continue
				}
				diff := math.Abs(ma.Value - vb)
				limit := maxDelta + margin
				if math.IsNaN(diff) || math.IsInf(diff, 0) || math.IsNaN(limit) || math.IsInf(limit, 0) || diff > limit {
					return false, false, nil
				}
				if diff > maxDelta {
					sawIndet = true
				}
			}
			if sawIndet {
				return false, true, nil
			}
			return true, false, nil
		}
	}
	ka, err := builderEquivalenceKey(method, a)
	if err != nil {
		return false, false, err
	}
	kb, err := builderEquivalenceKey(method, b)
	if err != nil {
		return false, false, err
	}
	return ka == kb, false, nil
}

// enumerateMaximalCliques runs deterministic pivoted Bron-Kerbosch over sorted
// vertex indices initialP and symmetric irreflexive adjacency matrix adj.
func enumerateMaximalCliques(initialP []int, adj [][]bool, maxCliques int) ([][]int, error) {
	if len(initialP) == 0 {
		return nil, nil
	}
	var cliques [][]int
	var limitErr error

	var bk func(r, p, x []int)
	bk = func(r, p, x []int) {
		if limitErr != nil {
			return
		}
		if len(p) == 0 && len(x) == 0 {
			if len(r) > 0 {
				if len(cliques) >= maxCliques {
					limitErr = fmt.Errorf("maximal clique count exceeds bound %d", maxCliques)
					return
				}
				cp := make([]int, len(r))
				copy(cp, r)
				cliques = append(cliques, cp)
			}
			return
		}
		pivot := -1
		bestDeg := -1
		for _, u := range p {
			deg := countNeighborsInSet(u, p, adj)
			if deg > bestDeg {
				bestDeg = deg
				pivot = u
			}
		}
		for _, u := range x {
			deg := countNeighborsInSet(u, p, adj)
			if deg > bestDeg {
				bestDeg = deg
				pivot = u
			}
		}
		cand := make([]int, 0, len(p))
		for _, v := range p {
			if pivot < 0 || !adj[pivot][v] {
				cand = append(cand, v)
			}
		}
		curP := append([]int(nil), p...)
		curX := append([]int(nil), x...)
		for _, v := range cand {
			if limitErr != nil {
				return
			}
			nextR := make([]int, len(r)+1)
			copy(nextR, r)
			nextR[len(r)] = v
			nextP := intersectNeighbors(curP, v, adj)
			nextX := intersectNeighbors(curX, v, adj)
			bk(nextR, nextP, nextX)
			curP = removeSortedVertex(curP, v)
			curX = insertSortedVertex(curX, v)
		}
	}

	bk(nil, initialP, nil)
	if limitErr != nil {
		return nil, limitErr
	}
	return cliques, nil
}

func countNeighborsInSet(u int, set []int, adj [][]bool) int {
	cnt := 0
	row := adj[u]
	for _, v := range set {
		if row[v] {
			cnt++
		}
	}
	return cnt
}

func intersectNeighbors(set []int, v int, adj [][]bool) []int {
	row := adj[v]
	out := make([]int, 0, len(set))
	for _, u := range set {
		if row[u] {
			out = append(out, u)
		}
	}
	return out
}

func removeSortedVertex(set []int, target int) []int {
	out := make([]int, 0, len(set))
	for _, v := range set {
		if v != target {
			out = append(out, v)
		}
	}
	return out
}

func insertSortedVertex(set []int, target int) []int {
	idx, found := slices.BinarySearch(set, target)
	if found {
		return set
	}
	out := make([]int, len(set)+1)
	copy(out[:idx], set[:idx])
	out[idx] = target
	copy(out[idx+1:], set[idx:])
	return out
}

func isTargetRevoked(revs []RevocationRecord, artifactSHA, recipeDigest, capsuleSHA string, key nex.Public) bool {
	var keyID, edFP string
	if len(key.Signing) > 0 && len(key.Encryption) > 0 {
		keyID = key.ID()
		edFP = speculum.Ed25519Fingerprint(key.Signing)
	}
	for _, r := range revs {
		v := r.Payload.TargetValue
		switch r.Payload.TargetKind {
		case "signer_id":
			if keyID != "" && v == keyID {
				return true
			}
		case "ed25519_sha256":
			if edFP != "" && v == edFP {
				return true
			}
		case "artifact_sha256":
			if artifactSHA != "" && v == artifactSHA {
				return true
			}
		case "recipe_digest":
			if recipeDigest != "" && v == recipeDigest {
				return true
			}
		case "capsule_sha256":
			if capsuleSHA != "" && v == capsuleSHA {
				return true
			}
		}
	}
	return false
}

func isGlobalTargetRevoked(revs []RevocationRecord, recipeDigest, capsuleSHA string) bool {
	for _, r := range revs {
		switch r.Payload.TargetKind {
		case "recipe_digest":
			if recipeDigest != "" && r.Payload.TargetValue == recipeDigest {
				return true
			}
		case "capsule_sha256":
			if capsuleSHA != "" && r.Payload.TargetValue == capsuleSHA {
				return true
			}
		}
	}
	return false
}
