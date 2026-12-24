package htmlexport

import (
	"sort"
	"strings"
	"time"
)

// ExtractReproductionsFromReport inspects a validated agent-report/v1 report and
// returns zero or more normalized ReproductionRecord entries when the report
// carries Speculum, Testis quorum, Nectere receipt, or capsule evidence.
func ExtractReproductionsFromReport(rep IngestedReport, resultMap map[string]any, now time.Time) []ReproductionRecord {
	if len(resultMap) == 0 {
		return nil
	}
	proj := strings.ToLower(strings.TrimSpace(rep.Report.Project))
	base := ReproductionRecord{
		Source:     rep.Provenance.Source,
		Project:    rep.Report.Project,
		IngestedAt: rep.Provenance.IngestedAt,
		Summary:    rep.Report.Summary,
		InputIndex: rep.Provenance.InputIndex,
	}

	// 1. speculum demo embeds both reproduced_case and mismatch_case comparison reports.
	var demoRecords []ReproductionRecord
	for _, key := range []string{"reproduced_case", "mismatch_case"} {
		if sub, ok := asMap(resultMap[key]); ok {
			if rec, ok := extractFromObject(sub, base, now); ok {
				if rec.Summary == "" {
					rec.Summary = rep.Report.Summary
				}
				demoRecords = append(demoRecords, rec)
			}
		}
	}
	if len(demoRecords) > 0 {
		return demoRecords
	}

	// 2. Direct extraction from resultMap (explicit schema or recognized Speculum/Testis/Nectere structure).
	if rec, ok := extractFromObject(resultMap, base, now); ok {
		return []ReproductionRecord{rec}
	}

	// 3. Common wrapper keys used by CLI commands and ecosystem reports.
	for _, key := range []string{"quorum_report", "comparison", "comparison_report", "capsule", "manifest", "receipt", "reproduction", "report"} {
		if sub, ok := asMap(resultMap[key]); ok {
			if rec, ok := extractFromObject(sub, base, now); ok {
				enrichFromWrapper(resultMap, &rec)
				finalizeReproductionRecord(&rec, now)
				return []ReproductionRecord{rec}
			}
		}
	}

	// 4. Legacy speculum agent-report/v1 format (e.g. fixtures/03-speculum-error.json).
	if proj == "speculum" {
		if rec, ok := extractLegacySpeculum(resultMap, base, rep.Report.Status, now); ok {
			return []ReproductionRecord{rec}
		}
	}
	return nil
}

// extractFromObject parses a known Speculum/Testis/Nectere JSON object into a ReproductionRecord.
func extractFromObject(m map[string]any, base ReproductionRecord, now time.Time) (ReproductionRecord, bool) {
	if len(m) == 0 {
		return ReproductionRecord{}, false
	}
	schema := strings.TrimSpace(asString(m["schema"]))
	proj := strings.ToLower(strings.TrimSpace(base.Project))

	switch schema {
	case SchemaSpeculumComparison:
		rec := parseComparisonMap(m, base)
		finalizeReproductionRecord(&rec, now)
		return rec, true
	case SchemaSpeculumQuorum:
		rec := parseQuorumMap(m, base)
		finalizeReproductionRecord(&rec, now)
		return rec, true
	case SchemaSpeculumCapsule:
		rec := parseCapsuleManifestMap(m, base)
		finalizeReproductionRecord(&rec, now)
		return rec, true
	case SchemaNectereReceipt:
		rec := parseNectereReceiptMap(m, base)
		finalizeReproductionRecord(&rec, now)
		return rec, true
	case SchemaTestisQuorumResult:
		rec := parseTestisQuorumMap(m, base)
		finalizeReproductionRecord(&rec, now)
		return rec, true
	case SchemaSpeculumAttestEnv:
		rec, ok := parseAttestationEnvelopeMap(m, base)
		if ok {
			finalizeReproductionRecord(&rec, now)
			return rec, true
		}
	case SchemaSpeculumExecResult:
		rec, ok := parseExecutionResultMap(m, base)
		if ok {
			finalizeReproductionRecord(&rec, now)
			return rec, true
		}
	}

	// Capsule inspect/verify/disclose CLI result object containing nested "manifest".
	if manifestMap, ok := asMap(m["manifest"]); ok {
		if strings.TrimSpace(asString(manifestMap["schema"])) == SchemaSpeculumCapsule ||
			(asString(manifestMap["capsule_id"]) != "" && asString(manifestMap["tree_sha256"]) != "") {
			rec := parseCapsuleManifestMap(manifestMap, base)
			enrichFromWrapper(m, &rec)
			finalizeReproductionRecord(&rec, now)
			return rec, true
		}
	}

	// Speculum SingleVerificationReport: {verified: bool, attestation: {...}, file_check?, issues?}
	if _, hasVerified := asBool(m["verified"]); hasVerified {
		if attMap, ok := asMap(m["attestation"]); ok {
			rec := parseSingleVerifyMap(m, attMap, base)
			finalizeReproductionRecord(&rec, now)
			return rec, true
		}
	}

	// Testis QuorumResult or schemaless comparison/quorum payload with valid verdict.
	if v := normalizeVerdict(asString(m["verdict"])); v != "" {
		_, hasK := asInt(m["k"])
		_, hasN := asInt(m["n"])
		if asString(m["request_id"]) != "" && hasK && hasN {
			rec := parseTestisQuorumMap(m, base)
			finalizeReproductionRecord(&rec, now)
			return rec, true
		}
		if hasK && hasN && (m["builders"] != nil || m["distinct_operators"] != nil || proj == "speculum" || proj == "testis" || proj == "nectere") {
			rec := parseQuorumMap(m, base)
			finalizeReproductionRecord(&rec, now)
			return rec, true
		}
		if m["attestation_a"] != nil || m["attestation_b"] != nil {
			rec := parseComparisonMap(m, base)
			finalizeReproductionRecord(&rec, now)
			return rec, true
		}
		if proj == "speculum" || proj == "testis" || proj == "vestigium" || proj == "nectere" || asString(m["capsule_sha256"]) != "" || asString(m["capsule_id"]) != "" {
			rec := parseGenericVerdictMap(m, base)
			finalizeReproductionRecord(&rec, now)
			return rec, true
		}
	}

	return ReproductionRecord{}, false
}

func parseComparisonMap(m map[string]any, base ReproductionRecord) ReproductionRecord {
	rec := base
	rec.ReportKind = SchemaSpeculumComparison
	if rec.Project == "" {
		rec.Project = "speculum"
	}
	if v := normalizeVerdict(asString(m["verdict"])); v != "" {
		rec.Verdict = v
	}
	rec.Method = firstNonEmpty(asString(m["method"]), "byte")
	rec.MethodPolicySHA256 = asString(m["method_policy_sha256"])
	rec.SourceRevision = firstNonEmpty(asString(m["source_revision"]), asString(m["expected_source_revision"]))
	rec.RecipeDigest = firstNonEmpty(asString(m["recipe_digest"]), asString(m["expected_recipe_digest"]))
	rec.TimestampUTC = firstNonEmpty(asString(m["evaluated_at_utc"]), asString(m["timestamp_utc"]))
	rec.CapsuleSHA256 = asString(m["capsule_sha256"])
	if s := asString(m["summary"]); s != "" {
		rec.Summary = s
	}

	signers := make(map[string]struct{})
	ops := make(map[string]struct{})
	hosts := make(map[string]struct{})

	attA, _ := asMap(m["attestation_a"])
	attB, _ := asMap(m["attestation_b"])
	for idx, att := range []map[string]any{attA, attB} {
		if att == nil {
			continue
		}
		if rec.ArtifactName == "" {
			rec.ArtifactName = asString(att["artifact_name"])
		}
		sha := asString(att["artifact_sha256"])
		if idx == 0 && sha != "" {
			rec.ArtifactSHA256 = sha
		} else if sha != "" {
			if rec.ArtifactSHA256 == "" {
				rec.ArtifactSHA256 = sha
			} else if sha != rec.ArtifactSHA256 && rec.SecondarySHA256 == "" {
				rec.SecondarySHA256 = sha
			}
		}
		if rec.SourceRevision == "" {
			rec.SourceRevision = asString(att["source_revision"])
		}
		if rec.RecipeDigest == "" {
			rec.RecipeDigest = asString(att["recipe_digest"])
		}
		if rec.Method == "byte" {
			if am := asString(att["method"]); am != "" {
				rec.Method = am
			}
		}
		if rec.MethodPolicySHA256 == "" {
			rec.MethodPolicySHA256 = asString(att["method_policy_sha256"])
		}
		if rec.TimestampUTC == "" {
			rec.TimestampUTC = asString(att["timestamp_utc"])
		}
		if rec.ExpiresAtUTC == "" {
			rec.ExpiresAtUTC = asString(att["expires_at_utc"])
		}
		if sid := asString(att["signer_id"]); sid != "" {
			signers[sid] = struct{}{}
		}
		if op := asString(att["operator_id"]); op != "" {
			ops[op] = struct{}{}
		}
		if host := asString(att["host_id"]); host != "" {
			hosts[host] = struct{}{}
		}
		extractEnvFromAttestation(att, &rec)
	}

	if mismatch, ok := asMap(m["signed_mismatch"]); ok {
		if rec.ArtifactName == "" {
			rec.ArtifactName = asString(mismatch["artifact_name"])
		}
		if a := asString(mismatch["artifact_sha256_a"]); a != "" && rec.ArtifactSHA256 == "" {
			rec.ArtifactSHA256 = a
		}
		if b := asString(mismatch["artifact_sha256_b"]); b != "" && rec.SecondarySHA256 == "" {
			rec.SecondarySHA256 = b
		}
		if sa := asString(mismatch["signer_a"]); sa != "" {
			signers[sa] = struct{}{}
		}
		if sb := asString(mismatch["signer_b"]); sb != "" {
			signers[sb] = struct{}{}
		}
		if rec.SourceRevision == "" {
			rec.SourceRevision = asString(mismatch["source_revision"])
		}
		if rec.RecipeDigest == "" {
			rec.RecipeDigest = asString(mismatch["recipe_digest"])
		}
	}

	rec.Signers = sortedKeys(signers)
	if len(ops) > 0 {
		rec.DistinctOperators = len(ops)
	}
	if len(hosts) > 0 {
		rec.DistinctHosts = len(hosts)
	}
	if ds, ok := asBool(m["distinct_signers"]); ok && ds {
		if len(rec.Signers) >= 2 {
			rec.DistinctSigners = len(rec.Signers)
		} else {
			rec.DistinctSigners = 2
		}
	} else {
		rec.DistinctSigners = len(rec.Signers)
	}
	if dops, ok := asInt(m["distinct_operators"]); ok && dops > rec.DistinctOperators {
		rec.DistinctOperators = dops
	}
	if dhosts, ok := asInt(m["distinct_hosts"]); ok && dhosts > rec.DistinctHosts {
		rec.DistinctHosts = dhosts
	}
	extractEnvFromObject(m, &rec)
	rec.ReasonCodes = mergeStrings(rec.ReasonCodes, extractIssueCodes(m["issues"]))
	return rec
}

func parseQuorumMap(m map[string]any, base ReproductionRecord) ReproductionRecord {
	rec := base
	rec.ReportKind = SchemaSpeculumQuorum
	if rec.Project == "" {
		rec.Project = "speculum"
	}
	if v := normalizeVerdict(asString(m["verdict"])); v != "" {
		rec.Verdict = v
	}
	if s := asString(m["summary"]); s != "" {
		rec.Summary = s
	}
	rec.Method = firstNonEmpty(asString(m["method"]), "byte")
	rec.MethodPolicySHA256 = asString(m["method_policy_sha256"])
	if k, ok := asInt(m["k"]); ok {
		rec.QuorumK = k
	}
	if n, ok := asInt(m["n"]); ok {
		rec.QuorumN = n
	}
	if vc, ok := asInt(m["valid_count"]); ok {
		rec.ValidCount = vc
	}
	if ac, ok := asInt(m["agreeing_count"]); ok {
		rec.AgreeingCount = ac
	}
	if dops, ok := asInt(m["distinct_operators"]); ok {
		rec.DistinctOperators = dops
	}
	if dhosts, ok := asInt(m["distinct_hosts"]); ok {
		rec.DistinctHosts = dhosts
	}
	if mops, ok := asInt(m["min_distinct_operators"]); ok {
		rec.MinDistinctOperators = mops
	}
	if mhosts, ok := asInt(m["min_distinct_hosts"]); ok {
		rec.MinDistinctHosts = mhosts
	}
	rec.SourceRevision = asString(m["source_revision"])
	rec.RecipeDigest = asString(m["recipe_digest"])
	rec.ArtifactName = firstNonEmpty(asString(m["artifact_name"]), asString(m["artifact"]))
	rec.ArtifactSHA256 = firstNonEmpty(asString(m["agreed_artifact_sha256"]), asString(m["artifact_sha256"]))
	rec.CapsuleSHA256 = asString(m["capsule_sha256"])
	rec.TimestampUTC = firstNonEmpty(asString(m["evaluated_at_utc"]), asString(m["timestamp_utc"]))
	rec.ExpiresAtUTC = asString(m["expires_at_utc"])

	signers := make(map[string]struct{})
	ops := make(map[string]struct{})
	hosts := make(map[string]struct{})
	if builders, ok := m["builders"].([]any); ok {
		for _, item := range builders {
			bm, ok := asMap(item)
			if !ok {
				continue
			}
			if op := asString(bm["operator_id"]); op != "" {
				ops[op] = struct{}{}
			}
			if host := asString(bm["host_id"]); host != "" {
				hosts[host] = struct{}{}
			}
			if iso := asString(bm["isolation_domain"]); iso != "" && rec.EnvironmentSummary == "" {
				rec.EnvironmentSummary = "isolation=" + iso
			}
			att, _ := asMap(bm["attestation"])
			if att != nil {
				if rec.ArtifactName == "" {
					rec.ArtifactName = asString(att["artifact_name"])
				}
				sha := asString(att["artifact_sha256"])
				if sha != "" {
					if rec.ArtifactSHA256 == "" {
						rec.ArtifactSHA256 = sha
					} else if sha != rec.ArtifactSHA256 && rec.SecondarySHA256 == "" {
						rec.SecondarySHA256 = sha
					}
				}
				if sid := asString(att["signer_id"]); sid != "" {
					signers[sid] = struct{}{}
				}
				if rec.SourceRevision == "" {
					rec.SourceRevision = asString(att["source_revision"])
				}
				if rec.RecipeDigest == "" {
					rec.RecipeDigest = asString(att["recipe_digest"])
				}
				if rec.TimestampUTC == "" {
					rec.TimestampUTC = asString(att["timestamp_utc"])
				}
				extractEnvFromAttestation(att, &rec)
			} else if bid := asString(bm["builder_id"]); bid != "" {
				signers[bid] = struct{}{}
			}
			rec.ReasonCodes = mergeStrings(rec.ReasonCodes, extractIssueCodes(bm["issues"]))
		}
	}
	rec.Signers = sortedKeys(signers)
	rec.DistinctSigners = len(rec.Signers)
	if rec.DistinctOperators == 0 && len(ops) > 0 {
		rec.DistinctOperators = len(ops)
	}
	if rec.DistinctHosts == 0 && len(hosts) > 0 {
		rec.DistinctHosts = len(hosts)
	}
	extractEnvFromObject(m, &rec)
	rec.ReasonCodes = mergeStrings(rec.ReasonCodes, extractIssueCodes(m["issues"]))
	return rec
}

func parseCapsuleManifestMap(m map[string]any, base ReproductionRecord) ReproductionRecord {
	rec := base
	rec.ReportKind = SchemaSpeculumCapsule
	if rec.Project == "" {
		rec.Project = "speculum"
	}
	rec.CapsuleID = asString(m["capsule_id"])
	rec.ParentCapsuleSHA256 = asString(m["parent_capsule_sha256"])
	rec.TimestampUTC = firstNonEmpty(asString(m["created_at_utc"]), asString(m["timestamp_utc"]))
	rec.ExpiresAtUTC = asString(m["expires_at_utc"])
	rec.DisclosureMode = strings.ToLower(strings.TrimSpace(asString(m["disclosure_mode"])))
	rec.SourceRevision = asString(m["source_revision"])
	rec.RecipeDigest = asString(m["recipe_digest"])
	rec.Method = firstNonEmpty(asString(m["method"]), "byte")
	rec.MethodPolicySHA256 = asString(m["method_policy_sha256"])
	rec.TreeSHA256 = asString(m["tree_sha256"])
	rec.ArtifactName = firstNonEmpty(asString(m["artifact_name"]), asString(m["artifact"]))
	rec.ArtifactSHA256 = asString(m["artifact_sha256"])
	if v := normalizeVerdict(asString(m["verdict"])); v != "" {
		rec.Verdict = v
	}

	if entries, ok := m["entries"].([]any); ok {
		rec.EntryCount = len(entries)
		for _, item := range entries {
			em, ok := asMap(item)
			if !ok {
				continue
			}
			p := asString(em["path"])
			if b, ok := asBool(em["redacted"]); ok && b {
				rec.RedactedCount++
			}
			if b, ok := asBool(em["encrypted"]); ok && b {
				rec.EncryptedCount++
			}
			if strings.HasPrefix(p, "artifacts/") {
				if rec.ArtifactName == "" {
					rec.ArtifactName = strings.TrimPrefix(p, "artifacts/")
				}
				if rec.ArtifactSHA256 == "" {
					rec.ArtifactSHA256 = asString(em["sha256"])
				}
			}
		}
	}
	extractEnvFromObject(m, &rec)
	return rec
}

func parseTestisQuorumMap(m map[string]any, base ReproductionRecord) ReproductionRecord {
	rec := base
	rec.ReportKind = SchemaTestisQuorumResult
	if rec.Project == "" {
		rec.Project = "testis"
	}
	if v := normalizeVerdict(asString(m["verdict"])); v != "" {
		rec.Verdict = v
	}
	rec.Method = firstNonEmpty(asString(m["method"]), "byte")
	rec.MethodPolicySHA256 = asString(m["method_policy_sha256"])
	if k, ok := asInt(m["k"]); ok {
		rec.QuorumK = k
	}
	if n, ok := asInt(m["n"]); ok {
		rec.QuorumN = n
	}
	if vc, ok := asInt(m["valid_count"]); ok {
		rec.ValidCount = vc
	}
	if ac, ok := asInt(m["agreeing_count"]); ok {
		rec.AgreeingCount = ac
	}
	if dops, ok := asInt(m["distinct_operators"]); ok {
		rec.DistinctOperators = dops
	}
	if dhosts, ok := asInt(m["distinct_hosts"]); ok {
		rec.DistinctHosts = dhosts
	}
	rec.ArtifactName = firstNonEmpty(asString(m["artifact_name"]), asString(m["request_id"]))
	rec.ArtifactSHA256 = firstNonEmpty(asString(m["agreed_artifact_sha256"]), asString(m["owner_sha256"]))
	if ownerSHA := asString(m["owner_sha256"]); ownerSHA != "" && rec.ArtifactSHA256 != "" && ownerSHA != rec.ArtifactSHA256 {
		rec.SecondarySHA256 = ownerSHA
	}
	rec.SourceRevision = asString(m["source_revision"])
	rec.RecipeDigest = asString(m["recipe_digest"])
	rec.CapsuleSHA256 = asString(m["capsule_sha256"])
	rec.TimestampUTC = firstNonEmpty(asString(m["evaluated_at_utc"]), asString(m["timestamp_utc"]))
	signers := make(map[string]struct{})
	for _, field := range []string{"agreeing_builders", "disagreeing_builders"} {
		for _, s := range asStringSlice(m[field]) {
			signers[s] = struct{}{}
		}
	}
	rec.Signers = sortedKeys(signers)
	rec.DistinctSigners = len(rec.Signers)
	rec.ReasonCodes = mergeStrings(rec.ReasonCodes, extractIssueCodes(m["issues"]))
	extractEnvFromObject(m, &rec)
	return rec
}

func parseNectereReceiptMap(m map[string]any, base ReproductionRecord) ReproductionRecord {
	rec := base
	rec.ReportKind = SchemaNectereReceipt
	if rec.Project == "" {
		rec.Project = "nectere"
	}
	if v := normalizeVerdict(asString(m["verdict"])); v != "" {
		rec.Verdict = v
	}
	rec.Method = firstNonEmpty(asString(m["method"]), "byte")
	rec.MethodPolicySHA256 = asString(m["method_policy_sha256"])
	rec.CapsuleSHA256 = asString(m["capsule_sha256"])
	rec.ArtifactName = firstNonEmpty(asString(m["artifact_name"]), asString(m["target"]), asString(m["task_name"]))
	rec.ArtifactSHA256 = firstNonEmpty(asString(m["agreed_artifact_sha256"]), asString(m["artifact_sha256"]), asString(m["digest"]))
	rec.SourceRevision = asString(m["source_revision"])
	rec.RecipeDigest = asString(m["recipe_digest"])
	rec.TimestampUTC = firstNonEmpty(asString(m["evaluated_at_utc"]), asString(m["timestamp_utc"]), asString(m["created_at_utc"]))
	if dops, ok := asInt(m["distinct_operators"]); ok {
		rec.DistinctOperators = dops
	}
	if dhosts, ok := asInt(m["distinct_hosts"]); ok {
		rec.DistinctHosts = dhosts
	}
	if ac, ok := asInt(m["agreeing_count"]); ok {
		rec.AgreeingCount = ac
	}
	if pol, ok := asMap(m["policy"]); ok {
		if rec.Method == "byte" && asString(pol["method"]) != "" {
			rec.Method = asString(pol["method"])
		}
		if rec.MethodPolicySHA256 == "" {
			rec.MethodPolicySHA256 = asString(pol["method_policy_sha256"])
		}
		if q, ok := asMap(pol["quorum"]); ok {
			applyQuorumPolicyMap(q, &rec)
		}
	}
	if res, ok := asMap(m["result"]); ok {
		enrichFromWrapper(res, &rec)
	}
	if inner, ok := asMap(m["quorum_report"]); ok {
		sub := parseQuorumMap(inner, rec)
		mergeRecordMissing(&rec, sub)
	} else if inner, ok := asMap(m["comparison"]); ok {
		sub := parseComparisonMap(inner, rec)
		mergeRecordMissing(&rec, sub)
	}
	extractEnvFromObject(m, &rec)
	rec.ReasonCodes = mergeStrings(rec.ReasonCodes, extractIssueCodes(m["issues"]))
	return rec
}

func parseSingleVerifyMap(m map[string]any, att map[string]any, base ReproductionRecord) ReproductionRecord {
	rec := base
	rec.ReportKind = "speculum/verify"
	if rec.Project == "" {
		rec.Project = "speculum"
	}
	verified, _ := asBool(m["verified"])
	rec.ReasonCodes = mergeStrings(rec.ReasonCodes, extractIssueCodes(m["issues"]))
	if v := normalizeVerdict(asString(m["verdict"])); v != "" {
		rec.Verdict = v
	} else if verified {
		rec.Verdict = VerdictReproduced
	} else {
		rec.Verdict = inferVerdictFromReasons(rec.ReasonCodes, VerdictUnverifiable)
	}
	rec.ArtifactName = asString(att["artifact_name"])
	rec.ArtifactSHA256 = asString(att["artifact_sha256"])
	rec.SourceRevision = asString(att["source_revision"])
	rec.RecipeDigest = asString(att["recipe_digest"])
	rec.Method = firstNonEmpty(asString(att["method"]), asString(m["method"]), "byte")
	rec.MethodPolicySHA256 = firstNonEmpty(asString(att["method_policy_sha256"]), asString(m["method_policy_sha256"]))
	rec.TimestampUTC = asString(att["timestamp_utc"])
	rec.ExpiresAtUTC = asString(att["expires_at_utc"])
	if sid := asString(att["signer_id"]); sid != "" {
		rec.Signers = []string{sid}
		rec.DistinctSigners = 1
	}
	if asString(att["operator_id"]) != "" {
		rec.DistinctOperators = 1
	}
	if asString(att["host_id"]) != "" {
		rec.DistinctHosts = 1
	}
	extractEnvFromAttestation(att, &rec)
	return rec
}

func parseAttestationEnvelopeMap(m map[string]any, base ReproductionRecord) (ReproductionRecord, bool) {
	payload, ok := asMap(m["payload"])
	if !ok {
		return ReproductionRecord{}, false
	}
	rec := base
	rec.ReportKind = SchemaSpeculumAttestEnv
	if rec.Project == "" {
		rec.Project = "speculum"
	}
	rec.Verdict = firstNonEmpty(normalizeVerdict(asString(m["verdict"])), VerdictInconclusive)
	rec.ArtifactName = asString(payload["artifact_name"])
	rec.ArtifactSHA256 = asString(payload["artifact_sha256"])
	rec.SourceRevision = asString(payload["source_revision"])
	rec.RecipeDigest = asString(payload["recipe_digest"])
	rec.Method = firstNonEmpty(asString(payload["method"]), "byte")
	rec.MethodPolicySHA256 = asString(payload["method_policy_sha256"])
	rec.TimestampUTC = asString(payload["timestamp_utc"])
	rec.ExpiresAtUTC = asString(payload["expires_at_utc"])
	if sid := asString(payload["signer_id"]); sid != "" {
		rec.Signers = []string{sid}
		rec.DistinctSigners = 1
	}
	extractEnvFromAttestation(payload, &rec)
	return rec, true
}

func parseExecutionResultMap(m map[string]any, base ReproductionRecord) (ReproductionRecord, bool) {
	rec := base
	rec.ReportKind = SchemaSpeculumExecResult
	if rec.Project == "" {
		rec.Project = "speculum"
	}
	if att, ok := asMap(m["attestation"]); ok {
		if _, ok := asMap(att["payload"]); ok {
			sub, _ := parseAttestationEnvelopeMap(att, rec)
			rec = sub
		} else {
			rec.ArtifactName = asString(att["artifact_name"])
			rec.ArtifactSHA256 = asString(att["artifact_sha256"])
			rec.SourceRevision = asString(att["source_revision"])
			rec.RecipeDigest = asString(att["recipe_digest"])
		}
	}
	if rec.Verdict == "" {
		rec.Verdict = firstNonEmpty(normalizeVerdict(asString(m["verdict"])), VerdictInconclusive)
	}
	if rec.TimestampUTC == "" {
		rec.TimestampUTC = asString(m["completed_at_utc"])
	}
	extractEnvFromObject(m, &rec)
	return rec, rec.ArtifactName != "" || rec.ArtifactSHA256 != ""
}

func parseGenericVerdictMap(m map[string]any, base ReproductionRecord) ReproductionRecord {
	rec := base
	rec.ReportKind = firstNonEmpty(asString(m["schema"]), "speculum/report")
	rec.Verdict = normalizeVerdict(asString(m["verdict"]))
	rec.ArtifactName = firstNonEmpty(asString(m["artifact_name"]), asString(m["artifact"]), asString(m["target"]), asString(m["capsule_id"]))
	rec.ArtifactSHA256 = firstNonEmpty(asString(m["agreed_artifact_sha256"]), asString(m["artifact_sha256"]), asString(m["expected_sha256"]))
	rec.SecondarySHA256 = asString(m["observed_sha256"])
	if rec.SecondarySHA256 == rec.ArtifactSHA256 {
		rec.SecondarySHA256 = ""
	}
	rec.SourceRevision = asString(m["source_revision"])
	rec.RecipeDigest = asString(m["recipe_digest"])
	rec.Method = firstNonEmpty(asString(m["method"]), asString(m["verification_method"]), "byte")
	rec.MethodPolicySHA256 = asString(m["method_policy_sha256"])
	rec.CapsuleSHA256 = asString(m["capsule_sha256"])
	rec.CapsuleID = asString(m["capsule_id"])
	rec.DisclosureMode = strings.ToLower(strings.TrimSpace(asString(m["disclosure_mode"])))
	rec.TimestampUTC = firstNonEmpty(asString(m["evaluated_at_utc"]), asString(m["timestamp_utc"]), asString(m["created_at_utc"]))
	rec.ExpiresAtUTC = asString(m["expires_at_utc"])
	if k, ok := asInt(m["k"]); ok {
		rec.QuorumK = k
	}
	if n, ok := asInt(m["n"]); ok {
		rec.QuorumN = n
	}
	if vc, ok := asInt(m["valid_count"]); ok {
		rec.ValidCount = vc
	}
	if ac, ok := asInt(m["agreeing_count"]); ok {
		rec.AgreeingCount = ac
	}
	if dops, ok := asInt(m["distinct_operators"]); ok {
		rec.DistinctOperators = dops
	}
	if dhosts, ok := asInt(m["distinct_hosts"]); ok {
		rec.DistinctHosts = dhosts
	}
	if signers := asStringSlice(m["signers"]); len(signers) > 0 {
		rec.Signers = uniqueSorted(signers)
		rec.DistinctSigners = len(rec.Signers)
	}
	extractEnvFromObject(m, &rec)
	rec.ReasonCodes = mergeStrings(rec.ReasonCodes, extractIssueCodes(m["issues"]))
	return rec
}

func extractLegacySpeculum(m map[string]any, base ReproductionRecord, status Status, now time.Time) (ReproductionRecord, bool) {
	artifact := firstNonEmpty(asString(m["artifact"]), asString(m["artifact_name"]))
	exp := asString(m["expected_sha256"])
	obs := asString(m["observed_sha256"])
	reproBool, hasRepro := asBool(m["reproducible"])
	if artifact == "" && exp == "" && obs == "" && !hasRepro {
		return ReproductionRecord{}, false
	}
	rec := base
	rec.ReportKind = "speculum/legacy"
	rec.ArtifactName = artifact
	rec.ArtifactSHA256 = firstNonEmpty(exp, obs)
	if exp != "" && obs != "" && exp != obs {
		rec.SecondarySHA256 = obs
	}
	rec.Method = firstNonEmpty(asString(m["method"]), "byte")
	rec.SourceRevision = asString(m["source_revision"])
	rec.RecipeDigest = asString(m["recipe_digest"])
	rec.TimestampUTC = asString(m["timestamp_utc"])
	switch {
	case hasRepro && reproBool:
		rec.Verdict = VerdictReproduced
	case exp != "" && obs != "" && exp != obs:
		rec.Verdict = VerdictSignedMismatch
	case hasRepro && !reproBool:
		rec.Verdict = VerdictSignedMismatch
	case status == StatusOK:
		rec.Verdict = VerdictReproduced
	case status == StatusAttention:
		rec.Verdict = VerdictSignedMismatch
	default:
		rec.Verdict = VerdictUnverifiable
	}
	extractEnvFromObject(m, &rec)
	finalizeReproductionRecord(&rec, now)
	return rec, true
}

func enrichFromWrapper(wrapper map[string]any, rec *ReproductionRecord) {
	if cs := asString(wrapper["capsule_sha256"]); cs != "" && rec.CapsuleSHA256 == "" {
		rec.CapsuleSHA256 = cs
	}
	if dm := strings.ToLower(strings.TrimSpace(asString(wrapper["disclosure_mode"]))); dm != "" && rec.DisclosureMode == "" {
		rec.DisclosureMode = dm
	}
	if rc, ok := asInt(wrapper["redacted_count"]); ok && rc > rec.RedactedCount {
		rec.RedactedCount = rc
	}
	if ec, ok := asInt(wrapper["encrypted_count"]); ok && ec > rec.EncryptedCount {
		rec.EncryptedCount = ec
	}
	if red, ok := asMap(wrapper["redactions"]); ok {
		if pm := asString(red["mode"]); pm != "" && rec.DisclosurePolicyMode == "" {
			rec.DisclosurePolicyMode = pm
		}
		if entries, ok := red["entries"].([]any); ok {
			var rCount, eCount int
			for _, item := range entries {
				em, ok := asMap(item)
				if !ok {
					continue
				}
				switch strings.ToLower(strings.TrimSpace(asString(em["mode"]))) {
				case "redacted":
					rCount++
				case "encrypted":
					eCount++
				}
			}
			if rCount > rec.RedactedCount {
				rec.RedactedCount = rCount
			}
			if eCount > rec.EncryptedCount {
				rec.EncryptedCount = eCount
			}
		}
	}
	if seal, ok := asMap(wrapper["seal"]); ok {
		if v, ok := asBool(seal["verified"]); ok && v {
			rec.SealVerified = true
		}
		if sid := asString(seal["signer_id"]); sid != "" && rec.SealSignerID == "" {
			rec.SealSignerID = sid
		}
	}
	if sv, ok := asBool(wrapper["seal_verified"]); ok && sv {
		rec.SealVerified = true
	}
	if sid := asString(wrapper["seal_signer_id"]); sid != "" && rec.SealSignerID == "" {
		rec.SealSignerID = sid
	}
	if verified, ok := asBool(wrapper["verified"]); ok && !verified && rec.Verdict == VerdictReproduced {
		rec.Verdict = inferVerdictFromReasons(extractIssueCodes(wrapper["issues"]), VerdictUnverifiable)
	}
	if k, ok := asInt(wrapper["k"]); ok && rec.QuorumK == 0 {
		rec.QuorumK = k
	}
	if n, ok := asInt(wrapper["n"]); ok && rec.QuorumN == 0 {
		rec.QuorumN = n
	}
	if ac, ok := asInt(wrapper["agreeing_count"]); ok && rec.AgreeingCount == 0 {
		rec.AgreeingCount = ac
	}
	if vc, ok := asInt(wrapper["valid_count"]); ok && rec.ValidCount == 0 {
		rec.ValidCount = vc
	}
	if dops, ok := asInt(wrapper["distinct_operators"]); ok && rec.DistinctOperators == 0 {
		rec.DistinctOperators = dops
	}
	if dhosts, ok := asInt(wrapper["distinct_hosts"]); ok && rec.DistinctHosts == 0 {
		rec.DistinctHosts = dhosts
	}
	for _, key := range []string{"quorum_report", "comparison", "report"} {
		if sub, ok := asMap(wrapper[key]); ok {
			schema := asString(sub["schema"])
			switch {
			case schema == SchemaSpeculumQuorum || sub["builders"] != nil:
				parsed := parseQuorumMap(sub, ReproductionRecord{})
				mergeRecordMissing(rec, parsed)
			case schema == SchemaSpeculumComparison || sub["attestation_a"] != nil:
				parsed := parseComparisonMap(sub, ReproductionRecord{})
				mergeRecordMissing(rec, parsed)
			}
		}
	}
	if qpol, ok := asMap(wrapper["quorum_policy"]); ok {
		applyQuorumPolicyMap(qpol, rec)
	}
	if mpol, ok := asMap(wrapper["method_policy"]); ok {
		applyMethodPolicyMap(mpol, rec)
	}
	extractEnvFromObject(wrapper, rec)
	rec.ReasonCodes = mergeStrings(rec.ReasonCodes, extractIssueCodes(wrapper["issues"]))
}

func applyQuorumPolicyMap(q map[string]any, rec *ReproductionRecord) {
	if k, ok := asInt(q["k"]); ok && rec.QuorumK == 0 {
		rec.QuorumK = k
	}
	if n, ok := asInt(q["n"]); ok && rec.QuorumN == 0 {
		rec.QuorumN = n
	}
	if mops, ok := asInt(q["min_distinct_operators"]); ok && rec.MinDistinctOperators == 0 {
		rec.MinDistinctOperators = mops
	}
	if mhosts, ok := asInt(q["min_distinct_hosts"]); ok && rec.MinDistinctHosts == 0 {
		rec.MinDistinctHosts = mhosts
	}
}

func applyMethodPolicyMap(mp map[string]any, rec *ReproductionRecord) {
	if m := asString(mp["method"]); m != "" && (rec.Method == "" || rec.Method == "byte") {
		rec.Method = m
	}
	if env, ok := asMap(mp["environment"]); ok {
		extractEnvMap(env, rec)
	}
}

func mergeRecordMissing(dst *ReproductionRecord, src ReproductionRecord) {
	if dst.ArtifactName == "" {
		dst.ArtifactName = src.ArtifactName
	}
	if dst.ArtifactSHA256 == "" {
		dst.ArtifactSHA256 = src.ArtifactSHA256
	}
	if dst.SecondarySHA256 == "" && src.SecondarySHA256 != "" && src.SecondarySHA256 != dst.ArtifactSHA256 {
		dst.SecondarySHA256 = src.SecondarySHA256
	}
	if dst.SourceRevision == "" {
		dst.SourceRevision = src.SourceRevision
	}
	if dst.RecipeDigest == "" {
		dst.RecipeDigest = src.RecipeDigest
	}
	if dst.Method == "" || (dst.Method == "byte" && src.Method != "" && src.Method != "byte") {
		dst.Method = src.Method
	}
	if dst.MethodPolicySHA256 == "" {
		dst.MethodPolicySHA256 = src.MethodPolicySHA256
	}
	if dst.QuorumK == 0 {
		dst.QuorumK = src.QuorumK
	}
	if dst.QuorumN == 0 {
		dst.QuorumN = src.QuorumN
	}
	if dst.ValidCount == 0 {
		dst.ValidCount = src.ValidCount
	}
	if dst.AgreeingCount == 0 {
		dst.AgreeingCount = src.AgreeingCount
	}
	if dst.DistinctOperators == 0 {
		dst.DistinctOperators = src.DistinctOperators
	}
	if dst.DistinctHosts == 0 {
		dst.DistinctHosts = src.DistinctHosts
	}
	if dst.MinDistinctOperators == 0 {
		dst.MinDistinctOperators = src.MinDistinctOperators
	}
	if dst.MinDistinctHosts == 0 {
		dst.MinDistinctHosts = src.MinDistinctHosts
	}
	if dst.DistinctSigners == 0 {
		dst.DistinctSigners = src.DistinctSigners
	}
	if dst.TimestampUTC == "" {
		dst.TimestampUTC = src.TimestampUTC
	}
	if dst.ExpiresAtUTC == "" {
		dst.ExpiresAtUTC = src.ExpiresAtUTC
	}
	if dst.EnvironmentDigest == "" {
		dst.EnvironmentDigest = src.EnvironmentDigest
	}
	if dst.EnvironmentSummary == "" || strings.HasPrefix(dst.EnvironmentSummary, "isolation=") {
		if src.EnvironmentSummary != "" {
			dst.EnvironmentSummary = src.EnvironmentSummary
		}
	}
	if dst.Summary == "" {
		dst.Summary = src.Summary
	}
	dst.Signers = uniqueSorted(append(dst.Signers, src.Signers...))
	if len(dst.Signers) > dst.DistinctSigners {
		dst.DistinctSigners = len(dst.Signers)
	}
	dst.ReasonCodes = mergeStrings(dst.ReasonCodes, src.ReasonCodes)
}

func finalizeReproductionRecord(rec *ReproductionRecord, now time.Time) {
	if !IsValidReproductionVerdict(rec.Verdict) {
		rec.Verdict = VerdictUnverifiable
	}
	// Fail closed on expired timestamp when not already revoked.
	if rec.ExpiresAtUTC != "" && !now.IsZero() && rec.Verdict != VerdictRevoked {
		if exp, ok := parseRFC3339Time(rec.ExpiresAtUTC); ok && !now.UTC().Before(exp.UTC()) {
			if rec.Verdict != VerdictExpired {
				rec.Verdict = VerdictExpired
			}
			rec.ReasonCodes = mergeStrings(rec.ReasonCodes, []string{"expired"})
		}
	}
	if rec.SealSignerID != "" {
		rec.Signers = uniqueSorted(append(rec.Signers, rec.SealSignerID))
	} else if len(rec.Signers) > 0 {
		rec.Signers = uniqueSorted(rec.Signers)
	}
	if len(rec.Signers) > rec.DistinctSigners {
		rec.DistinctSigners = len(rec.Signers)
	}
	rec.ReasonCodes = uniqueSorted(rec.ReasonCodes)
	rec.IndependenceStatus = computeIndependenceStatus(*rec)
	rec.SearchIndex = buildReproductionSearchIndex(*rec)
}

func computeIndependenceStatus(r ReproductionRecord) string {
	hasSameOp := containsString(r.ReasonCodes, "same_operator")
	hasSameHost := containsString(r.ReasonCodes, "same_host")
	hasInsuff := containsString(r.ReasonCodes, "insufficient_independence")
	if hasSameOp && hasSameHost {
		return IndependenceInsufficient
	}
	if hasSameOp {
		return IndependenceSameOperator
	}
	if hasSameHost {
		return IndependenceSameHost
	}
	if hasInsuff {
		return IndependenceInsufficient
	}

	if r.QuorumK >= 2 {
		minOps := r.MinDistinctOperators
		if minOps <= 0 {
			minOps = 2
		}
		minHosts := r.MinDistinctHosts
		if minHosts <= 0 {
			minHosts = 2
		}
		if r.DistinctOperators >= minOps && r.DistinctHosts >= minHosts {
			return IndependenceIndependent
		}
		if r.DistinctOperators > 0 || r.DistinctHosts > 0 {
			if r.Verdict == VerdictUnavailable && r.ValidCount > 0 && r.ValidCount < r.QuorumK {
				return ""
			}
			opFail := r.DistinctOperators < minOps
			hostFail := r.DistinctHosts < minHosts
			switch {
			case opFail && hostFail:
				return IndependenceInsufficient
			case opFail:
				return IndependenceSameOperator
			case hostFail:
				return IndependenceSameHost
			}
		}
		return ""
	}
	if r.QuorumK == 1 {
		return IndependenceSingleBuilder
	}

	if r.DistinctOperators >= 2 && r.DistinctHosts >= 2 {
		return IndependenceIndependent
	}
	if r.DistinctSigners >= 2 {
		if r.DistinctOperators == 1 && r.DistinctHosts == 1 {
			return IndependenceInsufficient
		}
		if r.DistinctOperators == 1 {
			return IndependenceSameOperator
		}
		if r.DistinctHosts == 1 {
			return IndependenceSameHost
		}
		return IndependenceDistinctKeysOnly
	}
	if r.DistinctSigners == 1 || len(r.Signers) == 1 {
		return IndependenceSingleBuilder
	}
	return ""
}

func buildReproductionSearchIndex(r ReproductionRecord) string {
	parts := []string{
		r.DisplayTarget(),
		r.ArtifactName,
		r.ArtifactSHA256,
		r.SecondarySHA256,
		r.SourceRevision,
		r.RecipeDigest,
		r.Method,
		r.Verdict,
		r.VerdictLabel(),
		r.Project,
		r.Source,
		r.CapsuleID,
		r.CapsuleSHA256,
		r.DisclosureMode,
		r.IndependenceStatus,
		r.IndependenceBadge(),
		r.EnvironmentSummary,
		r.EnvironmentDigest,
		r.Summary,
		strings.Join(r.Signers, " "),
		strings.Join(r.ReasonCodes, " "),
	}
	var b strings.Builder
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(strings.ToLower(p))
		if b.Len() >= maxSearchIndexRunes {
			break
		}
	}
	return truncateRunes(b.String(), maxSearchIndexRunes)
}

func extractEnvFromAttestation(att map[string]any, rec *ReproductionRecord) {
	if iso := asString(att["isolation_domain"]); iso != "" && rec.EnvironmentSummary == "" {
		rec.EnvironmentSummary = "isolation=" + iso
	}
	if me, ok := asMap(att["method_evidence"]); ok {
		if td := asString(me["toolchain_digest"]); td != "" && rec.EnvironmentDigest == "" {
			rec.EnvironmentDigest = td
		}
		if claims, ok := me["environment_claims"].([]any); ok && len(claims) > 0 {
			var parts []string
			for _, item := range claims {
				cm, ok := asMap(item)
				if !ok {
					continue
				}
				k := strings.TrimSpace(asString(cm["key"]))
				v := strings.TrimSpace(asString(cm["value"]))
				if k != "" && v != "" {
					parts = append(parts, k+"="+v)
				}
			}
			if len(parts) > 0 {
				sort.Strings(parts)
				rec.EnvironmentSummary = strings.Join(parts, " · ")
			}
		}
	}
}

func extractEnvFromObject(m map[string]any, rec *ReproductionRecord) {
	if ed := firstNonEmpty(asString(m["environment_digest"]), asString(m["toolchain_digest"])); ed != "" && rec.EnvironmentDigest == "" {
		rec.EnvironmentDigest = ed
	}
	if es := asString(m["environment_summary"]); es != "" && (rec.EnvironmentSummary == "" || strings.HasPrefix(rec.EnvironmentSummary, "isolation=")) {
		rec.EnvironmentSummary = es
	}
	if envMap, ok := asMap(m["environment"]); ok {
		extractEnvMap(envMap, rec)
	} else if envStr := asString(m["environment"]); envStr != "" && (rec.EnvironmentSummary == "" || strings.HasPrefix(rec.EnvironmentSummary, "isolation=")) {
		rec.EnvironmentSummary = envStr
	}
}

func extractEnvMap(env map[string]any, rec *ReproductionRecord) {
	if td := firstNonEmpty(asString(env["toolchain_digest"]), asString(env["compiler_digest"]), asString(env["sysroot_digest"]), asString(env["digest"])); td != "" && rec.EnvironmentDigest == "" {
		rec.EnvironmentDigest = td
	}
	var parts []string
	goos := firstNonEmpty(asString(env["goos"]), asString(env["os"]))
	goarch := firstNonEmpty(asString(env["goarch"]), asString(env["arch"]))
	if goos != "" && goarch != "" {
		parts = append(parts, goos+"/"+goarch)
	} else if goos != "" {
		parts = append(parts, "os="+goos)
	} else if goarch != "" {
		parts = append(parts, "arch="+goarch)
	}
	for _, k := range []string{"toolchain", "compiler", "go_version", "sysroot", "isolation_domain"} {
		if v := asString(env[k]); v != "" {
			parts = append(parts, k+"="+v)
		}
	}
	if len(parts) == 0 {
		keys := make([]string, 0, len(env))
		for k := range env {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if v := asString(env[k]); v != "" {
				parts = append(parts, k+"="+v)
			}
		}
	}
	if len(parts) > 0 && (rec.EnvironmentSummary == "" || strings.HasPrefix(rec.EnvironmentSummary, "isolation=")) {
		rec.EnvironmentSummary = strings.Join(parts, " · ")
	}
}

func extractIssueCodes(raw any) []string {
	items, ok := raw.([]any)
	if !ok || len(items) == 0 {
		return nil
	}
	var out []string
	for _, item := range items {
		switch typed := item.(type) {
		case string:
			if s := strings.TrimSpace(typed); s != "" {
				out = append(out, s)
			}
		case map[string]any:
			if code := strings.TrimSpace(asString(typed["code"])); code != "" {
				out = append(out, code)
			}
		}
	}
	return out
}

func inferVerdictFromReasons(reasons []string, fallback string) string {
	switch {
	case containsString(reasons, "revoked"):
		return VerdictRevoked
	case containsString(reasons, "expired"):
		return VerdictExpired
	case containsString(reasons, "stale"):
		return VerdictStale
	case containsString(reasons, "unavailable"):
		return VerdictUnavailable
	case containsString(reasons, "inconclusive"):
		return VerdictInconclusive
	case containsString(reasons, "artifact_digest_mismatch"), containsString(reasons, "signed_mismatch"):
		return VerdictSignedMismatch
	default:
		return fallback
	}
}

func asMap(v any) (map[string]any, bool) {
	m, ok := v.(map[string]any)
	return m, ok && m != nil
}

func asString(v any) string {
	s, _ := v.(string)
	return s
}

func asBool(v any) (bool, bool) {
	b, ok := v.(bool)
	return b, ok
}

func asInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		return int(n), true
	case interface{ Int64() (int64, error) }:
		iv, err := n.Int64()
		if err == nil {
			return int(iv), true
		}
	}
	return 0, false
}

func asStringSlice(v any) []string {
	arr, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(arr))
	for _, item := range arr {
		if s := strings.TrimSpace(asString(item)); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func uniqueSorted(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s != "" {
			set[s] = struct{}{}
		}
	}
	return sortedKeys(set)
}

func sortedKeys(set map[string]struct{}) []string {
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func mergeStrings(a, b []string) []string {
	if len(b) == 0 {
		return a
	}
	return uniqueSorted(append(a, b...))
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}
