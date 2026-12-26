package swarm

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func normalizePolicy(p string) string {
	return permissionPolicyResult(SwarmAuthorityPermissionPolicy(SwarmAuthorityPermissionPolicyInput{
		Requested: faritext.Keyword(p),
	}))
}

// Evaluator failure must never be interpreted as the wildcard permission.
func permissionPolicyResult(result SwarmAuthorityPermissionPolicyResult, err error) string {
	if err == nil {
		switch result.Policy {
		case schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyStrict, schema.PermissionPolicyYOLO:
			return result.Policy
		}
	}
	return schema.PermissionPolicyStrict
}

func normalizeMemberName(s string) string { return model.NormalizeMemberName(s) }

func sanitizeName(s string) string { return model.SanitizeName(s) }

func newSwarmID() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("swm-%s-%s", time.Now().UTC().Format("20060102-150405"), hex.EncodeToString(b[:]))
}

func truncateText(s string, maxLen int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	return strings.TrimSpace(utf8Prefix(s, maxLen))
}

func truncateWakeTaskText(s string, maxLen int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	if maxLen <= len(wakeTaskTextTruncatedSuffix) {
		return strings.TrimSpace(utf8Prefix(s, maxLen))
	}
	return strings.TrimSpace(utf8Prefix(s, maxLen-len(wakeTaskTextTruncatedSuffix))) + wakeTaskTextTruncatedSuffix
}

// formatWakeAcceptanceCriteria formats task acceptance criteria for wake prompts.
// When criteria exceeds maxLen, it persists the full untruncated text as a
// content-addressed artifact and returns a prefix ending with an actionable
// nex_artifact_read / structuredContent fetch pointer (N7).
func formatWakeAcceptanceCriteria(ls *liveSwarm, taskName, criteria string, maxLen int) string {
	if ls == nil {
		return formatWakeAcceptanceCriteriaWithStore(nil, "", taskName, criteria, maxLen)
	}
	return formatWakeAcceptanceCriteriaWithStore(ls.artifacts, ls.swarmID, taskName, criteria, maxLen)
}

func formatWakeAcceptanceCriteriaWithStore(arts *ArtifactStore, swarmID, taskName, criteria string, maxLen int) string {
	collapsed := strings.TrimSpace(strings.ReplaceAll(criteria, "\n", " "))
	if maxLen <= 0 || len(collapsed) <= maxLen {
		return collapsed
	}
	rawFull := strings.TrimSpace(criteria)
	digest := ""
	if arts != nil && swarmID != "" && rawFull != "" {
		if ref, err := arts.Put([]byte(rawFull), "text/markdown"); err == nil {
			digest = strings.TrimSpace(ref.Digest)
		}
	}
	var suffix string
	switch {
	case digest != "" && swarmID != "" && taskName != "":
		suffix = fmt.Sprintf("...[truncated; fetch full acceptance_criteria: nex_artifact_read(swarm_id=%q, digest=%q) or structuredContent.swarm.tasks[%q].acceptance_criteria]", swarmID, digest, taskName)
		if len(suffix) >= maxLen {
			suffix = fmt.Sprintf("...[truncated; nex_artifact_read(swarm_id=%q, digest=%q)]", swarmID, digest)
		}
	case digest != "" && swarmID != "":
		suffix = fmt.Sprintf("...[truncated; fetch full acceptance_criteria: nex_artifact_read(swarm_id=%q, digest=%q)]", swarmID, digest)
	case taskName != "":
		suffix = fmt.Sprintf("...[truncated; full acceptance_criteria in structuredContent.swarm.tasks[%q].acceptance_criteria via nex_swarm_status]", taskName)
	default:
		suffix = "...[truncated; full acceptance_criteria in structuredContent.swarm.tasks via nex_swarm_status]"
	}
	if maxLen <= len(suffix) {
		return strings.TrimSpace(utf8Prefix(suffix, maxLen))
	}
	return strings.TrimSpace(utf8Prefix(collapsed, maxLen-len(suffix))) + suffix
}

func formatCompactSiblingOwnedPaths(siblings []SiblingTaskScope) string {
	if len(siblings) == 0 {
		return ""
	}
	parts := make([]string, 0, min(len(siblings), 6))
	for _, s := range siblings {
		if len(s.OwnedPaths) == 0 {
			continue
		}
		pathList := strings.Join(s.OwnedPaths, ", ")
		if len(s.OwnedPaths) > 4 {
			pathList = strings.Join(s.OwnedPaths[:4], ", ") + fmt.Sprintf(" (+%d more)", len(s.OwnedPaths)-4)
		}
		parts = append(parts, fmt.Sprintf("%s[%s]: %s", s.TaskName, s.Status, pathList))
		if len(parts) >= 6 {
			break
		}
	}
	if len(parts) == 0 {
		return ""
	}
	if len(siblings) > len(parts) {
		parts = append(parts, fmt.Sprintf("(+%d more sibling tasks)", len(siblings)-len(parts)))
	}
	return truncateText(strings.Join(parts, "; "), 480)
}

type localWitnessDiffContext struct {
	CompactWake    string
	DiffStatBrief  string
	BundleDigest   string
	BundleSHA256   string
	SiblingSummary string
}

func (c localWitnessDiffContext) FormatWakeSuffix(swarmID string) string {
	var out strings.Builder
	if c.CompactWake != "" {
		out.WriteString(" | Diff Bundle: ")
		out.WriteString(c.CompactWake)
	}
	if c.DiffStatBrief != "" {
		out.WriteString(" | Diff Stat: ")
		out.WriteString(c.DiffStatBrief)
	}
	if c.BundleDigest != "" && swarmID != "" {
		fmt.Fprintf(&out, " | Fetch full diff bundle: `nex_artifact_read(swarm_id=%q, digest=%q)`", swarmID, c.BundleDigest)
	}
	if c.SiblingSummary != "" {
		out.WriteString(" | Sibling active owned_paths (in-scope elsewhere; do not treat as defects): ")
		out.WriteString(c.SiblingSummary)
	}
	return out.String()
}

func buildLocalWitnessDiffContext(
	ctx context.Context,
	arts *ArtifactStore,
	swarmID, wsRoot, baseRef, taskName string,
	readOnly bool,
	ownedPaths []string,
	siblings []SiblingTaskScope,
) localWitnessDiffContext {
	res := localWitnessDiffContext{
		SiblingSummary: formatCompactSiblingOwnedPaths(siblings),
	}
	if readOnly || strings.TrimSpace(wsRoot) == "" {
		return res
	}
	bundle, err := BuildReviewDiffBundle(ctx, ReviewDiffBundleRequest{
		WorkspaceRoot: wsRoot,
		BaseRef:       baseRef,
		OwnedPaths:    ownedPaths,
	})
	if err != nil || bundle == nil {
		return res
	}
	hasGitContent := bundle.DiffStat != "" || bundle.StatusShort != "" || bundle.Patch != "" || (bundle.BaseRef != "" && bundle.Unavailable == "")
	if !hasGitContent {
		return res
	}
	res.CompactWake = bundle.CompactWakeLine()
	res.BundleSHA256 = bundle.SHA256
	if bundle.DiffStat != "" {
		res.DiffStatBrief = truncateText(strings.ReplaceAll(strings.TrimSpace(bundle.DiffStat), "\n", "; "), 240)
	} else if bundle.StatusShort != "" {
		res.DiffStatBrief = truncateText(strings.ReplaceAll(strings.TrimSpace(bundle.StatusShort), "\n", "; "), 240)
	}
	if arts != nil {
		var fullDoc strings.Builder
		fullDoc.WriteString(bundle.FormatPromptSection())
		if len(siblings) > 0 || len(ownedPaths) > 0 {
			fullDoc.WriteByte('\n')
			fullDoc.WriteString(FormatTaskOwnedPathsContext(taskName, ownedPaths, siblings))
		}
		if ref, pErr := arts.Put([]byte(fullDoc.String()), "text/markdown"); pErr == nil {
			res.BundleDigest = ref.Digest
		}
	}
	return res
}

// buildLocalWitnessReviewSuffixLocked reads any precomputed read-only diff bundle metadata
// from the task's latest work_reported entry and merges live in-memory sibling active scopes
// without executing git subprocesses under ls.mu.
func buildLocalWitnessReviewSuffixLocked(ls *liveSwarm, t *TaskRecord) string {
	if ls == nil || !ls.aggregate.Hydrated() || t == nil {
		return ""
	}
	var lc localWitnessDiffContext
	lc.SiblingSummary = formatCompactSiblingOwnedPaths(CollectSiblingTaskScopesLocked(ls, t.Name))
	for i := len(ls.boardCache) - 1; i >= 0; i-- {
		e := ls.boardCache[i]
		if e.Action == "work_reported" && e.TaskName == t.Name && len(e.Meta) > 0 {
			lc.CompactWake = e.Meta["review_diff_wake"]
			lc.DiffStatBrief = e.Meta["review_diff_stat"]
			lc.BundleDigest = e.Meta["review_diff_bundle_digest"]
			lc.BundleSHA256 = e.Meta["review_diff_bundle_sha256"]
			if lc.CompactWake == "" && lc.BundleDigest == "" {
				if sum := e.Meta["scoped_diff_summary"]; sum != "" {
					lc.DiffStatBrief = sum
				}
			}
			break
		}
	}
	return lc.FormatWakeSuffix(ls.aggregate.SwarmID())
}

func utf8Prefix(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func shortStr(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}

// --- Explicit deep struct clones (replacing expensive JSON marshal/unmarshal round-trips) ---

func cloneWorktreeInfo(wt *worktree.Info) *worktree.Info {
	return model.CloneWorktreeInfo(wt)
}

func cloneBoardEntry(e BoardEntry) BoardEntry {
	return model.CloneBoardEntry(e)
}

func cloneMember(m *MemberRecord) *MemberRecord {
	return model.CloneMember(m)
}

func cloneTask(t *TaskRecord) *TaskRecord {
	return model.CloneTask(t)
}

func cloneAccordOutcome(o *model.AccordOutcome) *model.AccordOutcome {
	return model.CloneAccordOutcome(o)
}

func cloneAccord(a *AccordRecord) *AccordRecord {
	return model.CloneAccord(a)
}

func cloneDelegationGrant(g *DelegationGrant) *DelegationGrant {
	return model.CloneDelegationGrant(g)
}

func cloneSwarmLineage(l *SwarmLineage) *SwarmLineage {
	return model.CloneSwarmLineage(l)
}

func cloneTreeBudget(b *TreeBudget) *TreeBudget {
	return model.CloneTreeBudget(b)
}

func cloneSwarmSnapshot(st *SwarmSnapshot) *SwarmSnapshot {
	return model.CloneSwarmSnapshot(st)
}
