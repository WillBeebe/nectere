package swarm

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nectere/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
)

func normalizePolicy(p string) string {
	switch strings.ToLower(strings.TrimSpace(p)) {
	case schema.PermissionPolicyBoundedResearch:
		return schema.PermissionPolicyBoundedResearch
	case schema.PermissionPolicyStrict:
		return schema.PermissionPolicyStrict
	default:
		return schema.PermissionPolicyYOLO
	}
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
	return utf8Prefix(s, maxLen)
}

func truncateWakeTaskText(s string, maxLen int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	if maxLen <= len(wakeTaskTextTruncatedSuffix) {
		return utf8Prefix(s, maxLen)
	}
	return utf8Prefix(s, maxLen-len(wakeTaskTextTruncatedSuffix)) + wakeTaskTextTruncatedSuffix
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

func clonePendingReclaimSpec(pr *PendingReclaimSpec) *PendingReclaimSpec {
	return model.ClonePendingReclaimSpec(pr)
}

func cloneTask(t *TaskRecord) *TaskRecord {
	return model.CloneTask(t)
}

func cloneAccordOptionSpec(o AccordOptionSpec) AccordOptionSpec {
	return model.CloneAccordOptionSpec(o)
}

func cloneOptionTally(t nex.OptionTally) nex.OptionTally {
	return model.CloneOptionTally(t)
}

func cloneAccordOutcome(o *nex.AccordOutcome) *nex.AccordOutcome {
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

func cloneRecursionPolicy(r *RecursionPolicy) *RecursionPolicy {
	return model.CloneRecursionPolicy(r)
}

func cloneTreeBudget(b *TreeBudget) *TreeBudget {
	return model.CloneTreeBudget(b)
}

func cloneSwarmSnapshot(st *SwarmSnapshot) *SwarmSnapshot {
	return model.CloneSwarmSnapshot(st)
}
