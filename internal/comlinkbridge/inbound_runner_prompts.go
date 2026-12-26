package comlinkbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func buildInboundWorkerPrompt(op remoteOpMessage, effectivePolicy string) string {
	return buildInboundWorkerPromptWithWorktree(op, effectivePolicy, nil)
}

// buildInboundSeedNote renders the crisp gen+1 pre-seed note for a writable worktree that was
// unpacked at the prior deliverable g<prev>/out, steering the worker toward targeted
// incremental patches instead of a from-scratch rewrite. Returns "" for unseeded worktrees.
func buildInboundSeedNote(taskWT *remoteTaskWorktree) string {
	if taskWT == nil || taskWT.readOnly || taskWT.seedGen < 1 || strings.TrimSpace(taskWT.seedRef) == "" ||
		ValidateGitRefName(taskWT.seedRef) != nil || ValidateGitSHA(taskWT.baseSHA) != nil {
		return ""
	}
	shortSHA := shortSeedSHA(taskWT.baseSHA)
	var b strings.Builder
	b.WriteString("## Pre-Seeded Worktree (Apply Incremental Patches)\n")
	fmt.Fprintf(&b, "Your worktree is pre-seeded from g%d/out (%s): `HEAD` is the previous generation's deliverable commit (`%s`), so its edits are already checked out.\n",
		taskWT.seedGen, shortSHA, taskWT.seedRef)
	b.WriteString("- Apply targeted incremental patches on top of that work; do NOT rewrite the deliverable from scratch.\n")
	fmt.Fprintf(&b, "- Review what already exists with `git show --stat %s` and `git log --oneline -5` before editing.\n", shortSHA)
	b.WriteString("- The worktree is writable: edit files in place and `git commit` (or leave edits uncommitted); only your changes on top of the seed are synced back.\n\n")
	return b.String()
}

func buildInboundWorkerPromptWithWorktree(op remoteOpMessage, effectivePolicy string, taskWT *remoteTaskWorktree) string {
	var b strings.Builder
	member := normalizeMember(op.MemberName)
	fmt.Fprintf(&b, "You are remote Comlink worker @%s executing task %q (generation %d) for Nexum Swarm %s.\n\n",
		member, op.TaskName, op.Generation, op.SwarmID)
	if strings.TrimSpace(op.ReworkNotes) != "" {
		fmt.Fprintf(&b, "## Rework Notes (IMPORTANT — Address All Feedback)\n%s\n\n", strings.TrimSpace(op.ReworkNotes))
	}
	if note := buildInboundSeedNote(taskWT); note != "" {
		b.WriteString(note)
	}
	if strings.TrimSpace(op.Purpose) != "" {
		fmt.Fprintf(&b, "## Task Purpose\n%s\n\n", strings.TrimSpace(op.Purpose))
	}
	if strings.TrimSpace(op.AcceptanceCriteria) != "" {
		fmt.Fprintf(&b, "## Acceptance Criteria\n%s\n\n", strings.TrimSpace(op.AcceptanceCriteria))
	}
	if strings.TrimSpace(op.Brief) != "" {
		fmt.Fprintf(&b, "## Assignment Brief\n%s\n\n", strings.TrimSpace(op.Brief))
	}
	if len(op.Outputs) > 0 {
		fmt.Fprintf(&b, "## Declared Output Slots\n%s\n\n", strings.Join(op.Outputs, ", "))
	}
	if len(op.OwnedPaths) > 0 {
		fmt.Fprintf(&b, "## Owned Paths (Edit ONLY these paths)\n%s\n\n", strings.Join(op.OwnedPaths, ", "))
	}
	if len(op.ReadPaths) > 0 {
		fmt.Fprintf(&b, "## Read-Only Reference Paths\n%s\n\n", strings.Join(op.ReadPaths, ", "))
	}
	if op.ReadOnly {
		b.WriteString("## Mode\nThis task is READ-ONLY. Do NOT modify repository files.\n\n")
	}
	if taskWT != nil && (taskWT.goCacheDir != "" || taskWT.goWorkPath != "" || len(taskWT.mounts) > 0 || taskWT.readOnly) {
		b.WriteString("## Remote Build & Workspace Environment\n")
		if taskWT.readOnly && taskWT.path != "" {
			fmt.Fprintf(&b, "- Read-Only Checkout Path: `%s` (commit `%s`)\n", taskWT.path, taskWT.baseSHA)
		}
		if taskWT.goCacheDir != "" {
			fmt.Fprintf(&b, "- NECTERE_REMOTE_GOCACHE / GOCACHE: `%s` (sticky per-repo build cache; pass `GOCACHE=%s` on `go build` / `go test` commands)\n",
				taskWT.goCacheDir, taskWT.goCacheDir)
		}
		if taskWT.goWorkPath != "" {
			fmt.Fprintf(&b, "- GOWORK: `%s` (transient multi-repo `go.work`; pass `GOWORK=%s` and do NOT modify tracked `go.mod` / `go.sum`)\n",
				taskWT.goWorkPath, taskWT.goWorkPath)
		}
		for _, m := range taskWT.mounts {
			fmt.Fprintf(&b, "- Mounted Worktree `%s`: `%s`\n", m.RelMount, m.MountDir)
		}
		b.WriteByte('\n')
	}
	fmt.Fprintf(&b, "## Effective Permission Policy\n%s\n\n", effectivePolicy)
	b.WriteString(`## Remote Comlink Direct-Response Protocol (MANDATORY)
- You are running on a remote Comlink worker host without local enrollment in the parent swarm's MCP database.
- DO NOT call nex_work_report, nex_wait, nex_task_claim, nex_board_read, or any other nex_* swarm MCP tools except nex_fari when explicitly enabled below.
- Complete the task directly and return your final deliverable as your final message. The Comlink daemon automatically signs and transmits your OpWorkReport back to the parent swarm.
- You may respond either in plain markdown/text OR as a JSON object:
  {"summary": "<concise 1-2 sentence summary>", "outcome": "completed", "content": "<full deliverable>"}
  (Valid outcome values: "completed", "attempted", "failed_safely", "specification_defect_reported".)
`)
	return b.String()
}

func buildInboundReviewPrompt(op remoteOpMessage, effectivePolicy string, reviewWT *remoteTaskWorktree) string {
	var b strings.Builder
	member := normalizeMember(op.MemberName)
	fmt.Fprintf(&b, "You are independent read-only remote Comlink witness @%s reviewing task %q (generation %d, assignee @%s) for Nexum Swarm %s.\n\n",
		member, op.TaskName, op.Generation, normalizeMember(op.Assignee), op.SwarmID)
	if strings.TrimSpace(op.Purpose) != "" {
		fmt.Fprintf(&b, "## Task Purpose\n%s\n\n", strings.TrimSpace(op.Purpose))
	}
	if strings.TrimSpace(op.AcceptanceCriteria) != "" {
		fmt.Fprintf(&b, "## Acceptance Criteria\n%s\n\n", strings.TrimSpace(op.AcceptanceCriteria))
	}
	if strings.TrimSpace(op.Brief) != "" {
		fmt.Fprintf(&b, "## Verifier Brief\n%s\n\n", strings.TrimSpace(op.Brief))
	}
	if strings.TrimSpace(op.ReportSummary) != "" {
		fmt.Fprintf(&b, "## Worker Report Summary\n%s\n\n", strings.TrimSpace(op.ReportSummary))
	}
	if strings.TrimSpace(op.ArtifactDigest) != "" {
		fmt.Fprintf(&b, "## Artifact SHA-256 Digest\n%s\n\n", strings.TrimSpace(op.ArtifactDigest))
	}
	if len(op.OwnedPaths) > 0 {
		fmt.Fprintf(&b, "## Task Owned Paths\n%s\n\n", strings.Join(op.OwnedPaths, ", "))
	}
	if len(op.ReadPaths) > 0 {
		fmt.Fprintf(&b, "## Task Read Paths\n%s\n\n", strings.Join(op.ReadPaths, ", "))
	}
	if len(op.SiblingScopes) > 0 {
		b.WriteString(swarm.FormatTaskOwnedPathsContext(op.TaskName, op.OwnedPaths, op.SiblingScopes))
		b.WriteByte('\n')
	}
	fmt.Fprintf(&b, "## Effective Permission Policy\n%s (strictly read-only)\n\n", effectivePolicy)
	if reviewWT != nil {
		b.WriteString("## Deliverable Git Worktree (Read-Only Inspection)\n")
		b.WriteString("The worker's exact submitted git commit has been unpacked into an isolated read-only worktree for direct inspection:\n")
		if reviewWT.path != "" {
			fmt.Fprintf(&b, "- Worktree Path: `%s`\n", reviewWT.path)
		}
		if reviewWT.baseSHA != "" {
			fmt.Fprintf(&b, "- Submitted Commit SHA (`HEAD`): `%s`\n", reviewWT.baseSHA)
		}
		if op.CodeSync != nil && strings.TrimSpace(op.CodeSync.BaseSHA) != "" {
			fmt.Fprintf(&b, "- Base Commit SHA: `%s` (inspect changes with `git diff %s..HEAD` or `git show --stat HEAD`)\n",
				strings.TrimSpace(op.CodeSync.BaseSHA), strings.TrimSpace(op.CodeSync.BaseSHA))
		}
		if reviewWT.goCacheDir != "" {
			fmt.Fprintf(&b, "- GOCACHE: `%s`\n", reviewWT.goCacheDir)
		}
		if reviewWT.goWorkPath != "" {
			fmt.Fprintf(&b, "- GOWORK: `%s`\n", reviewWT.goWorkPath)
		}
		for _, m := range reviewWT.mounts {
			fmt.Fprintf(&b, "- Mounted Worktree `%s`: `%s`\n", m.RelMount, m.MountDir)
		}
		b.WriteString("- Inspect the files and git diff directly inside this worktree (read-only) to independently verify every acceptance criterion.\n\n")
		diffBundle := reviewWT.diffBundle
		if diffBundle == nil && strings.TrimSpace(reviewWT.path) != "" {
			if st, statErr := os.Stat(reviewWT.path); statErr == nil && st.IsDir() {
				bCtx, bCancel := context.WithTimeout(context.Background(), 3*time.Second)
				diffBundle = buildRemoteReviewDiffBundle(bCtx, op, reviewWT)
				bCancel()
			}
		}
		if diffBundle != nil {
			b.WriteString(diffBundle.FormatPromptSection())
			b.WriteByte('\n')
		}
	}
	b.WriteString("## Full Deliverable Content\n")
	if op.ArtifactPreview != "" {
		b.WriteString(op.ArtifactPreview)
		if !strings.HasSuffix(op.ArtifactPreview, "\n") {
			b.WriteByte('\n')
		}
	} else {
		b.WriteString("(empty artifact payload)\n")
	}
	fmt.Fprintf(&b, `
## Remote Comlink Witness Review Protocol (MANDATORY)
- You are strictly READ-ONLY. Never edit or create files.
- DO NOT call nex_witness_review, nex_wait, nex_board_read, or any other nex_* swarm MCP tools except nex_fari when explicitly enabled below. The Comlink daemon automatically transmits your signed OpWitnessReview back to the parent swarm.
- Respond ONLY with a valid JSON object containing an explicit boolean "dissent" and a concise evidence-backed "assessment":
  {"dissent": false, "assessment": "<evidence-backed verdict verifying every acceptance criterion or listing concrete blocking defects>"}
- Set "dissent": false ONLY when ALL acceptance criteria are verified; otherwise set "dissent": true. Any non-JSON reply or missing boolean "dissent" fails closed as dissent=true.
- Assessment budget (MANDATORY): keep "assessment" strictly <= %d bytes (~400 words max, concise evidence bullets only) so it fits inline cleanly alongside Nexum's %d-byte GradedReview cap (assessments > %d bytes trigger packet-stream overflow fallback).
`, DefaultReviewPromptBudgetBytes, DefaultReviewInlineMaxBytes, DefaultReviewInlineMaxBytes)
	return b.String()
}

func buildRemoteChildCoordinatorPrompt(
	childSwarmID, parentSwarmID, parentTaskName, title, goalPurpose, constraints, permPolicy string,
	grant swarm.DelegationGrant,
	seedEntries []swarm.BlackboardEntry,
) string {
	var b strings.Builder
	fmt.Fprintf(&b, "You are the coordinator of delegated remote child Nexum Swarm %q", childSwarmID)
	if strings.TrimSpace(title) != "" {
		fmt.Fprintf(&b, " (%s)", strings.TrimSpace(title))
	}
	fmt.Fprintf(&b, " for parent swarm %q", parentSwarmID)
	if strings.TrimSpace(parentTaskName) != "" {
		fmt.Fprintf(&b, " (parent task %q)", strings.TrimSpace(parentTaskName))
	}
	b.WriteString(".\n\n")

	fmt.Fprintf(&b, "## Goal\n%s\n\n", strings.TrimSpace(goalPurpose))

	if strings.TrimSpace(constraints) != "" {
		fmt.Fprintf(&b, "## Constraints\n%s\n\n", strings.TrimSpace(constraints))
	}
	if len(grant.PathEnvelope) > 0 {
		fmt.Fprintf(&b, "## Path Envelope (Edit ONLY within these paths)\n%s\n\n", strings.Join(grant.PathEnvelope, ", "))
	}
	if grant.RemoteMemberQuota > 0 || permPolicy != "" || grant.Depth > 0 {
		b.WriteString("## Delegation Policy\n")
		if permPolicy != "" {
			fmt.Fprintf(&b, "- Permission Policy: %s\n", permPolicy)
		}
		if grant.RemoteMemberQuota > 0 {
			fmt.Fprintf(&b, "- Remote Member Quota: %d\n", grant.RemoteMemberQuota)
		}
		if grant.Depth > 0 {
			fmt.Fprintf(&b, "- Nesting Depth: %d\n", grant.Depth)
		}
		b.WriteByte('\n')
	}
	if len(seedEntries) > 0 {
		fmt.Fprintf(&b, "## Seeded Blackboard Summary (%d entries)\n", len(seedEntries))
		const maxSeedSummary = 20
		for i, ent := range seedEntries {
			if i >= maxSeedSummary {
				fmt.Fprintf(&b, "- ... (+%d more entries; inspect via nex_blackboard_query)\n", len(seedEntries)-maxSeedSummary)
				break
			}
			line := fmt.Sprintf("- [%s/%s] %s",
				nonEmptyString(ent.Kind, "entry"),
				nonEmptyString(ent.Domain, "general"),
				truncateRunes(strings.TrimSpace(ent.Title), 120))
			if body := truncateRunes(strings.TrimSpace(ent.Body), 240); body != "" {
				line += ": " + body
			}
			b.WriteString(line + "\n")
		}
		b.WriteByte('\n')
	}
	fmt.Fprintf(&b, "## Execution & Completion Protocol (MANDATORY)\n"+
		"- Your delegated child swarm %q is already initialized and enrolled in the local Nectere MCP server.\n"+
		"- Plan and execute child tasks, workers, and independent verifiers using nex_* MCP tools (nex_task_create, nex_worker_spawn, nex_blackboard_query, nex_swarm_status, nex_wait).\n"+
		"- When all child tasks have settled and deliverables are verified, finish the child swarm via `nex_worker_manage(swarm_id=%q, action=\"finish\", status=\"completed\")` so the daemon automatically streams the signed RemoteChildProofArchive and reverse code sync back to the parent swarm.\n",
		childSwarmID, childSwarmID)
	return b.String()
}

var fencedJSONBlockRe = regexp.MustCompile("(?s)^```(?:json)?\\s*(\\{.*\\})\\s*```$")
var anyFencedBlockRe = regexp.MustCompile("(?s)```([a-zA-Z0-9_-]*)\\s*(.*?)\\s*```")

type workerReportEnvelope struct {
	Summary string `json:"summary"`
	Outcome string `json:"outcome"`
	Content string `json:"content"`
}

func parseWorkerOutcome(raw string) (nex.WorkOutcome, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return nex.WorkCompleted, true
	case string(nex.WorkCompleted):
		return nex.WorkCompleted, true
	case string(nex.WorkAttempted):
		return nex.WorkAttempted, true
	case string(nex.WorkFailedSafely):
		return nex.WorkFailedSafely, true
	case string(nex.WorkSpecDefect):
		return nex.WorkSpecDefect, true
	default:
		return "", false
	}
}

var workerSummaryFieldRe = regexp.MustCompile(`"summary"\s*:\s*("(?:[^"\\]|\\.)*")`)

// escapeControlCharsInJSONStrings escapes raw literal newlines, carriage returns, and tabs
// inside JSON string literals so multiline JSON envelopes emitted by smaller LLMs parse cleanly.
func escapeControlCharsInJSONStrings(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 32)
	inString := false
	escaped := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if !inString {
			if ch == '"' {
				inString = true
			}
			b.WriteByte(ch)
			continue
		}
		if escaped {
			escaped = false
			b.WriteByte(ch)
			continue
		}
		switch ch {
		case '\\':
			escaped = true
			b.WriteByte(ch)
		case '"':
			inString = false
			b.WriteByte(ch)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if ch < 0x20 {
				fmt.Fprintf(&b, `\u%04x`, ch)
			} else {
				b.WriteByte(ch)
			}
		}
	}
	return b.String()
}

func isStructuralNoiseLine(line string) bool {
	res, err := DecideStructuralNoiseLine(DecideStructuralNoiseLineInput{
		Line: fariPrefixASCII(line, 16),
	})
	return err == nil && res == "yes"
}

func cleanWorkerFallbackSummary(s string, maxRunes int) string {
	// If a broken/truncated JSON envelope still has an intact "summary": "..." field, recover it.
	if m := workerSummaryFieldRe.FindStringSubmatch(s); len(m) >= 2 {
		var recovered string
		if err := json.Unmarshal([]byte(m[1]), &recovered); err == nil {
			recovered = strings.TrimSpace(recovered)
			if recovered != "" {
				return truncateRunes(recovered, maxRunes)
			}
		}
	}
	for _, rawLine := range strings.Split(s, "\n") {
		l := strings.TrimSpace(rawLine)
		if isStructuralNoiseLine(l) {
			continue
		}
		return truncateRunes(l, maxRunes)
	}
	return firstLineSummary(s, maxRunes)
}

func tryParseWorkerReportEnvelope(cand, fullTrimmed string) (content, summary string, outcome nex.WorkOutcome, ok bool) {
	cand = strings.TrimSpace(cand)
	if !strings.HasPrefix(cand, "{") || !strings.HasSuffix(cand, "}") {
		return "", "", "", false
	}
	var env workerReportEnvelope
	if err := json.Unmarshal([]byte(cand), &env); err != nil {
		fixed := escapeControlCharsInJSONStrings(cand)
		if fixed == cand || json.Unmarshal([]byte(fixed), &env) != nil {
			return "", "", "", false
		}
	}
	outVal, validOut := parseWorkerOutcome(env.Outcome)
	envContent := strings.TrimSpace(env.Content)
	envSummary := strings.TrimSpace(env.Summary)
	if envContent == "" && !(envSummary != "" && validOut && env.Outcome != "") {
		return "", "", "", false
	}
	if !validOut {
		outVal = nex.WorkCompleted
	}
	if envContent == "" {
		envContent = fullTrimmed
	}
	if envSummary == "" {
		envSummary = cleanWorkerFallbackSummary(envContent, 240)
	}
	return envContent, envSummary, outVal, true
}

// parseWorkerReportReply parses an optional top-level JSON envelope {summary, outcome, content}
// (raw, multiline, fenced ```json block, or prefixed/suffixed by prose) and falls back cleanly
// without ever yielding bare structural punctuation like "{" or "```json" as the summary.
func parseWorkerReportReply(lastReply string) (content, summary string, outcome nex.WorkOutcome) {
	trimmed := strings.TrimSpace(lastReply)
	if trimmed == "" {
		return "", "", nex.WorkCompleted
	}

	// 1. Standalone JSON object fast path.
	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		if c, s, o, ok := tryParseWorkerReportEnvelope(trimmed, trimmed); ok {
			return c, s, o
		}
	}

	// 2. Standalone fenced ```json block fast path.
	if m := fencedJSONBlockRe.FindStringSubmatch(trimmed); len(m) >= 2 {
		if c, s, o, ok := tryParseWorkerReportEnvelope(m[1], trimmed); ok {
			return c, s, o
		}
	}

	// 3. Prefixed/suffixed fenced JSON blocks (check last-to-first so final report block wins).
	if fenceMatches := anyFencedBlockRe.FindAllStringSubmatch(trimmed, -1); len(fenceMatches) > 0 {
		for i := len(fenceMatches) - 1; i >= 0; i-- {
			lang := strings.TrimSpace(fenceMatches[i][1])
			body := strings.TrimSpace(fenceMatches[i][2])
			if strings.EqualFold(lang, "json") || (lang == "" && strings.HasPrefix(body, "{")) {
				if c, s, o, ok := tryParseWorkerReportEnvelope(body, trimmed); ok {
					return c, s, o
				}
			}
		}
	}

	// 4. Inline JSON objects embedded in prose (prefixed or suffixed text).
	inlineObjs := extractInlineJSONObjects(trimmed)
	for i := len(inlineObjs) - 1; i >= 0; i-- {
		if c, s, o, ok := tryParseWorkerReportEnvelope(inlineObjs[i], trimmed); ok {
			return c, s, o
		}
	}

	// 5. Outermost '{'..'}' span (catches prefixed/fenced multiline JSON with raw control chars).
	if start := strings.IndexByte(trimmed, '{'); start >= 0 {
		if end := strings.LastIndexByte(trimmed, '}'); end > start {
			if c, s, o, ok := tryParseWorkerReportEnvelope(trimmed[start:end+1], trimmed); ok {
				return c, s, o
			}
		}
	}

	return trimmed, cleanWorkerFallbackSummary(trimmed, 240), nex.WorkCompleted
}

type reviewVerdictEnvelope struct {
	Dissent    *bool  `json:"dissent"`
	Assessment string `json:"assessment"`
}

var (
	reviewDissentFirstRe      = regexp.MustCompile(`(?s)^\{\s*"dissent"\s*:\s*(true|false)\s*,\s*"assessment"\s*:\s*"(.*)"\s*\}$`)
	reviewAssessmentFirstRe   = regexp.MustCompile(`(?s)^\{\s*"assessment"\s*:\s*"(.*)"\s*,\s*"dissent"\s*:\s*(true|false)\s*\}$`)
	reviewNestedObjectCloseRe = regexp.MustCompile(`"\s*\}`)
	reviewDissentKeyRe        = regexp.MustCompile(`(?i)"dissent"\s*:`)
)

func hasOddTrailingBackslashes(s string) bool {
	n := 0
	for i := len(s) - 1; i >= 0 && s[i] == '\\'; i-- {
		n++
	}
	return n%2 == 1
}

func isHexByte(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

// escapeMalformedJSONStringBody preserves valid JSON escapes, doubles stray backslashes,
// escapes unescaped double quotes, and escapes raw ASCII control characters.
func escapeMalformedJSONStringBody(inner string) string {
	var b strings.Builder
	b.Grow(len(inner) + 16)
	for i := 0; i < len(inner); i++ {
		ch := inner[i]
		switch ch {
		case '\\':
			if i+1 < len(inner) {
				next := inner[i+1]
				switch next {
				case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
					b.WriteByte('\\')
					b.WriteByte(next)
					i++
					continue
				case 'u':
					if i+5 < len(inner) && isHexByte(inner[i+2]) && isHexByte(inner[i+3]) && isHexByte(inner[i+4]) && isHexByte(inner[i+5]) {
						b.WriteString(inner[i : i+6])
						i += 5
						continue
					}
				}
			}
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if ch < 0x20 {
				fmt.Fprintf(&b, `\u%04x`, ch)
			} else {
				b.WriteByte(ch)
			}
		}
	}
	return b.String()
}

// repairReviewJSONObject performs strictly fail-closed recovery for a single complete
// two-key {"dissent": bool, "assessment": "..."} object whose assessment contains
// unescaped double quotes, stray backslashes, or raw control chars. Rejects escaped
// closing quotes, code fences, nested "}", or embedded "dissent": keys so it can never
// bridge across two verdict objects or mask a dissenting verdict.
func repairReviewJSONObject(cand string) (string, bool) {
	trimmed := strings.TrimSpace(cand)
	var dissentLit, inner string
	if m := reviewDissentFirstRe.FindStringSubmatch(trimmed); len(m) == 3 {
		dissentLit, inner = m[1], m[2]
	} else if m := reviewAssessmentFirstRe.FindStringSubmatch(trimmed); len(m) == 3 {
		inner, dissentLit = m[1], m[2]
	} else {
		return "", false
	}
	if hasOddTrailingBackslashes(inner) ||
		strings.Contains(inner, "```") ||
		reviewNestedObjectCloseRe.MatchString(inner) ||
		reviewDissentKeyRe.MatchString(inner) {
		return "", false
	}
	return `{"dissent": ` + dissentLit + `, "assessment": "` + escapeMalformedJSONStringBody(inner) + `"}`, true
}

func unmarshalReviewJSONObject(cand string) (isObj bool, hasBool bool, dissent bool, assessment string) {
	var rawObj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(cand), &rawObj); err != nil || rawObj == nil {
		return false, false, true, ""
	}
	var env reviewVerdictEnvelope
	if err := json.Unmarshal([]byte(cand), &env); err != nil || env.Dissent == nil {
		return true, false, true, ""
	}
	return true, true, *env.Dissent, strings.TrimSpace(env.Assessment)
}

func evaluateReviewJSONObject(cand string) (isObj bool, hasBool bool, dissent bool, assessment string) {
	if isObj, hasBool, dissent, assessment = unmarshalReviewJSONObject(cand); isObj {
		return isObj, hasBool, dissent, assessment
	}
	if fixed := escapeControlCharsInJSONStrings(cand); fixed != cand {
		if isObj, hasBool, dissent, assessment = unmarshalReviewJSONObject(fixed); isObj {
			return isObj, hasBool, dissent, assessment
		}
	}
	if repaired, ok := repairReviewJSONObject(cand); ok {
		return unmarshalReviewJSONObject(repaired)
	}
	return false, false, true, ""
}

func extractInlineJSONObjects(s string) []string {
	var out []string
	for i := 0; i < len(s); i++ {
		if s[i] != '{' {
			continue
		}
		dec := json.NewDecoder(strings.NewReader(s[i:]))
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			continue
		}
		trimmed := strings.TrimSpace(string(raw))
		if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
			out = append(out, trimmed)
		}
		if off := int(dec.InputOffset()); off > 1 {
			i += off - 1
		}
	}
	return out
}

// parseReviewVerdictReply parses a verifier reply strictly FAIL-CLOSED:
//   - If the entire trimmed reply is a single valid JSON object, evaluates it directly.
//   - Otherwise inspects EVERY JSON fenced block, the first-{-to-last-} span, and any
//     inline JSON objects outside fenced blocks.
//   - Returns dissent=false ONLY if at least one JSON object parsed, zero JSON fenced
//     blocks were malformed, and EVERY parsed JSON object contained an explicit JSON
//     boolean "dissent": false. Any conflicting dissent=true, missing/null/non-bool
//     dissent, malformed JSON fence, or unparseable reply fails closed as dissent=true.
func parseReviewVerdictReply(lastReply string) (dissent bool, assessment string) {
	trimmed := strings.TrimSpace(lastReply)
	if trimmed == "" {
		return true, "fail-closed dissent: remote verifier returned empty reply"
	}

	// Fast path: when the entire trimmed reply is a single standalone JSON object,
	// evaluate it directly so escaped markdown fences inside "assessment" cannot interfere.
	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		if isObj, hasBool, d, a := evaluateReviewJSONObject(trimmed); isObj {
			if !hasBool {
				return true, fmt.Sprintf("fail-closed dissent: verifier JSON missing explicit boolean \"dissent\" field (raw: %s)",
					truncateRunes(trimmed, 400))
			}
			if a == "" {
				if d {
					a = "Dissenting verdict from remote verifier."
				} else {
					a = "Approved by remote verifier."
				}
			}
			return d, a
		}
	}

	var candidates []string
	seenCand := make(map[string]struct{})
	addCandidate := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" {
			return
		}
		if _, dup := seenCand[s]; dup {
			return
		}
		seenCand[s] = struct{}{}
		candidates = append(candidates, s)
	}

	// Inspect ALL fenced blocks; strip all fenced spans before scanning inline JSON.
	hasMalformedJSONFence := false
	fenceMatches := anyFencedBlockRe.FindAllStringSubmatchIndex(trimmed, -1)
	var outsideBuf strings.Builder
	cursor := 0
	for _, loc := range fenceMatches {
		outsideBuf.WriteString(trimmed[cursor:loc[0]])
		outsideBuf.WriteByte(' ')
		cursor = loc[1]

		lang := strings.TrimSpace(trimmed[loc[2]:loc[3]])
		body := strings.TrimSpace(trimmed[loc[4]:loc[5]])
		if strings.EqualFold(lang, "json") || (lang == "" && strings.HasPrefix(body, "{")) {
			if isObj, _, _, _ := evaluateReviewJSONObject(body); !isObj {
				hasMalformedJSONFence = true
			} else {
				addCandidate(body)
			}
		}
	}
	outsideBuf.WriteString(trimmed[cursor:])
	outsideText := outsideBuf.String()
	if strings.Contains(outsideText, "```") {
		hasMalformedJSONFence = true
	}

	// Also consider first-{-to-last-} span and any inline JSON objects outside fences.
	if start := strings.IndexByte(trimmed, '{'); start >= 0 {
		if end := strings.LastIndexByte(trimmed, '}'); end > start {
			addCandidate(trimmed[start : end+1])
		}
	}
	for _, inlineObj := range extractInlineJSONObjects(outsideText) {
		addCandidate(inlineObj)
	}

	parsedCount := 0
	sawDissentTrue := false
	sawInvalidOrMissing := false
	lastDissentAssessment := ""
	lastApproveAssessment := ""

	for _, cand := range candidates {
		isObj, hasBool, d, a := evaluateReviewJSONObject(cand)
		if !isObj {
			continue
		}
		parsedCount++
		if !hasBool {
			sawInvalidOrMissing = true
			continue
		}
		if d {
			sawDissentTrue = true
			if a != "" {
				lastDissentAssessment = a
			}
		} else if a != "" {
			lastApproveAssessment = a
		}
	}

	if sawDissentTrue {
		if lastDissentAssessment == "" {
			lastDissentAssessment = "Dissenting verdict from remote verifier."
		}
		return true, lastDissentAssessment
	}
	if hasMalformedJSONFence {
		return true, fmt.Sprintf("fail-closed dissent: verifier reply contained malformed JSON fenced block (raw: %s)",
			truncateRunes(trimmed, 400))
	}
	if parsedCount == 0 {
		return true, fmt.Sprintf("fail-closed dissent: unparseable verifier response (expected JSON {\"dissent\": bool, \"assessment\": string}): %s",
			truncateRunes(trimmed, 400))
	}
	if sawInvalidOrMissing {
		return true, fmt.Sprintf("fail-closed dissent: verifier JSON missing explicit boolean \"dissent\" field (raw: %s)",
			truncateRunes(trimmed, 400))
	}
	if lastApproveAssessment == "" {
		lastApproveAssessment = "Approved by remote verifier."
	}
	return false, lastApproveAssessment
}

func firstLineSummary(s string, maxRunes int) string {
	for _, line := range strings.Split(s, "\n") {
		l := strings.TrimSpace(line)
		if l != "" {
			return truncateRunes(l, maxRunes)
		}
	}
	return ""
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	var b strings.Builder
	count := 0
	for _, r := range s {
		if count >= maxRunes {
			break
		}
		b.WriteRune(r)
		count++
	}
	return b.String()
}

func sanitizeIDToken(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "x"
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return truncateRunes(b.String(), 40)
}
