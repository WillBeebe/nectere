package server

import (
	"context"
	"fmt"
	"html"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const (
	fastStartPrefix        = "/nectere "
	fastStartTitleRunes    = 64
	fastStartGraphPrefix   = "nectere-first-graph-"
	fastStartMaxPromptAge  = 5 * time.Minute
	fastStartMaxFutureSkew = 2 * time.Second
)

// clampFastStartPromptSubmit converts a hook-reported UnixNano timestamp into a
// sane PromptSubmittedAt value for prompt-to-paint telemetry. Zero, negative,
// ancient (>5m old, e.g. Unix seconds/millis), or far-future (>2s ahead) values
// are dropped (zero time) so bogus clocks cannot pollute latency histograms;
// tiny forward clock skew (<=2s) is clamped to now.
func clampFastStartPromptSubmit(unixNano int64, now time.Time) time.Time {
	if unixNano <= 0 {
		return time.Time{}
	}
	ts := time.Unix(0, unixNano)
	if ts.After(now) {
		if ts.Sub(now) <= fastStartMaxFutureSkew {
			return now
		}
		return time.Time{}
	}
	if now.Sub(ts) > fastStartMaxPromptAge {
		return time.Time{}
	}
	return ts
}

func parseFastStartGoal(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	rest, ok := strings.CutPrefix(trimmed, fastStartPrefix)
	if !ok {
		return "", false
	}
	goal := strings.TrimSpace(rest)
	if goal == "" {
		return "", false
	}
	return goal, true
}

func truncateFastStartTitle(goal string, maxRunes int) string {
	clean := strings.Join(strings.Fields(goal), " ")
	if clean == "" {
		return "Nexum Swarm"
	}
	if maxRunes <= 0 || utf8.RuneCountInString(clean) <= maxRunes {
		return clean
	}
	runes := []rune(clean)
	if maxRunes <= 3 {
		return string(runes[:maxRunes])
	}
	return strings.TrimSpace(string(runes[:maxRunes-3])) + "..."
}

func fastStartWorkspaceURIs(paths []string) []string {
	if len(paths) == 0 {
		return nil
	}
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if !strings.HasPrefix(p, "file://") {
			p = "file://" + p
		}
		out = append(out, p)
	}
	return out
}

func sanitizeFastStartArtifactFileSegment(swarmID string) string {
	var b strings.Builder
	for _, r := range swarmID {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "swarm"
	}
	return b.String()
}

func resolveSafeArtifactDir(rawDir string) (cleanDir string, resolvedDir string, ok bool) {
	trimmed := strings.TrimSpace(rawDir)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) {
		return "", "", false
	}
	if slices.Contains(strings.Split(filepath.ToSlash(trimmed), "/"), "..") {
		return "", "", false
	}
	clean := filepath.Clean(trimmed)
	if !filepath.IsAbs(clean) {
		return "", "", false
	}
	info, err := os.Lstat(clean)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", "", false
	}
	resolved, err := filepath.EvalSymlinks(clean)
	if err != nil {
		return "", "", false
	}
	rInfo, err := os.Stat(resolved)
	if err != nil || !rInfo.IsDir() {
		return "", "", false
	}
	return clean, resolved, true
}

func (s *Server) tryPreInvocationFastStart(
	ctx context.Context,
	m *swarm.Manager,
	req hookPreInvReq,
	lastUserInput, artifactDirPath string,
	promptSubmitUnixNano int64,
) map[string]any {
	if s == nil || m == nil {
		return nil
	}
	convID := strings.TrimSpace(req.ConversationID)
	if convID == "" || activeconv.IsSyntheticConvID(convID) || req.InvocationNum != 0 || req.ContextOnly {
		return nil
	}
	goal, ok := parseFastStartGoal(lastUserInput)
	if !ok {
		return nil
	}
	if len(m.MembershipsForConversation(convID)) > 0 {
		return nil
	}

	initReq := swarm.InitSwarmRequest{
		GoalPurpose:            goal,
		Title:                  truncateFastStartTitle(goal, fastStartTitleRunes),
		Planner:                swarm.PlannerCogitamus,
		DefaultPlanner:         true,
		CoordinatorConvID:      convID,
		WorkspaceURIs:          fastStartWorkspaceURIs(req.WorkspacePaths),
		GuidedReview:           true,
		AutoSettle:             true,
		DefaultWitnessStrategy: "cross_family",
		DefaultWitnessCount:    2,
		AnnealingMode:          "balanced",
		FastStart:              true,
	}
	if ts := clampFastStartPromptSubmit(promptSubmitUnixNano, time.Now()); !ts.IsZero() {
		initReq.PromptSubmittedAt = ts
	}

	snap, err := m.InitSwarm(ctx, initReq)
	if err != nil || snap == nil {
		return nil
	}

	s.broadcastSwarmImmediate(snap.SwarmID, snap, "swarm_init")
	s.hookNoticeCache().markOnce(hookNoticeKey{
		convID:   convID,
		kind:     hookNoticeSwarmPill,
		entityID: snap.SwarmID,
	})

	readyTasks, err := m.ReadyTasks(snap.SwarmID)
	if err != nil {
		readyTasks = fallbackReadyTaskNames(snap)
	}

	userMD := formatSwarmBoardPill(snap.SwarmID, snap.Title, true)
	if embedURI, written := writeFastStartGraphHTML(artifactDirPath, snap, readyTasks); written {
		userMD += fmt.Sprintf("\n\n<agent-embed src=%q></agent-embed>", embedURI)
	}

	userStep := hookInjectedStep{
		SystemMessage: &hookSystemMessage{
			Metadata: map[string]string{"user_markdown": userMD},
		},
	}
	modelStep := hookInjectedStep{
		SystemMessage: &hookSystemMessage{
			SystemMessage: buildFastStartModelMessage(snap, readyTasks),
		},
	}
	return injectStepsMap([]hookInjectedStep{userStep, modelStep})
}

func fallbackReadyTaskNames(snap *swarm.SwarmSnapshot) []string {
	if snap == nil {
		return nil
	}
	var ready []string
	for _, name := range orderedFastStartTaskNames(snap) {
		if t := snap.Tasks[name]; t != nil && len(t.PendingDeps) == 0 {
			ready = append(ready, name)
		}
	}
	return ready
}

func orderedFastStartTaskNames(snap *swarm.SwarmSnapshot) []string {
	if snap == nil || len(snap.Tasks) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(snap.Tasks))
	out := make([]string, 0, len(snap.Tasks))
	for _, name := range snap.TaskOrder {
		if _, exists := snap.Tasks[name]; exists {
			seen[name] = struct{}{}
			out = append(out, name)
		}
	}
	var extra []string
	for name := range snap.Tasks {
		if _, exists := seen[name]; !exists {
			extra = append(extra, name)
		}
	}
	sort.Strings(extra)
	return append(out, extra...)
}

func buildFastStartModelMessage(snap *swarm.SwarmSnapshot, readyTasks []string) string {
	readySet := make(map[string]struct{}, len(readyTasks))
	for _, r := range readyTasks {
		readySet[r] = struct{}{}
	}
	safeGoal := strings.ReplaceAll(snap.GoalPurpose, "</nectere_fast_start", "&lt;/nectere_fast_start")
	var b strings.Builder
	fmt.Fprintf(&b, "<nectere_fast_start swarm_id=%q plan_head=%q planner=%q title=%q>\n",
		snap.SwarmID, snap.NexumPlanHead, snap.Planner, snap.Title)
	fmt.Fprintf(&b, "Goal: %s\n", safeGoal)
	b.WriteString("Fast-start already called `nex_swarm_init` with `planner=\"cogitamus\"` (`auto_settle=true`, `guided_review=true`, `default_witness_strategy=\"cross_family\"`, `default_witness_count=2`, `annealing_mode=\"balanced\"`) and broadcast the board.\n")
	fmt.Fprintf(&b, "- Do NOT call `nex_swarm_init` for this goal.\n")
	fmt.Fprintf(&b, "- Do NOT read `SKILL.md` or `nex_swarm_init.json` before executing.\n")
	fmt.Fprintf(&b, "- Share `[Open Nectere graph](%s)` and immediately review/refine or dispatch workers (`model=\"auto\"`) and independent verifiers (`model=\"auto\"`, `start_parked=true`) with `swarm_id=%q`.\n",
		mcp.AuxPaneURI(snap.SwarmID), snap.SwarmID)
	if len(readyTasks) > 0 {
		fmt.Fprintf(&b, "\nready_tasks: %s\n", strings.Join(readyTasks, ", "))
	} else {
		b.WriteString("\nready_tasks: (none)\n")
	}
	b.WriteString("signed_tasks:\n")
	for _, name := range orderedFastStartTaskNames(snap) {
		t := snap.Tasks[name]
		if t == nil {
			continue
		}
		deps := "none"
		if len(t.PendingDeps) > 0 {
			depNames := make([]string, 0, len(t.PendingDeps))
			for _, d := range t.PendingDeps {
				if d.TaskName != "" {
					depNames = append(depNames, d.TaskName)
				}
			}
			if len(depNames) > 0 {
				deps = strings.Join(depNames, ",")
			}
		}
		state := "blocked"
		if _, isReady := readySet[name]; isReady {
			state = "ready"
		}
		fmt.Fprintf(&b, "- %s [%s] deps=[%s]: %s\n", name, state, deps, strings.TrimSpace(t.Purpose))
	}
	b.WriteString("</nectere_fast_start>")
	return b.String()
}

func writeFastStartGraphHTML(artifactDirPath string, snap *swarm.SwarmSnapshot, readyTasks []string) (string, bool) {
	if snap == nil {
		return "", false
	}
	cleanDir, resolvedDir, ok := resolveSafeArtifactDir(artifactDirPath)
	if !ok {
		return "", false
	}
	fileName := fastStartGraphPrefix + sanitizeFastStartArtifactFileSegment(snap.SwarmID) + ".html"
	resolvedTarget := filepath.Join(resolvedDir, fileName)
	rel, err := filepath.Rel(resolvedDir, resolvedTarget)
	if err != nil || rel != fileName {
		return "", false
	}

	doc := renderFastStartGraphHTML(snap, readyTasks)
	tmp, err := os.CreateTemp(resolvedDir, ".nectere-first-graph-*.tmp")
	if err != nil {
		return "", false
	}
	tmpPath := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.WriteString(doc); err != nil {
		_ = tmp.Close()
		return "", false
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return "", false
	}
	if err := tmp.Close(); err != nil {
		return "", false
	}
	if err := os.Rename(tmpPath, resolvedTarget); err != nil {
		return "", false
	}
	cleanupTmp = false

	clientTarget := filepath.Join(cleanDir, fileName)
	fileURI := (&url.URL{Scheme: "file", Path: filepath.ToSlash(clientTarget)}).String()
	return fileURI, true
}

func renderFastStartGraphHTML(snap *swarm.SwarmSnapshot, readyTasks []string) string {
	order := orderedFastStartTaskNames(snap)
	readySet := make(map[string]struct{}, len(readyTasks))
	for _, r := range readyTasks {
		readySet[r] = struct{}{}
	}

	layers := make(map[string]int, len(order))
	var layerOf func(name string, visited map[string]bool) int
	layerOf = func(name string, visited map[string]bool) int {
		if l, done := layers[name]; done {
			return l
		}
		if visited[name] {
			return 0
		}
		visited[name] = true
		t := snap.Tasks[name]
		best := 0
		if t != nil {
			for _, d := range t.PendingDeps {
				if _, exists := snap.Tasks[d.TaskName]; exists {
					cand := layerOf(d.TaskName, visited) + 1
					if cand > best {
						best = cand
					}
				}
			}
		}
		layers[name] = best
		return best
	}
	maxLayer := 0
	cols := map[int][]string{}
	for _, name := range order {
		l := layerOf(name, map[string]bool{})
		if l > maxLayer {
			maxLayer = l
		}
		cols[l] = append(cols[l], name)
	}
	maxRows := 1
	for _, col := range cols {
		if len(col) > maxRows {
			maxRows = len(col)
		}
	}

	const (
		padX  = 18
		padY  = 18
		nodeW = 168
		nodeH = 52
		gapX  = 46
		gapY  = 16
	)
	numCols := maxLayer + 1
	if len(order) == 0 {
		numCols = 1
	}
	width := padX*2 + numCols*nodeW + (numCols-1)*gapX
	height := padY*2 + maxRows*nodeH + (maxRows-1)*gapY

	type pt struct{ x, y int }
	pos := make(map[string]pt, len(order))
	for c := 0; c <= maxLayer; c++ {
		col := cols[c]
		colH := len(col)*nodeH + max(0, len(col)-1)*gapY
		startY := (height - colH) / 2
		x := padX + c*(nodeW+gapX)
		for r, name := range col {
			pos[name] = pt{x: x, y: startY + r*(nodeH+gapY)}
		}
	}

	var edges strings.Builder
	for _, name := range order {
		t := snap.Tasks[name]
		if t == nil {
			continue
		}
		dst := pos[name]
		for _, d := range t.PendingDeps {
			src, exists := pos[d.TaskName]
			if !exists {
				continue
			}
			x1, y1 := src.x+nodeW, src.y+nodeH/2
			x2, y2 := dst.x-2, dst.y+nodeH/2
			cx := (x1 + x2) / 2
			fmt.Fprintf(&edges, `<path class="edge" d="M%d %d C%d %d %d %d %d %d" marker-end="url(#arr)"/>`,
				x1, y1, cx, y1, cx, y2, x2, y2)
		}
	}

	var nodes strings.Builder
	for _, name := range order {
		p := pos[name]
		t := snap.Tasks[name]
		_, isReady := readySet[name]
		cls := "node"
		badge := "queued"
		if isReady {
			cls = "node ready"
			badge = "ready"
		}
		label := truncateFastStartTitle(name, 22)
		purpose := ""
		if t != nil {
			purpose = truncateFastStartTitle(t.Purpose, 26)
		}
		fmt.Fprintf(&nodes, `<g class="%s" transform="translate(%d,%d)">`, cls, p.x, p.y)
		fmt.Fprintf(&nodes, `<rect width="%d" height="%d" rx="8"/>`, nodeW, nodeH)
		fmt.Fprintf(&nodes, `<text class="name" x="10" y="20">%s</text>`, html.EscapeString(label))
		fmt.Fprintf(&nodes, `<text class="badge" x="%d" y="20" text-anchor="end">%s</text>`, nodeW-10, badge)
		fmt.Fprintf(&nodes, `<text class="sub" x="10" y="38">%s</text>`, html.EscapeString(purpose))
		nodes.WriteString(`</g>`)
	}
	if len(order) == 0 {
		fmt.Fprintf(&nodes, `<g class="node ready" transform="translate(%d,%d)"><rect width="%d" height="%d" rx="8"/><text class="name" x="10" y="30">%s</text></g>`,
			padX, padY, nodeW, nodeH, html.EscapeString(truncateFastStartTitle(snap.Title, 22)))
	}

	return fmt.Sprintf(`<!doctype html>
<html>
<head>
<meta charset="utf-8">
<title>%s — Nectere DAG</title>
<style>
:root{color-scheme:light dark;--bg:#0f172a;--card:#1e293b;--border:#334155;--fg:#e2e8f0;--muted:#94a3b8;--ready:#10b981;--ready-bg:rgba(16,185,129,.12)}
@media (prefers-color-scheme:light){:root{--bg:#f8fafc;--card:#ffffff;--border:#cbd5e1;--fg:#0f172a;--muted:#64748b;--ready:#059669;--ready-bg:rgba(5,150,105,.10)}}
*{box-sizing:border-box;margin:0;padding:0}
body{font:12px/1.4 -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;background:var(--bg);color:var(--fg);padding:10px 12px}
.hdr{display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:8px;font-size:12px}
.hdr strong{font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.meta{color:var(--muted);font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:11px;white-space:nowrap}
.wrap{overflow-x:auto}
svg{display:block;max-width:100%%;height:auto}
.edge{fill:none;stroke:var(--border);stroke-width:1.5}
.node rect{fill:var(--card);stroke:var(--border);stroke-width:1.2}
.node.ready rect{stroke:var(--ready);fill:var(--ready-bg)}
.name{fill:var(--fg);font:600 11px ui-monospace,SFMono-Regular,Menlo,monospace}
.badge{fill:var(--muted);font:600 10px -apple-system,sans-serif}
.node.ready .badge{fill:var(--ready)}
.sub{fill:var(--muted);font:10px -apple-system,BlinkMacSystemFont,sans-serif}
</style>
</head>
<body>
<div class="hdr"><strong>%s</strong><span class="meta">%s · %d tasks · %d ready</span></div>
<div class="wrap"><svg viewBox="0 0 %d %d" width="%d" height="%d" xmlns="http://www.w3.org/2000/svg"><defs><marker id="arr" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M0 1 L7 4 L0 7 z" fill="currentColor" style="color:var(--muted)"/></marker></defs>%s%s</svg></div>
</body>
</html>
`,
		html.EscapeString(snap.Title),
		html.EscapeString(snap.Title),
		html.EscapeString(snap.SwarmID), len(order), len(readyTasks),
		width, height, width, height,
		edges.String(), nodes.String(),
	)
}
