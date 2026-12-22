package server

import (
	"cmp"
	"hash/fnv"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func resolveSwarmDominantModel(snap *swarm.SwarmSnapshot) (display, enumHint string) {
	if snap == nil || len(snap.Members) == 0 {
		return "", ""
	}
	taskCounts := make(map[string]int, len(snap.Tasks))
	for _, t := range snap.Tasks {
		if t != nil && t.Assignee != "" {
			taskCounts[t.Assignee]++
		}
	}
	hasLive := false
	for _, m := range snap.Members {
		if m != nil && m.State != swarm.MemberStateKilled {
			hasLive = true
			break
		}
	}

	type modelScore struct {
		display  string
		enumHint string
		weight   int
		count    int
	}
	scores := make(map[string]*modelScore)
	for _, name := range slices.Sorted(maps.Keys(snap.Members)) {
		m := snap.Members[name]
		if m == nil || (hasLive && m.State == swarm.MemberStateKilled) {
			continue
		}
		disp := resolveMemberModelLabel(m)
		if disp == "" {
			continue
		}
		w := 1 + taskCounts[m.Name]
		if m.Role != swarm.RoleCoordinator {
			w++
		}
		entry := scores[disp]
		if entry == nil {
			entry = &modelScore{display: disp, enumHint: strings.TrimSpace(m.ModelEnum)}
			scores[disp] = entry
		} else if entry.enumHint == "" && strings.TrimSpace(m.ModelEnum) != "" {
			entry.enumHint = strings.TrimSpace(m.ModelEnum)
		}
		entry.weight += w
		entry.count++
	}
	var best *modelScore
	for _, s := range scores {
		if best == nil || s.weight > best.weight ||
			(s.weight == best.weight && s.count > best.count) ||
			(s.weight == best.weight && s.count == best.count && s.display < best.display) {
			best = s
		}
	}
	if best == nil {
		return "", ""
	}
	return best.display, best.enumHint
}

func isPlaceholderModelText(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "auto", "default", "default model", "agent default", "unknown":
		return true
	}
	return false
}

func resolveMemberModelLabel(m *swarm.MemberRecord) string {
	if m == nil {
		return ""
	}
	for _, cand := range []string{m.ModelLabel, m.ModelRequested} {
		clean := strings.TrimSpace(cand)
		if !isPlaceholderModelText(clean) && !strings.HasPrefix(strings.ToLower(clean), "model_") {
			return clean
		}
	}
	if rawEnum := strings.TrimSpace(m.ModelEnum); rawEnum != "" {
		return humanizeModelEnumLabel(rawEnum)
	}
	return ""
}

func humanizeModelEnumLabel(raw string) string {
	clean := strings.TrimSpace(raw)
	if clean == "" {
		return ""
	}
	trimmed := clean
	if len(trimmed) >= 6 && strings.EqualFold(trimmed[:6], "model_") {
		trimmed = trimmed[6:]
	}
	words := strings.Fields(strings.NewReplacer("_", " ", "-", " ").Replace(trimmed))
	if len(words) == 0 {
		return clean
	}
	last := ""
	hasTier := false
	if len(words) > 1 {
		last = strings.ToLower(words[len(words)-1])
		switch last {
		case "low", "medium", "med", "high", "xhigh", "max", "highest":
			hasTier = true
		}
	}
	bodyWords := words
	if hasTier {
		bodyWords = words[:len(words)-1]
	}
	if len(bodyWords) == 0 {
		return clean
	}
	out := make([]string, 0, len(bodyWords))
	for _, w := range bodyWords {
		lo := strings.ToLower(w)
		switch lo {
		case "gpt", "ai", "v2", "v3":
			out = append(out, strings.ToUpper(lo))
		default:
			if isNumericVersionToken(w) {
				out = append(out, w)
			} else {
				out = append(out, capitalizeFirst(lo))
			}
		}
	}
	if !hasTier {
		return strings.Join(out, " ")
	}
	tierLabel := capitalizeFirst(last)
	switch last {
	case "xhigh":
		tierLabel = "XHigh"
	case "med":
		tierLabel = "Medium"
	}
	return strings.Join(out, " ") + " (" + tierLabel + ")"
}

func isNumericVersionToken(s string) bool {
	if s == "" {
		return false
	}
	seenDot := false
	for _, r := range s {
		if r == '.' && !seenDot {
			seenDot = true
			continue
		}
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func capitalizeFirst(s string) string {
	if s == "" {
		return ""
	}
	runes := []rune(s)
	runes[0] = unicode.ToUpper(runes[0])
	return string(runes)
}

var (
	elementPaletteKeys = []string{"ti", "kr", "ar", "xe", "c", "b", "si", "ga", "he", "li", "h", "ne"}
	elementFullNames   = map[string]string{
		"helium":   "he",
		"lithium":  "li",
		"boron":    "b",
		"carbon":   "c",
		"silicon":  "si",
		"argon":    "ar",
		"titanium": "ti",
		"gallium":  "ga",
		"krypton":  "kr",
		"xenon":    "xe",
	}
	elementShortSymbols = map[string]struct{}{
		"h": {}, "he": {}, "li": {}, "b": {}, "c": {}, "ne": {},
		"si": {}, "ar": {}, "ti": {}, "ga": {}, "kr": {}, "xe": {},
	}
	thirdPartyModelTokens = map[string]struct{}{
		"claude": {}, "opus": {}, "sonnet": {}, "haiku": {}, "anthropic": {},
		"openai": {}, "gpt": {}, "codex": {}, "llama": {}, "mistral": {},
		"qwen": {}, "deepseek": {}, "grok": {}, "3p": {}, "o1": {}, "o3": {}, "o4": {},
	}
	modelStemStopwords = map[string]struct{}{
		"low": {}, "medium": {}, "med": {}, "high": {}, "xhigh": {}, "max": {}, "highest": {},
		"gemini": {}, "claude": {}, "anthropic": {}, "openai": {}, "google": {}, "model": {},
	}
)

func resolveModelElementKey(fullLabel, enumHint string) string {
	normLabel := normalizeSpaceTokens(fullLabel)
	normEnum := normalizeSpaceTokens(enumHint)
	hay := strings.TrimSpace(normLabel + " " + normEnum)
	if hay == "" {
		return ""
	}
	tokens := strings.Fields(hay)
	for _, tok := range tokens {
		if _, ok := thirdPartyModelTokens[tok]; ok || strings.HasPrefix(tok, "o1-") || strings.HasPrefix(tok, "o3-") || strings.HasPrefix(tok, "o4-") {
			return "3p"
		}
	}
	for _, tok := range tokens {
		if el, ok := elementFullNames[tok]; ok {
			return el
		}
	}
	if strings.Contains(hay, "flash lite") || slices.Contains(tokens, "lite") || slices.Contains(tokens, "trivial") {
		return "flash-lite"
	}
	if slices.Contains(tokens, "pro") {
		return "pro-next"
	}
	if slices.Contains(tokens, "flash") || slices.Contains(tokens, "standard") {
		return "flash-next"
	}
	stem := extractModelStem(normLabel)
	if stem == "" {
		return "pro-next"
	}
	if _, ok := elementShortSymbols[stem]; ok {
		return stem
	}
	if el, ok := elementFullNames[stem]; ok {
		return el
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(stem))
	return elementPaletteKeys[int(h.Sum32())%len(elementPaletteKeys)]
}

func normalizeSpaceTokens(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := true
	for _, r := range strings.ToLower(strings.TrimSpace(s)) {
		if r == '_' || r == '-' || r == '(' || r == ')' || unicode.IsSpace(r) {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		b.WriteRune(r)
		lastSpace = false
	}
	return strings.TrimSpace(b.String())
}

func extractModelStem(norm string) string {
	var kept []string
	for _, tok := range strings.Fields(norm) {
		if _, skip := modelStemStopwords[tok]; skip || isNumericVersionToken(tok) {
			continue
		}
		kept = append(kept, tok)
	}
	return strings.Join(kept, " ")
}

type orderedGraphTask struct {
	name string
	task *swarm.TaskRecord
}

func orderedGraphTasks(snap *swarm.SwarmSnapshot) []orderedGraphTask {
	if snap == nil || len(snap.Tasks) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(snap.Tasks))
	out := make([]orderedGraphTask, 0, len(snap.Tasks))
	appendTask := func(mapKey string, t *swarm.TaskRecord) {
		if t == nil {
			return
		}
		key := cmp.Or(strings.TrimSpace(t.Name), mapKey)
		if key == "" {
			return
		}
		if _, ok := seen[key]; !ok {
			seen[key] = struct{}{}
			out = append(out, orderedGraphTask{name: key, task: t})
		}
	}
	for _, rawName := range snap.TaskOrder {
		appendTask(rawName, snap.Tasks[rawName])
	}
	if len(out) == len(snap.Tasks) {
		return out
	}
	extras := make([]string, 0, len(snap.Tasks)-len(out))
	for mapKey, t := range snap.Tasks {
		if t == nil {
			continue
		}
		if key := cmp.Or(strings.TrimSpace(t.Name), mapKey); key != "" {
			if _, ok := seen[key]; !ok {
				extras = append(extras, mapKey)
			}
		}
	}
	slices.Sort(extras)
	for _, mapKey := range extras {
		appendTask(mapKey, snap.Tasks[mapKey])
	}
	return out
}

func buildSwarmTaskGraph(snap *swarm.SwarmSnapshot) ([]WorkspaceGraphNode, []WorkspaceGraphEdge) {
	ordered := orderedGraphTasks(snap)
	if len(ordered) == 0 {
		return []WorkspaceGraphNode{}, []WorkspaceGraphEdge{}
	}

	nameByTaskID := make(map[string]string, len(ordered))
	taskNames := make(map[string]struct{}, len(ordered))
	for _, item := range ordered {
		taskNames[item.name] = struct{}{}
		if item.task.TaskID != "" {
			nameByTaskID[item.task.TaskID] = item.name
		}
	}

	depsByName := make(map[string][]string, len(ordered))
	edges := []WorkspaceGraphEdge{}
	for _, item := range ordered {
		deps := extractNormalizedTaskDeps(item.name, item.task, nameByTaskID)
		depsByName[item.name] = deps
		for _, dep := range deps {
			if _, ok := taskNames[dep]; ok && dep != item.name {
				edges = append(edges, WorkspaceGraphEdge{From: dep, To: item.name})
			}
		}
	}

	waves := computeCycleSafeWaves(ordered, depsByName, taskNames)
	nodes := make([]WorkspaceGraphNode, 0, len(ordered))
	for _, item := range ordered {
		t := item.task
		var assigneeMem *swarm.MemberRecord
		if t.Assignee != "" {
			assigneeMem = snap.Members[t.Assignee]
		}
		ownedPaths := []string{}
		if len(t.OwnedPaths) > 0 {
			ownedPaths = slices.Clone(t.OwnedPaths)
		}
		nodes = append(nodes, WorkspaceGraphNode{
			Name:       item.name,
			Label:      humanizeGraphTaskLabel(item.name),
			Status:     cmp.Or(strings.TrimSpace(t.Status), "pending"),
			Assignee:   strings.TrimSpace(t.Assignee),
			Host:       compactComlinkHostTag(assigneeMem),
			Wave:       waves[item.name],
			DependsOn:  depsByName[item.name],
			Generation: t.Generation,
			OwnedPaths: ownedPaths,
		})
	}
	return nodes, edges
}

func extractNormalizedTaskDeps(taskName string, t *swarm.TaskRecord, nameByTaskID map[string]string) []string {
	if t == nil {
		return []string{}
	}
	out := make([]string, 0, len(t.PendingDeps)+len(t.PinnedDeps))
	seen := make(map[string]struct{}, len(t.PendingDeps)+len(t.PinnedDeps))
	add := func(raw string) {
		dep := strings.TrimSpace(raw)
		if dep == "" || dep == taskName {
			return
		}
		if _, dup := seen[dep]; !dup {
			seen[dep] = struct{}{}
			out = append(out, dep)
		}
	}
	for _, d := range t.PendingDeps {
		add(cmp.Or(d.TaskName, d.Input))
	}
	for _, d := range t.PinnedDeps {
		depName := nameByTaskID[d.TaskID]
		if depName == "" {
			depName = d.Input
		}
		add(depName)
	}
	return out
}

func computeCycleSafeWaves(ordered []orderedGraphTask, depsByName map[string][]string, validTasks map[string]struct{}) map[string]int {
	waves := make(map[string]int, len(ordered))
	inDeg := make(map[string]int, len(ordered))
	dependents := make(map[string][]string, len(ordered))

	for _, item := range ordered {
		for _, dep := range depsByName[item.name] {
			if _, ok := validTasks[dep]; ok && dep != item.name {
				inDeg[item.name]++
				dependents[dep] = append(dependents[dep], item.name)
			}
		}
	}

	queue := make([]string, 0, len(ordered))
	visited := make(map[string]bool, len(ordered))
	for _, item := range ordered {
		if inDeg[item.name] == 0 {
			queue = append(queue, item.name)
		}
	}

	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		visited[u] = true
		for _, v := range dependents[u] {
			waves[v] = max(waves[v], waves[u]+1)
			inDeg[v]--
			if inDeg[v] == 0 {
				queue = append(queue, v)
			}
		}
	}

	if len(visited) == len(validTasks) {
		return waves
	}

	// Fallback for cyclic graphs: compute bounded cycle-safe depth for remaining nodes.
	visiting := make(map[string]bool, len(validTasks))
	var resolve func(name string) int
	resolve = func(name string) int {
		if visited[name] {
			return waves[name]
		}
		if visiting[name] {
			return 0
		}
		visiting[name] = true
		w := 0
		for _, dep := range depsByName[name] {
			if _, ok := validTasks[dep]; !ok || dep == name || visiting[dep] {
				continue
			}
			w = max(w, resolve(dep)+1)
		}
		visiting[name] = false
		visited[name] = true
		waves[name] = w
		return w
	}
	for _, item := range ordered {
		if !visited[item.name] {
			resolve(item.name)
		}
	}
	return waves
}

var graphLabelAcronyms = map[string]string{
	"ui": "UI", "sse": "SSE", "mcp": "MCP", "api": "API", "db": "DB",
	"wal": "WAL", "sql": "SQL", "sha": "SHA", "json": "JSON", "html": "HTML",
	"css": "CSS", "js": "JS", "id": "ID", "url": "URL", "uri": "URI",
	"bft": "BFT", "sod": "SoD", "wtu": "WTU", "rtt": "RTT", "ls": "LS",
	"dag": "DAG", "v2": "V2", "v3": "V3", "pr": "PR", "cl": "CL",
	"vfs": "VFS", "rpc": "RPC", "cpu": "CPU", "gpu": "GPU", "io": "IO",
	"e2e": "E2E", "qa": "QA", "cli": "CLI", "sqlite": "SQLite", "lsclient": "LSClient",
}

func humanizeGraphTaskLabel(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	base := s
	if stripped := stripTaskPrefix(s); len(stripped) >= 2 {
		base = stripped
	}
	words := strings.FieldsFunc(base, func(r rune) bool {
		return r == '_' || r == '-' || unicode.IsSpace(r)
	})
	if len(words) == 0 {
		return s
	}
	out := make([]string, 0, len(words))
	for _, w := range words {
		lo := strings.ToLower(w)
		if acr, ok := graphLabelAcronyms[lo]; ok {
			out = append(out, acr)
		} else {
			out = append(out, capitalizeFirst(w))
		}
	}
	return strings.Join(out, " ")
}

func stripTaskPrefix(s string) string {
	lo := strings.ToLower(s)
	if (strings.HasPrefix(lo, "v2") || strings.HasPrefix(lo, "v3")) && len(lo) > 2 && isTaskPrefixSep(lo[2]) {
		return s
	}
	if len(s) < 3 || !((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) {
		return s
	}
	i := 1
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i < len(s) && ((s[i] >= 'a' && s[i] <= 'z') || (s[i] >= 'A' && s[i] <= 'Z')) {
		i++
	}
	sepStart := i
	for i < len(s) && isTaskPrefixSep(s[i]) {
		i++
	}
	if i == sepStart || i >= len(s) {
		return s
	}
	return s[i:]
}

func isTaskPrefixSep(b byte) bool {
	return b == '_' || b == '-' || b == ' ' || b == '\t'
}

func compactComlinkHostTag(mem *swarm.MemberRecord) string {
	if mem == nil || !strings.EqualFold(strings.TrimSpace(mem.Transport), swarm.TransportComlink) {
		return ""
	}
	raw := strings.TrimSpace(mem.ComlinkPeer)
	if raw == "" {
		return "comlink"
	}
	if len(raw) >= 48 && isASCIIAlphaNum(raw) {
		return raw[:8] + "…" + raw[len(raw)-4:]
	}
	hostPart := stripPortSuffix(raw)
	_, ipErr := netip.ParseAddr(strings.Trim(hostPart, "[]"))
	isIP := ipErr == nil || strings.Contains(hostPart, ":")
	clean := raw
	if !isIP && strings.Contains(hostPart, ".") {
		if first, _, ok := strings.Cut(hostPart, "."); ok && first != "" {
			clean = first
		}
	}
	return truncateRunesEllipsis(clean, 16)
}

func isASCIIAlphaNum(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
			return false
		}
	}
	return true
}

func stripPortSuffix(raw string) string {
	idx := strings.LastIndexByte(raw, ':')
	if idx <= 0 || idx == len(raw)-1 {
		return raw
	}
	for i := idx + 1; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return raw
		}
	}
	return raw[:idx]
}

func truncateRunesEllipsis(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	if maxRunes == 1 {
		return "…"
	}
	return string(runes[:maxRunes-1]) + "…"
}
