package server

import (
	"container/list"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	defaultStepActivityMaxEntries = 2048
	defaultStepActivityTTL        = 15 * time.Minute
	maxStepActivityRunes          = 52
	maxTrackedActivitySwarms      = 256
)

type stepActivityEntry struct {
	convID    string
	summary   string
	updatedAt time.Time
}

// stepActivityCache tracks the most recent sanitized, human-readable step
// summary per active conversation ID and a monotonic per-swarm revision so UI
// snapshot/delta ETags reflect live activity without flushing delta baselines.
type stepActivityCache struct {
	mu         sync.Mutex
	maxEntries int
	ttl        time.Duration
	now        func() time.Time
	ll         *list.List
	entries    map[string]*list.Element
	globalRev  uint64
	swarmRev   map[string]uint64
}

func newStepActivityCache() *stepActivityCache {
	return &stepActivityCache{
		maxEntries: defaultStepActivityMaxEntries,
		ttl:        defaultStepActivityTTL,
		now:        time.Now,
		ll:         list.New(),
		entries:    make(map[string]*list.Element, 64),
	}
}

func (c *stepActivityCache) nowTime() time.Time {
	if c != nil && c.now != nil {
		return c.now()
	}
	return time.Now()
}

func sanitizeStepSummary(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(min(len(s), maxStepActivityRunes*2))
	prevSpace := false
	for _, r := range s {
		if r == '\n' || r == '\r' || r == '\t' || unicode.IsControl(r) {
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
			continue
		}
		if unicode.IsSpace(r) {
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
			continue
		}
		prevSpace = false
		b.WriteRune(r)
	}
	out := strings.TrimSpace(b.String())
	if utf8.RuneCountInString(out) > maxStepActivityRunes {
		out = trimRunesEllipsis(out, maxStepActivityRunes)
	}
	return out
}

func trimRunesEllipsis(s string, maxRunes int) string {
	if maxRunes <= 1 {
		return "…"
	}
	n := 0
	for i := range s {
		if n == maxRunes-1 {
			return strings.TrimRightFunc(s[:i], unicode.IsSpace) + "…"
		}
		n++
	}
	return s
}

// set stores summary for convID and reports whether the visible summary changed.
// Passing an empty summary clears the entry.
func (c *stepActivityCache) set(convID, summary string) bool {
	if c == nil {
		return false
	}
	cid := strings.TrimSpace(convID)
	if cid == "" {
		return false
	}
	clean := sanitizeStepSummary(summary)
	if clean == "" {
		return c.clear(cid)
	}
	now := c.nowTime()
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[cid]; ok {
		ent := el.Value.(*stepActivityEntry)
		changed := ent.summary != clean
		ent.summary = clean
		ent.updatedAt = now
		c.ll.MoveToFront(el)
		return changed
	}
	for c.ll.Len() >= c.maxEntries {
		oldest := c.ll.Back()
		if oldest == nil {
			break
		}
		c.ll.Remove(oldest)
		delete(c.entries, oldest.Value.(*stepActivityEntry).convID)
	}
	el := c.ll.PushFront(&stepActivityEntry{convID: cid, summary: clean, updatedAt: now})
	c.entries[cid] = el
	return true
}

// setIfEmpty sets summary only when convID has no fresh unexpired entry.
func (c *stepActivityCache) setIfEmpty(convID, summary string) bool {
	if c == nil {
		return false
	}
	cid := strings.TrimSpace(convID)
	clean := sanitizeStepSummary(summary)
	if cid == "" || clean == "" {
		return false
	}
	now := c.nowTime()
	c.mu.Lock()
	if el, ok := c.entries[cid]; ok {
		ent := el.Value.(*stepActivityEntry)
		if now.Sub(ent.updatedAt) <= c.ttl {
			c.mu.Unlock()
			return false
		}
	}
	c.mu.Unlock()
	return c.set(cid, clean)
}

func (c *stepActivityCache) clear(convID string) bool {
	if c == nil {
		return false
	}
	cid := strings.TrimSpace(convID)
	if cid == "" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[cid]
	if !ok {
		return false
	}
	c.ll.Remove(el)
	delete(c.entries, cid)
	return true
}

func (c *stepActivityCache) get(convID string) string {
	if c == nil {
		return ""
	}
	cid := strings.TrimSpace(convID)
	if cid == "" {
		return ""
	}
	now := c.nowTime()
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[cid]
	if !ok {
		return ""
	}
	ent := el.Value.(*stepActivityEntry)
	if now.Sub(ent.updatedAt) > c.ttl {
		c.ll.Remove(el)
		delete(c.entries, cid)
		return ""
	}
	return ent.summary
}

func (c *stepActivityCache) bumpSwarm(swarmID string) uint64 {
	if c == nil || swarmID == "" {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.swarmRev == nil {
		c.swarmRev = make(map[string]uint64, 16)
	}
	if _, exists := c.swarmRev[swarmID]; !exists && len(c.swarmRev) >= maxTrackedActivitySwarms {
		c.globalRev++
		return c.globalRev
	}
	c.swarmRev[swarmID]++
	return c.globalRev + c.swarmRev[swarmID]
}

func (c *stepActivityCache) revForSwarm(swarmID string) uint64 {
	if c == nil || swarmID == "" {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.globalRev + c.swarmRev[swarmID]
}

func argSafeBase(args map[string]any, keys ...string) string {
	if len(args) == 0 {
		return ""
	}
	for _, k := range keys {
		raw, ok := args[k].(string)
		if !ok {
			continue
		}
		trimmed := strings.TrimRight(strings.TrimSpace(raw), "/\\")
		if trimmed == "" || strings.HasPrefix(trimmed, "-") {
			continue
		}
		// Normalize Windows separators as well as POSIX paths.
		norm := strings.ReplaceAll(trimmed, "\\", "/")
		base := strings.TrimSpace(filepath.Base(norm))
		if base == "" || base == "." || base == "/" {
			continue
		}
		if utf8.RuneCountInString(base) > 30 {
			base = trimRunesEllipsis(base, 30)
		}
		return base
	}
	return ""
}

func isSafeCommandToken(tok string) bool {
	if tok == "" || len(tok) > 24 || strings.HasPrefix(tok, "-") {
		return false
	}
	if strings.ContainsAny(tok, "/\\=@:$`'\"|;&<>()[]{}") {
		return false
	}
	for _, r := range tok {
		if !(unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-' || r == '.') {
			return false
		}
	}
	return true
}

func argCommandSummary(args map[string]any) string {
	if len(args) == 0 {
		return "Running command…"
	}
	for _, k := range []string{"CommandLine", "command_line", "command", "cmd"} {
		raw, ok := args[k].(string)
		if !ok {
			continue
		}
		fields := strings.Fields(raw)
		var kept []string
		skipNext := false
		for _, f := range fields {
			if skipNext {
				skipNext = false
				continue
			}
			// Skip leading shell wrappers, env assignments, and directory jumps.
			if len(kept) == 0 {
				if strings.Contains(f, "=") || f == "cd" || f == "&&" || f == "env" || f == "time" || f == "timeout" {
					if f == "cd" || f == "timeout" {
						skipNext = true
					}
					continue
				}
				if f == ";" || f == "||" {
					continue
				}
				base := filepath.Base(strings.ReplaceAll(f, "\\", "/"))
				if isSafeCommandToken(base) {
					kept = append(kept, strings.ToLower(base))
				}
				continue
			}
			if f == "&&" || f == ";" || f == "|" || f == "||" {
				break
			}
			if f == "-C" || f == "--prefix" {
				skipNext = true
				continue
			}
			if strings.HasPrefix(f, "-") {
				continue
			}
			if isSafeCommandToken(f) {
				kept = append(kept, strings.ToLower(f))
			}
			if len(kept) >= 2 {
				break
			}
		}
		if len(kept) > 0 {
			return sanitizeStepSummary("Running " + strings.Join(kept, " ") + "…")
		}
	}
	if ts, ok := args["toolSummary"].(string); ok {
		clean := sanitizeStepSummary(ts)
		if clean != "" && !strings.ContainsAny(clean, "/\\@=$") {
			if utf8.RuneCountInString(clean) > 36 {
				clean = trimRunesEllipsis(clean, 36)
			}
			return clean
		}
	}
	return "Running command…"
}

func normalizeToolName(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if idx := strings.LastIndex(s, "__"); idx >= 0 && idx+2 < len(s) {
		s = s[idx+2:]
	}
	if strings.HasPrefix(s, "mcp_") {
		if idx := strings.Index(s, "_nex_"); idx >= 0 {
			s = s[idx+1:]
		}
	}
	return s
}

// formatToolStepSummary turns a hook PostToolUse payload into a short,
// privacy-safe activity label suitable for graph node footers. Full directory
// paths, raw command arguments, URLs, and error stderr are never returned.
// Returns "" for tools that indicate the member is parking (e.g. nex_wait).
func formatToolStepSummary(toolName string, args map[string]any, errText string) string {
	tool := normalizeToolName(toolName)
	if tool == "" {
		return ""
	}
	if tool == "nex_wait" {
		return ""
	}
	if strings.TrimSpace(errText) != "" {
		return "Retrying step…"
	}
	switch tool {
	case "edit", "edit_file", "replace_file_content", "multi_replace_file_content",
		"write", "write_file", "write_to_file", "create_file", "apply_patch", "str_replace", "notebook_edit":
		if base := argSafeBase(args, "Path", "TargetFile", "AbsolutePath", "file_path", "path", "File"); base != "" {
			return "Editing " + base + "…"
		}
		return "Editing file…"
	case "read", "read_file", "view_file", "view_file_outline", "view_code_item", "open_file", "cat":
		if base := argSafeBase(args, "Path", "AbsolutePath", "file_path", "path", "File"); base != "" {
			return "Reading " + base + "…"
		}
		return "Reading file…"
	case "grep", "grep_search", "ripgrep", "rg", "find", "find_by_name", "glob",
		"list_dir", "ls", "code_search", "search_code", "cs", "search_files":
		if base := argSafeBase(args, "SearchPath", "SearchDirectory", "DirectoryPath", "directory", "path"); base != "" {
			return "Searching " + base + "…"
		}
		return "Searching code…"
	case "search_web", "web_search", "read_url", "read_url_content", "fetch", "web_fetch":
		return "Searching web…"
	case "run_command", "bash", "shell", "exec", "terminal", "command_status":
		return argCommandSummary(args)
	case "nex_work_report":
		return "Submitting report…"
	case "nex_witness_review":
		return "Reviewing work…"
	case "nex_verify_run":
		return "Running verification…"
	case "nex_task_claim":
		return "Claiming task…"
	case "nex_task_create", "nex_task_mutate":
		return "Updating tasks…"
	case "nex_task_resolve":
		return "Resolving task…"
	case "nex_board_post":
		return "Posting to board…"
	case "nex_board_read":
		return "Reading board…"
	case "nex_artifact_read":
		return "Reading artifact…"
	case "nex_worker_spawn":
		return "Spawning worker…"
	case "nex_swarm_init":
		return "Starting child swarm…"
	case "nex_accord_open", "nex_accord_propose", "nex_accord_vote", "nex_accord_resolve", "nex_accord_attest", "nex_accord_promote":
		return "Updating accord…"
	case "nex_workspace":
		return "Checking workspace…"
	case "nex_blackboard_put", "nex_blackboard_query":
		return "Updating blackboard…"
	case "nex_fari":
		return "Syncing with peer…"
	}
	if strings.HasPrefix(tool, "nex_") {
		return "Updating swarm…"
	}
	if ts, ok := args["toolSummary"].(string); ok {
		clean := sanitizeStepSummary(ts)
		if clean != "" && !strings.ContainsAny(clean, "/\\@=$") {
			if utf8.RuneCountInString(clean) > 36 {
				clean = trimRunesEllipsis(clean, 36)
			}
			return clean
		}
	}
	label := strings.TrimSpace(strings.ReplaceAll(strings.TrimPrefix(tool, "mcp_"), "_", " "))
	if label == "" {
		return ""
	}
	if utf8.RuneCountInString(label) > 28 {
		label = trimRunesEllipsis(label, 28)
	}
	return "Running " + label + "…"
}

func (s *Server) notifyStepActivityChanged(convID string) {
	if s == nil || s.stepActivity == nil || s.cfg.Swarms == nil || strings.TrimSpace(convID) == "" {
		return
	}
	snap, _, found := s.cfg.Swarms.ResolveByConversation(convID)
	if !found || snap == nil || snap.SwarmID == "" {
		return
	}
	s.stepActivity.bumpSwarm(snap.SwarmID)
	if s.events == nil || s.events.ActiveCount() == 0 || snap.Status != "active" {
		return
	}
	s.events.publish(ssePendingKey{event: "swarm", target: snap.SwarmID, action: "step_activity"}, sseEvent{
		Event:    "swarm",
		Target:   snap.SwarmID,
		Action:   "step_activity",
		BoardSeq: snap.BoardSeq,
	})
}

func (s *Server) recordToolStepActivity(convID, toolName string, args map[string]any, errText string) {
	if s == nil || s.stepActivity == nil || strings.TrimSpace(convID) == "" {
		return
	}
	summary := formatToolStepSummary(toolName, args, errText)
	if summary == "" {
		if normalizeToolName(toolName) == "nex_wait" && s.stepActivity.clear(convID) {
			s.notifyStepActivityChanged(convID)
		}
		return
	}
	if s.stepActivity.set(convID, summary) {
		s.notifyStepActivityChanged(convID)
	}
}

func (s *Server) seedStepActivityIfEmpty(convID, summary string) {
	if s == nil || s.stepActivity == nil || strings.TrimSpace(convID) == "" {
		return
	}
	if s.stepActivity.setIfEmpty(convID, summary) {
		s.notifyStepActivityChanged(convID)
	}
}

func (s *Server) clearStepActivity(convID string) {
	if s == nil || s.stepActivity == nil || strings.TrimSpace(convID) == "" {
		return
	}
	if s.stepActivity.clear(convID) {
		s.notifyStepActivityChanged(convID)
	}
}

func (s *Server) annotateUISwarmStepActivity(proj *uiSwarmSnapshot) {
	if s == nil || s.stepActivity == nil || proj == nil || len(proj.Members) == 0 {
		return
	}
	for _, m := range proj.Members {
		if m == nil || m.ConversationID == "" {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(m.State), "working") {
			m.LastStepSummary = s.stepActivity.get(m.ConversationID)
		} else if m.LastStepSummary != "" {
			m.LastStepSummary = ""
		}
	}
}
