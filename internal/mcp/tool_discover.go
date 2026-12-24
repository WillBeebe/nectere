package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"unicode"
)

const (
	// EnvMCPSchemaRoots overrides the OS path-list of MCP schema root directories
	// scanned by nex_tool_discover (defaults to ~/.gemini/antigravity/mcp).
	EnvMCPSchemaRoots = "NECTERE_MCP_SCHEMA_ROOTS"

	// EnvMCPServerName overrides the canonical MCP server name used when indexing
	// live Nectere tool definitions (defaults to "nectere").
	EnvMCPServerName = "NECTERE_MCP_SERVER_NAME"

	defaultDiscoverLimit = 6
	maxDiscoverLimit     = 15
	maxIndexedTools      = 1000
)

// ToolDiscoverParam summarizes one tool parameter concisely to save prompt tokens.
type ToolDiscoverParam struct {
	Name        string `json:"name"`
	Type        string `json:"type,omitempty"`
	Required    bool   `json:"required,omitempty"`
	Description string `json:"description,omitempty"`
}

// ToolDiscoverMatch is one ranked cross-plugin tool match returned by nex_tool_discover.
type ToolDiscoverMatch struct {
	ServerName       string              `json:"server_name"`
	ToolName         string              `json:"tool_name"`
	Tier             string              `json:"tier"`
	Score            int                 `json:"score"`
	Summary          string              `json:"summary"`
	ServerHint       string              `json:"server_hint,omitempty"`
	RequiredParams   []string            `json:"required_params,omitempty"`
	KeyParams        []ToolDiscoverParam `json:"key_params,omitempty"`
	MatchedTerms     []string            `json:"matched_terms,omitempty"`
	CallHint         string              `json:"call_hint"`
	InputSchema      map[string]any      `json:"input_schema,omitempty"`
	PolicyReason     string              `json:"policy_reason,omitempty"`
	PolicySourceHash string              `json:"policy_source_sha256,omitempty"`
}

// ToolDiscoverResult is the structured payload returned by nex_tool_discover.
type ToolDiscoverResult struct {
	Query         string              `json:"query"`
	Role          string              `json:"role"`
	TotalIndexed  int                 `json:"total_indexed"`
	ServersCount  int                 `json:"servers_count"`
	ReturnedCount int                 `json:"returned_count"`
	Matches       []ToolDiscoverMatch `json:"matches"`
}

type indexedTool struct {
	ServerName     string
	ToolName       string
	Description    string
	ServerHint     string
	RequiredParams []string
	Params         []ToolDiscoverParam
	InputSchema    map[string]any
	IsNectere      bool
	IsMutating     bool

	nameTokens map[string]struct{}
	srvTokens  map[string]struct{}
	argTokens  map[string]struct{}
	descTokens map[string]struct{}
}

type toolIndexSnapshot struct {
	fingerprint string
	tools       []indexedTool
	docFreq     map[string]int
	serverCount int
}

var (
	toolIndexMu    sync.RWMutex
	toolIndexCache *toolIndexSnapshot
)

var discoverStopWords = map[string]bool{
	"a": true, "an": true, "and": true, "are": true, "as": true, "at": true,
	"be": true, "by": true, "for": true, "from": true, "how": true, "i": true,
	"in": true, "is": true, "it": true, "me": true, "my": true, "need": true,
	"of": true, "on": true, "or": true, "please": true, "that": true, "the": true,
	"this": true, "to": true, "tool": true, "tools": true, "use": true, "want": true,
	"what": true, "which": true, "with": true,
}

var discoverSynonyms = map[string][]string{
	"email":        {"gmail", "mail", "thread", "message", "inbox", "draft"},
	"mail":         {"gmail", "email", "thread", "inbox", "draft"},
	"inbox":        {"gmail", "thread", "message"},
	"gmail":        {"email", "thread", "message", "draft"},
	"chat":         {"space", "conversation", "message", "dm", "room"},
	"dm":           {"chat", "conversation", "message"},
	"space":        {"chat", "conversation", "room"},
	"doc":          {"docs", "document", "gdoc", "review", "diff", "comment", "suggestion"},
	"docs":         {"doc", "document", "review", "diff", "comment"},
	"document":     {"doc", "docs", "review", "comment"},
	"sheet":        {"sheets", "spreadsheet", "cell", "values", "formula", "range"},
	"spreadsheet":  {"sheets", "sheet", "values", "cell", "formula"},
	"slide":        {"slides", "presentation", "deck"},
	"deck":         {"slides", "presentation", "slide"},
	"calendar":     {"event", "schedule", "meeting", "rsvp", "busy"},
	"meeting":      {"calendar", "event", "schedule"},
	"drive":        {"file", "folder", "export", "permission", "share"},
	"browser":      {"chrome", "devtools", "page", "dom", "console", "network", "screenshot"},
	"dom":          {"chrome", "devtools", "snapshot", "element", "page"},
	"swarm":        {"nectere", "nex", "worker", "verifier", "task", "board", "accord"},
	"worker":       {"nectere", "spawn", "claim", "report", "swarm"},
	"verifier":     {"nectere", "witness", "review", "dissent", "artifact"},
	"build":        {"verify", "test", "broker", "sandbox", "compute"},
	"test":         {"verify", "build", "sandbox"},
	"remote":       {"federation", "peers", "comlink", "compute", "join"},
	"workload":     {"hygiene", "vector", "gcp", "consumption"},
	"vector":       {"workload", "hygiene"},
	"comment":      {"review", "suggestion", "thread", "docs"},
	"diff":         {"review", "upsert", "apply", "docs"},
	"diagram":      {"svg", "stage", "review", "docs"},
	"message":      {"chat", "gmail", "send", "reply", "post"},
	"search":       {"find", "list", "query", "lookup"},
	"find":         {"search", "list", "query"},
	"edit":         {"update", "modify", "apply", "patch", "write", "upsert"},
	"create":       {"new", "add", "open", "init", "draft", "spawn"},
	"delete":       {"remove", "trash", "kill", "cancel"},
}

var readVerbs = map[string]bool{
	"get": true, "list": true, "read": true, "search": true, "query": true,
	"inspect": true, "status": true, "check": true, "show": true, "find": true,
	"view": true, "fetch": true, "verify": true, "export": true, "inbox": true,
}

var writeVerbs = map[string]bool{
	"send": true, "create": true, "update": true, "edit": true, "delete": true,
	"trash": true, "remove": true, "apply": true, "post": true, "put": true,
	"write": true, "spawn": true, "mutate": true, "resolve": true, "reply": true,
	"forward": true, "schedule": true, "append": true, "clear": true, "upsert": true,
	"settle": true, "vote": true, "claim": true, "report": true,
}

func defaultMCPSchemaRoots() []string {
	if raw := strings.TrimSpace(os.Getenv(EnvMCPSchemaRoots)); raw != "" {
		var out []string
		for _, p := range filepath.SplitList(raw) {
			p = strings.TrimSpace(p)
			if p != "" {
				out = append(out, filepath.Clean(p))
			}
		}
		return out
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return nil
	}
	var roots []string
	for _, rel := range []string{
		filepath.Join(".gemini", "antigravity", "mcp"),
	} {
		cand := filepath.Join(home, rel)
		if info, stErr := os.Stat(cand); stErr == nil && info.IsDir() {
			roots = append(roots, cand)
		}
	}
	return roots
}

func loadCrossPluginToolIndex(roots []string) *toolIndexSnapshot {
	fpParts := make([]string, 0, len(roots)*4+2)
	fpParts = append(fpParts, fmt.Sprintf("nectere:%d", len(ToolDefinitions())))
	for _, root := range roots {
		if st, err := os.Stat(root); err == nil {
			fpParts = append(fpParts, fmt.Sprintf("%s:%d", root, st.ModTime().UnixNano()))
			if entries, err := os.ReadDir(root); err == nil {
				for _, e := range entries {
					if !e.IsDir() {
						continue
					}
					if sub, sErr := os.Stat(filepath.Join(root, e.Name())); sErr == nil {
						fpParts = append(fpParts, fmt.Sprintf("%s/%s:%d", root, e.Name(), sub.ModTime().UnixNano()))
					}
				}
			}
		}
	}
	fp := strings.Join(fpParts, "|")

	toolIndexMu.RLock()
	if toolIndexCache != nil && toolIndexCache.fingerprint == fp {
		snap := toolIndexCache
		toolIndexMu.RUnlock()
		return snap
	}
	toolIndexMu.RUnlock()

	snap := buildCrossPluginToolIndex(roots, fp)
	toolIndexMu.Lock()
	toolIndexCache = snap
	toolIndexMu.Unlock()
	return snap
}

func buildCrossPluginToolIndex(roots []string, fp string) *toolIndexSnapshot {
	seen := make(map[string]bool, 256)
	servers := make(map[string]bool, 32)
	tools := make([]indexedTool, 0, 256)

	// 1. Always index live Nectere ToolDefinitions first so live tools stay fresh.
	nectereServer := strings.TrimSpace(os.Getenv(EnvMCPServerName))
	if nectereServer == "" {
		nectereServer = "nectere"
	}
	for _, def := range ToolDefinitions() {
		key := nectereServer + "/" + def.Name
		seen[key] = true
		servers[nectereServer] = true
		tools = append(tools, indexToolDef(nectereServer, def.Name, def.Description, "", def.InputSchema, true))
	}

	// 2. Scan installed MCP plugin schema directories on disk.
	hasCanonicalNectere := false
	for _, root := range roots {
		if _, err := os.Stat(filepath.Join(root, nectereServer)); err == nil {
			hasCanonicalNectere = true
		}
	}

	for _, root := range roots {
		entries, err := os.ReadDir(root)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
				continue
			}
			srvName := e.Name()
			// Skip retired/typo duplicate Nectere directory when canonical dir exists.
			if hasCanonicalNectere && strings.HasSuffix(srvName, "_nectare") {
				continue
			}
			srvDir := filepath.Join(root, srvName)
			srvHint := readServerHint(filepath.Join(srvDir, "instructions.md"))
			files, err := os.ReadDir(srvDir)
			if err != nil {
				continue
			}
			for _, f := range files {
				if f.IsDir() || !strings.HasSuffix(f.Name(), ".json") {
					continue
				}
				if len(tools) >= maxIndexedTools {
					break
				}
				raw, err := os.ReadFile(filepath.Join(srvDir, f.Name()))
				if err != nil || len(raw) == 0 || len(raw) > 512<<10 {
					continue
				}
				var doc struct {
					Name        string         `json:"name"`
					Description string         `json:"description"`
					Parameters  map[string]any `json:"parameters"`
					InputSchema map[string]any `json:"inputSchema"`
				}
				if err := json.Unmarshal(raw, &doc); err != nil {
					continue
				}
				toolName := strings.TrimSpace(doc.Name)
				if toolName == "" {
					toolName = strings.TrimSuffix(f.Name(), ".json")
				}
				key := srvName + "/" + toolName
				if seen[key] {
					continue
				}
				seen[key] = true
				servers[srvName] = true
				schema := doc.InputSchema
				if schema == nil {
					schema = doc.Parameters
				}
				isNex := srvName == nectereServer || strings.HasPrefix(toolName, "nex_")
				tools = append(tools, indexToolDef(srvName, toolName, doc.Description, srvHint, schema, isNex))
			}
		}
	}

	docFreq := make(map[string]int, 1024)
	for _, t := range tools {
		docTerms := make(map[string]struct{}, len(t.nameTokens)+len(t.srvTokens)+len(t.argTokens)+len(t.descTokens))
		for tok := range t.nameTokens {
			docTerms[tok] = struct{}{}
		}
		for tok := range t.srvTokens {
			docTerms[tok] = struct{}{}
		}
		for tok := range t.argTokens {
			docTerms[tok] = struct{}{}
		}
		for tok := range t.descTokens {
			docTerms[tok] = struct{}{}
		}
		for tok := range docTerms {
			docFreq[tok]++
		}
	}
	return &toolIndexSnapshot{
		fingerprint: fp,
		tools:       tools,
		docFreq:     docFreq,
		serverCount: len(servers),
	}
}

func readServerHint(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil || len(raw) == 0 {
		return ""
	}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(strings.TrimLeft(line, "#*- "))
		if len(line) >= 12 {
			if len(line) > 140 {
				line = line[:137] + "..."
			}
			return line
		}
	}
	return ""
}

func indexToolDef(serverName, toolName, desc, srvHint string, schema map[string]any, isNectere bool) indexedTool {
	reqSet := make(map[string]bool)
	var reqList []string
	if schema != nil {
		switch req := schema["required"].(type) {
		case []string:
			for _, r := range req {
				if r != "" && !reqSet[r] {
					reqSet[r] = true
					reqList = append(reqList, r)
				}
			}
		case []any:
			for _, rv := range req {
				if r, ok := rv.(string); ok && r != "" && !reqSet[r] {
					reqSet[r] = true
					reqList = append(reqList, r)
				}
			}
		}
	}
	sort.Strings(reqList)

	var params []ToolDiscoverParam
	var argBuf strings.Builder
	if schema != nil {
		if props, ok := schema["properties"].(map[string]any); ok {
			keys := make([]string, 0, len(props))
			for k := range props {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				argBuf.WriteByte(' ')
				argBuf.WriteString(k)
				pm, _ := props[k].(map[string]any)
				typ, _ := pm["type"].(string)
				pdesc, _ := pm["description"].(string)
				argBuf.WriteByte(' ')
				argBuf.WriteString(firstSentence(pdesc, 96))
				params = append(params, ToolDiscoverParam{
					Name:        k,
					Type:        typ,
					Required:    reqSet[k],
					Description: firstSentence(pdesc, 90),
				})
			}
		}
	}
	// Put required params first, then alphabetical.
	slices.SortStableFunc(params, func(a, b ToolDiscoverParam) int {
		if a.Required != b.Required {
			if a.Required {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Name, b.Name)
	})

	nameToks := tokenizeToSet(toolName)
	isMutating := false
	for tok := range nameToks {
		if writeVerbs[tok] {
			isMutating = true
			break
		}
	}
	// Read-only Nectere tools like nex_witness_review are allowed for verifiers even if named review.
	if toolName == "nex_witness_review" || toolName == "nex_tool_discover" || toolName == "nex_wait" || toolName == "nex_verify_run" {
		isMutating = false
	}

	return indexedTool{
		ServerName:     serverName,
		ToolName:       toolName,
		Description:    strings.TrimSpace(desc),
		ServerHint:     srvHint,
		RequiredParams: reqList,
		Params:         params,
		InputSchema:    schema,
		IsNectere:      isNectere,
		IsMutating:     isMutating,
		nameTokens:     nameToks,
		srvTokens:      tokenizeToSet(serverName + " " + srvHint),
		argTokens:      tokenizeToSet(argBuf.String()),
		descTokens:     tokenizeToSet(firstSentence(desc, 400)),
	}
}

func tokenizeToSet(raw string) map[string]struct{} {
	out := make(map[string]struct{}, 16)
	var cur []rune
	flush := func() {
		if len(cur) == 0 {
			return
		}
		tok := strings.ToLower(string(cur))
		cur = cur[:0]
		if len(tok) < 2 || discoverStopWords[tok] {
			return
		}
		out[tok] = struct{}{}
		if stem := simpleStem(tok); len(stem) >= 2 && stem != tok {
			out[stem] = struct{}{}
		}
	}
	runes := []rune(raw)
	for i, r := range runes {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			flush()
			continue
		}
		// Split camelCase boundaries (e.g. searchThreads -> search, threads).
		if i > 0 && unicode.IsUpper(r) && unicode.IsLower(runes[i-1]) {
			flush()
		}
		cur = append(cur, r)
	}
	flush()
	return out
}

func simpleStem(tok string) string {
	switch {
	case len(tok) > 5 && strings.HasSuffix(tok, "ing"):
		return tok[:len(tok)-3]
	case len(tok) > 4 && strings.HasSuffix(tok, "ies"):
		return tok[:len(tok)-3] + "y"
	case len(tok) > 4 && strings.HasSuffix(tok, "ed"):
		return tok[:len(tok)-2]
	case len(tok) > 3 && strings.HasSuffix(tok, "es") && !strings.HasSuffix(tok, "ses"):
		return tok[:len(tok)-1]
	case len(tok) > 3 && strings.HasSuffix(tok, "s") && !strings.HasSuffix(tok, "ss"):
		return tok[:len(tok)-1]
	}
	return tok
}

func firstSentence(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if idx := strings.IndexByte(s, '\n'); idx >= 0 {
		s = strings.TrimSpace(s[:idx])
	}
	if len(s) > maxLen {
		if cut := strings.LastIndexByte(s[:maxLen-3], ' '); cut > maxLen/2 {
			return strings.TrimSpace(s[:cut]) + "..."
		}
		return strings.TrimSpace(s[:maxLen-3]) + "..."
	}
	return s
}

func scoreBandForDiscover(score int) string {
	switch {
	case score >= 75:
		return "exact"
	case score >= 45:
		return "strong"
	case score >= 22:
		return "moderate"
	case score >= 10:
		return "weak"
	default:
		return "none"
	}
}

// DiscoverTools ranks cross-plugin MCP tools for a natural-language intent
// using Cogitamus-style weighted token/synonym scoring and the compiled Fari 2
// tool_discover_tier policy.
func DiscoverTools(roots []string, query, role string, serverFilter []string, limit int, includeSchema, includeWeak bool) (ToolDiscoverResult, error) {
	query = strings.TrimSpace(query)
	if query == "" {
		return ToolDiscoverResult{}, errors.New("query is required")
	}
	if limit <= 0 {
		limit = defaultDiscoverLimit
	}
	if limit > maxDiscoverLimit {
		limit = maxDiscoverLimit
	}
	normRole := NormalizeMCPProfile(role)
	if strings.EqualFold(strings.TrimSpace(role), "dynamic") {
		normRole = MCPProfileAll
	}

	snap := loadCrossPluginToolIndex(roots)
	qBase := tokenizeToSet(query)
	qExpanded := make(map[string]float64, len(qBase)*3)
	qWantsRead, qWantsWrite := false, false
	for tok := range qBase {
		qExpanded[tok] = 1.0
		if readVerbs[tok] {
			qWantsRead = true
		}
		if writeVerbs[tok] {
			qWantsWrite = true
		}
		for _, syn := range discoverSynonyms[tok] {
			if _, exists := qExpanded[syn]; !exists {
				qExpanded[syn] = 0.55
			}
		}
	}

	lowQuery := strings.ToLower(query)
	srvFilter := make(map[string]bool, len(serverFilter))
	for _, s := range serverFilter {
		if s = strings.ToLower(strings.TrimSpace(s)); s != "" {
			srvFilter[s] = true
		}
	}

	totalDocs := float64(max(1, len(snap.tools)))
	type scoredCand struct {
		match ToolDiscoverMatch
		raw   float64
	}
	cands := make([]scoredCand, 0, 32)

	for _, t := range snap.tools {
		if len(srvFilter) > 0 {
			lowSrv := strings.ToLower(t.ServerName)
			matchedSrv := srvFilter[lowSrv]
			if !matchedSrv {
				for f := range srvFilter {
					if strings.Contains(lowSrv, f) {
						matchedSrv = true
						break
					}
				}
			}
			if !matchedSrv {
				continue
			}
		}

		// Check role eligibility via Nectere's profile rules and read-only verifier safety.
		roleAllowed := true
		if t.IsNectere && normRole != MCPProfileAll && normRole != MCPProfileDynamic {
			roleAllowed = ToolAllowedInProfile(t.ToolName, normRole)
		}
		if normRole == MCPProfileVerifier && t.IsMutating {
			roleAllowed = false
		}

		var rawScore float64
		var matchedTerms []string
		lowTool := strings.ToLower(t.ToolName)
		if strings.Contains(lowQuery, lowTool) || lowQuery == lowTool {
			rawScore += 45.0
			matchedTerms = append(matchedTerms, t.ToolName)
		}
		for tok, weight := range qExpanded {
			idf := 1.0 + math.Log((totalDocs+1.0)/float64(snap.docFreq[tok]+1))
			hit := false
			if _, ok := t.nameTokens[tok]; ok {
				rawScore += 4.2 * weight * idf
				hit = true
			}
			if _, ok := t.srvTokens[tok]; ok {
				rawScore += 2.2 * weight * idf
				hit = true
			}
			if _, ok := t.argTokens[tok]; ok {
				rawScore += 1.6 * weight * idf
				hit = true
			}
			if _, ok := t.descTokens[tok]; ok {
				rawScore += 1.1 * weight * idf
				hit = true
			}
			if hit && weight >= 1.0 {
				matchedTerms = append(matchedTerms, tok)
			}
		}
		if rawScore <= 0 {
			continue
		}
		if qWantsWrite && !qWantsRead && t.IsMutating {
			rawScore *= 1.15
		} else if qWantsRead && !qWantsWrite && !t.IsMutating {
			rawScore *= 1.10
		}

		normScore := int(math.Min(100, math.Round(rawScore*3.2)))
		band := scoreBandForDiscover(normScore)

		in := DefaultDecideToolDiscoverTierInput()
		in.ScoreBand = band
		in.RoleAllowed = roleAllowed
		in.IncludeWeak = includeWeak
		decision, err := DecideToolDiscoverTier(in)
		if err != nil || decision.Ruling != "grant" {
			continue
		}

		sort.Strings(matchedTerms)
		keyParams := t.Params
		if !includeSchema && len(keyParams) > 6 {
			keyParams = keyParams[:6]
		}
		m := ToolDiscoverMatch{
			ServerName:       t.ServerName,
			ToolName:         t.ToolName,
			Tier:             decision.Value,
			Score:            normScore,
			Summary:          firstSentence(t.Description, 140),
			ServerHint:       t.ServerHint,
			RequiredParams:   t.RequiredParams,
			KeyParams:        keyParams,
			MatchedTerms:     matchedTerms,
			CallHint:         fmt.Sprintf(`call_mcp_tool(ServerName=%q, ToolName=%q, Arguments={...})`, t.ServerName, t.ToolName),
			PolicyReason:     decision.Reason,
			PolicySourceHash: decision.SourceSHA256(),
		}
		if includeSchema {
			m.InputSchema = t.InputSchema
		}
		cands = append(cands, scoredCand{match: m, raw: rawScore})
	}

	slices.SortFunc(cands, func(a, b scoredCand) int {
		if a.match.Score != b.match.Score {
			if a.match.Score > b.match.Score {
				return -1
			}
			return 1
		}
		if a.raw != b.raw {
			if a.raw > b.raw {
				return -1
			}
			return 1
		}
		if c := strings.Compare(a.match.ServerName, b.match.ServerName); c != 0 {
			return c
		}
		return strings.Compare(a.match.ToolName, b.match.ToolName)
	})

	if len(cands) > limit {
		cands = cands[:limit]
	}
	matches := make([]ToolDiscoverMatch, len(cands))
	for i, c := range cands {
		matches[i] = c.match
	}
	return ToolDiscoverResult{
		Query:         query,
		Role:          normRole,
		TotalIndexed:  len(snap.tools),
		ServersCount:  snap.serverCount,
		ReturnedCount: len(matches),
		Matches:       matches,
	}, nil
}

func (e *Executor) dispatchToolDiscover(_ context.Context, callerConvID string, args map[string]any) (any, string, error) {
	query := strArg(args, "query")
	role := strArg(args, "role")
	if role == "" && e != nil && e.Swarms != nil && callerConvID != "" {
		if sid, err := e.Swarms.ResolveTargetSwarm(callerConvID, strArg(args, "swarm_id"), "nex_tool_discover", "", "", ""); err == nil && sid != "" {
			if snap, ok := e.Swarms.GetSwarm(sid); ok && snap != nil {
				for _, m := range snap.Members {
					if m != nil && m.ConversationID == callerConvID {
						role = m.Role
						break
					}
				}
			}
		}
	}
	servers := strSliceArg(args, "servers")
	limit := intArg(args, "limit")
	if limit <= 0 {
		limit = defaultDiscoverLimit
	}
	includeSchema := boolArg(args, "include_schema")
	includeWeak := boolArg(args, "include_weak")

	res, err := DiscoverTools(defaultMCPSchemaRoots(), query, role, servers, limit, includeSchema, includeWeak)
	if err != nil {
		return nil, "", err
	}

	var b strings.Builder
	fmt.Fprintf(&b, "Discovered %d/%d tools across %d MCP servers for %q (role=%s):\n",
		res.ReturnedCount, res.TotalIndexed, res.ServersCount, res.Query, res.Role)
	for i, m := range res.Matches {
		var pParts []string
		for _, p := range m.KeyParams {
			lbl := p.Name
			if p.Type != "" {
				lbl += ":" + p.Type
			}
			if p.Required {
				lbl += "*"
			}
			pParts = append(pParts, lbl)
		}
		fmt.Fprintf(&b, "%d. [%s · %d] `%s` / `%s` — %s\n   args: (%s)\n   call: `%s`\n",
			i+1, m.Tier, m.Score, m.ServerName, m.ToolName, m.Summary, strings.Join(pParts, ", "), m.CallHint)
	}
	if len(res.Matches) == 0 {
		b.WriteString("No high-confidence tool matches found. Retry with broader keywords or include_weak=true.\n")
	}
	return res, b.String(), nil
}
