package mcp

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// ArgSchemaIssue describes a concrete schema coercion/validation failure with an
// actionable JSON-path hint (e.g. ".tasks.0", ".max_bytes", ".slot").
type ArgSchemaIssue struct {
	Path     string `json:"path"`
	Expected string `json:"expected"`
	Got      string `json:"got"`
	Hint     string `json:"hint"`
}

// ArgCoercionError is returned when tool arguments fail schema coercion or type
// validation, carrying structured actionable hints per field path.
type ArgCoercionError struct {
	Tool   string           `json:"tool"`
	Issues []ArgSchemaIssue `json:"issues"`
}

func (e *ArgCoercionError) Error() string {
	if e == nil || len(e.Issues) == 0 {
		return "invalid tool arguments"
	}
	first := e.Issues[0]
	var b strings.Builder
	fmt.Fprintf(&b, "invalid arguments for %s at %s: expected %s, got %s — %s",
		e.Tool, first.Path, first.Expected, first.Got, first.Hint)
	if len(e.Issues) > 1 {
		fmt.Fprintf(&b, " (+%d more schema issue(s))", len(e.Issues)-1)
	}
	return b.String()
}

var (
	toolSchemasOnce sync.Once
	toolSchemasMap  map[string]map[string]any
)

func schemaForTool(name string) map[string]any {
	toolSchemasOnce.Do(func() {
		defs := ToolDefinitions()
		m := make(map[string]map[string]any, len(defs))
		for _, d := range defs {
			if d.Name != "" && d.InputSchema != nil {
				m[d.Name] = d.InputSchema
			}
		}
		toolSchemasMap = m
	})
	return toolSchemasMap[name]
}

// isTrimmedIdentifierKey identifies scalar/array fields whose values are names,
// slugs, IDs, enums, or paths where leading/trailing whitespace is always accidental.
func isTrimmedIdentifierKey(k string) bool {
	switch k {
	case "swarm_id", "child_swarm_id", "parent_swarm_id",
		"from_swarm_id", "to_swarm_id", "directive_id", "member", "ratification_protocol_id",
		"task_name", "parent_task_name", "name", "assignee", "reassign_to",
		"witness", "author", "mention", "from", "to", "to_member",
		"role", "agent", "required_agent", "reserve_for_agent",
		"gate_id", "source_gate_id", "target_gate_id", "id",
		"domain", "channel", "thread_id", "slot", "digest", "ws_key",
		"event_id", "fork_from", "comlink_peer", "action", "outcome",
		"verdict", "position", "privacy", "ballot_mode", "dissent_policy",
		"cost_tier", "permission_policy", "path_lease_mode",
		"witness_strategy", "wake_mode", "format", "kind", "intent",
		"status", "media_type", "workspace", "transport", "model",
		"task_prefix", "file_prefix", "file", "path", "blackboard_id",
		"evidence_id", "actor_id", "op", "sha256", "branch", "commit_sha",
		"supersedes_id", "evidence_ref", "notify_channel", "from_label",
		"label", "root_conv_id", "caller_conv_id",
		"effect_id", "namespace", "idempotency_key", "accord_id", "accord_head",
		"winning_option_id", "winning_commitment", "effect_type", "target", "phase",
		"target_family", "target_bucket", "preferred_role",
		"goal_store_mode", "consensus_mode", "review_severity", "challenge_digest",
		"causal_stage_id", "speculative_group", "speculative_attempt_id",
		"host_kind", "preferred_host_kind", "required_host_kind", "provider_family",
		"node_selector", "preferred_node_selector", "tolerations",
		"host_peer", "peer", "profile", "request_id", "out_dir", "hook", "status_filter", "primary_question_id",
		"on_skip", "workspace_dir", "workspace_key", "base_commit_sha", "tree_sha256", "pkg_closure_hash",
		// array element containers:
		"names", "witnesses", "required_witnesses", "witness_pool", "voters",
		"subcommittee_members", "derive_from_tasks", "evidence_tasks",
		"require_evidence_tasks", "veto_evidence_ids", "option_ids",
		"task_names", "digests", "outputs", "owned_paths", "read_paths",
		"capability_tags", "subscriptions", "child_swarm_ids",
		"extra_mandatory_roles", "files", "paths", "workspace_uris",
		"kinds", "actions", "notify", "scoped_paths", "escalation_ladder",
		"outcomes", "dispositions", "tasks", "superseded_by", "rewire_to",
		"threshold_authorities", "authority_members":
		return true
	}
	return false
}

// expandDottedArgPaths expands flat dotted keys (such as "tasks.0": {...} or
// "tasks.0.name": "t1") into nested slice/map structures before alias and schema coercion.
func expandDottedArgPaths(args map[string]any, note func(string)) {
	var dotted []string
	for k := range args {
		if strings.Contains(k, ".") && !strings.HasPrefix(k, "_") {
			dotted = append(dotted, k)
		}
	}
	if len(dotted) == 0 {
		return
	}
	sort.Strings(dotted)
	for _, fullKey := range dotted {
		val := args[fullKey]
		parts := strings.Split(fullKey, ".")
		// Only expand when every segment is non-empty and at least one segment is
		// a non-negative integer index or the first segment is a known container.
		valid := true
		hasIdx := false
		for i, seg := range parts {
			seg = strings.TrimSpace(seg)
			parts[i] = seg
			if seg == "" {
				valid = false
				break
			}
			if idx, err := strconv.Atoi(seg); err == nil && idx >= 0 && idx < 1024 {
				hasIdx = true
			}
		}
		if !valid || !hasIdx {
			continue
		}
		if setNestedPath(args, parts, val) {
			delete(args, fullKey)
			note(fullKey + "->nested")
		}
	}
}

func setNestedPath(root map[string]any, parts []string, val any) bool {
	if len(parts) < 2 {
		return false
	}
	var cur any = root
	for i := 0; i < len(parts)-1; i++ {
		seg := parts[i]
		nextSeg := parts[i+1]
		nextIdx, nextIsIdx := parseSliceIdx(nextSeg)

		switch node := cur.(type) {
		case map[string]any:
			if nextIsIdx {
				var sl []any
				switch ex := node[seg].(type) {
				case []any:
					sl = ex
				case nil:
					sl = make([]any, nextIdx+1)
				default:
					return false
				}
				if nextIdx >= len(sl) {
					grown := make([]any, nextIdx+1)
					copy(grown, sl)
					sl = grown
				}
				node[seg] = sl
				cur = sl
			} else {
				sub, ok := node[seg].(map[string]any)
				if !ok {
					if node[seg] != nil {
						return false
					}
					sub = make(map[string]any)
					node[seg] = sub
				}
				cur = sub
			}
		case []any:
			idx, isIdx := parseSliceIdx(seg)
			if !isIdx || idx >= len(node) {
				return false
			}
			if nextIsIdx {
				var sl []any
				switch ex := node[idx].(type) {
				case []any:
					sl = ex
				case nil:
					sl = make([]any, nextIdx+1)
				default:
					return false
				}
				if nextIdx >= len(sl) {
					grown := make([]any, nextIdx+1)
					copy(grown, sl)
					sl = grown
				}
				node[idx] = sl
				cur = sl
			} else {
				sub, ok := node[idx].(map[string]any)
				if !ok {
					if node[idx] != nil {
						return false
					}
					sub = make(map[string]any)
					node[idx] = sub
				}
				cur = sub
			}
		default:
			return false
		}
	}

	last := parts[len(parts)-1]
	switch node := cur.(type) {
	case map[string]any:
		if _, exists := node[last]; !exists {
			node[last] = val
		}
		return true
	case []any:
		idx, isIdx := parseSliceIdx(last)
		if !isIdx || idx >= len(node) {
			return false
		}
		if node[idx] == nil {
			node[idx] = val
		}
		return true
	default:
		return false
	}
}

func parseSliceIdx(s string) (int, bool) {
	if s == "" {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	idx, err := strconv.Atoi(s)
	if err != nil || idx < 0 || idx >= 1024 {
		return 0, false
	}
	return idx, true
}

func tryIndexedMapToSlice(m map[string]any) ([]any, bool) {
	if len(m) == 0 {
		return nil, false
	}
	maxIdx := -1
	parsed := make(map[int]any, len(m))
	for k, v := range m {
		idx, ok := parseSliceIdx(strings.TrimSpace(k))
		if !ok {
			return nil, false
		}
		parsed[idx] = v
		if idx > maxIdx {
			maxIdx = idx
		}
	}
	if maxIdx < 0 || maxIdx >= len(m)*2+4 || maxIdx >= 1024 {
		return nil, false
	}
	out := make([]any, maxIdx+1)
	for idx, v := range parsed {
		out[idx] = v
	}
	// Compact trailing/sparse nils only if contiguous from 0..maxIdx; if sparse, keep non-nil in index order.
	if len(parsed) == maxIdx+1 {
		return out, true
	}
	compact := make([]any, 0, len(parsed))
	for i := 0; i <= maxIdx; i++ {
		if v, exists := parsed[i]; exists {
			compact = append(compact, v)
		}
	}
	return compact, true
}

// preCoerceArrayContainers converts stringified JSON arrays, indexed maps ({"0":...}),
// and single-object wrappers into []any BEFORE normalizeToolArgs runs rewriteNestedMaps.
func preCoerceArrayContainers(name string, args map[string]any, keys []string, note func(string)) {
	schema := schemaForTool(name)
	var props map[string]any
	if schema != nil {
		props, _ = schema["properties"].(map[string]any)
	}
	for _, k := range keys {
		raw, exists := args[k]
		if !exists || raw == nil {
			continue
		}
		var itemAllowsObj bool
		if props != nil {
			if p, ok := props[k].(map[string]any); ok {
				if items, ok := p["items"].(map[string]any); ok {
					itemAllowsObj = schemaAcceptsType(items, "object")
				} else {
					itemAllowsObj = true
				}
			}
		}
		switch v := raw.(type) {
		case string:
			trimmed := strings.TrimSpace(v)
			if strings.HasPrefix(trimmed, "[") {
				var sl []any
				if json.Unmarshal([]byte(trimmed), &sl) == nil {
					args[k] = sl
					note("." + k + ":json_str->array")
				}
			} else if itemAllowsObj && strings.HasPrefix(trimmed, "{") {
				var obj map[string]any
				if json.Unmarshal([]byte(trimmed), &obj) == nil {
					args[k] = []any{obj}
					note("." + k + ":json_obj_str->array")
				}
			}
		case map[string]any:
			if sl, ok := tryIndexedMapToSlice(v); ok {
				args[k] = sl
				note("." + k + ":indexed_map->array")
			} else if itemAllowsObj {
				args[k] = []any{v}
				note("." + k + ":obj->array")
			}
		}
	}
}

// coerceToolArgs validates and coerces args recursively against ToolDefinitions()
// schema for tool `name`, recording applied coercions via note and returning a
// structured *ArgCoercionError on unrecoverable schema mismatches.
func coerceToolArgs(name string, args map[string]any, note func(string)) error {
	schema := schemaForTool(name)
	if schema == nil || args == nil {
		return nil
	}
	var issues []ArgSchemaIssue
	coerceObjectProps(name, args, schema, "", note, &issues)
	if len(issues) > 0 {
		return &ArgCoercionError{Tool: name, Issues: issues}
	}
	return nil
}

func coerceObjectProps(toolName string, m map[string]any, schema map[string]any, basePath string, note func(string), issues *[]ArgSchemaIssue) {
	coerceObjectPropsCOW(toolName, m, schema, basePath, false, note, issues)
}

// coerceObjectPropsCOW validates/coerces properties of m. When copyOnWrite is true
// (used for nested objects), m is not cloned or mutated unless a property value
// actually changes; when copyOnWrite is false (top-level args), m is mutated in place.
func coerceObjectPropsCOW(toolName string, m map[string]any, schema map[string]any, basePath string, copyOnWrite bool, note func(string), issues *[]ArgSchemaIssue) (map[string]any, bool) {
	if m == nil || schema == nil {
		return m, false
	}
	props, _ := schema["properties"].(map[string]any)
	addProps, hasAddProps := schema["additionalProperties"].(map[string]any)

	target := m
	changedAny := false
	preIssues := len(*issues)
	var localNotes []string
	recNote := note
	if len(m) > 1 && note != nil {
		recNote = func(s string) {
			localNotes = append(localNotes, s)
		}
	}

	for k, val := range m {
		if strings.HasPrefix(k, "_") || val == nil {
			continue
		}
		path := basePath + "." + k
		var propSchema map[string]any
		if props != nil {
			propSchema, _ = props[k].(map[string]any)
		}
		if propSchema == nil && hasAddProps {
			propSchema = addProps
		}
		if propSchema == nil {
			// Unknown keys are preserved for tool-level handlers (e.g. nex_wait wrong-tool check).
			continue
		}
		if shouldOmitEmptyArrayForObjectProp(k, val, propSchema) {
			if copyOnWrite && !changedAny {
				cp := make(map[string]any, len(m))
				for mk, mv := range m {
					cp[mk] = mv
				}
				target = cp
			}
			changedAny = true
			delete(target, k)
			if recNote != nil {
				recNote(path + ":empty_array->omitted")
			}
			continue
		}
		coerced, ok, valChanged := coerceValueTracked(toolName, k, val, propSchema, path, recNote, issues)
		if ok && valChanged {
			if copyOnWrite && !changedAny {
				cp := make(map[string]any, len(m))
				for mk, mv := range m {
					cp[mk] = mv
				}
				target = cp
			}
			changedAny = true
			target[k] = coerced
		}
	}

	if len(localNotes) > 0 {
		if len(localNotes) > 1 {
			sort.Strings(localNotes)
		}
		for _, n := range localNotes {
			note(n)
		}
	}
	if len(*issues) > preIssues+1 {
		added := (*issues)[preIssues:]
		sort.Slice(added, func(i, j int) bool {
			return added[i].Path < added[j].Path
		})
	}
	return target, changedAny
}

func coerceValue(toolName, key string, val any, schema map[string]any, path string, note func(string), issues *[]ArgSchemaIssue) (any, bool) {
	v, ok, _ := coerceValueTracked(toolName, key, val, schema, path, note, issues)
	return v, ok
}

func coerceValueTracked(toolName, key string, val any, schema map[string]any, path string, note func(string), issues *[]ArgSchemaIssue) (any, bool, bool) {
	if val == nil || schema == nil {
		return val, true, false
	}
	if oneOf, ok := schema["oneOf"].([]any); ok && len(oneOf) > 0 {
		return coerceOneOfTracked(toolName, key, val, oneOf, path, note, issues)
	}
	typ, _ := schema["type"].(string)
	switch typ {
	case "string":
		return coerceStringTracked(toolName, key, val, path, note, issues)
	case "integer":
		return coerceIntegerTracked(key, val, path, note, issues)
	case "boolean":
		return coerceBooleanTracked(key, val, path, note, issues)
	case "array":
		return coerceArrayTracked(toolName, key, val, schema, path, note, issues)
	case "object":
		return coerceObjectTracked(toolName, key, val, schema, path, note, issues)
	default:
		return val, true, false
	}
}

func coerceOneOfTracked(toolName, key string, val any, variants []any, path string, note func(string), issues *[]ArgSchemaIssue) (any, bool, bool) {
	// If value is already a map or stringified JSON object, try object variants first.
	preferObj := false
	switch x := val.(type) {
	case map[string]any:
		preferObj = true
	case string:
		if strings.HasPrefix(strings.TrimSpace(x), "{") {
			preferObj = true
		}
	}
	for pass := 0; pass < 2; pass++ {
		wantPreferred := pass == 0
		for _, raw := range variants {
			cand, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			st, _ := cand["type"].(string)
			isPref := (preferObj && st == "object") || (!preferObj && st == "string")
			if isPref != wantPreferred {
				continue
			}
			var subIssues []ArgSchemaIssue
			var subNotes []string
			res, ok, changed := coerceValueTracked(toolName, key, val, cand, path, func(s string) {
				subNotes = append(subNotes, s)
			}, &subIssues)
			if ok && len(subIssues) == 0 {
				for _, sn := range subNotes {
					note(sn)
				}
				return res, true, changed
			}
		}
	}
	*issues = append(*issues, ArgSchemaIssue{
		Path:     path,
		Expected: "string or object",
		Got:      describeArgValue(val),
		Hint:     fmt.Sprintf("pass a string identifier or matching object for %s", path),
	})
	return val, false, false
}

func coerceStringTracked(toolName, key string, val any, path string, note func(string), issues *[]ArgSchemaIssue) (any, bool, bool) {
	isSlot := key == "slot" || strings.HasSuffix(path, ".slot")
	switch x := val.(type) {
	case string:
		out := x
		changed := false
		if isSlot || isTrimmedIdentifierKey(key) {
			trimmed := strings.TrimSpace(out)
			if trimmed != out {
				note(path + ":trimmed")
				out = trimmed
				changed = true
			}
		}
		if canonical, aliased := aliasBoardIntentValue(toolName, key, out); aliased {
			note(path + ":" + out + "->" + canonical)
			return canonical, true, true
		}
		return out, true, changed
	case int:
		return coerceNumericToString(isSlot, int64(x), false, 0, path, note), true, true
	case int32:
		return coerceNumericToString(isSlot, int64(x), false, 0, path, note), true, true
	case int64:
		return coerceNumericToString(isSlot, x, false, 0, path, note), true, true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			*issues = append(*issues, ArgSchemaIssue{
				Path: path, Expected: "string", Got: "non-finite float",
				Hint: fmt.Sprintf("pass a valid string for %s", path),
			})
			return val, false, false
		}
		if x == math.Trunc(x) && x >= math.MinInt64 && x <= math.MaxInt64 {
			return coerceNumericToString(isSlot, int64(x), false, 0, path, note), true, true
		}
		return coerceNumericToString(isSlot, 0, true, x, path, note), true, true
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return coerceNumericToString(isSlot, n, false, 0, path, note), true, true
		}
		s := strings.TrimSpace(x.String())
		if isSlot && s == "0" {
			note(path + ":0->output")
			return "output", true, true
		}
		note(path + ":num->str")
		return s, true, true
	case []string:
		if len(x) == 1 {
			note(path + ":[scalar]->scalar")
			res, ok, _ := coerceStringTracked(toolName, key, x[0], path, note, issues)
			return res, ok, ok
		}
		*issues = append(*issues, ArgSchemaIssue{
			Path:     path,
			Expected: "string",
			Got:      fmt.Sprintf("array(len=%d)", len(x)),
			Hint:     fmt.Sprintf("pass a single string for %s instead of an array", path),
		})
		return val, false, false
	case []any:
		if len(x) == 1 {
			note(path + ":[scalar]->scalar")
			res, ok, _ := coerceStringTracked(toolName, key, x[0], path, note, issues)
			return res, ok, ok
		}
		*issues = append(*issues, ArgSchemaIssue{
			Path:     path,
			Expected: "string",
			Got:      fmt.Sprintf("array(len=%d)", len(x)),
			Hint:     fmt.Sprintf("pass a single string for %s instead of an array", path),
		})
		return val, false, false
	default:
		hint := fmt.Sprintf("pass a string value for %s", path)
		if isSlot {
			hint = `pass a string slot name such as "output"`
		}
		*issues = append(*issues, ArgSchemaIssue{
			Path:     path,
			Expected: "string",
			Got:      describeArgValue(val),
			Hint:     hint,
		})
		return val, false, false
	}
}

func coerceNumericToString(isSlot bool, n int64, isFloat bool, f float64, path string, note func(string)) string {
	if isSlot {
		if (!isFloat && n == 0) || (isFloat && f == 0) {
			note(path + ":0->output")
			return "output"
		}
	}
	note(path + ":num->str")
	if isFloat {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}
	return strconv.FormatInt(n, 10)
}

func coerceIntegerTracked(key string, val any, path string, note func(string), issues *[]ArgSchemaIssue) (any, bool, bool) {
	switch x := val.(type) {
	case int:
		return x, true, false
	case int32:
		return int(x), true, true
	case int64:
		return x, true, false
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || x != math.Trunc(x) {
			*issues = append(*issues, ArgSchemaIssue{
				Path:     path,
				Expected: "integer",
				Got:      fmt.Sprintf("float(%v)", x),
				Hint:     fmt.Sprintf("pass a whole integer for %s", path),
			})
			return val, false, false
		}
		return int64(x), true, true
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n, true, true
		}
		if f, err := x.Float64(); err == nil && f == math.Trunc(f) {
			return int64(f), true, true
		}
		*issues = append(*issues, ArgSchemaIssue{
			Path: path, Expected: "integer", Got: fmt.Sprintf("number(%s)", x.String()),
			Hint: fmt.Sprintf("pass a whole integer for %s", path),
		})
		return val, false, false
	case string:
		trimmed := strings.TrimSpace(x)
		n, err := strconv.ParseInt(trimmed, 10, 64)
		if err != nil {
			hint := fmt.Sprintf("pass a whole integer for %s (e.g. 10)", path)
			if key == "max_bytes" {
				hint = "pass a positive integer byte limit (default 65536) or -1 for unbounded"
			}
			*issues = append(*issues, ArgSchemaIssue{
				Path: path, Expected: "integer", Got: fmt.Sprintf("string(%q)", x), Hint: hint,
			})
			return val, false, false
		}
		note(path + ":str->int")
		return n, true, true
	case []any:
		if len(x) == 1 {
			note(path + ":[scalar]->scalar")
			res, ok, _ := coerceIntegerTracked(key, x[0], path, note, issues)
			return res, ok, ok
		}
	}
	*issues = append(*issues, ArgSchemaIssue{
		Path:     path,
		Expected: "integer",
		Got:      describeArgValue(val),
		Hint:     fmt.Sprintf("pass a whole integer for %s", path),
	})
	return val, false, false
}

func coerceBooleanTracked(key string, val any, path string, note func(string), issues *[]ArgSchemaIssue) (any, bool, bool) {
	switch x := val.(type) {
	case bool:
		return x, true, false
	case string:
		switch strings.ToLower(strings.TrimSpace(x)) {
		case "true", "1", "yes", "on":
			note(path + ":str->bool")
			return true, true, true
		case "false", "0", "no", "off":
			note(path + ":str->bool")
			return false, true, true
		default:
			*issues = append(*issues, ArgSchemaIssue{
				Path:     path,
				Expected: "boolean",
				Got:      fmt.Sprintf("string(%q)", x),
				Hint:     fmt.Sprintf("pass boolean true or false for %s", path),
			})
			return val, false, false
		}
	case int:
		if x == 1 || x == 0 {
			note(path + ":num->bool")
			return x == 1, true, true
		}
	case int64:
		if x == 1 || x == 0 {
			note(path + ":num->bool")
			return x == 1, true, true
		}
	case float64:
		if x == 1 || x == 0 {
			note(path + ":num->bool")
			return x == 1, true, true
		}
	case json.Number:
		if n, err := x.Int64(); err == nil && (n == 0 || n == 1) {
			note(path + ":num->bool")
			return n == 1, true, true
		}
	case []any:
		if len(x) == 1 {
			note(path + ":[scalar]->scalar")
			res, ok, _ := coerceBooleanTracked(key, x[0], path, note, issues)
			return res, ok, ok
		}
	}
	*issues = append(*issues, ArgSchemaIssue{
		Path:     path,
		Expected: "boolean",
		Got:      describeArgValue(val),
		Hint:     fmt.Sprintf("pass boolean true or false for %s", path),
	})
	return val, false, false
}

func coerceArrayTracked(toolName, key string, val any, schema map[string]any, path string, note func(string), issues *[]ArgSchemaIssue) (any, bool, bool) {
	items, hasItems := schema["items"].(map[string]any)
	// depends_on and extra_mandatory_roles accept shorthand strings in addition to objects.
	allowsStringElem := !hasItems || schemaAcceptsType(items, "string") || key == "depends_on" || key == "extra_mandatory_roles"
	allowsObjectElem := !hasItems || schemaAcceptsType(items, "object")

	var (
		sl      []any
		origAny []any
		copied  = true
	)
	switch x := val.(type) {
	case []any:
		origAny = x
		sl = x
		copied = false
	case []string:
		sl = make([]any, len(x))
		for i, s := range x {
			sl[i] = s
		}
	case []map[string]any:
		sl = make([]any, len(x))
		for i, m := range x {
			sl[i] = m
		}
	case string:
		trimmed := strings.TrimSpace(x)
		if trimmed == "" {
			note(path + ":empty_str->[]")
			return []any{}, true, true
		}
		if strings.HasPrefix(trimmed, "[") {
			if err := json.Unmarshal([]byte(trimmed), &sl); err != nil {
				*issues = append(*issues, ArgSchemaIssue{
					Path:     path,
					Expected: "array",
					Got:      "malformed JSON array string",
					Hint:     fmt.Sprintf("pass a valid JSON array [...] for %s (%v)", path, err),
				})
				return val, false, false
			}
			note(path + ":json_str->array")
		} else if allowsObjectElem && strings.HasPrefix(trimmed, "{") {
			var obj map[string]any
			if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
				*issues = append(*issues, ArgSchemaIssue{
					Path:     path,
					Expected: "array<object>",
					Got:      "malformed JSON object string",
					Hint:     fmt.Sprintf("pass an array of objects [{...}] for %s (%v)", path, err),
				})
				return val, false, false
			}
			sl = []any{obj}
			note(path + ":json_obj_str->array")
		} else if allowsStringElem {
			sl = []any{trimmed}
			note(path + ":scalar->array")
		} else {
			*issues = append(*issues, ArgSchemaIssue{
				Path:     path,
				Expected: "array<object>",
				Got:      fmt.Sprintf("string(%q)", x),
				Hint:     fmt.Sprintf("pass a JSON array of objects [{...}] for %s", path),
			})
			return val, false, false
		}
	case map[string]any:
		if indexed, ok := tryIndexedMapToSlice(x); ok {
			sl = indexed
			note(path + ":indexed_map->array")
		} else if allowsObjectElem {
			sl = []any{x}
			note(path + ":obj->array")
		} else {
			*issues = append(*issues, ArgSchemaIssue{
				Path:     path,
				Expected: "array<string>",
				Got:      "object",
				Hint:     fmt.Sprintf("pass a JSON array of strings [...] for %s", path),
			})
			return val, false, false
		}
	case int, int32, int64, float64, json.Number, bool:
		if allowsStringElem {
			sl = []any{x}
			note(path + ":scalar->array")
		} else {
			*issues = append(*issues, ArgSchemaIssue{
				Path:     path,
				Expected: "array<object>",
				Got:      describeArgValue(val),
				Hint:     fmt.Sprintf("pass a JSON array of objects [{...}] for %s", path),
			})
			return val, false, false
		}
	default:
		rv := reflect.ValueOf(val)
		if rv.IsValid() && rv.Kind() == reflect.Slice {
			n := rv.Len()
			sl = make([]any, n)
			for i := 0; i < n; i++ {
				sl[i] = rv.Index(i).Interface()
			}
			break
		}
		*issues = append(*issues, ArgSchemaIssue{
			Path:     path,
			Expected: "array",
			Got:      describeArgValue(val),
			Hint:     fmt.Sprintf("pass a JSON array [...] for %s", path),
		})
		return val, false, false
	}

	if !hasItems {
		if !copied {
			return origAny, true, false
		}
		return sl, true, true
	}

	// Build effective element schema when shorthand strings are accepted alongside objects.
	elemSchema := items
	if (key == "depends_on" || key == "extra_mandatory_roles") && items["oneOf"] == nil {
		elemSchema = map[string]any{
			"oneOf": []any{
				map[string]any{"type": "string"},
				items,
			},
		}
	}

	itemKey := key
	if key == "outputs" {
		itemKey = "slot"
	}
	for i := 0; i < len(sl); i++ {
		elemPath := path + "." + strconv.Itoa(i)
		el := sl[i]
		if el == nil {
			*issues = append(*issues, ArgSchemaIssue{
				Path:     elemPath,
				Expected: describeExpectedSchema(elemSchema),
				Got:      "null",
				Hint:     fmt.Sprintf("remove null entry or provide a valid item at %s", elemPath),
			})
			continue
		}
		coercedEl, ok, elChanged := coerceValueTracked(toolName, itemKey, el, elemSchema, elemPath, note, issues)
		if ok && elChanged {
			if !copied {
				cp := make([]any, len(origAny))
				copy(cp, origAny)
				sl = cp
				copied = true
			}
			sl[i] = coercedEl
		}
	}
	if !copied {
		return origAny, true, false
	}
	return sl, true, true
}

func mapNeedsKeyNormalization(m map[string]any) bool {
	for k := range m {
		if k == "" || strings.HasPrefix(k, "_") {
			continue
		}
		if strings.TrimSpace(k) != k {
			return true
		}
		for i := 0; i < len(k); i++ {
			if k[i] >= 'A' && k[i] <= 'Z' {
				return true
			}
		}
	}
	return false
}

func coerceObjectTracked(toolName, key string, val any, schema map[string]any, path string, note func(string), issues *[]ArgSchemaIssue) (any, bool, bool) {
	var (
		m      map[string]any
		copied = true
	)
	switch x := val.(type) {
	case map[string]any:
		m = x
		copied = false
	case string:
		trimmed := strings.TrimSpace(x)
		if strings.HasPrefix(trimmed, "{") {
			if err := json.Unmarshal([]byte(trimmed), &m); err != nil {
				*issues = append(*issues, ArgSchemaIssue{
					Path:     path,
					Expected: "object",
					Got:      "malformed JSON object string",
					Hint:     fmt.Sprintf("pass a valid JSON object {...} for %s (%v)", path, err),
				})
				return val, false, false
			}
			note(path + ":json_str->object")
		} else {
			*issues = append(*issues, ArgSchemaIssue{
				Path:     path,
				Expected: describeExpectedSchema(schema),
				Got:      fmt.Sprintf("string(%q)", x),
				Hint:     objectExpectedHint(toolName, key, path, schema),
			})
			return val, false, false
		}
	default:
		rv := reflect.ValueOf(val)
		if rv.IsValid() && rv.Kind() == reflect.Struct {
			return val, true, false
		}
		if rv.IsValid() && rv.Kind() == reflect.Map && rv.Type().Key().Kind() == reflect.String {
			cp := make(map[string]any, rv.Len())
			iter := rv.MapRange()
			for iter.Next() {
				cp[iter.Key().String()] = iter.Value().Interface()
			}
			m = cp
			break
		}
		*issues = append(*issues, ArgSchemaIssue{
			Path:     path,
			Expected: describeExpectedSchema(schema),
			Got:      describeArgValue(val),
			Hint:     objectExpectedHint(toolName, key, path, schema),
		})
		return val, false, false
	}

	// Only normalize keys on schema-structured objects; preserve user map keys
	// (e.g. voter names in weights/voter_roles, option IDs in choices/option_guards).
	if _, hasProps := schema["properties"].(map[string]any); hasProps {
		if mapNeedsKeyNormalization(m) {
			if !copied {
				cp := make(map[string]any, len(m))
				for mk, mv := range m {
					cp[mk] = mv
				}
				m = cp
				copied = true
			}
			normalizeMapKeysCase(m, note)
		}
		nextM, propsChanged := coerceObjectPropsCOW(toolName, m, schema, path, !copied, note, issues)
		if propsChanged {
			m = nextM
			copied = true
		}
	} else if addProps, ok := schema["additionalProperties"].(map[string]any); ok {
		var keysToTrim []string
		for k := range m {
			if strings.TrimSpace(k) != k {
				keysToTrim = append(keysToTrim, k)
			}
		}
		if len(keysToTrim) > 0 {
			if !copied {
				cp := make(map[string]any, len(m))
				for mk, mv := range m {
					cp[mk] = mv
				}
				m = cp
				copied = true
			}
			sort.Strings(keysToTrim)
			for _, k := range keysToTrim {
				tk := strings.TrimSpace(k)
				v := m[k]
				if _, exists := m[tk]; !exists {
					m[tk] = v
					note(path + "." + k + "->trimmed_key")
				}
				delete(m, k)
			}
		}
		for tk, v := range m {
			if coercedV, ok, valChanged := coerceValueTracked(toolName, tk, v, addProps, path+"."+tk, note, issues); ok && valChanged {
				if !copied {
					cp := make(map[string]any, len(m))
					for mk, mv := range m {
						cp[mk] = mv
					}
					m = cp
					copied = true
				}
				m[tk] = coercedV
			}
		}
	}
	return m, true, copied
}

func schemaAcceptsType(schema map[string]any, want string) bool {
	if schema == nil {
		return false
	}
	if t, _ := schema["type"].(string); t == want {
		return true
	}
	if oneOf, ok := schema["oneOf"].([]any); ok {
		for _, raw := range oneOf {
			if sub, ok := raw.(map[string]any); ok && schemaAcceptsType(sub, want) {
				return true
			}
		}
	}
	return false
}

func describeArgValue(val any) string {
	switch x := val.(type) {
	case nil:
		return "null"
	case string:
		if len(x) > 32 {
			return fmt.Sprintf("string(%q...)", x[:29])
		}
		return fmt.Sprintf("string(%q)", x)
	case bool:
		return fmt.Sprintf("boolean(%t)", x)
	case int, int32, int64, float64, json.Number:
		return fmt.Sprintf("number(%v)", x)
	case []any:
		return fmt.Sprintf("array(len=%d)", len(x))
	case []string:
		return fmt.Sprintf("array(len=%d)", len(x))
	case []map[string]any:
		return fmt.Sprintf("array(len=%d)", len(x))
	case map[string]any:
		return "object"
	default:
		return fmt.Sprintf("%T", val)
	}
}

func describeExpectedSchema(schema map[string]any) string {
	if schema == nil {
		return "value"
	}
	if t, _ := schema["type"].(string); t != "" {
		if t == "object" {
			if req, ok := schema["required"].([]string); ok && len(req) > 0 {
				return fmt.Sprintf("object {%s}", strings.Join(req, ", "))
			}
		}
		return t
	}
	if _, ok := schema["oneOf"].([]any); ok {
		return "string or object"
	}
	return "value"
}

func objectExpectedHint(toolName, key, path string, schema map[string]any) string {
	if req, ok := schema["required"].([]string); ok && len(req) > 0 {
		return fmt.Sprintf("pass a JSON object for %s with required fields: %s", path, strings.Join(req, ", "))
	}
	return fmt.Sprintf("pass a JSON object {...} for %s in %s", path, toolName)
}

// shouldOmitEmptyArrayForObjectProp drops accidental empty array literals (such as
// additional_slots: [] or "[]") on optional map-typed object properties so callers do
// not fail schema coercion while still rejecting non-empty arrays fail-closed.
func shouldOmitEmptyArrayForObjectProp(key string, val any, propSchema map[string]any) bool {
	if propSchema == nil {
		return false
	}
	if typ, _ := propSchema["type"].(string); typ != "object" {
		return false
	}
	if key != "additional_slots" {
		if _, hasAddProps := propSchema["additionalProperties"].(map[string]any); !hasAddProps {
			return false
		}
		if _, hasProps := propSchema["properties"].(map[string]any); hasProps {
			return false
		}
		if req, ok := propSchema["required"].([]string); ok && len(req) > 0 {
			return false
		}
	}
	switch x := val.(type) {
	case []any:
		return len(x) == 0
	case []string:
		return len(x) == 0
	case []map[string]any:
		return len(x) == 0
	case string:
		t := strings.TrimSpace(x)
		return t == "" || t == "[]"
	default:
		rv := reflect.ValueOf(val)
		return rv.IsValid() && rv.Kind() == reflect.Slice && rv.Len() == 0
	}
}

// aliasBoardIntentValue maps forgiving board intent aliases onto canonical Nexum board
// intents strictly for nex_board_post and nex_board_read (never colliding with nex_workspace).
func aliasBoardIntentValue(toolName, key, raw string) (string, bool) {
	if key != "intent" || (toolName != "nex_board_post" && toolName != "nex_board_read") {
		return raw, false
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return raw, false
	}
	lower := strings.ToLower(trimmed)
	var canonical string
	switch lower {
	case "status":
		canonical = "fyi"
	case "handoff":
		canonical = "contract"
	case "question":
		canonical = "request_reply"
	case "blocker":
		canonical = "critique"
	case "fyi", "contract", "request_reply", "critique":
		canonical = lower
	default:
		return raw, false
	}
	return canonical, canonical != raw
}
