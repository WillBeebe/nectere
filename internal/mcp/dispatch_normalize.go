package mcp

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func isSignedStrictWireArgKey(k string) bool {
	switch k {
	case "threshold_partial",
		"threshold_public_bundle",
		"streaming_report",
		"handoff_v3",
		"protocol_v3",
		"accord_bundle",
		"evidence_bundle":
		return true
	default:
		return false
	}
}

func rejectSignedWireKeyCollisions(m map[string]any) error {
	seen := make(map[string]string)
	for k := range m {
		sk := camelOrPascalToSnake(strings.TrimSpace(k))
		if !isSignedStrictWireArgKey(sk) {
			continue
		}
		if prev, exists := seen[sk]; exists && prev != k {
			return fmt.Errorf("conflicting argument keys %q and %q for signed strict field %q", prev, k, sk)
		}
		seen[sk] = k
	}
	return nil
}

func rejectDottedSignedWirePaths(m map[string]any) error {
	for k := range m {
		if !strings.Contains(k, ".") || strings.HasPrefix(k, "_") {
			continue
		}
		head, _, _ := strings.Cut(k, ".")
		sk := camelOrPascalToSnake(strings.TrimSpace(head))
		if isSignedStrictWireArgKey(sk) {
			return fmt.Errorf("dotted path %q cannot mutate signed strict argument %q", k, sk)
		}
	}
	return nil
}

func extractStrictRawJSONBytes(v any) ([]byte, bool, error) {
	switch x := v.(type) {
	case json.RawMessage:
		if len(x) == 0 {
			return nil, true, errors.New("empty raw JSON payload")
		}
		if ws := bytes.TrimLeft(x, " \t\r\n"); len(ws) > 0 && ws[0] == '"' {
			var s string
			if err := json.Unmarshal(x, &s); err != nil {
				return nil, true, fmt.Errorf("malformed JSON string payload: %w", err)
			}
			return []byte(s), true, nil
		}
		return x, true, nil
	case []byte:
		if len(x) == 0 {
			return nil, true, errors.New("empty raw byte JSON payload")
		}
		if ws := bytes.TrimLeft(x, " \t\r\n"); len(ws) > 0 && ws[0] == '"' {
			var s string
			if err := json.Unmarshal(x, &s); err != nil {
				return nil, true, fmt.Errorf("malformed JSON string payload: %w", err)
			}
			return []byte(s), true, nil
		}
		return x, true, nil
	case string:
		if x == "" {
			return nil, true, errors.New("empty JSON string payload")
		}
		return []byte(x), true, nil
	default:
		return nil, false, nil
	}
}

func decodeThresholdPartialIngress(v any) (nex.TwoPhaseThresholdPartialDecryption, error) {
	switch x := v.(type) {
	case nex.TwoPhaseThresholdPartialDecryption:
		return x, nil
	case *nex.TwoPhaseThresholdPartialDecryption:
		if x == nil {
			return nex.TwoPhaseThresholdPartialDecryption{}, errors.New("nil threshold_partial pointer")
		}
		return *x, nil
	}
	if raw, isRaw, err := extractStrictRawJSONBytes(v); err != nil {
		return nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("invalid threshold_partial: %w", err)
	} else if isRaw {
		return nex.DecodeTwoPhaseThresholdPartialStrict(raw)
	}
	return nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("threshold_partial requires byte-preserving raw JSON or nex.TwoPhaseThresholdPartialDecryption (got %T)", v)
}

func decodeThresholdPublicBundleIngress(v any) (*swarm.ThresholdPublicBundle, error) {
	switch x := v.(type) {
	case *swarm.ThresholdPublicBundle:
		if x == nil {
			return nil, errors.New("nil threshold_public_bundle pointer")
		}
		return x, nil
	case swarm.ThresholdPublicBundle:
		cp := x
		return &cp, nil
	}
	if raw, isRaw, err := extractStrictRawJSONBytes(v); err != nil {
		return nil, fmt.Errorf("invalid threshold_public_bundle: %w", err)
	} else if isRaw {
		var bundle swarm.ThresholdPublicBundle
		if err := nex.DecodeStrictJSON(raw, nex.MaxWireSpecBytes, &bundle); err != nil {
			return nil, fmt.Errorf("invalid threshold_public_bundle: %w", err)
		}
		if len(bytes.TrimSpace(bundle.PublicKey)) == 0 {
			return nil, errors.New("invalid threshold_public_bundle: threshold_public_key is required")
		}
		if _, err := nex.ParseThresholdPublicKeyJSON(bundle.PublicKey); err != nil {
			return nil, fmt.Errorf("invalid threshold_public_bundle.threshold_public_key: %w", err)
		}
		return &bundle, nil
	}
	return nil, fmt.Errorf("threshold_public_bundle requires byte-preserving raw JSON or *swarm.ThresholdPublicBundle (got %T)", v)
}

func decodeStreamingReportIngress(v any) (*nex.StreamingWorkReport, error) {
	switch x := v.(type) {
	case *nex.StreamingWorkReport:
		if x == nil {
			return nil, errors.New("nil streaming_report pointer")
		}
		return x, nil
	case nex.StreamingWorkReport:
		cp := x
		return &cp, nil
	}
	if raw, isRaw, err := extractStrictRawJSONBytes(v); err != nil {
		return nil, fmt.Errorf("invalid streaming_report: %w", err)
	} else if isRaw {
		var rep nex.StreamingWorkReport
		if err := nex.DecodeStrictJSON(raw, nex.MaxWireBundleBytes, &rep); err != nil {
			return nil, fmt.Errorf("invalid streaming_report: %w", err)
		}
		if len(rep.Checkpoints) == 0 && strings.TrimSpace(rep.SealedRootDigest) == "" && strings.TrimSpace(rep.WorkerID) == "" {
			return nil, errors.New("invalid streaming_report: empty StreamingWorkReport")
		}
		return &rep, nil
	}
	return nil, fmt.Errorf("streaming_report requires byte-preserving raw JSON or *nex.StreamingWorkReport (got %T)", v)
}

func validateAndDecodeSignedWireArgs(args map[string]any) error {
	if raw, ok := args["threshold_partial"]; ok && raw != nil {
		if rm, isRM := raw.(json.RawMessage); isRM && bytes.Equal(bytes.TrimSpace(rm), []byte("null")) {
			delete(args, "threshold_partial")
		} else {
			partial, err := decodeThresholdPartialIngress(raw)
			if err != nil {
				return err
			}
			args["threshold_partial"] = partial
		}
	}
	if raw, ok := args["threshold_public_bundle"]; ok && raw != nil {
		if rm, isRM := raw.(json.RawMessage); isRM && bytes.Equal(bytes.TrimSpace(rm), []byte("null")) {
			delete(args, "threshold_public_bundle")
		} else {
			bundle, err := decodeThresholdPublicBundleIngress(raw)
			if err != nil {
				return err
			}
			args["threshold_public_bundle"] = bundle
		}
	}
	if raw, ok := args["streaming_report"]; ok && raw != nil {
		if rm, isRM := raw.(json.RawMessage); isRM && bytes.Equal(bytes.TrimSpace(rm), []byte("null")) {
			delete(args, "streaming_report")
		} else {
			rep, err := decodeStreamingReportIngress(raw)
			if err != nil {
				return err
			}
			args["streaming_report"] = rep
		}
	}
	for _, key := range []string{"handoff_v3", "protocol_v3", "accord_bundle", "evidence_bundle"} {
		raw, ok := args[key]
		if !ok || raw == nil {
			continue
		}
		if rm, isRM := raw.(json.RawMessage); isRM && bytes.Equal(bytes.TrimSpace(rm), []byte("null")) {
			delete(args, key)
			continue
		}
		switch key {
		case "handoff_v3":
			switch x := raw.(type) {
			case nex.TaskHandoffV3, *nex.TaskHandoffV3:
				continue
			default:
				_ = x
			}
			rawBytes, isRaw, err := extractStrictRawJSONBytes(raw)
			if err != nil {
				return fmt.Errorf("invalid %s: %w", key, err)
			}
			if !isRaw {
				return fmt.Errorf("%s requires byte-preserving raw JSON or nex.TaskHandoffV3 (got %T)", key, raw)
			}
			h, err := nex.DecodeTaskHandoffV3Strict(rawBytes)
			if err != nil {
				return fmt.Errorf("invalid %s: %w", key, err)
			}
			args[key] = h
		case "protocol_v3":
			switch raw.(type) {
			case nex.ProtocolSpecV3, *nex.ProtocolSpecV3:
				continue
			}
			rawBytes, isRaw, err := extractStrictRawJSONBytes(raw)
			if err != nil {
				return fmt.Errorf("invalid %s: %w", key, err)
			}
			if !isRaw {
				return fmt.Errorf("%s requires byte-preserving raw JSON or nex.ProtocolSpecV3 (got %T)", key, raw)
			}
			ps, err := nex.DecodeProtocolSpecV3Strict(rawBytes)
			if err != nil {
				return fmt.Errorf("invalid %s: %w", key, err)
			}
			args[key] = ps
		case "accord_bundle":
			switch raw.(type) {
			case nex.V3AccordExportBundle, *nex.V3AccordExportBundle:
				continue
			}
			rawBytes, isRaw, err := extractStrictRawJSONBytes(raw)
			if err != nil {
				return fmt.Errorf("invalid %s: %w", key, err)
			}
			if !isRaw {
				return fmt.Errorf("%s requires byte-preserving raw JSON or nex.V3AccordExportBundle (got %T)", key, raw)
			}
			b, err := nex.DecodeV3AccordExportBundleStrict(rawBytes)
			if err != nil {
				return fmt.Errorf("invalid %s: %w", key, err)
			}
			args[key] = b
		case "evidence_bundle":
			switch raw.(type) {
			case nex.ProtocolV3EvidenceBundle, *nex.ProtocolV3EvidenceBundle:
				continue
			}
			rawBytes, isRaw, err := extractStrictRawJSONBytes(raw)
			if err != nil {
				return fmt.Errorf("invalid %s: %w", key, err)
			}
			if !isRaw {
				return fmt.Errorf("%s requires byte-preserving raw JSON or nex.ProtocolV3EvidenceBundle (got %T)", key, raw)
			}
			eb, err := nex.DecodeProtocolV3EvidenceBundleStrict(rawBytes)
			if err != nil {
				return fmt.Errorf("invalid %s: %w", key, err)
			}
			args[key] = eb
		}
	}
	return nil
}

// camelOrPascalToSnake converts PascalCase or camelCase JSON keys emitted by
// lightweight models (e.g. "TaskName", "SwarmID", "StartParked") into canonical
// snake_case ("task_name", "swarm_id", "start_parked").
func camelOrPascalToSnake(k string) string {
	if k == "" || strings.HasPrefix(k, "_") {
		return k
	}
	// Fast path: already lowercase/snake_case.
	hasUpper := false
	for i := 0; i < len(k); i++ {
		if k[i] >= 'A' && k[i] <= 'Z' {
			hasUpper = true
			break
		}
	}
	if !hasUpper {
		return k
	}
	var b strings.Builder
	b.Grow(len(k) + 4)
	for i := 0; i < len(k); i++ {
		c := k[i]
		if c >= 'A' && c <= 'Z' {
			if i > 0 && k[i-1] != '_' {
				prevLower := k[i-1] >= 'a' && k[i-1] <= 'z'
				prevDigit := k[i-1] >= '0' && k[i-1] <= '9'
				nextLower := i+1 < len(k) && k[i+1] >= 'a' && k[i+1] <= 'z'
				if prevLower || prevDigit || (k[i-1] >= 'A' && k[i-1] <= 'Z' && nextLower) {
					b.WriteByte('_')
				}
			}
			b.WriteByte(c + ('a' - 'A'))
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

func normalizeMapKeysCase(m map[string]any, note func(string)) {
	var keys []string
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		trimmed := strings.TrimSpace(k)
		sk := camelOrPascalToSnake(trimmed)
		if sk == k {
			continue
		}
		if _, exists := m[sk]; !exists {
			m[sk] = m[k]
			note(k + "->" + sk)
		}
		delete(m, k)
	}
}

// normalizeToolArgs rewrites common lightweight-model argument aliases,
// PascalCase/camelCase keys, dotted paths, numeric slot indices, and stringified
// scalar/array coercions to canonical schema types while returning structured
// actionable hints on invalid schema inputs.
func normalizeToolArgs(name string, args map[string]any) ([]string, error) {
	if args == nil {
		return nil, nil
	}
	var notes []string
	var normErr error
	note := func(s string) {
		for _, ex := range notes {
			if ex == s {
				return
			}
		}
		notes = append(notes, s)
	}
	if err := rejectSignedWireKeyCollisions(args); err != nil {
		return notes, err
	}
	normalizeMapKeysCase(args, note)
	if name == "nex_fari" || name == "nex_codex" {
		if coerceErr := coerceToolArgs(name, args, note); coerceErr != nil {
			return notes, coerceErr
		}
		if strArg(args, "swarm_id") == "" {
			return nil, fmt.Errorf("%s requires swarm_id", name)
		}
		// Preserve exact signed values and token types.
		return notes, nil
	}
	if err := rejectDottedSignedWirePaths(args); err != nil {
		return notes, err
	}
	if err := validateAndDecodeSignedWireArgs(args); err != nil {
		return notes, err
	}
	if (name == "nex_accord_open" || name == "nex_accord_promote") && strings.EqualFold(strArg(args, "privacy"), "sealed_paillier") {
		return notes, errors.New(`ballot privacy "sealed_paillier" is retired in Nexum V3; use "public", "two_phase_sealed", or "threshold_paillier"`)
	}
	expandDottedArgPaths(args, note)
	arrayContainerKeys := schemaArrayContainerKeys()
	preCoerceArrayContainers(name, args, arrayContainerKeys, note)
	for _, arrayKey := range arrayContainerKeys {
		rewriteNestedMaps(args, arrayKey, func(item map[string]any) {
			normalizeMapKeysCase(item, note)
		})
	}
	aliasStr := func(m map[string]any, canonical string, aliases ...string) {
		if strArg(m, canonical) != "" {
			return
		}
		for _, a := range aliases {
			if v := strArg(m, a); v != "" {
				m[canonical] = v
				delete(m, a)
				note(a + "->" + canonical)
				return
			}
		}
	}
	aliasAny := func(m map[string]any, canonical string, aliases ...string) {
		if existing, ok := m[canonical]; ok && existing != nil {
			return
		}
		for _, a := range aliases {
			if v, ok := m[a]; ok && v != nil {
				m[canonical] = v
				delete(m, a)
				note(a + "->" + canonical)
				return
			}
		}
	}
	normalizeVerdict := func(m map[string]any) {
		if _, hasDissent := m["dissent"]; hasDissent {
			return
		}
		v := strings.ToLower(strings.TrimSpace(strArg(m, "verdict")))
		if v == "" {
			return
		}
		switch v {
		case "dissent", "dissented", "reject", "rejected", "block", "blocking", "fail", "failed", "needs_changes", "needs_revision", "changes_requested", "request_changes", "veto", "deny":
			m["dissent"] = true
			delete(m, "verdict")
			note("verdict:" + v + "->dissent=true")
		case "approve", "approved", "accept", "accepted", "pass", "passed":
			m["dissent"] = false
			delete(m, "verdict")
			note("verdict:" + v + "->dissent=false")
		default:
			if normErr == nil {
				normErr = fmt.Errorf("unrecognized witness review verdict %q: pass boolean dissent=true|false", v)
			}
		}
	}

	switch name {
	case "nex_swarm_init":
		if _, hasCoordID := args["coordinator_conversation_id"]; hasCoordID {
			delete(args, "coordinator_conversation_id")
			note("coordinator_conversation_id->stripped")
		}
		aliasStr(args, "goal_purpose", "goal")
		aliasAny(args, "infra_retry_budget", "max_infra_retries")
		aliasAny(args, "recursion", "recursion_policy")
		aliasAny(args, "budget", "tree_budget")
		aliasAny(args, "auto_pause_policy", "auto_pause")
		for _, subKey := range []string{"recursion", "budget", "auto_pause_policy"} {
			if sub, ok := args[subKey].(map[string]any); ok {
				cp := make(map[string]any, len(sub))
				for k, v := range sub {
					cp[k] = v
				}
				normalizeMapKeysCase(cp, note)
				args[subKey] = cp
			}
		}
	case "nex_blackboard_query":
		aliasStr(args, "file_prefix", "file")
	case "nex_accord_vote":
		aliasStr(args, "gate_id", "accord_id", "accord_name", "accord_gate_id")
		aliasStr(args, "option_id", "choice", "option")
		aliasStr(args, "veto_option_id", "veto_option")
	case "nex_accord_open":
		aliasAny(args, "evidence_protocols", "protocol_evidence")
	case "nex_accord_propose", "nex_accord_resolve", "nex_accord_attest":
		aliasStr(args, "gate_id", "accord_id", "accord_name", "accord_gate_id")
	case "nex_proof_export":
		aliasAny(args, "task_names", "tasks")
		aliasAny(args, "accord_gate_ids", "gate_ids", "accords")
		aliasAny(args, "include_children", "recursive")
	case "nex_board_post":
		aliasStr(args, "text", "message", "content")
	case "nex_worker_spawn":
		aliasAny(args, "n", "count")
		rewriteNestedMaps(args, "pools", func(item map[string]any) {
			aliasAny(item, "n", "count")
		})
	case "nex_worker_manage":
		if strings.EqualFold(strArg(args, "action"), "model") {
			args["action"] = "switch_model"
			note("action:model->switch_model")
		}
	case "nex_task_create":
		aliasStr(args, "purpose", "description")
		if _, hasDesc := args["description"]; hasDesc && strArg(args, "purpose") != "" {
			delete(args, "description")
			note("description->purpose")
		}
		aliasAny(args, "witnesses", "required_witnesses")
		rewriteNestedMaps(args, "tasks", func(item map[string]any) {
			aliasStr(item, "purpose", "description")
			if _, hasDesc := item["description"]; hasDesc && strArg(item, "purpose") != "" {
				delete(item, "description")
				note("tasks[].description->purpose")
			}
			aliasAny(item, "witnesses", "required_witnesses")
		})
	case "nex_work_report":
		aliasStr(args, "content", "output", "artifact")
		aliasStr(args, "task_name", "task")
	case "nex_task_resolve":
		aliasStr(args, "reason", "rationale")
		rewriteNestedMaps(args, "tasks", func(item map[string]any) {
			aliasStr(item, "reason", "rationale")
		})
	case "nex_task_mutate":
		aliasStr(args, "task_name", "task")
		aliasStr(args, "reason", "rationale")
		aliasAny(args, "gate_dependencies", "gate_deps")
		aliasAny(args, "required_witnesses", "witnesses")
		rewriteNestedMaps(args, "subtasks", func(item map[string]any) {
			aliasAny(item, "witnesses", "required_witnesses")
		})
	case "nex_verify_run":
		aliasStr(args, "workspace_dir", "workspace", "dir", "cwd")
		aliasAny(args, "argv", "cmd", "command")
		aliasAny(args, "timeout_seconds", "timeout_sec", "timeout")
		aliasAny(args, "bypass_cache", "force_refresh")
	case "nex_witness_review":
		aliasStr(args, "assessment", "rationale")
		normalizeVerdict(args)
		rewriteNestedMaps(args, "reviews", func(item map[string]any) {
			aliasStr(item, "assessment", "rationale")
			normalizeVerdict(item)
		})
	case "nex_workspace":
		if isLegacyWorkspaceScriptumArgs(args) {
			return normalizeLegacyWorkspaceScriptum(args, notes, note)
		}
		aliasAny(args, "paths", "files")
		if strings.EqualFold(strArg(args, "action"), "message") {
			aliasStr(args, "text", "message", "body")
		}
		if rawRef, ok := args["artifact_ref"].(map[string]any); ok {
			cp := make(map[string]any, len(rawRef))
			for k, v := range rawRef {
				cp[k] = v
			}
			normalizeMapKeysCase(cp, note)
			args["artifact_ref"] = cp
		}
	case "nex_scriptum":
		if rawAct, ok := args["action"].(string); ok {
			if short, _, matched := normalizeScriptumAction(rawAct); matched && !strings.EqualFold(strings.TrimSpace(rawAct), short) {
				args["action"] = short
				note("action:" + strings.TrimSpace(rawAct) + "->" + short)
			}
		}
	case "nex_external_effect":
		aliasStr(args, "accord_gate_id", "gate_id")
		aliasStr(args, "effect_id", "id")
		aliasStr(args, "namespace", "destination", "dest")
		aliasAny(args, "payload", "params", "parameters")
	case "nex_federation_peers":
		aliasStr(args, "target_family", "family", "model_family")
		aliasStr(args, "target_bucket", "bucket")
		aliasStr(args, "preferred_role", "role", "role_hint")
		aliasAny(args, "require_verified_profile", "require_verified")
	case "nex_budget_transfer":
		aliasStr(args, "from_swarm_id", "from")
		aliasStr(args, "to_swarm_id", "to")
		aliasStr(args, "reason", "rationale")
	case "nex_decision_eval":
		aliasStr(args, "prompt", "input")
	case "nex_steer":
		aliasStr(args, "content", "payload", "text")
		aliasStr(args, "directive_id", "id")
		aliasStr(args, "reason", "rationale")
		for _, subKey := range []string{"selector", "profile"} {
			if sub, ok := args[subKey].(map[string]any); ok {
				cp := make(map[string]any, len(sub))
				for k, v := range sub {
					cp[k] = v
				}
				normalizeMapKeysCase(cp, note)
				args[subKey] = cp
			}
		}
	case "nex_compute":
		aliasStr(args, "request_id", "id")
		aliasStr(args, "profile", "profile_name")
		aliasStr(args, "out_dir", "output_dir", "dir")
		aliasAny(args, "max_wait_sec", "max_wait_seconds", "wait_seconds", "timeout_sec")
		aliasAny(args, "job", "offer")
	}
	if normErr != nil {
		return notes, normErr
	}
	if coerceErr := coerceToolArgs(name, args, note); coerceErr != nil {
		return notes, coerceErr
	}
	return notes, nil
}

var (
	arrayContainerKeysOnce sync.Once
	arrayContainerKeysList []string
)

func collectArrayPropertyKeys(schema map[string]any, seen map[string]struct{}) {
	if schema == nil {
		return
	}
	if _, hasDefs := schema["$defs"]; hasDefs {
		schema = ResolveSchemaNode(schema, schema)
	}
	if props, ok := schema["properties"].(map[string]any); ok {
		for k, raw := range props {
			sub, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			if schemaAcceptsType(sub, "array") {
				seen[k] = struct{}{}
			}
			collectArrayPropertyKeys(sub, seen)
		}
	}
	if items, ok := schema["items"].(map[string]any); ok {
		collectArrayPropertyKeys(items, seen)
	}
	if addProps, ok := schema["additionalProperties"].(map[string]any); ok {
		collectArrayPropertyKeys(addProps, seen)
	}
	if oneOf, ok := schema["oneOf"].([]any); ok {
		for _, raw := range oneOf {
			if sub, ok := raw.(map[string]any); ok {
				collectArrayPropertyKeys(sub, seen)
			}
		}
	}
}

func normalizeScriptumAction(raw string) (short, legacy string, ok bool) {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimPrefix(s, "scriptum_")
	switch s {
	case "open", "read", "edit", "sync", "resolve", "report", "apply", "discard":
		return s, "scriptum_" + s, true
	default:
		return "", "", false
	}
}

func isLegacyWorkspaceScriptumArgs(args map[string]any) bool {
	if args == nil {
		return false
	}
	raw, exists := args["action"]
	if !exists || raw == nil {
		return false
	}
	var issues []ArgSchemaIssue
	v, _, _ := coerceStringTracked("nex_workspace", "action", raw, "action", func(string) {}, &issues)
	act, ok := v.(string)
	return ok && strings.HasPrefix(strings.ToLower(strings.TrimSpace(act)), "scriptum_")
}

func normalizeLegacyWorkspaceScriptum(args map[string]any, notes []string, note func(string)) ([]string, error) {
	var issues []ArgSchemaIssue
	if raw, ok := args["action"]; ok {
		if v, _, _ := coerceStringTracked("nex_workspace", "action", raw, "action", note, &issues); v != nil {
			if act, ok := v.(string); ok {
				trimmed := strings.ToLower(strings.TrimSpace(act))
				if stripped, found := strings.CutPrefix(trimmed, "scriptum_"); found {
					args["action"] = stripped
				}
			}
		}
	}
	if coerceErr := coerceToolArgs("nex_scriptum", args, note); coerceErr != nil {
		return notes, coerceErr
	}
	if act, ok := args["action"].(string); ok {
		if _, legacy, matched := normalizeScriptumAction(act); matched {
			args["action"] = legacy
		}
	}
	return notes, nil
}

func schemaArrayContainerKeys() []string {
	arrayContainerKeysOnce.Do(func() {
		seen := make(map[string]struct{})
		for _, def := range ToolDefinitions() {
			collectArrayPropertyKeys(ResolveSchemaNode(def.InputSchema, def.InputSchema), seen)
		}
		keys := make([]string, 0, len(seen))
		for k := range seen {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		arrayContainerKeysList = keys
	})
	return arrayContainerKeysList
}

func rewriteNestedMaps(args map[string]any, key string, fn func(map[string]any)) {
	raw, ok := args[key]
	if !ok || raw == nil {
		return
	}
	switch list := raw.(type) {
	case []any:
		var out []any
		for i, el := range list {
			m, ok := el.(map[string]any)
			if !ok {
				continue
			}
			if out == nil {
				out = make([]any, len(list))
				copy(out, list)
			}
			cp := make(map[string]any, len(m))
			for k, v := range m {
				cp[k] = v
			}
			fn(cp)
			out[i] = cp
		}
		if out != nil {
			args[key] = out
		}
	case []map[string]any:
		out := make([]map[string]any, len(list))
		for i, m := range list {
			cp := make(map[string]any, len(m))
			for k, v := range m {
				cp[k] = v
			}
			fn(cp)
			out[i] = cp
		}
		args[key] = out
	}
}

func remarshal(src map[string]any, dst any) error {
	b, err := json.Marshal(src)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}

func strArg(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return strings.TrimSpace(s)
}

func unverifiedActionArg(args map[string]any) string {
	action, found := "", false
	for k, v := range args {
		if !strings.EqualFold(strings.TrimSpace(k), "action") {
			continue
		}
		s, ok := v.(string)
		if !ok {
			return ""
		}
		norm := strings.ToLower(strings.TrimSpace(s))
		if found && norm != action {
			return ""
		}
		action, found = norm, true
	}
	return action
}

func boolArg(m map[string]any, key string) bool {
	b, _ := m[key].(bool)
	return b
}

func intArg(m map[string]any, key string) int {
	switch v := m[key].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	case json.Number:
		if n, err := v.Int64(); err == nil {
			return int(n)
		}
		if f, err := v.Float64(); err == nil {
			return int(f)
		}
		return 0
	default:
		return 0
	}
}

func strSliceArg(m map[string]any, key string) []string {
	raw, ok := m[key]
	if !ok || raw == nil {
		return nil
	}
	switch xs := raw.(type) {
	case []string:
		var out []string
		for _, s := range xs {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				out = append(out, trimmed)
			}
		}
		return out
	case []any:
		var out []string
		for _, x := range xs {
			if s, ok := x.(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					out = append(out, trimmed)
				}
			}
		}
		return out
	default:
		return nil
	}
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}

func hasNonEmptySliceArg(args map[string]any, key string) bool {
	raw, ok := args[key]
	if !ok || raw == nil {
		return false
	}
	switch xs := raw.(type) {
	case []string:
		return len(xs) > 0
	case []any:
		return len(xs) > 0
	case []map[string]any:
		return len(xs) > 0
	default:
		return false
	}
}

func singleBatchTaskName(args map[string]any, key string) string {
	raw, ok := args[key]
	if !ok || raw == nil {
		return ""
	}
	switch xs := raw.(type) {
	case []any:
		if len(xs) == 1 {
			if m, ok := xs[0].(map[string]any); ok {
				return strArg(m, "task_name")
			}
		}
	case []map[string]any:
		if len(xs) == 1 {
			return strArg(xs[0], "task_name")
		}
	}
	return ""
}

func boolPtrArg(m map[string]any, key string) *bool {
	raw, ok := m[key]
	if !ok || raw == nil {
		return nil
	}
	if b, ok := raw.(bool); ok {
		return &b
	}
	return nil
}
