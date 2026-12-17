package placement

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const taskTierOraclePath = "testdata/task_tier_oracle.json"

type taskTierOracleFixture struct {
	Version int                  `json:"version"`
	Cases   []taskTierOracleCase `json:"cases"`
}

type taskTierOracleInput struct {
	ID             string
	Category       string
	TaskName       string
	Purpose        string
	Brief          string
	OwnedPaths     []string
	CapabilityTags []string
	ReadOnly       bool
}

type taskTierOracleCase struct {
	ID                      string   `json:"id"`
	Category                string   `json:"category"`
	TaskName                string   `json:"task_name"`
	Purpose                 string   `json:"purpose"`
	Brief                   string   `json:"brief,omitempty"`
	OwnedPaths              []string `json:"owned_paths,omitempty"`
	CapabilityTags          []string `json:"capability_tags,omitempty"`
	ReadOnly                bool     `json:"read_only"`
	WantMultiFileScope      bool     `json:"want_multi_file_scope"`
	WantConcurrencyText     bool     `json:"want_concurrency_signal_text"`
	WantConcurrencyAll      bool     `json:"want_concurrency_signal_all"`
	WantMultiFileConcTask   bool     `json:"want_multi_file_concurrency_task"`
	WantSuggestLiteCostTier bool     `json:"want_suggest_lite_cost_tier"`
	WantAutoTaskCostTier    string   `json:"want_suggest_auto_task_cost_tier"`
}

func buildTaskTierOracleInputs() []taskTierOracleInput {
	var out []taskTierOracleInput
	add := func(cat, id, taskName, purpose, brief string, ownedPaths, capabilityTags []string, readOnly bool) {
		out = append(out, taskTierOracleInput{
			ID:             id,
			Category:       cat,
			TaskName:       taskName,
			Purpose:        purpose,
			Brief:          brief,
			OwnedPaths:     ownedPaths,
			CapabilityTags: capabilityTags,
			ReadOnly:       readOnly,
		})
	}

	// 1. Every prefix in liteTaskPrefixes (underscore, plus hyphen/base/case variants).
	litePrefixes := []string{
		"scout_", "explore_", "inv_", "inventory_", "sum_", "summary_", "extract_",
		"lint_", "index_", "map_", "triage_", "catalog_", "t0_", "r0_", "recon_",
		"audit_", "read_", "check_", "inspect_", "scan_", "search_", "leaf_", "probe_",
	}
	for _, pfx := range litePrefixes {
		add("lite_prefix", "lite_pfx_"+pfx+"item", pfx+"files", "Neutral task description", "", nil, nil, false)
	}
	for _, base := range []string{"scout", "t0", "r0", "recon"} {
		add("lite_prefix_dash", "lite_dash_"+base, base+"-target", "", "", nil, nil, false)
		add("lite_prefix_exact", "lite_exact_"+base, base, "", "", nil, nil, false)
	}
	add("lite_prefix_norm", "lite_pfx_upper_trim", "  SCOUT_Inventory  ", "", "", nil, nil, false)

	// 2. Every prefix in standardTaskPrefixes (underscore, plus hyphen/base/case variants).
	standardPrefixes := []string{
		"test_", "tests_", "unit_", "doc_", "docs_", "readme_", "fmt_", "format_",
		"gofmt_", "chore_", "clean_", "cleanup_", "config_", "cfg_", "yaml_", "json_",
		"schema_", "typo_", "rename_", "helper_", "util_", "stub_", "mock_", "fixture_",
		"validate_", "verify_",
	}
	for _, pfx := range standardPrefixes {
		add("standard_prefix", "std_pfx_"+pfx+"item", pfx+"module", "Neutral task description", "", nil, nil, false)
	}
	for _, base := range []string{"test", "docs", "cfg", "verify"} {
		add("standard_prefix_dash", "std_dash_"+base, base+"-suite", "", "", nil, nil, false)
		add("standard_prefix_exact", "std_exact_"+base, base, "", "", nil, nil, false)
	}
	add("standard_prefix_norm", "std_pfx_upper_trim", "  DOCS_Notes  ", "", "", nil, nil, false)

	// 3. Every keyword in litePurposeKeywords.
	liteKeywords := []string{
		"scout", "scouting", "explore", "exploratory", "inventory", "inv", "summarize", "summary",
		"extract", "extraction", "lint", "linting", "index", "indexing", "map", "mapping",
		"triage", "catalog", "recon", "reconnaissance", "audit", "auditing", "read", "check",
		"checking", "inspect", "inspecting", "inspection", "scan", "scanning", "search", "searching",
		"grep", "probe", "probing", "leaf", "boilerplate", "trivial", "mechanical", "lookup", "list",
	}
	for _, kw := range liteKeywords {
		add("lite_keyword", "lite_kw_"+kw, "neutral_task", "Target keyword: "+kw, "", nil, nil, false)
	}

	// 4. Every keyword in standardPurposeKeywords.
	standardKeywords := []string{
		"test", "tests", "testing", "unit", "doc", "docs", "documentation", "docstring",
		"comment", "comments", "markdown", "readme", "changelog", "typo", "typos", "format",
		"formatting", "gofmt", "cleanup", "chore", "rename", "renaming", "config", "configs",
		"yaml", "json", "schema", "fixture", "fixtures", "mock", "mocks", "stub", "stubs",
		"helper", "helpers", "validate", "validation", "verify", "verification", "standard",
		"routine", "straightforward", "minor",
	}
	for _, kw := range standardKeywords {
		add("standard_keyword", "std_kw_"+kw, "neutral_task", "Target keyword: "+kw, "", nil, nil, false)
	}

	// 5. Every keyword in mutatingTaskKeywords (isolated in purpose, plus taskName checks).
	mutatingKeywords := []string{
		"implement", "implements", "implemented", "implementing", "impl",
		"fix", "fixes", "fixed", "fixing", "hotfix",
		"patch", "patches", "patched", "patching",
		"edit", "edits", "edited", "editing",
		"modify", "modifies", "modified", "modifying",
		"write", "writes", "writing",
		"update", "updates", "updating",
		"upgrade", "upgrades", "upgrading",
		"integrate", "integrates", "integrating", "integration",
		"deploy", "deploys", "deployed", "deploying",
		"debug", "debugging",
		"add", "adds", "adding",
		"create", "creates", "creating",
		"remove", "delete",
		"build", "builds", "building",
	}
	for _, kw := range mutatingKeywords {
		add("mutating_keyword", "mut_kw_"+kw, "neutral_task", "Perform "+kw+" step", "", nil, nil, false)
	}
	for _, kw := range []string{"implement", "fix", "patch", "edit", "update", "build"} {
		add("mutating_name", "mut_name_"+kw, kw+"_handler", "Neutral description", "", nil, nil, false)
	}

	// 6. Every keyword in complexOrCriticalTaskKeywords (isolated in purpose, plus taskName checks).
	complexKeywords := []string{
		"architect", "architecture", "architectural", "design", "redesign",
		"refactor", "refactors", "refactored", "refactoring",
		"migrate", "migrates", "migrated", "migration",
		"rewrite", "rewrites", "rewriting",
		"security", "vulnerability", "auth", "oauth", "cryptographic", "crypto",
		"consensus", "accord", "concurrency", "concurrent", "race", "deadlock", "mutex",
		"distributed", "protocol", "compiler", "scheduler", "engine", "core", "kernel",
		"critical", "complex", "deep", "synthesize", "synthesis",
	}
	for _, kw := range complexKeywords {
		add("complex_keyword", "cpx_kw_"+kw, "neutral_task", "Handle "+kw+" area", "", nil, nil, false)
	}
	for _, kw := range []string{"architect", "security", "compiler", "kernel"} {
		add("complex_name", "cpx_name_"+kw, kw+"_task", "Simple note", "", nil, nil, false)
	}

	// 7. Every keyword in concurrencySignalKeywords & every hardcoded phrase in HasConcurrencySignal.
	concurrencyKeywords := []string{
		"concurrency", "concurrent", "concurrently", "lockfree", "waitfree",
		"race", "races", "racing", "racy",
		"mutex", "mutexes", "rwmutex", "rwlock", "spinlock",
		"deadlock", "deadlocks", "livelock", "semaphore", "semaphores", "waitgroup",
		"atomic", "atomics", "atomically", "ha", "failover", "quorum", "consensus",
		"replication", "replicate", "replicated", "federation", "federated", "federate",
		"comlink", "comlinkbridge", "comlinkd",
	}
	for _, kw := range concurrencyKeywords {
		add("concurrency_keyword", "conc_kw_"+kw, "neutral_task", "Signal: "+kw, "", nil, nil, false)
	}
	concurrencyPhrases := []string{
		"lock-free", "lock free", "wait-free", "wait free",
		"race-condition", "race condition", "data-race", "data race",
		"high-availability", "high availability", "compare-and-swap",
		"split-brain", "split brain", "comlink",
	}
	for i, ph := range concurrencyPhrases {
		add("concurrency_phrase", fmt.Sprintf("conc_phrase_%02d", i), "neutral_task", "Note contains "+ph+" phrase", "", nil, nil, false)
	}
	add("concurrency_phrase_name", "conc_phrase_name_comlink", "comlink-relay", "Neutral note", "", nil, nil, false)
	add("concurrency_channel_brief", "conc_chan_brief", "neutral_task", "Neutral note", "Uses rwmutex guard", nil, nil, false)
	add("concurrency_channel_tag", "conc_chan_tag", "neutral_task", "Neutral note", "", nil, []string{"lock-free"}, false)
	add("concurrency_channel_path", "conc_chan_path", "neutral_task", "Neutral note", "", []string{"internal/comlink/peer.go"}, nil, false)

	// 8. Hardcoded phrase lists in classifyTaskText, SuggestLiteCostTier, and SuggestAutoTaskCostTier.
	for i, ph := range []string{"root-cause", "root cause", "threat model"} {
		add("complex_phrase", fmt.Sprintf("cpx_phrase_purp_%02d", i), "scout_bug", "Perform "+ph+" analysis", "", nil, nil, false)
	}
	// Pin that classifyTaskText only checks purpose (not taskName) for those three phrases.
	add("complex_phrase_name_only", "cpx_phrase_name_root_cause", "root-cause", "Neutral task description", "", nil, nil, false)
	add("complex_phrase_name_only", "cpx_phrase_name_threat_model", "threat model", "Neutral task description", "", nil, nil, false)

	litePhrases := []string{
		"read-only", "read only", "readonly", "flash-lite", "flash lite",
		"cost_tier=trivial", "cost-tier=trivial", "status check", "health check", "file list", "symbol index",
	}
	for i, ph := range litePhrases {
		add("lite_phrase", fmt.Sprintf("lite_phrase_%02d", i), "neutral_task", "Task with "+ph+" indicator", "", nil, nil, false)
	}

	standardPhrases := []string{
		"unit test", "unit tests", "smoke test", "clean up", "small fix",
		"minor fix", "simple fix", "config update", "doc update", "update doc", "update docs",
	}
	for i, ph := range standardPhrases {
		add("standard_phrase", fmt.Sprintf("std_phrase_%02d", i), "neutral_task", "Task with "+ph+" indicator", "", nil, nil, false)
	}

	// 9. HasMultiFileOwnedScope & IsMultiFileConcurrencyTask corpus cases.
	scopeCases := []struct {
		id         string
		taskName   string
		purpose    string
		brief      string
		ownedPaths []string
		tags       []string
	}{
		{"scope_nil", "neutral_task", "Neutral", "", nil, nil},
		{"scope_empty_strings", "neutral_task", "Neutral", "", []string{"", "  ", "./", "/"}, nil},
		{"scope_one_file", "fix_race", "Mutex deadlock", "", []string{"a.go"}, nil},
		{"scope_two_files", "fix_race", "Mutex deadlock", "", []string{"a.go", "b.go"}, nil},
		{"scope_dup_two_distinct", "fix_race", "Mutex deadlock", "", []string{"a.go", "./a.go", "a.go/", "b.go"}, nil},
		{"scope_three_distinct", "fix_race", "Mutex deadlock", "", []string{"a.go", "b.go", "c.go"}, nil},
		{"scope_three_neutral", "neutral_task", "Neutral", "", []string{"a.go", "b.go", "c.go"}, nil},
		{"scope_dot", "fix_race", "Mutex", "", []string{"."}, nil},
		{"scope_double_star", "fix_race", "Mutex", "", []string{"**"}, nil},
		{"scope_dir_glob", "fix_race", "Mutex", "", []string{"internal/swarm/**"}, nil},
		{"scope_dir_mid_glob", "fix_race", "Mutex", "", []string{"internal/**/foo.go"}, nil},
		{"scope_dir_star_glob", "fix_race", "Mutex", "", []string{"pkg/**/*"}, nil},
		{"scope_inline_double_star", "fix_race", "Mutex", "", []string{"pkg**out"}, nil},
		{"scope_glob_trimmed", "neutral_task", "Has split-brain risk", "", []string{"  ./internal/swarm/**  "}, nil},
		{"scope_glob_via_brief", "neutral_task", "Neutral", "Guard wait-free queue", []string{"internal/swarm/**"}, nil},
		{"scope_glob_via_tag", "neutral_task", "Neutral", "", []string{"internal/swarm/**"}, []string{"quorum"}},
		{"scope_glob_via_path", "neutral_task", "Neutral", "", []string{"internal/comlink/a.go", "b.go", "c.go"}, nil},
		{"scope_glob_no_signal", "update_docs", "Update docs", "", []string{"docs/**"}, []string{"docs"}},
	}
	for _, sc := range scopeCases {
		add("scope_and_conc", sc.id, sc.taskName, sc.purpose, sc.brief, sc.ownedPaths, sc.tags, false)
	}

	// 10. Precedence overrides, ReadOnly handling, and negative/boundary cases.
	precedenceCases := []struct {
		id       string
		taskName string
		purpose  string
		readOnly bool
	}{
		{"prec_mut_overrides_lite_pfx", "scout_repo", "Edit config and write summary", false},
		{"prec_mut_overrides_lite_kw", "scan_only", "Audit and fix broken links", false},
		{"prec_cpx_overrides_lite_pfx", "scout_security", "Audit auth flow", false},
		{"prec_cpx_overrides_std_pfx", "test_compiler", "Unit tests for compiler", false},
		{"prec_cpx_overrides_mutating", "fix_scheduler", "Fix critical kernel engine bug", false},
		{"prec_conc_overrides_std_pfx", "test_quorum", "Verify quorum state", false},
		{"prec_conc_overrides_mutating", "fix_races", "Fix racy waitgroup path", false},
		{"prec_readonly_overrides_empty", "", "", true},
		{"prec_readonly_overrides_complex", "rewrite_kernel", "Migrate critical distributed scheduler", true},
		{"prec_readonly_overrides_mutating", "implement_feature", "Write new parser and fix bugs", true},
		{"prec_readonly_overrides_conc", "fix_deadlock", "Resolve lock-free race condition", true},
		{"prec_readonly_overrides_std", "unit_tests", "Add unit tests", true},
		{"prec_std_phrase_clean_up_wins", "task_1", "Clean up unused comments", false},
		{"prec_lite_phrase_readonly_suppressed_by_fix", "task_2", "Minor fix for readonly cache", false},
	}
	for _, pc := range precedenceCases {
		add("precedence", pc.id, pc.taskName, pc.purpose, "", nil, nil, pc.readOnly)
	}

	negativeCases := []struct {
		id       string
		taskName string
		purpose  string
		brief    string
		paths    []string
		tags     []string
	}{
		{"neg_empty_all", "", "", "", nil, nil},
		{"neg_whitespace_all", "   \t  ", "  \n ", "  ", []string{"   "}, []string{"  "}},
		{"neg_neutral_domain_1", "process_invoice", "Compute quarterly tax schedule", "", nil, nil},
		{"neg_neutral_domain_2", "parse_manifest", "Deserialize billing payload", "", nil, nil},
		{"neg_neutral_domain_3", "render_chart", "Plot series values cleanly", "", nil, nil},
		{"neg_neutral_domain_4", "billing_ledger", "Export monthly ledger rows", "", nil, nil},
		{"neg_prefix_false_boundary_scoutx", "scoutx_job", "Neutral operation", "", nil, nil},
		{"neg_prefix_false_boundary_sub", "my_scout_job", "Neutral operation", "", nil, nil},
		{"neg_prefix_false_boundary_testx", "testx_job", "Neutral operation", "", nil, nil},
		{"neg_prefix_false_boundary_substd", "my_test_job", "Neutral operation", "", nil, nil},
		{"neg_prefix_false_boundary_slash", "scout/files", "Neutral operation", "", nil, nil},
		{"neg_token_graceful", "graceful_exit", "Graceful shutdown handler", "", nil, nil},
		{"neg_token_clockwork", "clockwork_tick", "Clockwork timer event", "", nil, nil},
		{"neg_token_anatomical", "anatomical_view", "Anatomical diagram label", "", nil, nil},
		{"neg_token_score", "score_card", "Scoreboard value", "", nil, nil},
		{"neg_token_prefix", "prefix_match", "Prefix table entry", "", nil, nil},
		{"neg_token_author", "author_info", "Author metadata string", "", nil, nil},
		{"neg_token_raceday", "raceday_schedule", "Motorsport event table", "", nil, nil},
		{"neg_token_locksmith", "locksmith_util", "Keyring tool", "", nil, nil},
		{"neg_token_ha_lookalike", "haha_joke", "Alpha haiku line", "", nil, nil},
		{"neg_brief_not_in_auto_tier", "neutral_task", "Neutral", "scout audit read", nil, nil},
		{"neg_tags_not_in_auto_tier", "neutral_task", "Neutral", "", nil, []string{"implement", "critical"}},
		{"neg_single_star_not_multi_glob", "neutral_task", "Neutral", "", []string{"internal/*.go", "pkg/*.go"}, nil},
		{"neg_comlink_lookalike_word", "neutral_task", "Telecom link status", "", nil, nil},
	}
	for _, nc := range negativeCases {
		add("negative", nc.id, nc.taskName, nc.purpose, nc.brief, nc.paths, nc.tags, false)
	}

	return out
}

func buildTaskTierOracleFixtureFromCurrentCode() taskTierOracleFixture {
	inputs := buildTaskTierOracleInputs()
	cases := make([]taskTierOracleCase, 0, len(inputs))
	for _, in := range inputs {
		cases = append(cases, taskTierOracleCase{
			ID:                      in.ID,
			Category:                in.Category,
			TaskName:                in.TaskName,
			Purpose:                 in.Purpose,
			Brief:                   in.Brief,
			OwnedPaths:              in.OwnedPaths,
			CapabilityTags:          in.CapabilityTags,
			ReadOnly:                in.ReadOnly,
			WantMultiFileScope:      HasMultiFileOwnedScope(in.OwnedPaths),
			WantConcurrencyText:     HasConcurrencySignal(in.TaskName, in.Purpose, ""),
			WantConcurrencyAll:      HasConcurrencySignal(in.TaskName, in.Purpose, in.Brief, in.CapabilityTags, in.OwnedPaths),
			WantMultiFileConcTask:   IsMultiFileConcurrencyTask(in.TaskName, in.Purpose, in.Brief, in.OwnedPaths, in.CapabilityTags),
			WantSuggestLiteCostTier: SuggestLiteCostTier(in.TaskName, in.Purpose),
			WantAutoTaskCostTier:    SuggestAutoTaskCostTier(in.TaskName, in.Purpose, in.ReadOnly),
		})
	}
	return taskTierOracleFixture{
		Version: 1,
		Cases:   cases,
	}
}

func encodeTaskTierOracleJSON(f taskTierOracleFixture) ([]byte, error) {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "{\n  \"version\": %d,\n  \"cases\": [\n", f.Version)
	for i, c := range f.Cases {
		b, err := json.Marshal(c)
		if err != nil {
			return nil, err
		}
		buf.WriteString("    ")
		buf.Write(b)
		if i+1 < len(f.Cases) {
			buf.WriteByte(',')
		}
		buf.WriteByte('\n')
	}
	buf.WriteString("  ]\n}\n")
	return buf.Bytes(), nil
}

func verifyTaskTierCorpusCoverage(t *testing.T, cases []taskTierOracleCase) {
	t.Helper()
	if len(cases) < 300 {
		t.Fatalf("expected >= 300 oracle cases, got %d", len(cases))
	}

	seenNames := make(map[string]bool)
	seenPurpTokens := make(map[string]bool)
	var allText []string
	var hasNeg, hasMultiScopeTrue, hasConcTrue, hasLiteTrue, hasStdTrue, hasEmptyAuto bool
	for _, c := range cases {
		lowName := strings.ToLower(strings.TrimSpace(c.TaskName))
		seenNames[lowName] = true
		for tok := range TokenizeModelText(c.Purpose) {
			seenPurpTokens[tok] = true
		}
		allText = append(allText, strings.ToLower(c.TaskName+"\x00"+c.Purpose+"\x00"+c.Brief))
		if c.Category == "negative" {
			hasNeg = true
		}
		if c.WantMultiFileScope {
			hasMultiScopeTrue = true
		}
		if c.WantConcurrencyAll {
			hasConcTrue = true
		}
		if c.WantSuggestLiteCostTier {
			hasLiteTrue = true
		}
		if c.WantAutoTaskCostTier == CostTierStandard {
			hasStdTrue = true
		}
		if c.WantAutoTaskCostTier == "" {
			hasEmptyAuto = true
		}
	}
	joinedAll := strings.Join(allText, "\n")

	for _, pfx := range liteTaskPrefixes {
		if !hasPrefixInSet(seenNames, pfx) {
			t.Errorf("liteTaskPrefixes entry %q missing from corpus", pfx)
		}
	}
	for _, pfx := range standardTaskPrefixes {
		if !hasPrefixInSet(seenNames, pfx) {
			t.Errorf("standardTaskPrefixes entry %q missing from corpus", pfx)
		}
	}
	for kw := range litePurposeKeywords {
		if !seenPurpTokens[kw] {
			t.Errorf("litePurposeKeywords entry %q missing from corpus", kw)
		}
	}
	for kw := range standardPurposeKeywords {
		if !seenPurpTokens[kw] {
			t.Errorf("standardPurposeKeywords entry %q missing from corpus", kw)
		}
	}
	for kw := range mutatingTaskKeywords {
		if !seenPurpTokens[kw] {
			t.Errorf("mutatingTaskKeywords entry %q missing from corpus", kw)
		}
	}
	for kw := range complexOrCriticalTaskKeywords {
		if !seenPurpTokens[kw] {
			t.Errorf("complexOrCriticalTaskKeywords entry %q missing from corpus", kw)
		}
	}
	for kw := range concurrencySignalKeywords {
		if !seenPurpTokens[kw] {
			t.Errorf("concurrencySignalKeywords entry %q missing from corpus", kw)
		}
	}
	for _, ph := range []string{
		"lock-free", "lock free", "wait-free", "wait free",
		"race-condition", "race condition", "data-race", "data race",
		"high-availability", "high availability", "compare-and-swap",
		"split-brain", "split brain", "comlink",
		"root-cause", "root cause", "threat model",
		"read-only", "read only", "readonly", "flash-lite", "flash lite",
		"cost_tier=trivial", "cost-tier=trivial", "status check", "health check", "file list", "symbol index",
		"unit test", "unit tests", "smoke test", "clean up", "small fix",
		"minor fix", "simple fix", "config update", "doc update", "update doc", "update docs",
	} {
		if !strings.Contains(joinedAll, ph) {
			t.Errorf("hardcoded phrase %q missing from corpus", ph)
		}
	}
	if !hasNeg || !hasMultiScopeTrue || !hasConcTrue || !hasLiteTrue || !hasStdTrue || !hasEmptyAuto {
		t.Fatalf("missing outcome coverage flags: neg=%v scope=%v conc=%v lite=%v std=%v empty=%v",
			hasNeg, hasMultiScopeTrue, hasConcTrue, hasLiteTrue, hasStdTrue, hasEmptyAuto)
	}
}

func hasPrefixInSet(names map[string]bool, pfx string) bool {
	base := strings.TrimSuffix(pfx, "_")
	for name := range names {
		if strings.HasPrefix(name, pfx) || strings.HasPrefix(name, base+"-") || name == base {
			return true
		}
	}
	return false
}

func TestTaskTierOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := buildTaskTierOracleFixtureFromCurrentCode()
		raw, err := encodeTaskTierOracleJSON(fix)
		if err != nil {
			t.Fatalf("encodeTaskTierOracleJSON: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(taskTierOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(taskTierOraclePath, raw, 0o644); err != nil {
			t.Fatalf("write oracle fixture: %v", err)
		}
		t.Logf("generated %s: %d cases (%d bytes)", taskTierOraclePath, len(fix.Cases), len(raw))
	}

	raw, err := os.ReadFile(taskTierOraclePath)
	if err != nil {
		t.Fatalf("read oracle fixture %s: %v", taskTierOraclePath, err)
	}
	var fix taskTierOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", taskTierOraclePath, err)
	}

	verifyTaskTierCorpusCoverage(t, fix.Cases)

	for _, tc := range fix.Cases {
		if got := HasMultiFileOwnedScope(tc.OwnedPaths); got != tc.WantMultiFileScope {
			t.Errorf("%s HasMultiFileOwnedScope(%v) = %v, want %v", tc.ID, tc.OwnedPaths, got, tc.WantMultiFileScope)
		}
		if got := HasConcurrencySignal(tc.TaskName, tc.Purpose, ""); got != tc.WantConcurrencyText {
			t.Errorf("%s HasConcurrencySignal(%q, %q, \"\") = %v, want %v", tc.ID, tc.TaskName, tc.Purpose, got, tc.WantConcurrencyText)
		}
		if got := HasConcurrencySignal(tc.TaskName, tc.Purpose, tc.Brief, tc.CapabilityTags, tc.OwnedPaths); got != tc.WantConcurrencyAll {
			t.Errorf("%s HasConcurrencySignal(all) = %v, want %v", tc.ID, got, tc.WantConcurrencyAll)
		}
		if got := IsMultiFileConcurrencyTask(tc.TaskName, tc.Purpose, tc.Brief, tc.OwnedPaths, tc.CapabilityTags); got != tc.WantMultiFileConcTask {
			t.Errorf("%s IsMultiFileConcurrencyTask(...) = %v, want %v", tc.ID, got, tc.WantMultiFileConcTask)
		}
		if got := SuggestLiteCostTier(tc.TaskName, tc.Purpose); got != tc.WantSuggestLiteCostTier {
			t.Errorf("%s SuggestLiteCostTier(%q, %q) = %v, want %v", tc.ID, tc.TaskName, tc.Purpose, got, tc.WantSuggestLiteCostTier)
		}
		if got := SuggestAutoTaskCostTier(tc.TaskName, tc.Purpose, tc.ReadOnly); got != tc.WantAutoTaskCostTier {
			t.Errorf("%s SuggestAutoTaskCostTier(%q, %q, readOnly=%v) = %q, want %q", tc.ID, tc.TaskName, tc.Purpose, tc.ReadOnly, got, tc.WantAutoTaskCostTier)
		}
	}
}
