package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

type ghWorkflow struct {
	Name        string                    `yaml:"name"`
	On          yaml.Node                 `yaml:"on"`
	Permissions map[string]string         `yaml:"permissions"`
	Env         map[string]string         `yaml:"env"`
	Jobs        map[string]*ghWorkflowJob `yaml:"jobs"`
}

type ghWorkflowJob struct {
	Name        string            `yaml:"name"`
	Uses        string            `yaml:"uses"`
	RunsOn      any               `yaml:"runs-on"`
	If          string            `yaml:"if"`
	Needs       yaml.Node         `yaml:"needs"`
	Permissions map[string]string `yaml:"permissions"`
	Outputs     map[string]string `yaml:"outputs"`
	Env         map[string]string `yaml:"env"`
	Steps       []ghWorkflowStep  `yaml:"steps"`
}

type ghWorkflowStep struct {
	Name string            `yaml:"name"`
	ID   string            `yaml:"id"`
	If   string            `yaml:"if"`
	Uses string            `yaml:"uses"`
	With map[string]any    `yaml:"with"`
	Env  map[string]string `yaml:"env"`
	Run  string            `yaml:"run"`
}

func (j *ghWorkflowJob) needsList() []string {
	if j == nil || j.Needs.Kind == 0 {
		return nil
	}
	switch j.Needs.Kind {
	case yaml.ScalarNode:
		if strings.TrimSpace(j.Needs.Value) == "" {
			return nil
		}
		return []string{j.Needs.Value}
	case yaml.SequenceNode:
		out := make([]string, 0, len(j.Needs.Content))
		for _, n := range j.Needs.Content {
			out = append(out, n.Value)
		}
		return out
	default:
		return nil
	}
}

func loadWorkflow(t *testing.T, name string) (ghWorkflow, []byte) {
	t.Helper()
	path := filepath.Join("..", "..", ".github", "workflows", name)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	var root yaml.Node
	if err := yaml.Unmarshal(raw, &root); err != nil {
		t.Fatalf("parse YAML %s: %v", name, err)
	}
	if err := checkNoDuplicateKeys(&root, name); err != nil {
		t.Fatal(err)
	}
	var wf ghWorkflow
	if err := yaml.Unmarshal(raw, &wf); err != nil {
		t.Fatalf("decode workflow %s: %v", name, err)
	}
	if len(wf.Jobs) == 0 {
		t.Fatalf("workflow %s declares 0 jobs", name)
	}
	return wf, raw
}

func checkNoDuplicateKeys(n *yaml.Node, ctx string) error {
	if n == nil {
		return nil
	}
	if n.Kind == yaml.MappingNode {
		seen := make(map[string]int, len(n.Content)/2)
		for i := 0; i+1 < len(n.Content); i += 2 {
			k := n.Content[i].Value
			if prev, dup := seen[k]; dup {
				return fmt.Errorf("%s: duplicate mapping key %q at line %d (first at line %d)", ctx, k, n.Content[i].Line, prev)
			}
			seen[k] = n.Content[i].Line
		}
	}
	for _, c := range n.Content {
		if err := checkNoDuplicateKeys(c, ctx); err != nil {
			return err
		}
	}
	return nil
}

func mappingValue(n *yaml.Node, key string) *yaml.Node {
	if n == nil {
		return nil
	}
	if n.Kind == yaml.DocumentNode && len(n.Content) > 0 {
		n = n.Content[0]
	}
	if n.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			return n.Content[i+1]
		}
	}
	return nil
}

func sequenceStrings(n *yaml.Node) []string {
	if n == nil || n.Kind != yaml.SequenceNode {
		return nil
	}
	out := make([]string, 0, len(n.Content))
	for _, c := range n.Content {
		out = append(out, c.Value)
	}
	return out
}

func collectRepoPinnedActionSHAs(t *testing.T) map[string]string {
	t.Helper()
	dir := filepath.Join("..", "..", ".github", "workflows")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir workflows: %v", err)
	}
	pins := make(map[string]string)
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".yml") || e.Name() == "starter-freshness.yml" {
			continue
		}
		wf, _ := loadWorkflow(t, e.Name())
		for _, job := range wf.Jobs {
			if job.Uses != "" && !strings.HasPrefix(job.Uses, "./") {
				repo, ref, ok := strings.Cut(job.Uses, "@")
				if ok && isLowerHex40(ref) {
					pins[repo] = ref
				}
			}
			for _, st := range job.Steps {
				if st.Uses != "" && !strings.HasPrefix(st.Uses, "./") {
					repo, ref, ok := strings.Cut(st.Uses, "@")
					if ok && isLowerHex40(ref) {
						pins[repo] = ref
					}
				}
			}
		}
	}
	return pins
}

func isLowerHex40(s string) bool {
	if len(s) != 40 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func assertAllActionsPinned(t *testing.T, wfName string, wf ghWorkflow, repoPins map[string]string) {
	t.Helper()
	checkUses := func(where, uses string) {
		if uses == "" || strings.HasPrefix(uses, "./") {
			return
		}
		repo, ref, ok := strings.Cut(uses, "@")
		if !ok || !isLowerHex40(ref) {
			t.Errorf("%s (%s): action %q is not pinned to a 40-char lowercase SHA", wfName, where, uses)
			return
		}
		if want, exists := repoPins[repo]; exists && ref != want {
			t.Errorf("%s (%s): action %s pinned to %s, want repo canonical SHA %s", wfName, where, repo, ref, want)
		}
	}
	for jName, job := range wf.Jobs {
		checkUses("job:"+jName, job.Uses)
		for i, st := range job.Steps {
			checkUses(fmt.Sprintf("job:%s/step:%d", jName, i), st.Uses)
		}
	}
}

func assertAcyclicNeeds(t *testing.T, wfName string, wf ghWorkflow) {
	t.Helper()
	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := make(map[string]int, len(wf.Jobs))
	var dfs func(name string)
	dfs = func(name string) {
		switch state[name] {
		case visiting:
			t.Fatalf("%s: cycle detected involving job %q", wfName, name)
		case visited:
			return
		}
		job, ok := wf.Jobs[name]
		if !ok {
			t.Fatalf("%s: missing job %q referenced in needs", wfName, name)
		}
		state[name] = visiting
		for _, dep := range job.needsList() {
			dfs(dep)
		}
		state[name] = visited
	}
	for name := range wf.Jobs {
		dfs(name)
	}
}

// matchGitHubPathPattern matches simple GitHub Actions workflow path globs
// (exact paths and trailing /**) used in starter-freshness.yml.
func matchGitHubPathPattern(pattern, filePath string) bool {
	if prefix, ok := strings.CutSuffix(pattern, "/**"); ok {
		return filePath == prefix || strings.HasPrefix(filePath, prefix+"/")
	}
	return filePath == pattern
}

func TestWorkflowsParseYAMLAndPinnedSHAs(t *testing.T) {
	repoPins := collectRepoPinnedActionSHAs(t)
	if len(repoPins) == 0 {
		t.Fatal("expected canonical action pins from existing workflows")
	}

	for _, name := range []string{"starter-freshness.yml", "release.yml", "native-release.yml"} {
		t.Run(name, func(t *testing.T) {
			wf, raw := loadWorkflow(t, name)
			text := string(raw)

			if len(wf.Permissions) != 0 {
				t.Errorf("%s: top-level permissions must be empty {}, got %v", name, wf.Permissions)
			}
			for _, forbidden := range []string{"python3", "python ", "secrets.", "auto-merge", "auto_merge"} {
				if strings.Contains(text, forbidden) {
					t.Errorf("%s: contains forbidden token %q", name, forbidden)
				}
			}
			assertAllActionsPinned(t, name, wf, repoPins)
			assertAcyclicNeeds(t, name, wf)
		})
	}
}

func TestStarterFreshnessWorkflowContract(t *testing.T) {
	wf, raw := loadWorkflow(t, "starter-freshness.yml")
	text := string(raw)

	if wf.Env["GOWORK"] != "off" {
		t.Errorf("starter-freshness.yml must set env.GOWORK=off, got %q", wf.Env["GOWORK"])
	}

	// Verify read-only permissions across all jobs and no external notifications / network tools.
	for jName, job := range wf.Jobs {
		for scope, level := range job.Permissions {
			if scope != "contents" || level != "read" {
				t.Errorf("job %q has non-read-only permission %s=%s", jName, scope, level)
			}
		}
		for _, st := range job.Steps {
			if strings.HasPrefix(st.Uses, "actions/checkout@") {
				if v, ok := st.With["persist-credentials"]; !ok || v != false {
					t.Errorf("job %q checkout must set persist-credentials: false", jName)
				}
				if _, hasRepo := st.With["repository"]; hasRepo {
					t.Errorf("job %q checkout must not fetch sibling repository", jName)
				}
			}
		}
	}
	for _, forbidden := range []string{"curl", "wget", "webhook", "slack", "discord", "sendmail", "gh issue", "gh pr", "gh release", "modelpack"} {
		if strings.Contains(text, forbidden) {
			t.Errorf("starter-freshness.yml must not contain %q", forbidden)
		}
	}

	// Verify triggers: daily UTC cron, workflow_dispatch, PR paths.
	if wf.On.Kind != yaml.MappingNode {
		t.Fatalf("starter-freshness.yml on: must be a mapping")
	}
	schedNode := mappingValue(&wf.On, "schedule")
	if schedNode == nil || schedNode.Kind != yaml.SequenceNode || len(schedNode.Content) == 0 {
		t.Fatal("starter-freshness.yml missing on.schedule")
	}
	cronNode := mappingValue(schedNode.Content[0], "cron")
	if cronNode == nil {
		t.Fatal("starter-freshness.yml schedule entry missing cron")
	}
	fields := strings.Fields(cronNode.Value)
	if len(fields) != 5 || fields[2] != "*" || fields[3] != "*" || fields[4] != "*" {
		t.Fatalf("starter-freshness.yml cron %q is not a daily UTC schedule (M H * * *)", cronNode.Value)
	}
	minVal, errM := strconv.Atoi(fields[0])
	hrVal, errH := strconv.Atoi(fields[1])
	if errM != nil || errH != nil || minVal < 0 || minVal > 59 || hrVal < 0 || hrVal > 23 {
		t.Fatalf("starter-freshness.yml cron %q has invalid minute/hour", cronNode.Value)
	}

	if mappingValue(&wf.On, "workflow_dispatch") == nil {
		t.Error("starter-freshness.yml missing on.workflow_dispatch")
	}

	prNode := mappingValue(&wf.On, "pull_request")
	if prNode == nil {
		t.Fatal("starter-freshness.yml missing on.pull_request")
	}
	prBranches := sequenceStrings(mappingValue(prNode, "branches"))
	if !slices.Contains(prBranches, "main") {
		t.Errorf("starter-freshness.yml pull_request.branches=%v missing main", prBranches)
	}
	prPaths := sequenceStrings(mappingValue(prNode, "paths"))
	mustMatch := []string{
		"internal/cogitamus/startermemoria/starter_bundle_v1.json",
		"internal/cogitamus/startermemoria/bundle.go",
		"internal/cogitamus/startermemoria/policy.fari",
		"internal/cogitamus/overlay/manager.go",
		"internal/modeltaper/policy/params.go",
		"cmd/starter-check/main.go",
		"cmd/starter-check/internal/freshnessf5/policy.fari",
		".github/workflows/starter-freshness.yml",
		".github/workflows/release.yml",
		".github/workflows/native-release.yml",
	}
	for _, p := range mustMatch {
		matched := false
		for _, pat := range prPaths {
			if matchGitHubPathPattern(pat, p) {
				matched = true
				break
			}
		}
		if !matched {
			t.Errorf("starter-freshness.yml pull_request.paths=%v does not match required path %q", prPaths, p)
		}
	}
	mustNotMatch := []string{
		"README.md",
		"site/index.html",
		"cmd/dag-ctl/main.go",
		"models.lock.json",
	}
	for _, p := range mustNotMatch {
		for _, pat := range prPaths {
			if matchGitHubPathPattern(pat, p) {
				t.Errorf("starter-freshness.yml pull_request.paths pattern %q unexpectedly matches unrelated path %q", pat, p)
			}
		}
	}

	// Verify report-mode execution, job summary, and deterministic digest-keyed report.
	for _, required := range []string{
		"go run -mod=readonly ./cmd/starter-check --mode=report --json",
		"GITHUB_STEP_SUMMARY",
		"starter-freshness-${digest}.json",
		"SHA256SUMS",
		"actions/upload-artifact@",
		"overwrite: true",
	} {
		if !strings.Contains(text, required) {
			t.Errorf("starter-freshness.yml missing required directive %q", required)
		}
	}
}

func TestReleaseWorkflowsGatePublishingAndPreventSkippedPublish(t *testing.T) {
	t.Run("release.yml", func(t *testing.T) {
		wf, raw := loadWorkflow(t, "release.yml")
		text := string(raw)

		gate, ok := wf.Jobs["starter-freshness"]
		if !ok {
			t.Fatal("release.yml missing starter-freshness job")
		}
		if gate.Permissions["contents"] != "read" || len(gate.Permissions) != 1 {
			t.Errorf("release.yml starter-freshness must be contents:read only, got %v", gate.Permissions)
		}
		if !strings.Contains(gate.If, "refs/tags/v") || !strings.Contains(gate.If, "workflow_dispatch") {
			t.Errorf("release.yml starter-freshness if=%q should gate release tags and workflow_dispatch (keeping PRs unblocked)", gate.If)
		}
		gateRuns := ""
		for _, st := range gate.Steps {
			gateRuns += st.Run + "\n"
		}
		if !strings.Contains(gateRuns, "./cmd/starter-check --mode=release --json") {
			t.Error("release.yml starter-freshness job must run ./cmd/starter-check --mode=release --json")
		}
		if strings.Contains(gateRuns, "modelpack") {
			t.Error("release.yml starter-freshness job must remain separate from modelpack verification")
		}

		// Confirm modelpack verification remains in bundle-sync.
		if !strings.Contains(text, "nectere-modelpack verify -lock models.lock.json") {
			t.Error("release.yml unexpectedly lost separate nectere-modelpack verify step")
		}

		// Every job with write permissions or action-gh-release must be gated by starter-freshness.
		for jName, job := range wf.Jobs {
			publishes := job.Permissions["contents"] == "write"
			for _, st := range job.Steps {
				if strings.Contains(st.Uses, "action-gh-release") {
					publishes = true
				}
			}
			if !publishes {
				continue
			}
			needs := job.needsList()
			if !slices.Contains(needs, "starter-freshness") {
				t.Errorf("release.yml publishing job %q missing starter-freshness in needs=%v", jName, needs)
			}
			if !slices.Contains(needs, "live-crypto") {
				t.Errorf("release.yml publishing job %q missing live-crypto in needs=%v", jName, needs)
			}
			for _, dep := range needs {
				wantCheck := fmt.Sprintf("needs.%s.result == 'success'", dep)
				if !strings.Contains(job.If, wantCheck) {
					t.Errorf("release.yml publishing job %q if=%q missing %q so skipped job cannot publish", jName, job.If, wantCheck)
				}
			}
			for _, bad := range []string{"always()", "failure()", "cancelled()"} {
				if strings.Contains(job.If, bad) {
					t.Errorf("release.yml publishing job %q if=%q must not contain %s", jName, job.If, bad)
				}
			}
		}

		// Preserve single-line flow needs containing live-crypto checked by accords_telemetry_test.go.
		if !regexp.MustCompile(`(?m)^\s+needs:\s*\[[^\]]*\blive-crypto\b[^\]]*\]`).Match(raw) {
			t.Error("release.yml release.needs must stay a single-line flow list containing live-crypto")
		}
	})

	t.Run("native-release.yml", func(t *testing.T) {
		wf, _ := loadWorkflow(t, "native-release.yml")

		gate, ok := wf.Jobs["starter-freshness"]
		if !ok {
			t.Fatal("native-release.yml missing starter-freshness job")
		}
		if gate.If != "" {
			t.Errorf("native-release.yml starter-freshness should not be skippable via if=%q", gate.If)
		}
		if gate.Permissions["contents"] != "read" || len(gate.Permissions) != 1 {
			t.Errorf("native-release.yml starter-freshness must be contents:read only, got %v", gate.Permissions)
		}
		gateRuns := ""
		for _, st := range gate.Steps {
			if strings.HasPrefix(st.Uses, "actions/checkout@") {
				if _, hasRepo := st.With["repository"]; hasRepo {
					t.Error("native-release.yml starter-freshness must run without sibling repository checkouts")
				}
			}
			gateRuns += st.Run + "\n"
		}
		if !strings.Contains(gateRuns, "./cmd/starter-check --mode=release --json") {
			t.Error("native-release.yml starter-freshness must run ./cmd/starter-check --mode=release --json")
		}
		if strings.Contains(gateRuns, "needs.starter-freshness") {
			t.Error("native-release.yml starter-freshness must not reference its own needs result")
		}
		if strings.Contains(gateRuns, "modelpack") {
			t.Error("native-release.yml starter-freshness must remain separate from modelpack")
		}

		rel, ok := wf.Jobs["release"]
		if !ok {
			t.Fatal("native-release.yml missing release job")
		}
		if !slices.Contains(rel.needsList(), "starter-freshness") {
			t.Errorf("native-release.yml release job missing starter-freshness in needs=%v", rel.needsList())
		}
		if !strings.Contains(rel.If, "needs.starter-freshness.result == 'success'") {
			t.Errorf("native-release.yml release.if=%q must explicitly require starter-freshness success", rel.If)
		}
	})
}

func TestWorkflowDryRunMatrixOverE1Fixtures(t *testing.T) {
	priv, pub := testKeyPair(88)
	trust := startermemoria.TrustAnchor{
		TrustedKeys: map[string]ed25519.PublicKey{testSigningKeyID: pub},
	}

	// Build E1 fixture matrix.
	_, signedRaw := signedTestBundle(t, priv, testSigningKeyID, func(b *startermemoria.StarterBundle) {
		b.CreatedAtUnix = embeddedCreatedUnix
		b.ExpiresAtUnix = embeddedExpiresUnix
	})
	replacedEmb, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatal(err)
	}
	replacedEmb.Duration[0] = [3]float64{0.10, 0.20, 0.70}
	if err := replacedEmb.SetDigest(); err != nil {
		t.Fatal(err)
	}
	replacedRaw, err := replacedEmb.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	badInner := bytes.Replace(startermemoria.EmbeddedBundleJSON(), []byte(embeddedPayloadSHA[:4]), []byte("ffff"), 1)
	badInnerSum := sha256.Sum256(badInner)

	fixtures := []struct {
		name              string
		opts              checkOptions
		wantReportOK      bool
		wantReleaseOK     bool
		wantCanPublishTag bool
	}{
		{
			name:              "embedded_fresh_>45d",
			opts:              checkOptions{Clock: fixedClock(testFixedHealthyUnix)},
			wantReportOK:      true,
			wantReleaseOK:     true,
			wantCanPublishTag: true,
		},
		{
			name:              "embedded_aging_45d",
			opts:              checkOptions{Clock: fixedClock(embeddedExpiresUnix - threshold45DaysSec)},
			wantReportOK:      true,
			wantReleaseOK:     true,
			wantCanPublishTag: true,
		},
		{
			name:              "embedded_aging_14d_blocks_release",
			opts:              checkOptions{Clock: fixedClock(embeddedExpiresUnix - threshold14DaysSec)},
			wantReportOK:      true,
			wantReleaseOK:     false,
			wantCanPublishTag: false,
		},
		{
			name:              "embedded_aging_7d_escalates_report_blocks_release",
			opts:              checkOptions{Clock: fixedClock(embeddedExpiresUnix - threshold7DaysSec)},
			wantReportOK:      true,
			wantReleaseOK:     false,
			wantCanPublishTag: false,
		},
		{
			name:              "embedded_exact_expiry_fails_both",
			opts:              checkOptions{Clock: fixedClock(embeddedExpiresUnix)},
			wantReportOK:      false,
			wantReleaseOK:     false,
			wantCanPublishTag: false,
		},
		{
			name:              "embedded_future_creation_fails_both",
			opts:              checkOptions{Clock: fixedClock(embeddedCreatedUnix - 1)},
			wantReportOK:      false,
			wantReleaseOK:     false,
			wantCanPublishTag: false,
		},
		{
			name: "replaced_json_unchanged_pin",
			opts: checkOptions{
				RawBytes:    replacedRaw,
				ExpectedPin: startermemoria.EmbeddedBundleSHA256,
				Clock:       fixedClock(testFixedHealthyUnix),
			},
			wantReportOK:      false,
			wantReleaseOK:     false,
			wantCanPublishTag: false,
		},
		{
			name: "invalid_inner_digest",
			opts: checkOptions{
				RawBytes:    badInner,
				ExpectedPin: hex.EncodeToString(badInnerSum[:]),
				Clock:       fixedClock(testFixedHealthyUnix),
			},
			wantReportOK:      false,
			wantReleaseOK:     false,
			wantCanPublishTag: false,
		},
		{
			name: "signed_local_trusted_fresh",
			opts: checkOptions{
				RawBytes: signedRaw,
				Trust:    trust,
				Clock:    fixedClock(testFixedHealthyUnix),
			},
			wantReportOK:      true,
			wantReleaseOK:     true,
			wantCanPublishTag: true,
		},
		{
			name: "signed_local_untrusted",
			opts: checkOptions{
				RawBytes: signedRaw,
				Clock:    fixedClock(testFixedHealthyUnix),
			},
			wantReportOK:      false,
			wantReleaseOK:     false,
			wantCanPublishTag: false,
		},
	}

	// Simulate publish decision for release.yml under publish and non-publish routes,
	// including skipped starter-freshness guard.
	canPublish := func(event, ref, gateResult string, allOtherNeedsSuccess bool) bool {
		isPublishRoute := strings.HasPrefix(ref, "refs/tags/v") || event == "workflow_dispatch"
		return isPublishRoute && gateResult == "success" && allOtherNeedsSuccess
	}

	for _, fx := range fixtures {
		t.Run(fx.name, func(t *testing.T) {
			repOpts := fx.opts
			repOpts.Mode = modeReport
			rep := evaluateStarter(repOpts)
			if rep.OK != fx.wantReportOK {
				t.Fatalf("report mode ok=%v, want %v (reason=%q)", rep.OK, fx.wantReportOK, rep.Reason)
			}

			relOpts := fx.opts
			relOpts.Mode = modeRelease
			rel := evaluateStarter(relOpts)
			if rel.OK != fx.wantReleaseOK {
				t.Fatalf("release mode ok=%v, want %v (reason=%q)", rel.OK, fx.wantReleaseOK, rel.Reason)
			}

			// Deterministic digest-keyed report naming matches across repeated evaluations.
			rep2 := evaluateStarter(repOpts)
			name1 := fmt.Sprintf("starter-freshness-%s.json", rep.FullBundleSHA256)
			name2 := fmt.Sprintf("starter-freshness-%s.json", rep2.FullBundleSHA256)
			if name1 != name2 || rep.FullBundleSHA256 == "" {
				t.Fatalf("non-deterministic or empty digest-keyed report name: %q vs %q", name1, name2)
			}

			gateResult := "failure"
			if rel.OK && rel.Verdict == "allow" {
				gateResult = "success"
			}
			// Publish tag route.
			if got := canPublish("push", "refs/tags/v2.7.0", gateResult, true); got != fx.wantCanPublishTag {
				t.Fatalf("tag publish=%v, want %v (gate=%s)", got, fx.wantCanPublishTag, gateResult)
			}
			// Skipped gate can never publish even on a tag or workflow_dispatch.
			if canPublish("push", "refs/tags/v2.7.0", "skipped", true) {
				t.Fatal("skipped starter-freshness gate must never allow tag publish")
			}
			if canPublish("workflow_dispatch", "refs/heads/main", "skipped", true) {
				t.Fatal("skipped starter-freshness gate must never allow workflow_dispatch publish")
			}
			// Non-publish branches (push main, pull_request) never publish.
			if canPublish("push", "refs/heads/main", "success", true) {
				t.Fatal("push to main must not publish")
			}
			if canPublish("pull_request", "refs/pull/42/merge", "success", true) {
				t.Fatal("pull_request must not publish")
			}
		})
	}

	// Verify CLI output for a synthetic valid bundle file writes valid JSON and contains no temp path.
	now := time.Now().UTC().Unix()
	_, liveSigned := signedTestBundle(t, priv, testSigningKeyID, func(b *startermemoria.StarterBundle) {
		b.CreatedAtUnix = now - 60
		b.ExpiresAtUnix = now + 60*daySec
	})
	dir := t.TempDir()
	path := filepath.Join(dir, "fixture.json")
	if err := os.WriteFile(path, liveSigned, 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"--mode=release", "--json", "--bundle=" + path, "--trust-pubkey=" + hex.EncodeToString(pub), "--key-id=" + testSigningKeyID}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("CLI dry-run failed code=%d stderr=%s", code, stderr.String())
	}
	var parsed Report
	if err := json.Unmarshal(stdout.Bytes(), &parsed); err != nil {
		t.Fatalf("CLI dry-run invalid JSON: %v", err)
	}
	if !parsed.OK || parsed.Verdict != "allow" || strings.Contains(stdout.String(), dir) {
		t.Fatalf("unexpected CLI dry-run report: %+v", parsed)
	}
}
