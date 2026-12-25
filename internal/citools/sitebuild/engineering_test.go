package sitebuild

import (
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

func buildTestEngineering(t *testing.T) (repoRoot, outDir, engHTML string, parsed ParsedPage) {
	t.Helper()
	repoRoot = testRepoRoot(t)
	outDir = t.TempDir()
	ref := strings.Repeat("ab", 20)
	if err := Build(repoRoot, outDir, ref); err != nil {
		t.Fatalf("Build: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(outDir, "engineering.html"))
	if err != nil {
		t.Fatalf("read engineering.html: %v", err)
	}
	engHTML = string(raw)
	parsed = ParseHTML(engHTML)
	return repoRoot, outDir, engHTML, parsed
}

var (
	anyTopNavRe  = regexp.MustCompile(`(?s)<nav class="top".*?</nav>`)
	calloutIDRe  = regexp.MustCompile(`^c(\d+)$`)
	calloutRefRe = regexp.MustCompile(`<a class="no" href="#c(\d+)"`)
	mcpToolRe    = regexp.MustCompile(`Name:\s+"(nex_[a-z0-9_]+)"`)
	grantRuleRe  = regexp.MustCompile(`grant "((?:skip|challenge|stop|single)_\w+)"`)
)

func TestEngineeringPageContractAndAssets(t *testing.T) {
	_, outDir, htmlStr, parsed := buildTestEngineering(t)
	if parsed.BodyAttrs["data-root"] != "." {
		t.Errorf("data-root = %q, want .", parsed.BodyAttrs["data-root"])
	}
	if parsed.BodyAttrs["data-project"] != "nectere" {
		t.Errorf("data-project = %q, want nectere", parsed.BodyAttrs["data-project"])
	}
	if parsed.BodyAttrs["data-page"] != "engineering" {
		t.Errorf("data-page = %q, want engineering", parsed.BodyAttrs["data-page"])
	}
	for _, asset := range []string{"fonts.css", "tokens.css", "shell.css", "blueprint.css", "identity.css", "ecosystem.js"} {
		if !strings.Contains(htmlStr, "./"+asset) {
			t.Errorf("engineering.html missing ./%s", asset)
		}
		if info, err := os.Stat(filepath.Join(outDir, asset)); err != nil || !info.Mode().IsRegular() {
			t.Errorf("missing built asset %s", asset)
		}
	}
	nav := anyTopNavRe.FindString(htmlStr)
	if nav == "" {
		t.Fatal("missing top nav")
	}
	for _, name := range []string{"Catena", "Comlink", "Nexum", "Fari", "Nectere", "Cogitamus", "Memoria", "Eventum"} {
		if !strings.Contains(nav, ">"+name+"</a>") {
			t.Errorf("top nav missing >%s</a>", name)
		}
	}
}

func TestEngineeringDrawingsAndNumberedNotes(t *testing.T) {
	_, _, htmlStr, parsed := buildTestEngineering(t)
	for _, name := range []string{"models", "ring", "loop", "four-track", "dwg-01", "dwg-02", "dwg-03", "dwg-04", "benchmarks", "mcp-tools"} {
		if parsed.IDs[name] == 0 {
			t.Errorf("missing required id %q", name)
		}
	}
	var notes []int
	noteSet := make(map[int]bool)
	for id := range parsed.IDs {
		if m := calloutIDRe.FindStringSubmatch(id); m != nil {
			n, _ := strconv.Atoi(m[1])
			notes = append(notes, n)
			noteSet[n] = true
		}
	}
	sort.Ints(notes)
	if len(notes) < 25 {
		t.Errorf("callout count = %d, want >= 25", len(notes))
	}
	for i, n := range notes {
		if n != i+1 {
			t.Fatalf("callout numbers have gap: got %v", notes)
		}
	}
	refs := calloutRefRe.FindAllStringSubmatch(htmlStr, -1)
	if len(refs) == 0 {
		t.Fatal("expected numbered callout refs")
	}
	for _, m := range refs {
		n, _ := strconv.Atoi(m[1])
		if !noteSet[n] {
			t.Errorf("callout ref #c%d has no matching note", n)
		}
	}
}

func TestEngineeringLoopReferenceMatchesPolicy(t *testing.T) {
	repoRoot, _, htmlStr, _ := buildTestEngineering(t)
	policyBytes, err := os.ReadFile(filepath.Join(repoRoot, "internal/turnloop/contract/policy.fari"))
	if err != nil {
		t.Fatalf("read policy.fari: %v", err)
	}
	policy := string(policyBytes)
	start := strings.Index(htmlStr, `id="loop"`)
	end := strings.Index(htmlStr, `id="four-track"`)
	if start < 0 || end <= start {
		t.Fatalf("invalid loop..four-track slice (%d..%d)", start, end)
	}
	loopSection := htmlStr[start:end]

	checks := []struct {
		name  string
		count int
	}{
		{"dimensions", 8},
		{"dispositions", 4},
		{"actions", 18},
		{"reasons", 38},
	}
	for _, c := range checks {
		re := regexp.MustCompile(`(?m)^set valid_` + c.name + ` "([^"]+)"`)
		m := re.FindStringSubmatch(policy)
		if m == nil {
			t.Fatalf("policy.fari missing valid_%s", c.name)
		}
		words := strings.Fields(m[1])
		if len(words) != c.count {
			t.Fatalf("valid_%s count = %d, want %d", c.name, len(words), c.count)
		}
		for _, word := range words {
			wordRe := regexp.MustCompile(`\b` + regexp.QuoteMeta(word) + `\b`)
			if !wordRe.MatchString(loopSection) {
				t.Errorf("loop section missing %s word %q", c.name, word)
			}
		}
	}
}

func TestEngineeringSecondLookMatchesPolicyAndReport(t *testing.T) {
	repoRoot, _, htmlStr, _ := buildTestEngineering(t)
	start := strings.Index(htmlStr, `id="second-look"`)
	end := strings.Index(htmlStr, `id="four-track"`)
	if start < 0 || end <= start {
		t.Fatalf("invalid second-look..four-track slice (%d..%d)", start, end)
	}
	page := htmlStr[start:end]

	policyBytes, err := os.ReadFile(filepath.Join(repoRoot, "internal/turnloop/contract/deliberation.fari"))
	if err != nil {
		t.Fatalf("read deliberation.fari: %v", err)
	}
	policy := string(policyBytes)
	rejRe := regexp.MustCompile(`(?m)^set valid_eligibility_rejections "([^"]+)"`)
	m := rejRe.FindStringSubmatch(policy)
	if m == nil {
		t.Fatal("deliberation.fari missing valid_eligibility_rejections")
	}
	reasons := strings.Fields(m[1])
	if len(reasons) != 11 {
		t.Fatalf("eligibility rejections count = %d, want 11", len(reasons))
	}
	ruleSet := make(map[string]bool)
	for _, rm := range grantRuleRe.FindAllStringSubmatch(policy, -1) {
		ruleSet[rm[1]] = true
	}
	if len(ruleSet) != 16 {
		t.Fatalf("grant rule count = %d, want 16", len(ruleSet))
	}
	var words []string
	words = append(words, reasons...)
	for r := range ruleSet {
		words = append(words, r)
	}
	sort.Strings(words[len(reasons):])
	for _, w := range words {
		re := regexp.MustCompile(`\b` + regexp.QuoteMeta(w) + `\b`)
		if !re.MatchString(page) {
			t.Errorf("second-look section missing word %q", w)
		}
	}

	reportBytes, err := os.ReadFile(filepath.Join(repoRoot, "docs/adaptive-reasoning-and-starter-memoria.md"))
	if err != nil {
		t.Fatalf("read replay report: %v", err)
	}
	lines := strings.Split(string(reportBytes), "\n")
	for _, tc := range []struct{ arm, p50, p95 string }{
		{"1_pass", "0.206", "0.888"},
		{"2_parallel", "0.367", "1.869"},
		{"2_sequential_propose_challenge", "0.244", "0.780"},
	} {
		prefix := "| `" + tc.arm + "`"
		var row string
		for _, ln := range lines {
			if strings.HasPrefix(ln, prefix) {
				row = ln
				break
			}
		}
		if row == "" {
			t.Fatalf("missing row for %s", tc.arm)
		}
		if !strings.Contains(row, tc.p50+" / "+tc.p95) {
			t.Errorf("row %q missing %s / %s", row, tc.p50, tc.p95)
		}
		for _, ms := range []string{tc.p50 + " ms", tc.p95 + " ms"} {
			if !strings.Contains(page, ms) {
				t.Errorf("second-look section missing %q", ms)
			}
		}
	}
}

func TestEngineeringAll35MCPToolsDocumented(t *testing.T) {
	repoRoot, _, htmlStr, _ := buildTestEngineering(t)
	toolsBytes, err := os.ReadFile(filepath.Join(repoRoot, "internal/mcp/tools.go"))
	if err != nil {
		t.Fatalf("read tools.go: %v", err)
	}
	reg := make(map[string]bool)
	for _, m := range mcpToolRe.FindAllStringSubmatch(string(toolsBytes), -1) {
		reg[m[1]] = true
	}
	if len(reg) != 38 {
		t.Fatalf("registered MCP tool count = %d, want 38", len(reg))
	}
	var names []string
	for name := range reg {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if !strings.Contains(htmlStr, name) {
			t.Errorf("engineering.html missing MCP tool %s", name)
		}
	}
}

func TestEngineeringLinksAndSVGRefsResolve(t *testing.T) {
	_, outDir, htmlStr, parsed := buildTestEngineering(t)
	for id, count := range parsed.IDs {
		if count > 1 {
			t.Errorf("duplicate id %q (%d)", id, count)
		}
	}
	for _, m := range svgPaintRefRe.FindAllStringSubmatch(htmlStr, -1) {
		if parsed.IDs[m[1]] == 0 {
			t.Errorf("missing SVG def id #%s", m[1])
		}
	}
	for _, rawLink := range parsed.Links {
		u, err := url.Parse(rawLink)
		if err != nil {
			t.Errorf("parse link %q: %v", rawLink, err)
			continue
		}
		if u.Scheme != "" {
			if u.Scheme != "https" {
				t.Errorf("non-https link %q", rawLink)
			}
		} else if u.Path != "" {
			target := filepath.Join(outDir, filepath.FromSlash(strings.TrimLeft(u.Path, "/")))
			if info, err := os.Stat(target); err != nil || !info.Mode().IsRegular() {
				t.Errorf("missing local target %q at %s", rawLink, target)
			}
		} else if u.Fragment != "" && parsed.IDs[u.Fragment] == 0 {
			t.Errorf("missing fragment target %q", rawLink)
		}
	}
}

func TestEngineeringNoMockWIPOrPrivateArtifacts(t *testing.T) {
	_, _, htmlStr, _ := buildTestEngineering(t)
	if !strings.Contains(htmlStr, "Go, Apache-2.0") {
		t.Errorf("engineering.html missing Go, Apache-2.0")
	}
	banned := []string{
		"ContainerLabs",
		"../shared/",
		"../fari/",
		"agent-brief",
		"Topography",
		"Fast-Start",
		"BenchmarkTopography",
		"Unbounded",
		"unbounded",
		"6d13f87a",
		"~/" + "repos/",
		"/Us" + "ers/",
		"fairi.fyi",
		"ecosystem-mocks",
		"DESIGN_SYSTEM.md",
		"El" + "ora",
	}
	for _, tok := range banned {
		if strings.Contains(htmlStr, tok) {
			t.Errorf("unexpected banned token %q in engineering.html", tok)
		}
	}
}
