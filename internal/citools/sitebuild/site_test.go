package sitebuild

import (
	"bytes"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func testRepoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "plugin.json")); err != nil {
		t.Fatalf("repo root %s missing plugin.json: %v", root, err)
	}
	return root
}

func buildTestSite(t *testing.T) (repoRoot, outDir, ref, indexHTML string) {
	t.Helper()
	repoRoot = testRepoRoot(t)
	outDir = t.TempDir()
	ref = strings.Repeat("ab", 20)
	if err := Build(repoRoot, outDir, ref); err != nil {
		t.Fatalf("Build: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(outDir, "index.html"))
	if err != nil {
		t.Fatalf("read index.html: %v", err)
	}
	return repoRoot, outDir, ref, string(raw)
}

var (
	attrIDRe     = regexp.MustCompile(`\bid="([^"]+)"`)
	attrLinkRe   = regexp.MustCompile(`(?:href|src)="([^"]+)"`)
	topNavRe     = regexp.MustCompile(`(?s)<nav class="top" aria-label="Catena ecosystem">(.*?)</nav>`)
	navLabelRe   = regexp.MustCompile(`>([A-Z][A-Za-z]+)</a>`)
	workingRe    = regexp.MustCompile(`working: (\d+)`)
	wastedRe     = regexp.MustCompile(`wasted: (\d+)`)
	pathTurnOnRe = regexp.MustCompile(`<path class="t\d on"`)
	fontURLRe    = regexp.MustCompile(`url\("([^"]+)"\)`)
	fontFileRe   = regexp.MustCompile(`^fonts/[a-z0-9-]+\.woff2$`)
	cssURLCallRe = regexp.MustCompile(`url\s*\(`)
)

func TestSiteLocalDestinations(t *testing.T) {
	_, outDir, _, page := buildTestSite(t)
	ids := make(map[string]bool)
	for _, m := range attrIDRe.FindAllStringSubmatch(page, -1) {
		ids[m[1]] = true
	}
	for _, m := range attrLinkRe.FindAllStringSubmatch(page, -1) {
		rawURL := m[1]
		u, err := url.Parse(rawURL)
		if err != nil {
			t.Fatalf("parse url %q: %v", rawURL, err)
		}
		if u.Scheme != "" {
			if u.Scheme != "https" {
				t.Errorf("non-https scheme in %q", rawURL)
			}
		} else if u.Path != "" {
			target := filepath.Join(outDir, filepath.FromSlash(strings.TrimLeft(u.Path, "/")))
			if info, err := os.Stat(target); err != nil || !info.Mode().IsRegular() {
				t.Errorf("missing local file for %q at %s", rawURL, target)
			}
		} else if !ids[u.Fragment] {
			t.Errorf("missing fragment target %q", rawURL)
		}
	}
}

func TestSitePlayerAssets(t *testing.T) {
	_, outDir, _, page := buildTestSite(t)
	if !strings.Contains(page, `href="./player/index.html"`) {
		t.Fatalf(`index.html missing href="./player/index.html"`)
	}
	playerDir := filepath.Join(outDir, "player")
	raw, err := os.ReadFile(filepath.Join(playerDir, "index.html"))
	if err != nil {
		t.Fatalf("read player/index.html: %v", err)
	}
	for _, m := range attrLinkRe.FindAllStringSubmatch(string(raw), -1) {
		target := filepath.Join(playerDir, filepath.FromSlash(m[1]))
		if info, err := os.Stat(target); err != nil || !info.Mode().IsRegular() {
			t.Errorf("missing player asset %q at %s", m[1], target)
		}
	}
}

func TestSiteGuideDestinations(t *testing.T) {
	repoRoot, outDir, ref, page := buildTestSite(t)
	web := GithubURL + "/blob/" + ref + "/docs/fari.md#coordination-over-comlink"
	briefBytes, err := os.ReadFile(filepath.Join(outDir, "agents.md"))
	if err != nil {
		t.Fatalf("read agents.md: %v", err)
	}
	brief := string(briefBytes)
	if !strings.Contains(page, web) {
		t.Errorf("index.html missing %s", web)
	}
	if !strings.Contains(brief, web) {
		t.Errorf("agents.md missing %s", web)
	}
	if !strings.Contains(page, `href="./docs/fari.md"`) {
		t.Errorf(`index.html missing href="./docs/fari.md"`)
	}
	if !strings.Contains(brief, "https://nectere.fyi/docs/fari.md") {
		t.Errorf("agents.md missing https://nectere.fyi/docs/fari.md")
	}

	guideBytes, err := os.ReadFile(filepath.Join(outDir, "docs", "fari.md"))
	if err != nil {
		t.Fatalf("read docs/fari.md: %v", err)
	}
	guide := string(guideBytes)
	for _, want := range []string{
		"## Coordination over Comlink",
		"/blob/" + ref + "/docs/scriptum.md#edit-with-codex",
		"/tree/" + ref + "/internal/faritext",
	} {
		if !strings.Contains(guide, want) {
			t.Errorf("out docs/fari.md missing %q", want)
		}
	}
	for _, m := range mdRelLinkRe.FindAllStringSubmatch(guide, -1) {
		if !strings.HasPrefix(m[1], "https://") && !strings.HasPrefix(m[1], "#") {
			t.Errorf("out docs/fari.md still has relative markdown link %q", m[0])
		}
	}
	if _, err := SourceLink(repoRoot, "docs/missing-guide.md", ref); err == nil {
		t.Errorf("expected SourceLink error for missing guide")
	}
}

func TestSiteFamilyNavigationAndDemos(t *testing.T) {
	_, outDir, _, page := buildTestSite(t)
	for _, asset := range []string{"engineering.html", "fonts.css", "tokens.css", "shell.css", "blueprint.css", "ecosystem.js"} {
		info, err := os.Stat(filepath.Join(outDir, asset))
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			t.Errorf("missing or empty %s", asset)
		}
	}
	if strings.Contains(page, "ContainerLabs") {
		t.Errorf("index.html contains ContainerLabs")
	}
	if strings.Contains(page, "MIT License") {
		t.Errorf("index.html contains MIT License")
	}
	for _, want := range []string{"Go, Apache-2.0", `href="./engineering.html"`} {
		if !strings.Contains(page, want) {
			t.Errorf("index.html missing %s", want)
		}
	}

	wantNav := []string{
		"Nectere", "Catena", "Cogitamus", "Fari", "Comlink", "Nexum", "Memoria", "Eventum",
		"Overview", "Engineering", "README",
	}
	for _, name := range []string{"index.html", "engineering.html"} {
		raw, err := os.ReadFile(filepath.Join(outDir, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		navMatch := topNavRe.FindStringSubmatch(string(raw))
		if navMatch == nil {
			t.Fatalf("%s missing top nav", name)
		}
		var got []string
		for _, m := range navLabelRe.FindAllStringSubmatch(navMatch[1], -1) {
			got = append(got, m[1])
		}
		if !slices.Equal(got, wantNav) {
			t.Errorf("%s nav = %v, want %v", name, got, wantNav)
		}
	}

	for _, marker := range []string{
		`id="work-left"`,
		`id="seat-count"`,
		`data-hero-mode="recover"`,
		`data-pack="elements"`,
		`data-bg="krypton"`,
		`id="brightness-slider"`,
		`data-prog="breakout"`,
		`data-fari-turn="F1"`,
		`id="nc3-stage"`,
		`id="nc4-rack"`,
		`id="nc1-discussion"`,
		`id="nc5-inline-svg"`,
		`id="copy-install-btn"`,
		`<noscript>`,
	} {
		if !strings.Contains(page, marker) {
			t.Errorf("index.html missing interactive hook %s", marker)
		}
	}
}

func TestSiteLoopDemoMatchesGoldenCases(t *testing.T) {
	repoRoot, outDir, _, page := buildTestSite(t)
	rawCases, err := os.ReadFile(filepath.Join(repoRoot, "internal/turnloop/contract/testdata/golden/five_plus_sixty.json"))
	if err != nil {
		t.Fatalf("read golden cases: %v", err)
	}
	var parsed struct {
		Cases []struct {
			ExpectedDecision struct {
				TargetActive int `json:"target_active"`
			} `json:"expected_decision"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(rawCases, &parsed); err != nil {
		t.Fatalf("parse golden cases: %v", err)
	}
	var want []int
	maxWant := 0
	for _, c := range parsed.Cases {
		want = append(want, c.ExpectedDecision.TargetActive)
		if c.ExpectedDecision.TargetActive > maxWant {
			maxWant = c.ExpectedDecision.TargetActive
		}
	}
	scriptBytes, err := os.ReadFile(filepath.Join(outDir, "identity.js"))
	if err != nil {
		t.Fatalf("read identity.js: %v", err)
	}
	var shown []int
	for _, m := range workingRe.FindAllStringSubmatch(string(scriptBytes), -1) {
		n, err := strconv.Atoi(m[1])
		if err != nil {
			t.Fatal(err)
		}
		shown = append(shown, n)
	}
	if !slices.Equal(shown, want) {
		t.Errorf("working values = %v, want %v", shown, want)
	}
	if gotCount := strings.Count(page, `name="case"`); gotCount != len(shown) {
		t.Errorf(`name="case" count = %d, want %d`, gotCount, len(shown))
	}
	if gotPaths := len(pathTurnOnRe.FindAllString(page, -1)); gotPaths != maxWant {
		t.Errorf(`<path class="t\d on" count = %d, want %d`, gotPaths, maxWant)
	}
}

func TestSiteSecondLookMatchesReplay(t *testing.T) {
	repoRoot, outDir, _, page := buildTestSite(t)
	reportBytes, err := os.ReadFile(filepath.Join(repoRoot, "docs/adaptive-reasoning-and-starter-memoria.md"))
	if err != nil {
		t.Fatalf("read replay report: %v", err)
	}
	lines := strings.Split(string(reportBytes), "\n")
	rowWasteRe := regexp.MustCompile("`\\d+ / (\\d+)` \\|")
	var want []int
	for _, arm := range []string{"1_pass", "2_parallel", "2_sequential_propose_challenge"} {
		prefix := "| `" + arm + "`"
		var row string
		for _, ln := range lines {
			if strings.HasPrefix(ln, prefix) {
				row = ln
				break
			}
		}
		if row == "" {
			t.Fatalf("missing row for arm %s", arm)
		}
		m := rowWasteRe.FindStringSubmatch(row)
		if m == nil {
			t.Fatalf("missing waste count in row %q", row)
		}
		n, err := strconv.Atoi(m[1])
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, n)
	}
	scriptBytes, err := os.ReadFile(filepath.Join(outDir, "identity.js"))
	if err != nil {
		t.Fatalf("read identity.js: %v", err)
	}
	var got []int
	for _, m := range wastedRe.FindAllStringSubmatch(string(scriptBytes), -1) {
		n, err := strconv.Atoi(m[1])
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, n)
	}
	if !slices.Equal(got, want) {
		t.Errorf("wasted = %v, want %v", got, want)
	}
	if gotLooks := strings.Count(page, `name="look"`); gotLooks != len(want) {
		t.Errorf(`name="look" count = %d, want %d`, gotLooks, len(want))
	}
	if gotDataLook := strings.Count(page, `data-look="`); gotDataLook != 2*len(want) {
		t.Errorf(`data-look count = %d, want %d`, gotDataLook, 2*len(want))
	}
}

func TestSiteUpgradeLinksUseReleaseTag(t *testing.T) {
	_, _, _, page := buildTestSite(t)
	for _, p := range []string{"docs/nectere-2.md", "docs/fari.md#run-a-four-track-fari-5-call"} {
		want := GithubURL + "/blob/v2.0.0/" + p
		if !strings.Contains(page, want) {
			t.Errorf("index.html missing release tag link %s", want)
		}
	}
}

func TestSiteIdentityAssets(t *testing.T) {
	_, outDir, _, page := buildTestSite(t)
	for _, asset := range []string{"identity.css", "identity.js", "favicon.svg", "device-dark.svg", "device-light.svg"} {
		info, err := os.Stat(filepath.Join(outDir, asset))
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			t.Errorf("missing or empty %s", asset)
		}
	}
	for _, marker := range []string{
		`href="./favicon.svg"`,
		`href="./fonts.css"`,
		`href="./identity.css"`,
		`src="./identity.js"`,
		`data-project="nectere"`,
		`16 neural models fit in 361 KB`,
	} {
		if !strings.Contains(page, marker) {
			t.Errorf("index.html missing marker %s", marker)
		}
	}

	parsed := ParseHTML(page)
	for id, count := range parsed.IDs {
		if count > 1 {
			t.Errorf("duplicate HTML id %q in index.html (%d)", id, count)
		}
	}

	for _, sheet := range []string{"tokens.css", "shell.css", "identity.css", "style.css"} {
		raw, err := os.ReadFile(filepath.Join(outDir, sheet))
		if err != nil {
			t.Fatalf("read %s: %v", sheet, err)
		}
		css := string(raw)
		if strings.Contains(css, "@import") {
			t.Errorf("%s contains @import", sheet)
		}
		if cssURLCallRe.MatchString(css) {
			t.Errorf("%s contains url(...)", sheet)
		}
	}

	fontsCSS, err := os.ReadFile(filepath.Join(outDir, "fonts.css"))
	if err != nil {
		t.Fatalf("read fonts.css: %v", err)
	}
	for _, m := range fontURLRe.FindAllStringSubmatch(string(fontsCSS), -1) {
		name := m[1]
		if !fontFileRe.MatchString(name) {
			t.Errorf("unexpected font path %q", name)
		}
		b, err := os.ReadFile(filepath.Join(outDir, filepath.FromSlash(name)))
		if err != nil {
			t.Fatalf("read font %s: %v", name, err)
		}
		if !bytes.HasPrefix(b, []byte("wOF2")) {
			t.Errorf("%s does not start with wOF2", name)
		}
	}
	oflMatches, err := filepath.Glob(filepath.Join(outDir, "fonts", "*-OFL.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if len(oflMatches) != 3 {
		t.Errorf("OFL license file count = %d, want 3", len(oflMatches))
	}
}
