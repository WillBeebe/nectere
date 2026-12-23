package sitebuild

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAuditLiveSite(t *testing.T) {
	repoRoot, outDir, _, _ := buildTestSite(t)
	errs, err := AuditPublicSite(outDir, repoRoot)
	if err != nil {
		t.Fatalf("AuditPublicSite: %v", err)
	}
	if len(errs) != 0 {
		t.Fatalf("unexpected audit errors on built site: %v", errs)
	}
}

func TestRunFidesLiveCheck(t *testing.T) {
	repoRoot := testRepoRoot(t)
	var out bytes.Buffer
	if err := RunFides(filepath.Join(repoRoot, "site", "fides"), true, false, &out); err != nil {
		t.Fatalf("RunFides --check: %v", err)
	}
	if !strings.Contains(out.String(), "OK (14 files verified)") {
		t.Errorf("unexpected output: %q", out.String())
	}
}

func TestRunFidesBuildSyncAndErrors(t *testing.T) {
	tmp := t.TempDir()
	fidesRoot := filepath.Join(tmp, "fides")
	if err := os.MkdirAll(fidesRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, asset := range append(FidesAssets(), FidesConfig) {
		var content string
		switch asset {
		case "agents.md":
			content = `Line with & < > "quotes"`
		case "index.html":
			content = `<!doctype html><html lang="en"><head>` +
				`<link rel="canonical" href="https://example.fyi/">` +
				`<meta property="og:url" content="https://example.fyi/">` +
				`<link rel="stylesheet" href="style.css">` +
				`</head><body><textarea id="agent-instructions" readonly>stale</textarea></body></html>`
		case "sitemap.xml":
			content = `<urlset><url><loc>https://example.fyi/</loc></url><url><loc>https://example.fyi/agents.md</loc></url></urlset>`
		case "robots.txt":
			content = "User-agent: *\nSitemap: https://example.fyi/sitemap.xml\n"
		case "vercel.json":
			content = `{"outputDirectory":"dist"}`
		default:
			content = "ok"
		}
		if err := os.WriteFile(filepath.Join(fidesRoot, asset), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// Unsynced should fail --check
	if err := RunFides(fidesRoot, true, false, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "differs from agents.md") {
		t.Fatalf("expected setup brief diff error, got %v", err)
	}

	// --sync updates index.html preserving unescaped quotes
	var syncOut bytes.Buffer
	if err := RunFides(fidesRoot, false, true, &syncOut); err != nil {
		t.Fatalf("RunFides --sync: %v", err)
	}
	if !strings.Contains(syncOut.String(), "Synced the setup brief") {
		t.Errorf("expected sync notice, got %q", syncOut.String())
	}
	idxBytes, err := os.ReadFile(filepath.Join(fidesRoot, "index.html"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(idxBytes), `Line with &amp; &lt; &gt; "quotes"`) {
		t.Errorf("synced textarea did not match quote=False escaping: %s", string(idxBytes))
	}
	if _, err := os.Stat(filepath.Join(fidesRoot, "dist", "index.html")); err != nil {
		t.Errorf("expected dist/index.html to be built: %v", err)
	}
}

func TestAuditDetectsIssues(t *testing.T) {
	tmp := t.TempDir()
	out := filepath.Join(tmp, "dist")
	repo := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(out, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(repo, "assets"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"tokens.css", "shell.css", "blueprint.css", "ecosystem.js"} {
		if err := os.WriteFile(filepath.Join(out, f), []byte("ok"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(out, "index.html"), []byte(
		`<div id="dup"></div><div id="dup"></div><svg fill="url(#missing)"></svg>&bogusentity;<a href="missing.html">x</a>`,
	), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(out, "engineering.html"), []byte(
		`<a href="#nope">x</a> ~/repos/secret <script>var a = 1 & 2;</script>`,
	), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte(
		`<img src="./assets/banner-light.svg"><img src="./assets/banner-dark.svg">`,
	), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "assets", "banner-light.svg"), []byte(
		`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 840 176"><rect id="a"/><rect id="a"/></svg>`,
	), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "assets", "banner-dark.svg"), []byte(
		`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 100"></svg>`,
	), 0o644); err != nil {
		t.Fatal(err)
	}

	errs, err := AuditPublicSite(out, repo)
	if err != nil {
		t.Fatalf("AuditPublicSite: %v", err)
	}
	joined := strings.Join(errs, "\n")
	for _, want := range []string{
		"index.html: duplicate id: dup",
		"index.html: unknown HTML entity &bogusentity;",
		"index.html: unknown SVG paint or marker id: missing",
		"index.html: unpublished local link: missing.html",
		"engineering.html: private, stale or prototype reference",
		"engineering.html: missing target: #nope",
		"assets/banner-light.svg: duplicate SVG id",
		"assets/banner-dark.svg: expected an 840",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("expected audit error %q in:\n%s", want, joined)
		}
	}
	if strings.Contains(joined, " & ") {
		t.Errorf("unexpected raw script ampersand error in:\n%s", joined)
	}
}
