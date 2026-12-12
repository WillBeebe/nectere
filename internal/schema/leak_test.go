package schema_test

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

var (
	goModReplaceRe    = regexp.MustCompile(`^replace(?:\s|\(|$)`)
	backslashSlashRe  = regexp.MustCompile(`\\+/`)
	backslashDotRe    = regexp.MustCompile(`\\+\.`)
	multiBackslashRe  = regexp.MustCompile(`\\+`)
	hexSlashReplacer  = strings.NewReplacer(`\u002f`, `/`, `\u002F`, `/`, `\x2f`, `/`, `\x2F`, `/`)
	placeholderEnumRe = regexp.MustCompile(`model_placeholder_m[0-9]+`)
	absUserHomePathRe = regexp.MustCompile(`(?:^|[^a-z0-9_.])/(?:usr/local/[^/\s"']+/home|Users|home)/[a-zA-Z0-9._-]+/`)
	internalSchemeRe  = regexp.MustCompile(`sso://`)
	internalBrandRe   = regexp.MustCompile(`jetski`)
)

func normalizeLineForHygieneScan(line string) string {
	if !strings.ContainsRune(line, '\\') {
		return line
	}
	cur := line
	for range 3 {
		next := hexSlashReplacer.Replace(cur)
		next = backslashSlashRe.ReplaceAllString(next, "/")
		next = backslashDotRe.ReplaceAllString(next, ".")
		if next == cur {
			break
		}
		cur = next
	}
	return multiBackslashRe.ReplaceAllString(cur, "/")
}

func isAllowedWireLine(rel, rawLine string) bool {
	line := strings.Join(strings.Fields(rawLine), " ")
	switch rel {
	case "internal/lsclient/client.go":
		return line == `productServicePrefix = "/jetski.product.v1.ConversationService/"`
	case "internal/activeconv/meta.go":
		return line == `AntigravityHostID = "jetski"`
	}
	return false
}

func isAllowedExampleHomePath(rel, line string) bool {
	return strings.HasSuffix(rel, "_test.go") && (strings.Contains(line, "/home/user/") || strings.Contains(line, "/Users/example/"))
}

func scanContentForPublicHygiene(rel, content string) []string {
	var findings []string
	for idx, rawLine := range strings.Split(content, "\n") {
		lineNum := idx + 1
		normLine := normalizeLineForHygieneScan(rawLine)
		candidates := []string{rawLine}
		if normLine != rawLine {
			candidates = append(candidates, normLine)
		}
		seen := make(map[string]bool)
		record := func(rule, match string) {
			key := rule + "\x00" + match
			if seen[key] {
				return
			}
			seen[key] = true
			findings = append(findings, fmt.Sprintf("%s:%d: forbidden %s match %q", rel, lineNum, rule, match))
		}
		for _, cand := range candidates {
			lower := strings.ToLower(cand)
			if m := placeholderEnumRe.FindString(lower); m != "" {
				record("placeholder_model_enum", m)
			}
			if m := internalSchemeRe.FindString(lower); m != "" {
				record("sso_scheme", m)
			}
			if m := absUserHomePathRe.FindString(cand); m != "" && !isAllowedExampleHomePath(rel, cand) {
				record("hardcoded_home_path", strings.TrimSpace(m))
			}
			if internalBrandRe.MatchString(lower) && !isAllowedWireLine(rel, rawLine) {
				record("internal_brand", "jetski")
			}
		}
		if rel == "go.mod" {
			trimmed := strings.TrimSpace(rawLine)
			if !strings.HasPrefix(trimmed, "//") && goModReplaceRe.MatchString(trimmed) {
				record("gomod_replace", trimmed)
			}
		}
	}
	return findings
}

// TestNoInternalLeaks enforces baseline public-repository hygiene: no local
// go.mod replace directives, no hardcoded placeholder model enum constants, no
// hardcoded workstation home paths or sso:// URIs, and no legacy product brand
// references outside the exact Connect RPC path and persisted host ID constants.
func TestNoInternalLeaks(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	skipDirs := map[string]bool{
		".git": true,
		"bin":  true,
		"dist": true,
	}
	skipFiles := map[string]bool{
		"go.sum":                         true,
		"sidecars/dag_runner/dag-runner": true,
		"internal/schema/leak_test.go":   true,
	}
	scannedFiles := 0
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relPath, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel := filepath.ToSlash(relPath)
		if d.IsDir() {
			if skipDirs[rel] || d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		if skipFiles[rel] {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		scannedFiles++
		for _, finding := range scanContentForPublicHygiene(rel, string(raw)) {
			t.Error(finding)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk repo root %s: %v", root, err)
	}
	if scannedFiles < 10 {
		t.Fatalf("expected to scan >=10 files, scanned %d", scannedFiles)
	}
}

func TestPublicHygieneScannerAllowlist(t *testing.T) {
	mustCatch := []struct {
		rel  string
		line string
	}{
		{"internal/foo.go", `m := "model_placeholder_m999"`},
		{"docs/guide.md", `url := "sso://internal-host/repo"`},
		{"docs/guide.md", `path := "/Users/alice/repos/nectere"`},
		{"docs/guide.md", `path := "\/home\/alice\/repos\/nectere"`},
		{"internal/lsclient/client.go", `const other = "/jetski.product.v1.ConversationService/"`},
		{"internal/activeconv/other.go", `AntigravityHostID = "jetski"`},
		{"internal/activeconv/meta.go", `DisplayName = "jetski"`},
		{"internal/lsclient/other.go", `productServicePrefix = "/jetski.product.v1.ConversationService/"`},
		{"go.mod", `replace github.com/WillBeebe/nexum/v2 => ../nexum`},
		{"go.mod", `replace (`},
	}
	for _, tc := range mustCatch {
		if got := scanContentForPublicHygiene(tc.rel, tc.line); len(got) == 0 {
			t.Errorf("expected hygiene match for %s line %q, got none", tc.rel, tc.line)
		}
	}

	mustAllow := []struct {
		rel  string
		line string
	}{
		{"go.mod", `module github.com/WillBeebe/nectere`},
		{"go.mod", `// replace comment is ignored`},
		{"internal/lsclient/client.go", "\tproductServicePrefix = \"/jetski.product.v1.ConversationService/\""},
		{"internal/activeconv/meta.go", `AntigravityHostID = "jetski"`},
		{"internal/foo_test.go", `dir := "/home/user/project"`},
		{"README.md", `Apache-2.0 open-source plugin for Antigravity by WillBeebe.`},
	}
	for _, tc := range mustAllow {
		if got := scanContentForPublicHygiene(tc.rel, tc.line); len(got) != 0 {
			t.Errorf("unexpected hygiene match for %s line %q: %v", tc.rel, tc.line, got)
		}
	}
}

func TestPersistedAntigravityHostID(t *testing.T) {
	// Older runtime files, daemon clients and plugin directories use this exact ID.
	if got := activeconv.AntigravityHostID; got != "jetski" {
		t.Errorf("Antigravity host ID changed to %q", got)
	}
}
