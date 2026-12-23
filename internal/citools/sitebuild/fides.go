package sitebuild

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var (
	FidesPages   = []string{"."}
	FidesShared  = []string{"style.css", "identity.css", "site.js", "identity.js", "favicon.ico", "robots.txt", "sitemap.xml"}
	FidesPerPage = []string{"index.html", "agents.md", "logo.svg", "favicon.svg", "favicon.png", "device-dark.svg", "device-light.svg"}
	FidesConfig  = "vercel.json"
)

var (
	fidesBriefRe     = regexp.MustCompile(`(?s)(<textarea id="agent-instructions"[^>]*>)(.*?)(</textarea>)`)
	fidesLinkRe      = regexp.MustCompile(`\b(?:href|src)="([^"#][^"]*)"`)
	fidesCanonicalRe = regexp.MustCompile(`<link rel="canonical" href="([^"]+)">`)
	htmlNoQuoteRep   = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")
)

// FidesAssets returns the flat list of published Fides assets.
func FidesAssets() []string {
	names := make([]string, 0, len(FidesShared)+len(FidesPages)*len(FidesPerPage))
	names = append(names, FidesShared...)
	for _, page := range FidesPages {
		for _, name := range FidesPerPage {
			if page == "." {
				names = append(names, name)
			} else {
				names = append(names, filepath.ToSlash(filepath.Join(page, name)))
			}
		}
	}
	return names
}

// HTMLEscapeNoQuotes replicates Python's html.escape(text, quote=False).
func HTMLEscapeNoQuotes(s string) string {
	return htmlNoQuoteRep.Replace(s)
}

func checkFidesPage(fidesRoot, page string, sync bool, stdout io.Writer) ([]string, error) {
	folder := filepath.Join(fidesRoot, page)
	indexPath := filepath.Join(folder, "index.html")
	relLabel, err := filepath.Rel(fidesRoot, indexPath)
	if err != nil {
		return nil, err
	}
	label := filepath.ToSlash(relLabel)

	sourceBytes, err := os.ReadFile(indexPath)
	if err != nil {
		return nil, err
	}
	source := string(sourceBytes)

	agentsBytes, err := os.ReadFile(filepath.Join(folder, "agents.md"))
	if err != nil {
		return nil, err
	}
	brief := HTMLEscapeNoQuotes(string(agentsBytes))

	var problems []string
	matches := fidesBriefRe.FindAllStringSubmatchIndex(source, -1)
	if len(matches) != 1 {
		problems = append(problems, fmt.Sprintf("%s: expected exactly one #agent-instructions textarea", label))
	} else {
		m := matches[0]
		if source[m[4]:m[5]] != brief {
			if sync {
				source = source[:m[4]] + brief + source[m[5]:]
				if err := os.WriteFile(indexPath, []byte(source), 0o644); err != nil {
					return nil, err
				}
				if stdout != nil {
					fmt.Fprintf(stdout, "Synced the setup brief in %s\n", label)
				}
			} else {
				problems = append(problems, fmt.Sprintf("%s: the inline setup brief differs from agents.md (run with --sync)", label))
			}
		}
	}

	absRoot, err := filepath.Abs(fidesRoot)
	if err != nil {
		return nil, err
	}
	if realRoot, err := filepath.EvalSymlinks(absRoot); err == nil {
		absRoot = realRoot
	}

	for _, m := range fidesLinkRe.FindAllStringSubmatch(source, -1) {
		target := m[1]
		if strings.HasPrefix(target, "https://") {
			continue
		}
		resolved := filepath.Clean(filepath.Join(folder, filepath.FromSlash(target)))
		if realTarget, err := filepath.EvalSymlinks(resolved); err == nil {
			resolved = realTarget
		}
		if info, err := os.Stat(resolved); err == nil && info.IsDir() {
			resolved = filepath.Join(resolved, "index.html")
		}
		rel, err := filepath.Rel(absRoot, resolved)
		info, statErr := os.Stat(resolved)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) || statErr != nil || !info.Mode().IsRegular() {
			problems = append(problems, fmt.Sprintf("%s: broken local link %s", label, target))
		}
	}

	canonMatches := fidesCanonicalRe.FindAllStringSubmatch(source, -1)
	if len(canonMatches) != 1 {
		problems = append(problems, fmt.Sprintf("%s: expected exactly one canonical link", label))
	} else {
		url := canonMatches[0][1]
		sitemapBytes, err := os.ReadFile(filepath.Join(fidesRoot, "sitemap.xml"))
		if err != nil {
			return nil, err
		}
		sitemap := string(sitemapBytes)
		if !strings.Contains(source, fmt.Sprintf(`<meta property="og:url" content="%s">`, url)) {
			problems = append(problems, fmt.Sprintf("%s: og:url differs from the canonical link", label))
		}
		for _, loc := range []string{url, url + "agents.md"} {
			if !strings.Contains(sitemap, fmt.Sprintf("<loc>%s</loc>", loc)) {
				problems = append(problems, fmt.Sprintf("sitemap.xml: missing %s", loc))
			}
		}
		if page == "." {
			robotsBytes, err := os.ReadFile(filepath.Join(fidesRoot, "robots.txt"))
			if err != nil {
				return nil, err
			}
			if !strings.Contains(string(robotsBytes), fmt.Sprintf("Sitemap: %ssitemap.xml", url)) {
				problems = append(problems, fmt.Sprintf("robots.txt: the sitemap line does not start with %s", url))
			}
		}
	}
	return problems, nil
}

// RunFides verifies, optionally syncs, and optionally builds site/fides/dist.
func RunFides(fidesRoot string, check, sync bool, stdout io.Writer) error {
	names := FidesAssets()
	checkList := append(append([]string(nil), names...), FidesConfig)
	var missing []string
	for _, name := range checkList {
		p := filepath.Join(fidesRoot, filepath.FromSlash(name))
		info, err := os.Stat(p)
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing or empty site files: %s", strings.Join(missing, ", "))
	}

	cfgBytes, err := os.ReadFile(filepath.Join(fidesRoot, FidesConfig))
	if err != nil {
		return err
	}
	var cfgJSON any
	if err := json.Unmarshal(cfgBytes, &cfgJSON); err != nil {
		return fmt.Errorf("%s: invalid JSON: %w", FidesConfig, err)
	}

	var problems []string
	for _, page := range FidesPages {
		p, err := checkFidesPage(fidesRoot, page, sync, stdout)
		if err != nil {
			return err
		}
		problems = append(problems, p...)
	}
	if len(problems) > 0 {
		var lines []string
		for _, p := range problems {
			lines = append(lines, "error: "+p)
		}
		return errors.New(strings.Join(lines, "\n"))
	}

	if check {
		if stdout != nil {
			fmt.Fprintf(stdout, "OK (%d files verified)\n", len(names))
		}
		return nil
	}

	outDir := filepath.Join(fidesRoot, "dist")
	if err := os.RemoveAll(outDir); err != nil {
		return err
	}
	for _, name := range names {
		dst := filepath.Join(outDir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		if err := copyFile(filepath.Join(fidesRoot, filepath.FromSlash(name)), dst); err != nil {
			return err
		}
	}
	if stdout != nil {
		fmt.Fprintf(stdout, "Built %s (%d files)\n", outDir, len(names))
	}
	return nil
}
