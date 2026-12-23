// Package sitebuild builds and audits Nectere's public site and Fides site.
package sitebuild

import (
	"encoding/json"
	"fmt"
	"html"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const GithubURL = "https://github.com/WillBeebe/nectere"

var Assets = []string{
	"index.html",
	"engineering.html",
	"tokens.css",
	"shell.css",
	"blueprint.css",
	"style.css",
	"identity.css",
	"nectere.js",
	"identity.js",
	"ecosystem.js",
	"logo.svg",
	"logo-accord-hex.svg",
	"device-dark.svg",
	"device-light.svg",
	"agents.md",
	"favicon.svg",
	"favicon.png",
	"favicon.ico",
	"player/index.html",
	"player/logo.svg",
	"player/player.css",
	"player/sound.js",
	"player/execution.js",
	"player/player.js",
	"fonts/instrument-sans.woff2",
	"fonts/instrument-sans-OFL.txt",
	"fonts/ibm-plex-mono-400.woff2",
	"fonts/ibm-plex-mono-500.woff2",
	"fonts/ibm-plex-mono-600.woff2",
	"fonts/ibm-plex-mono-OFL.txt",
	"fonts/kanit-600.woff2",
	"fonts/kanit-600-italic.woff2",
	"fonts/kanit-700-italic.woff2",
	"fonts/kanit-OFL.txt",
}

type fontFace struct {
	family string
	style  string
	weight string
	name   string
}

var fonts = []fontFace{
	{"Kanit", "italic", "700", "kanit-700-italic"},
	{"Kanit", "italic", "600", "kanit-600-italic"},
	{"Kanit", "normal", "600", "kanit-600"},
	{"Instrument Sans", "normal", "400 700", "instrument-sans"},
	{"IBM Plex Mono", "normal", "400", "ibm-plex-mono-400"},
	{"IBM Plex Mono", "normal", "500", "ibm-plex-mono-500"},
	{"IBM Plex Mono", "normal", "600", "ibm-plex-mono-600"},
}

const fontRange = "U+0000-00FF, U+0131, U+0152-0153, U+02BB-02BC, U+02C6, U+02DA, U+02DC, U+0304, U+0308, " +
	"U+0329, U+2000-206F, U+20AC, U+2122, U+2191, U+2193, U+2212, U+2215, U+FEFF, U+FFFD"

var (
	sha40Re      = regexp.MustCompile(`^[0-9a-f]{40}$`)
	blobMainRe   = regexp.MustCompile(regexp.QuoteMeta(GithubURL+"/blob/main/") + `([^"\s)]+)`)
	mdRelLinkRe  = regexp.MustCompile(`\]\(([^)\s]+)\)`)
	htmlQuoteRep = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;", "'", "&#x27;")
)

// FontCSS declares the self-hosted typefaces.
func FontCSS() string {
	var b strings.Builder
	b.WriteString("/* Self-hosted type, SIL Open Font License 1.1. License texts sit beside each file in fonts/. */\n")
	for _, f := range fonts {
		fmt.Fprintf(&b, "@font-face {\n"+
			"  font-family: \"%s\";\n"+
			"  font-style: %s;\n"+
			"  font-weight: %s;\n"+
			"  font-display: swap;\n"+
			"  src: url(\"fonts/%s.woff2\") format(\"woff2\");\n"+
			"  unicode-range: %s;\n"+
			"}\n",
			f.family, f.style, f.weight, f.name, fontRange)
	}
	return b.String()
}

// SourceLink resolves a repository-relative target link to a GitHub URL at ref.
func SourceLink(repoRoot, rawPath, ref string) (string, error) {
	target, err := url.Parse(rawPath)
	if err != nil {
		return "", fmt.Errorf("invalid repository link %q: %w", rawPath, err)
	}
	absRepo, err := filepath.Abs(repoRoot)
	if err != nil {
		return "", err
	}
	if realRepo, err := filepath.EvalSymlinks(absRepo); err == nil {
		absRepo = realRepo
	}

	joined := filepath.Clean(filepath.Join(absRepo, filepath.FromSlash(target.Path)))
	if realTarget, err := filepath.EvalSymlinks(joined); err == nil {
		joined = realTarget
	}
	rel, err := filepath.Rel(absRepo, joined)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("repository link escapes root: %s", rawPath)
	}
	info, err := os.Stat(joined)
	if err != nil {
		return "", fmt.Errorf("Broken repository link: %s", rawPath)
	}
	kind := "blob"
	if info.IsDir() {
		kind = "tree"
	}
	relSlash := filepath.ToSlash(rel)
	if relSlash == "." {
		relSlash = ""
	}
	resolved := fmt.Sprintf("%s/%s/%s/%s", GithubURL, kind, ref, relSlash)
	if target.RawQuery != "" {
		resolved += "?" + target.RawQuery
	}
	if target.Fragment != "" {
		resolved += "#" + target.EscapedFragment()
	}
	return resolved, nil
}

// Build builds the dependency-free public Nectere site surface into outDir.
func Build(repoRoot, outDir, ref string) error {
	if ref == "" {
		ref = "main"
	}
	if ref != "main" && !sha40Re.MatchString(ref) {
		return fmt.Errorf("Invalid Git commit SHA: %q", ref)
	}
	siteRoot := filepath.Join(repoRoot, "site")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}

	pluginBytes, err := os.ReadFile(filepath.Join(repoRoot, "plugin.json"))
	if err != nil {
		return err
	}
	version, err := extractJSONVersion(pluginBytes)
	if err != nil {
		return fmt.Errorf("plugin.json: %w", err)
	}
	escapedVersion := "v" + htmlQuoteRep.Replace(version)

	for _, name := range Assets {
		src := filepath.Join(siteRoot, filepath.FromSlash(name))
		info, err := os.Stat(src)
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			return fmt.Errorf("Missing or empty required site asset: %s", src)
		}
		dst := filepath.Join(outDir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		if name == "index.html" || name == "engineering.html" || name == "agents.md" {
			raw, err := os.ReadFile(src)
			if err != nil {
				return err
			}
			text := strings.ReplaceAll(string(raw), "{{SOURCE_VERSION}}", escapedVersion)
			replaced, err := replaceAllStringSubmatchFunc(blobMainRe, text, func(m []string) (string, error) {
				return SourceLink(repoRoot, m[1], ref)
			})
			if err != nil {
				return err
			}
			if err := os.WriteFile(dst, []byte(replaced), 0o644); err != nil {
				return err
			}
		} else {
			if err := copyFile(src, dst); err != nil {
				return err
			}
		}
	}

	if err := os.WriteFile(filepath.Join(outDir, "fonts.css"), []byte(FontCSS()), 0o644); err != nil {
		return err
	}

	guidePath := filepath.Join(repoRoot, "docs", "fari.md")
	guideRaw, err := os.ReadFile(guidePath)
	if err != nil {
		return err
	}
	guideText, err := replaceAllStringSubmatchFunc(mdRelLinkRe, string(guideRaw), func(m []string) (string, error) {
		rel := m[1]
		if strings.HasPrefix(rel, "http://") || strings.HasPrefix(rel, "https://") || strings.HasPrefix(rel, "#") {
			return m[0], nil
		}
		link, err := SourceLink(repoRoot, "docs/"+rel, ref)
		if err != nil {
			return "", err
		}
		return "](" + link + ")", nil
	})
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(outDir, "docs"), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(outDir, "docs", "fari.md"), []byte(guideText), 0o644); err != nil {
		return err
	}
	_ = html.UnescapeString
	return nil
}

func extractJSONVersion(raw []byte) (string, error) {
	var doc struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", err
	}
	if doc.Version == "" {
		return "", fmt.Errorf("missing version field")
	}
	return doc.Version, nil
}

func replaceAllStringSubmatchFunc(re *regexp.Regexp, src string, fn func([]string) (string, error)) (string, error) {
	idxs := re.FindAllStringSubmatchIndex(src, -1)
	if len(idxs) == 0 {
		return src, nil
	}
	var b strings.Builder
	last := 0
	for _, match := range idxs {
		b.WriteString(src[last:match[0]])
		groups := make([]string, len(match)/2)
		for i := range groups {
			start, end := match[2*i], match[2*i+1]
			if start >= 0 && end >= 0 {
				groups[i] = src[start:end]
			}
		}
		rep, err := fn(groups)
		if err != nil {
			return "", err
		}
		b.WriteString(rep)
		last = match[1]
	}
	b.WriteString(src[last:])
	return b.String(), nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer out.Close()
	if _, err := io.Copy(out, in); err != nil {
		return err
	}
	return out.Close()
}
