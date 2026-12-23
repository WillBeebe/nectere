package sitebuild

import (
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"html"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/citools/cipolicy"
)

var (
	privateSimpleRe = regexp.MustCompile(`(?i)` +
		`~/repos/` +
		`|/usr/local/[^/]+/home/` +
		`|/Users/` +
		`|\b(?:Elora|Hestia|23 Mothers)\b` +
		`|fairi\.fyi` +
		`|ecosystem-mocks` +
		`|DESIGN_SYSTEM\.md` +
		`|_research/` +
		`|(?:https?://)?github\.com/WillBeebe/(?:comlink-client(?:/|\b)|nexum/blob/main/docs/ECOSYSTEM_ROADMAP\.md)`)
	tmpRe          = regexp.MustCompile(`(?i)/tmp/`)
	guidesDataRe   = regexp.MustCompile(`(?s)<script id="guides-data" type="application/json">.*?</script>`)
	lunaWordRe     = regexp.MustCompile(`(?i)\bLuna\b`)
	svgPaintRefRe  = regexp.MustCompile(`url\(['"]?#([^'")]+)`)
	svgCSSURLRe    = regexp.MustCompile(`(?i)url\(\s*['"]?([a-z][^)]*)`)
	cssImportRe    = regexp.MustCompile(`(?i)@import`)
	readmePlateRe  = regexp.MustCompile(`(?:srcset|src)="(?:\./)?(assets/[^" ]+-` + `(light|dark)` + `\.svg)"`)
	catalogCountRe = regexp.MustCompile(`(?i)\b(\d+) (?:cataloged(?: components|:)|Catena components|collection components)`)
	namedEntityRe  = regexp.MustCompile(`&([A-Za-z][A-Za-z0-9]*)([;\s<>&"'=]?)`)
)

// PrivateCopy checks for internal environments, unpublished examples, or prototype links.
func PrivateCopy(text string) bool {
	if privateSimpleRe.MatchString(text) {
		return true
	}
	for _, loc := range tmpRe.FindAllStringIndex(text, -1) {
		rest := text[loc[1]:]
		if len(rest) < len("nx-<uid>/") || !strings.EqualFold(rest[:len("nx-<uid>/")], "nx-<uid>/") {
			return true
		}
	}
	editorial := guidesDataRe.ReplaceAllString(text, "")
	return lunaWordRe.MatchString(editorial)
}

type ParsedPage struct {
	IDs             map[string]int
	IDOrder         []string
	Links           []string
	InvalidEntities []string
	BodyAttrs       map[string]string
}

// ParseHTML performs a dependency-free HTML scan tracking IDs, links, body attrs, and named entities.
func ParseHTML(text string) ParsedPage {
	p := ParsedPage{
		IDs:       make(map[string]int),
		BodyAttrs: make(map[string]string),
	}
	invalidSet := make(map[string]bool)

	i := 0
	n := len(text)
	inRawTextTag := "" // "script" or "style"

	checkEntities := func(chunk string) {
		for _, m := range namedEntityRe.FindAllStringSubmatchIndex(chunk, -1) {
			name := chunk[m[2]:m[3]]
			hasSemi := m[4] < m[5] && chunk[m[4]] == ';'
			if !hasSemi {
				continue
			}
			entity := "&" + name + ";"
			if html.UnescapeString(entity) == entity {
				invalidSet[name] = true
			}
		}
	}

	for i < n {
		if inRawTextTag != "" {
			closePat := "</" + inRawTextTag
			idx := indexFold(text[i:], closePat)
			if idx < 0 {
				break
			}
			i += idx + len(closePat)
			for i < n && text[i] != '>' {
				i++
			}
			if i < n {
				i++
			}
			inRawTextTag = ""
			continue
		}

		lt := strings.IndexByte(text[i:], '<')
		if lt < 0 {
			checkEntities(text[i:])
			break
		}
		if lt > 0 {
			checkEntities(text[i : i+lt])
		}
		i += lt

		// HTML comment
		if strings.HasPrefix(text[i:], "<!--") {
			end := strings.Index(text[i+4:], "-->")
			if end < 0 {
				break
			}
			i += 4 + end + 3
			continue
		}
		// Doctype / declaration / PI
		if i+1 < n && (text[i+1] == '!' || text[i+1] == '?') {
			end := strings.IndexByte(text[i+2:], '>')
			if end < 0 {
				break
			}
			i += 2 + end + 1
			continue
		}
		// Closing tag
		if i+1 < n && text[i+1] == '/' {
			end := strings.IndexByte(text[i+2:], '>')
			if end < 0 {
				break
			}
			i += 2 + end + 1
			continue
		}

		// Opening tag
		j := i + 1
		for j < n && !isHTMLSpace(text[j]) && text[j] != '>' && text[j] != '/' {
			j++
		}
		tagName := strings.ToLower(text[i+1 : j])
		if tagName == "" {
			i++
			continue
		}

		var attrs [][2]string
		selfClosing := false
		for j < n {
			for j < n && isHTMLSpace(text[j]) {
				j++
			}
			if j >= n {
				break
			}
			if text[j] == '>' {
				j++
				break
			}
			if text[j] == '/' {
				selfClosing = true
				j++
				if j < n && text[j] == '>' {
					j++
					break
				}
				continue
			}
			nameStart := j
			for j < n && !isHTMLSpace(text[j]) && text[j] != '=' && text[j] != '>' && text[j] != '/' {
				j++
			}
			attrName := strings.ToLower(text[nameStart:j])
			for j < n && isHTMLSpace(text[j]) {
				j++
			}
			attrVal := ""
			if j < n && text[j] == '=' {
				j++
				for j < n && isHTMLSpace(text[j]) {
					j++
				}
				if j < n && (text[j] == '"' || text[j] == '\'') {
					quote := text[j]
					j++
					valStart := j
					for j < n && text[j] != quote {
						j++
					}
					attrVal = text[valStart:j]
					if j < n {
						j++
					}
				} else {
					valStart := j
					for j < n && !isHTMLSpace(text[j]) && text[j] != '>' {
						j++
					}
					attrVal = text[valStart:j]
				}
			}
			attrs = append(attrs, [2]string{attrName, attrVal})
		}
		i = j

		for _, kv := range attrs {
			name, val := kv[0], kv[1]
			if tagName == "body" {
				p.BodyAttrs[name] = val
			}
			if name == "id" {
				p.IDs[val]++
				p.IDOrder = append(p.IDOrder, val)
			} else if (name == "src" || name == "href" || name == "poster") && val != "" {
				p.Links = append(p.Links, val)
			}
		}

		if !selfClosing && (tagName == "script" || tagName == "style") {
			inRawTextTag = tagName
		}
	}

	for name := range invalidSet {
		p.InvalidEntities = append(p.InvalidEntities, name)
	}
	sort.Strings(p.InvalidEntities)
	return p
}

func indexFold(haystack, needle string) int {
	nl := len(needle)
	if nl == 0 {
		return 0
	}
	for i := 0; i+nl <= len(haystack); i++ {
		if strings.EqualFold(haystack[i:i+nl], needle) {
			return i
		}
	}
	return -1
}

func isHTMLSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\f'
}

func checkBuiltPage(absOutRoot, filePath string) ([]string, error) {
	raw, err := os.ReadFile(filePath)
	if err != nil {
		return nil, err
	}
	text := string(raw)
	page := ParseHTML(text)
	var issues []string

	if PrivateCopy(text) {
		issues = append(issues, "private, stale or prototype reference")
	}
	for _, name := range page.InvalidEntities {
		issues = append(issues, fmt.Sprintf("unknown HTML entity &%s;", name))
	}
	var dupIDs []string
	for name, count := range page.IDs {
		if count > 1 {
			dupIDs = append(dupIDs, name)
		}
	}
	sort.Strings(dupIDs)
	for _, name := range dupIDs {
		issues = append(issues, fmt.Sprintf("duplicate id: %s", name))
	}

	for _, m := range svgPaintRefRe.FindAllStringSubmatch(text, -1) {
		if page.IDs[m[1]] == 0 {
			issues = append(issues, fmt.Sprintf("unknown SVG paint or marker id: %s", m[1]))
		}
	}

	baseName := filepath.Base(filePath)
	parentDir := filepath.Dir(filePath)
	for _, rawLink := range page.Links {
		u, err := url.Parse(rawLink)
		if err != nil {
			issues = append(issues, fmt.Sprintf("invalid link: %s", rawLink))
			continue
		}
		if u.Scheme != "" || u.Host != "" {
			continue
		}
		linkPath := u.Path
		if linkPath == "" {
			if baseName == "engineering.html" && u.Fragment != "" && page.IDs[u.Fragment] == 0 {
				issues = append(issues, fmt.Sprintf("missing target: %s", rawLink))
			}
			continue
		}
		if linkPath == "/_vercel/insights/script.js" {
			continue
		}
		var target string
		if strings.HasPrefix(linkPath, "/") {
			target = filepath.Join(absOutRoot, filepath.FromSlash(strings.TrimLeft(linkPath, "/")))
		} else {
			target = filepath.Join(parentDir, filepath.FromSlash(linkPath))
		}
		target = filepath.Clean(target)
		if realTarget, err := filepath.EvalSymlinks(target); err == nil {
			target = realTarget
		}
		if info, err := os.Stat(target); err == nil && info.IsDir() {
			target = filepath.Join(target, "index.html")
		}
		rel, err := filepath.Rel(absOutRoot, target)
		info, statErr := os.Stat(target)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) || statErr != nil || !info.Mode().IsRegular() {
			issues = append(issues, fmt.Sprintf("unpublished local link: %s", rawLink))
		}
	}
	return issues, nil
}

func checkBannerSVG(svgPath string) ([]string, error) {
	raw, err := os.ReadFile(svgPath)
	if err != nil {
		return nil, err
	}
	text := string(raw)
	dec := xml.NewDecoder(strings.NewReader(text))

	validRootViewBox := false
	hasDupID := false
	hasActiveTag := false
	hasUnsafeAttr := false
	sawRoot := false
	ids := make(map[string]bool)

	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if !sawRoot {
			sawRoot = true
			viewBox := ""
			for _, a := range se.Attr {
				if a.Name.Local == "viewBox" {
					viewBox = a.Value
				}
			}
			if se.Name.Space == "http://www.w3.org/2000/svg" && se.Name.Local == "svg" && viewBox == "0 0 840 176" {
				validRootViewBox = true
			}
		}
		if se.Name.Local == "script" || se.Name.Local == "foreignObject" {
			hasActiveTag = true
		}
		for _, a := range se.Attr {
			if a.Name.Local == "id" && a.Value != "" {
				if ids[a.Value] {
					hasDupID = true
				}
				ids[a.Value] = true
			}
			if strings.HasPrefix(a.Name.Local, "on") || (strings.HasSuffix(a.Name.Local, "href") && !strings.HasPrefix(a.Value, "#")) {
				hasUnsafeAttr = true
			}
		}
	}

	hasPrivExtRef := PrivateCopy(text) || cssImportRe.MatchString(text) || svgCSSURLRe.MatchString(text)
	in, err := cipolicy.NewSvgCheckInput(validRootViewBox, hasDupID, hasActiveTag, hasUnsafeAttr, hasPrivExtRef)
	if err != nil {
		return nil, err
	}
	status, err := cipolicy.JudgeSvgBanner(in)
	if err != nil {
		return nil, err
	}
	switch status {
	case cipolicy.SvgBannerStatusSvgValid:
		return nil, nil
	case cipolicy.SvgBannerStatusSvgBadRootOrViewBox:
		return []string{"expected an 840 \u00d7 176 SVG"}, nil
	case cipolicy.SvgBannerStatusSvgDuplicateID:
		return []string{"duplicate SVG id"}, nil
	case cipolicy.SvgBannerStatusSvgActiveContent:
		return []string{"active SVG content"}, nil
	case cipolicy.SvgBannerStatusSvgUnsafeAttr:
		return []string{"active or external SVG attribute"}, nil
	case cipolicy.SvgBannerStatusSvgPrivateOrExternalRef:
		return []string{"private or external SVG reference"}, nil
	default:
		return []string{fmt.Sprintf("unexpected SVG check status %d", status)}, nil
	}
}

// AuditPublicSite checks built HTML output, local links, SVG README plates, and catalog counts.
func AuditPublicSite(outDir, repoRoot string) ([]string, error) {
	absOut, err := filepath.Abs(outDir)
	if err != nil {
		return nil, err
	}
	if realOut, err := filepath.EvalSymlinks(absOut); err == nil {
		absOut = realOut
	}
	absRepo, err := filepath.Abs(repoRoot)
	if err != nil {
		return nil, err
	}
	if realRepo, err := filepath.EvalSymlinks(absRepo); err == nil {
		absRepo = realRepo
	}

	var errs []string
	requiredAssets := []string{"index.html", "engineering.html", "tokens.css", "shell.css", "blueprint.css", "ecosystem.js"}
	for _, name := range requiredAssets {
		info, err := os.Stat(filepath.Join(absOut, name))
		if err != nil || !info.Mode().IsRegular() {
			errs = append(errs, fmt.Sprintf("missing published asset: %s", name))
		}
	}

	var htmlFiles []string
	err = filepath.WalkDir(absOut, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".html") {
			htmlFiles = append(htmlFiles, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(htmlFiles)
	for _, pagePath := range htmlFiles {
		rel, err := filepath.Rel(absOut, pagePath)
		if err != nil {
			return nil, err
		}
		issues, err := checkBuiltPage(absOut, pagePath)
		if err != nil {
			return nil, err
		}
		for _, issue := range issues {
			errs = append(errs, fmt.Sprintf("%s: %s", filepath.ToSlash(rel), issue))
		}
	}

	readmePath := filepath.Join(absRepo, "README.md")
	readmeBytes, err := os.ReadFile(readmePath)
	if err != nil {
		return nil, err
	}
	readme := string(readmeBytes)
	if PrivateCopy(readme) {
		errs = append(errs, "README: private, stale or prototype reference")
	}

	byMode := map[string]map[string]bool{
		"light": make(map[string]bool),
		"dark":  make(map[string]bool),
	}
	for _, m := range readmePlateRe.FindAllStringSubmatch(readme, -1) {
		byMode[m[2]][m[1]] = true
	}
	for _, mode := range []string{"light", "dark"} {
		paths := byMode[mode]
		if len(paths) == 0 {
			errs = append(errs, fmt.Sprintf("README: missing %s plate", mode))
			continue
		}
		var sortedPaths []string
		for p := range paths {
			sortedPaths = append(sortedPaths, p)
		}
		sort.Strings(sortedPaths)
		for _, name := range sortedPaths {
			issues, err := checkBannerSVG(filepath.Join(absRepo, filepath.FromSlash(name)))
			if err != nil {
				return nil, err
			}
			for _, issue := range issues {
				errs = append(errs, fmt.Sprintf("%s: %s", name, issue))
			}
		}
	}

	collectionPath := filepath.Join(absRepo, "collection.json")
	if info, err := os.Stat(collectionPath); err == nil && info.Mode().IsRegular() {
		colRaw, err := os.ReadFile(collectionPath)
		if err != nil {
			return nil, err
		}
		var col struct {
			Components []any `json:"components"`
		}
		if err := json.Unmarshal(colRaw, &col); err != nil {
			return nil, err
		}
		count := len(col.Components)
		checkFiles := []string{readmePath}
		checkFiles = append(checkFiles, htmlFiles...)
		svgMatches, err := filepath.Glob(filepath.Join(absRepo, "assets", "*.svg"))
		if err != nil {
			return nil, err
		}
		checkFiles = append(checkFiles, svgMatches...)
		for _, file := range checkFiles {
			raw, err := os.ReadFile(file)
			if err != nil {
				return nil, err
			}
			for _, m := range catalogCountRe.FindAllStringSubmatch(string(raw), -1) {
				n, convErr := strconv.Atoi(m[1])
				if convErr != nil || n != count {
					errs = append(errs, fmt.Sprintf("%s: catalog has %d components, not %s", filepath.Base(file), count, m[1]))
				}
			}
		}
	}

	return errs, nil
}
