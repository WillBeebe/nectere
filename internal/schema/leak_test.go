package schema_test

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

// Public OSS hygiene gate (enforced by TestNoInternalLeaks on every CI run).
//
// Every finding is rendered as
//
//	<repo-relative path>:<line>: forbidden <rule> match "<text>"
//
// (line 0 means the file path itself) using one of the rule IDs below. This
// file is the only source file excluded from the scan, because it necessarily
// spells out the patterns it forbids.
const (
	ruleGoModReplace  = "gomod_replace"           // go.mod / go.work replace directives
	rulePlaceholder   = "placeholder_model_enum"  // model_placeholder_m<digits> enum constants
	ruleSSOScheme     = "sso_scheme"              // sso:// URIs
	ruleCorpHost      = "corp_host"               // corp.google.com, user.git.corp and other corp-only hosts
	ruleInternalFS    = "internal_fs_path"        // /google/{data,bin,src}/ filesystem paths
	ruleModelCode     = "internal_model_code"     // internal M-code model identifiers
	ruleCodename      = "internal_codename"       // internal model / release-channel codenames
	ruleModelCodename = "internal_model_codename" // codename in a model context; never allowlisted
	ruleHomePath      = "hardcoded_home_path"     // absolute workstation home directories
	ruleBrand         = "internal_brand"          // legacy product brand
	ruleInternalInfra = "internal_infra"          // internal auth, RPC, workstation, and tooling names
)

// internalModelCodes lists every internal M-code model identifier (M<code>)
// that must never appear in the public tree. All codes are three digits.
var internalModelCodes = []string{
	"198", "260", "367", "369", "370", "371", "381", "385", "387", "415", "483",
	"484", "500", "503", "504", "674", "684", "685", "686", "687", "724",
}

// internalCodenames are internal model and release-channel codenames. Each one
// is matched case-insensitively as a whole word after splitting identifiers on
// punctuation, digits and camelCase humps (so FooNeonBar, X_NEON_HIGH,
// neon-high and neon_review all match while "electronic" or "OnlineOnAnswer"
// do not). The ones in internalCodenameSubstrings are not fragments of ordinary
// English words and are additionally matched as raw substrings.
var (
	internalCodenames          = []string{"hydrogen", "neon", "electron", "gluon", "fable", "teamfood"}
	internalCodenameSubstrings = []string{"hydrogen", "gluon", "teamfood"}
)

// publicVocabularyAllowlist is the complete list of places where a dictionary
// word that collides with an internal codename is legitimate public
// vocabulary: the periodic-table graph background themes (krypton, hydrogen,
// neon, titanium, argon), the Bohr-model logo artwork, the orbital
// "electron" animation helper, and the public Kokoro voice name "bm_fable".
//
// Entries are file -> word -> exact number of lines mentioning that word. The
// count is pinned on purpose: a new mention in an allowlisted file fails
// TestNoInternalLeaks until a reviewer confirms it is still theme / artwork
// vocabulary and bumps the pin, and a stale entry fails until it is removed.
// Codenames used in a model context (effort suffix, model-family prefix or
// MODEL_* enum) are reported as internal_model_codename even in these files.
var publicVocabularyAllowlist = map[string]map[string]int{
	"experiments/latent-coordination/cogito/continuum/voice/train_silence.py": {"fable": 1},

	"internal/mcp/executor.go":                           {"hydrogen": 1, "neon": 1},
	"internal/mcp/mcp_apps_test.go":                      {"hydrogen": 2},
	"internal/mcp/prefs.go":                              {"hydrogen": 6, "neon": 6},
	"internal/mcp/prefs_test.go":                         {"hydrogen": 5, "neon": 7},
	"internal/server/assets/js/00_store.js":              {"hydrogen": 3, "neon": 3},
	"internal/server/assets/js/00_store_policy.fari":     {"hydrogen": 2, "neon": 2},
	"internal/server/assets/js/01_format.js":             {"hydrogen": 4, "neon": 4},
	"internal/server/assets/js/01_format_policy.fari":    {"hydrogen": 3, "neon": 3},
	"internal/server/assets/js/04_graph.js":              {"hydrogen": 1, "neon": 1, "electron": 4},
	"internal/server/assets/js/04_graph_atlas.js":        {"hydrogen": 1, "neon": 1},
	"internal/server/assets/js/05_fari_controls.js":      {"hydrogen": 1, "neon": 1},
	"internal/server/fari_controls_test.go":              {"hydrogen": 2, "neon": 1},
	"internal/server/prefs.go":                           {"hydrogen": 1, "neon": 1},
	"internal/server/prefs_test.go":                      {"hydrogen": 4, "neon": 1},
	"internal/server/store_test.go":                      {"neon": 2},
	"internal/server/testdata/fari_reference_browser.js": {"neon": 1},
	"site/index.html":                                    {"hydrogen": 1, "neon": 1},
	"site/nectere.js":                                    {"hydrogen": 3, "neon": 3, "electron": 4, "gluon": 1},
}

// allowedWireFile / allowedWireLine and allowedHostIDFile / allowedHostIDLine
// identify the only two allowlisted occurrences of the legacy brand: the
// Connect RPC service path constant and the persisted host ID constant.
// Exactly one copy of each may exist in the whole repository.
const (
	allowedWireFile   = "internal/lsclient/client.go"
	allowedWireLine   = `productServicePrefix = "/jetski.product.v1.ConversationService/"`
	allowedHostIDFile = "internal/activeconv/meta.go"
	allowedHostIDLine = `AntigravityHostID = "jetski"`
)

// Build outputs and generated checksums that are never published as source.
var (
	hygieneSkipDirs  = map[string]bool{"bin": true, "dist": true}
	hygieneSkipFiles = map[string]bool{
		"go.sum":                         true, // module checksums (opaque base64)
		"sidecars/dag_runner/dag-runner": true, // gitignored build output
		"internal/schema/leak_test.go":   true, // this scanner
	}
)

var (
	goModReplaceRe   = regexp.MustCompile(`^replace(?:\s|\(|$)`)
	backslashSlashRe = regexp.MustCompile(`\\+/`)
	backslashDotRe   = regexp.MustCompile(`\\+\.`)
	multiBackslashRe = regexp.MustCompile(`\\+`)
	escapeReplacer   = strings.NewReplacer(
		`\u002f`, `/`, `\u002F`, `/`, `\x2f`, `/`, `\x2F`, `/`, `%2f`, `/`, `%2F`, `/`,
		`\u002e`, `.`, `\u002E`, `.`, `\x2e`, `.`, `\x2E`, `.`, `%2e`, `.`, `%2E`, `.`,
		`\u003a`, `:`, `\u003A`, `:`, `\x3a`, `:`, `\x3A`, `:`, `%3a`, `:`, `%3A`, `:`,
	)

	// The patterns below run against the lower-cased line.
	placeholderEnumRe = regexp.MustCompile(`model_placeholder_m[0-9]+`)
	internalSchemeRe  = regexp.MustCompile(`sso://`)
	corpHostRe        = regexp.MustCompile(`corp\.goog(?:le\.com)?|user\.git\.corp|googleplex\.com|\.googlers\.com`)
	internalFSPathRe  = regexp.MustCompile(`/google/(?:data|bin|src)(?:/|[^a-z0-9_.-]|$)`)
	internalBrandRe   = regexp.MustCompile(`jet[\s_-]?ski`)
	internalBladeRe   = regexp.MustCompile(`(?:^|[^a-z])(blade\s*:\s*[a-z]|blade\s+sso)`)

	internalInfraSubstrings = []string{
		"gcert", "prodcert", "uberproxy", "cloudtop", "g3doc", "buganizer",
		"developer-transform", "shared-g3-gemini-quota", "beyond-api-gateway", "decision-snap",
	}
	internalInfraWords = map[string]bool{"loas": true, "citc": true}

	codenameAlt            = strings.Join(internalCodenames, "|")
	codenameModelContextRe = regexp.MustCompile(
		`(?:^|[^a-z])((?:` + codenameAlt + `)[\s_-]*\(?(?:x?high|highest|medium|low|max|lite))(?:[^a-z]|$)` +
			`|(gemini[\s_-]*[0-9.]*[\s_-]*(?:` + codenameAlt + `))(?:[^a-z]|$)` +
			`|(model_(?:[a-z0-9]+_)*(?:` + codenameAlt + `))(?:[^a-z]|$)`)

	// absUserHomePathRe runs against the case-preserved line. Group 1 is the
	// home directory, group 2 the user name.
	absUserHomePathRe = regexp.MustCompile(`(?:^|[^a-z0-9_.])(/(?:usr/local/[^/\s"']+/home|Users|home)/([a-zA-Z0-9._-]+))`)

	internalModelCodeSet = func() map[string]bool {
		set := make(map[string]bool, len(internalModelCodes))
		for _, code := range internalModelCodes {
			set[code] = true
		}
		return set
	}()
	internalCodenameSet = func() map[string]bool {
		set := make(map[string]bool, len(internalCodenames))
		for _, name := range internalCodenames {
			set[name] = true
		}
		return set
	}()
)

// normalizeLineForHygieneScan undoes the common escapings (JSON `\/`, regex
// `\.`, \u002f / \x2f / %2F style encodings, Windows backslash separators) so
// escaped spellings cannot hide a forbidden path, host or scheme.
func normalizeLineForHygieneScan(line string) string {
	if !strings.ContainsAny(line, `\%`) {
		return line
	}
	cur := line
	for range 3 {
		next := escapeReplacer.Replace(cur)
		next = backslashSlashRe.ReplaceAllString(next, "/")
		next = backslashDotRe.ReplaceAllString(next, ".")
		if next == cur {
			break
		}
		cur = next
	}
	return multiBackslashRe.ReplaceAllString(cur, "/")
}

// identifierWords splits a line into lower-cased alphabetic words, breaking on
// every non-letter rune and on camelCase humps (fooBar -> foo, bar; HTTPServer
// -> http, server), so codenames embedded in identifiers are compared as whole
// words rather than substrings.
func identifierWords(line string) []string {
	var words []string
	runes := []rune(line)
	start := -1
	flush := func(end int) {
		if start >= 0 && end > start {
			words = append(words, strings.ToLower(string(runes[start:end])))
		}
		start = -1
	}
	for i, r := range runes {
		if !unicode.IsLetter(r) {
			flush(i)
			continue
		}
		if start < 0 {
			start = i
			continue
		}
		prev := runes[i-1]
		lowerToUpper := unicode.IsLower(prev) && unicode.IsUpper(r)
		acronymEnd := unicode.IsUpper(prev) && unicode.IsUpper(r) && i+1 < len(runes) && unicode.IsLower(runes[i+1])
		if lowerToUpper || acronymEnd {
			flush(i)
			start = i
		}
	}
	flush(len(runes))
	return words
}

// findInternalModelCodes returns every internal M-code in s, normalized to
// upper case. "M<code>" matches at the start of the line, after any
// non-alphanumeric byte, or after a lower-case letter (camelCase hump);
// "m<code>" matches only when it is not glued to a preceding letter or digit.
// A code followed by another digit is a longer number and never matches.
func findInternalModelCodes(s string) []string {
	var codes []string
	for i := 0; i+4 <= len(s); i++ {
		c := s[i]
		if (c != 'M' && c != 'm') || !internalModelCodeSet[s[i+1:i+4]] {
			continue
		}
		if i+4 < len(s) && s[i+4] >= '0' && s[i+4] <= '9' {
			continue
		}
		if i > 0 {
			p := s[i-1]
			isDigit, isUpper, isLower := p >= '0' && p <= '9', p >= 'A' && p <= 'Z', p >= 'a' && p <= 'z'
			if isDigit || isUpper || (isLower && c == 'm') {
				continue
			}
		}
		codes = append(codes, "M"+s[i+1:i+4])
	}
	return codes
}

// bareCodenames returns the sorted internal codenames mentioned on a line.
func bareCodenames(lower, cased string) []string {
	hits := make(map[string]bool)
	for _, name := range internalCodenameSubstrings {
		if strings.Contains(lower, name) {
			hits[name] = true
		}
	}
	for _, name := range internalCodenames {
		if !strings.Contains(lower, name) {
			continue
		}
		for _, word := range identifierWords(cased) {
			if internalCodenameSet[word] {
				hits[word] = true
			}
		}
		break
	}
	return slices.Sorted(maps.Keys(hits))
}

func isAllowedWireLine(rel, rawLine string) bool {
	line := strings.Join(strings.Fields(rawLine), " ")
	switch rel {
	case allowedWireFile:
		return line == allowedWireLine
	case allowedHostIDFile:
		return line == allowedHostIDLine
	}
	return false
}

// isAllowedExampleHomePath exempts only the documented placeholder home
// directories, and only in Go test fixtures. It is evaluated per match, so a
// placeholder path never exempts a real path on the same line.
func isAllowedExampleHomePath(rel, homeDir string) bool {
	return strings.HasSuffix(rel, "_test.go") && (homeDir == "/home/user" || homeDir == "/Users/example")
}

func isGoModuleFile(rel string) bool {
	base := path.Base(rel)
	return base == "go.mod" || base == "go.work"
}

type hygieneResult struct {
	findings  []string
	vocabHits map[string]int // allowlisted public-vocabulary word -> number of matching lines
	wireLines int            // allowlisted Connect RPC wire-constant and persisted host-ID lines
}

func scanLineForPublicHygiene(rel string, lineNum int, rawLine string, isContent bool, res *hygieneResult) {
	candidates := [2]string{rawLine}
	n := 1
	if norm := normalizeLineForHygieneScan(rawLine); norm != rawLine {
		candidates[1] = norm
		n = 2
	}
	var seen map[string]bool
	record := func(rule, match string) {
		key := rule + "\x00" + match
		if seen[key] {
			return
		}
		if seen == nil {
			seen = make(map[string]bool)
		}
		seen[key] = true
		res.findings = append(res.findings, fmt.Sprintf("%s:%d: forbidden %s match %q", rel, lineNum, rule, match))
	}

	// Allowlists apply to file content only, never to file paths.
	var allowedVocab map[string]int
	wireOK := false
	if isContent {
		allowedVocab = publicVocabularyAllowlist[rel]
		if res.wireLines == 0 && isAllowedWireLine(rel, rawLine) {
			wireOK = true
			res.wireLines++
		}
	}

	var lineVocab map[string]bool
	for _, cand := range candidates[:n] {
		lower := strings.ToLower(cand)

		if strings.Contains(lower, "model_placeholder_m") {
			for _, m := range placeholderEnumRe.FindAllString(lower, -1) {
				record(rulePlaceholder, m)
			}
		}
		if strings.Contains(lower, "sso:") {
			if m := internalSchemeRe.FindString(lower); m != "" {
				record(ruleSSOScheme, m)
			}
		}
		if strings.Contains(lower, "corp") || strings.Contains(lower, "googl") {
			for _, m := range corpHostRe.FindAllString(lower, -1) {
				record(ruleCorpHost, m)
			}
		}
		if strings.Contains(lower, "/google/") {
			for _, m := range internalFSPathRe.FindAllString(lower, -1) {
				record(ruleInternalFS, strings.TrimRight(m, " \t\r\"'`),;:"))
			}
		}
		for _, code := range findInternalModelCodes(cand) {
			record(ruleModelCode, code)
		}

		modelContext := make(map[string]bool)
		// Every alternative contains a literal codename. Avoid running the
		// context regexp across large numeric evidence without one.
		if slices.ContainsFunc(internalCodenames, func(name string) bool { return strings.Contains(lower, name) }) {
			for _, m := range codenameModelContextRe.FindAllStringSubmatch(lower, -1) {
				text := m[1] + m[2] + m[3] // exactly one alternative captured
				record(ruleModelCodename, text)
				for _, name := range internalCodenames {
					if strings.Contains(text, name) {
						modelContext[name] = true
					}
				}
			}
		}
		for _, name := range bareCodenames(lower, cand) {
			if modelContext[name] {
				continue
			}
			if _, ok := allowedVocab[name]; ok {
				if lineVocab == nil {
					lineVocab = make(map[string]bool)
				}
				lineVocab[name] = true
				continue
			}
			record(ruleCodename, name)
		}

		if strings.Contains(cand, "/Users/") || strings.Contains(cand, "/home/") {
			for _, m := range absUserHomePathRe.FindAllStringSubmatch(cand, -1) {
				if !isAllowedExampleHomePath(rel, m[1]) {
					record(ruleHomePath, m[1])
				}
			}
		}
		if !wireOK {
			if m := internalBrandRe.FindString(lower); m != "" {
				record(ruleBrand, m)
			}
		}
		for _, tok := range internalInfraSubstrings {
			if strings.Contains(lower, tok) {
				record(ruleInternalInfra, tok)
			}
		}
		if strings.Contains(lower, "loas") || strings.Contains(lower, "citc") {
			for _, word := range identifierWords(cand) {
				if internalInfraWords[word] {
					record(ruleInternalInfra, word)
				}
			}
		}
		if strings.Contains(lower, "blade") {
			for _, m := range internalBladeRe.FindAllStringSubmatch(lower, -1) {
				record(ruleInternalInfra, m[1])
			}
		}
	}
	for name := range lineVocab {
		res.vocabHits[name]++
	}

	if isContent && isGoModuleFile(rel) {
		trimmed := strings.TrimSpace(rawLine)
		if !strings.HasPrefix(trimmed, "//") && goModReplaceRe.MatchString(trimmed) {
			record(ruleGoModReplace, trimmed)
		}
	}
}

// scanFileForPublicHygiene scans one file's content.
func scanFileForPublicHygiene(rel, content string) hygieneResult {
	res := hygieneResult{vocabHits: make(map[string]int)}
	for idx, rawLine := range strings.Split(content, "\n") {
		scanLineForPublicHygiene(rel, idx+1, rawLine, true, &res)
	}
	return res
}

// scanContentForPublicHygiene returns only the findings for one file's content.
func scanContentForPublicHygiene(rel, content string) []string {
	return scanFileForPublicHygiene(rel, content).findings
}

// scanPathForPublicHygiene applies every rule to the file path itself (reported
// as line 0); no allowlist applies to paths.
func scanPathForPublicHygiene(rel string) []string {
	res := hygieneResult{vocabHits: make(map[string]int)}
	scanLineForPublicHygiene(rel, 0, rel, false, &res)
	return res.findings
}

// Compressed bytes can coincidentally spell forbidden words and mask real
// text. Scan gzip text and all member metadata. Reject damaged or oversized
// files instead of accepting an incomplete scan.
func hygieneContent(rel string, raw []byte) (string, error) {
	if !strings.HasSuffix(strings.ToLower(rel), ".gz") && !bytes.HasPrefix(raw, []byte{0x1f, 0x8b, 0x08}) {
		return string(raw), nil
	}
	const limit = 64 << 20
	in := bytes.NewReader(raw)
	var body, headers strings.Builder
	for {
		z, err := gzip.NewReader(in)
		if err != nil {
			return "", err
		}
		z.Multistream(false)
		fmt.Fprintf(&headers, "\n%s\n%s\n%s", z.Name, z.Comment, z.Extra)
		budget := int64(limit - headers.Len() - body.Len())
		if budget < 0 {
			z.Close()
			return "", fmt.Errorf("expanded %s exceeds %d bytes", rel, limit)
		}
		n, err := io.Copy(&body, io.LimitReader(z, budget+1))
		closeErr := z.Close()
		if err != nil {
			return "", err
		}
		if closeErr != nil {
			return "", closeErr
		}
		if n > budget {
			return "", fmt.Errorf("expanded %s exceeds %d bytes", rel, limit)
		}
		if in.Len() == 0 {
			break
		}
	}
	// Numeric binary traces are opaque byte streams. Keep the original
	// on-disk binary scan as well as the decoded header checks for them.
	if !utf8.ValidString(body.String()) || strings.IndexByte(body.String(), 0) >= 0 {
		return string(raw) + headers.String(), nil
	}
	body.WriteString(headers.String())
	return body.String(), nil
}

func TestHygieneGzip(t *testing.T) {
	var b bytes.Buffer
	for _, text := range []string{"project", " M503"} {
		z := gzip.NewWriter(&b)
		z.Name = "source"
		z.Comment = "M367"
		z.Extra = []byte("M198")
		if _, err := io.WriteString(z, text); err != nil {
			t.Fatal(err)
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, file := range []string{"results.json.gz", "archive.bin"} {
		content, err := hygieneContent(file, b.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		hits := strings.Join(scanContentForPublicHygiene(file, content), "\n")
		for _, want := range []string{"M503", "M367", "M198"} {
			if !strings.Contains(hits, want) {
				t.Fatalf("missing %q in %v", want, hits)
			}
		}
	}
	var binary bytes.Buffer
	z := gzip.NewWriter(&binary)
	z.Comment = "binary metadata"
	if _, err := z.Write([]byte{0, 1, 2, 255}); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := hygieneContent("trace.bin.gz", binary.Bytes())
	if err != nil || !strings.HasPrefix(got, binary.String()) || !strings.Contains(got[len(binary.String()):], "binary metadata") {
		t.Fatalf("binary scan lost data: %v", err)
	}
	if _, err := hygieneContent("broken.gz", b.Bytes()[:b.Len()-1]); err == nil {
		t.Fatal("accepted truncated stream")
	}
}

// TestNoInternalLeaks is the permanent public-repository hygiene gate. It walks
// every file under the module root (tracked or not, text or binary, including
// file paths and symlink targets) and fails on: go.mod replace directives,
// placeholder model enum constants, sso:// URIs, corp-only hosts, /google/
// internal filesystem paths, internal M-code model identifiers, internal model
// and release-channel codenames, hardcoded workstation home paths, and the
// legacy product brand outside the two allowlisted wire/host-ID constants.
func TestNoInternalLeaks(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	if raw, err := os.ReadFile(filepath.Join(root, "go.mod")); err != nil || !strings.HasPrefix(string(raw), "module github.com/WillBeebe/nectere/v2\n") {
		t.Fatalf("hygiene scan root %s is not the nectere module root (go.mod read err: %v)", root, err)
	}

	scannedFiles, findings, wireLines := 0, 0, 0
	vocabHits := make(map[string]map[string]int)
	report := func(list []string) {
		for _, finding := range list {
			findings++
			t.Error(finding)
		}
	}
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relPath, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		rel := filepath.ToSlash(relPath)
		// .git is a directory in a clone and a gitdir pointer file in a worktree.
		if d.Name() == ".git" {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			if hygieneSkipDirs[rel] {
				return filepath.SkipDir
			}
			return nil
		}
		if hygieneSkipFiles[rel] {
			return nil
		}
		var content string
		switch {
		case d.Type()&fs.ModeSymlink != 0:
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			content = target // never follow links out of the tree; scan the target path itself
		case d.Type().IsRegular():
			raw, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			content, err = hygieneContent(rel, raw)
			if err != nil {
				return fmt.Errorf("reading %s: %w", rel, err)
			}
		default:
			return nil
		}
		scannedFiles++
		report(scanPathForPublicHygiene(rel))
		res := scanFileForPublicHygiene(rel, content)
		report(res.findings)
		wireLines += res.wireLines
		if len(res.vocabHits) > 0 {
			vocabHits[rel] = res.vocabHits
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk repo root %s: %v", root, err)
	}

	// The public-vocabulary allowlist is pinned: it must describe the tree exactly.
	for _, rel := range slices.Sorted(maps.Keys(publicVocabularyAllowlist)) {
		pins := publicVocabularyAllowlist[rel]
		for _, word := range slices.Sorted(maps.Keys(pins)) {
			if got, want := vocabHits[rel][word], pins[word]; got != want {
				findings++
				t.Errorf("%s: public-vocabulary allowlist drift for %q: %d matching line(s), allowlist pins %d; confirm every mention is still graph-theme / artwork vocabulary and update publicVocabularyAllowlist, or scrub the new mention", rel, word, got, want)
			}
		}
	}
	if wireLines != 2 {
		findings++
		t.Errorf("expected exactly 2 allowlisted legacy-brand wire/host-ID lines (%s and %s), found %d; update or remove the allowlist entry", allowedWireFile, allowedHostIDFile, wireLines)
	}
	if scannedFiles < 100 {
		t.Fatalf("expected to scan >=100 files, scanned %d", scannedFiles)
	}
	t.Logf("public hygiene scan: %d files scanned under %s, %d finding(s)", scannedFiles, filepath.Base(root), findings)
}

func hasHygieneRule(findings []string, rule string) bool {
	for _, finding := range findings {
		if strings.Contains(finding, "forbidden "+rule+" match") {
			return true
		}
	}
	return false
}

func TestPublicHygieneScannerAllowlist(t *testing.T) {
	mustCatch := []struct {
		rel  string
		line string
		rule string
	}{
		// Placeholder model enums.
		{"internal/foo.go", `m := "model_placeholder_m999"`, rulePlaceholder},
		{"internal/foo.go", `m := "MODEL_PLACEHOLDER_M7"`, rulePlaceholder},
		// sso:// URIs, plain and escaped.
		{"docs/guide.md", `url := "sso://internal-host/repo"`, ruleSSOScheme},
		{"docs/guide.md", `{"url":"sso:\/\/internal-host\/repo"}`, ruleSSOScheme},
		{"docs/guide.md", `git clone SSO://team/repo`, ruleSSOScheme},
		{"docs/guide.md", `https://example.com/?next=sso%3A%2F%2Fteam%2Frepo`, ruleSSOScheme},
		// Corp-only hosts.
		{"docs/guide.md", `see https://wiki.corp.google.com/page`, ruleCorpHost},
		{"docs/guide.md", `host = "CORP.GOOGLE.COM"`, ruleCorpHost},
		{"internal/foo.go", `re := regexp.MustCompile("corp\\.google\\.com")`, ruleCorpHost},
		{"docs/guide.md", `git clone https://user.git.corp.google.com/x`, ruleCorpHost},
		{"docs/guide.md", `remote = user.git.corp`, ruleCorpHost},
		{"docs/guide.md", `dashboard.corp.goog/x`, ruleCorpHost},
		{"docs/guide.md", `ssh host-1.c.googlers.com`, ruleCorpHost},
		// Internal filesystem paths.
		{"docs/guide.md", `cat /google/data/ro/projects/x`, ruleInternalFS},
		{"docs/guide.md", `run /google/bin/releases/tool`, ruleInternalFS},
		{"docs/guide.md", `cd /google/src/cloud/someone/ws`, ruleInternalFS},
		{"docs/guide.md", `{"dir":"\/google\/src\/files\/head"}`, ruleInternalFS},
		{"docs/guide.md", `root = "/google/src"`, ruleInternalFS},
		// Internal M-codes (the full list is covered by TestPublicHygieneScannerModelCodes).
		{"docs/guide.md", "pin workers to `M674`", ruleModelCode},
		{"internal/foo.go", `enum := testModelEnum("m483")`, ruleModelCode},
		// Codenames in a model context.
		{"pipelines/x.yaml", `    model: Gemini 4 Hydrogen (High)`, ruleModelCodename},
		{"docs/guide.md", "route `standard` shards to `neon-xhigh`", ruleModelCodename},
		{"internal/foo.go", `const e = "MODEL_GEMINI_4_NEON_HIGH"`, ruleModelCodename},
		{"docs/guide.md", `Electron Low is the cheapest rung`, ruleModelCodename},
		{"docs/guide.md", `use gemini-gluon for recon`, ruleModelCodename},
		{"internal/mcp/prefs.go", `// default worker model: neon-high`, ruleModelCodename},
		{"internal/mcp/prefs.go", `label := "Gemini 4 Hydrogen"`, ruleModelCodename},
		// Bare codenames as whole words, in any casing or identifier style.
		{"docs/guide.md", `hydrogen`, ruleCodename},
		{"docs/guide.md", `the neon pool is exhausted`, ruleCodename},
		{"assets/logo.svg", `<!-- Neon-10 -->`, ruleCodename},
		{"internal/server/assets/logo.svg", `  <!-- Centered 3D Bohr Orbital System (Neon-10: 2 inner verifiers + 8 outer workers) -->`, ruleCodename},
		{"pipelines/x.yaml", `  - id: hydrogen_continue`, ruleCodename},
		{"internal/foo_test.go", `for _, id := range []string{"neon_review", "opus_review"} {`, ruleCodename},
		{"internal/foo.go", `GraphBgThemeNeon = "neon"`, ruleCodename},
		{"internal/foo.go", `const tier = "electron"`, ruleCodename},
		{"internal/foo.go", `var GluonBudget = 3`, ruleCodename},
		{"internal/foo.go", `var gluonbudget = 3`, ruleCodename},
		{"internal/foo.go", `// FABLE rollout`, ruleCodename},
		{"docs/guide.md", `enable the teamfood channel`, ruleCodename},
		{"docs/guide.md", `Teamfooders only`, ruleCodename},
		{"internal/mcp/prefs.go", `// electron fallback`, ruleCodename},
		{"internal/mcp/prefs.go", `// fable theme`, ruleCodename},
		// Hardcoded home paths.
		{"docs/guide.md", `path := "/Users/alice/repos/nectere"`, ruleHomePath},
		{"docs/guide.md", `path := "\/home\/alice\/repos\/nectere"`, ruleHomePath},
		{"docs/guide.md", `path := "/usr/local/google/home/alice/x"`, ruleHomePath},
		{"docs/guide.md", `my checkout lives in /home/alice`, ruleHomePath},
		{"docs/guide.md", `dir := "/home/user/project"`, ruleHomePath},
		{"internal/foo_test.go", `dir := "/home/alice/project"`, ruleHomePath},
		{"internal/foo_test.go", "\"/home/user/secret\", `C:\\Users\\alice\\file.db`", ruleHomePath},
		// Legacy brand outside the two allowlisted wire/host-ID constants.
		{"internal/lsclient/client.go", `const other = "/jetski.product.v1.ConversationService/"`, ruleBrand},
		{"internal/lsclient/other.go", `productServicePrefix = "/jetski.product.v1.ConversationService/"`, ruleBrand},
		{"internal/activeconv/other.go", `AntigravityHostID = "jetski"`, ruleBrand},
		{"internal/activeconv/meta.go", `DisplayName = "jetski"`, ruleBrand},
		{"README.md", `Built for JetSki.`, ruleBrand},
		{"README.md", `the jet-ski plugin`, ruleBrand},
		// Internal auth, RPC, workstation, and tooling names.
		{"internal/server/assets/js/03_ui.js", `Refresh credentials if gcert expired.`, ruleInternalInfra},
		{"internal/foo.go", `reason := "gcert_expired"`, ruleInternalInfra},
		{"internal/foo.go", `err := "LOAS2 handshake failed"`, ruleInternalInfra},
		{"internal/foo.go", `path := "/run/loas/creds"`, ruleInternalInfra},
		{"docs/guide.md", `run prodcertstatus or check uberproxy`, ruleInternalInfra},
		{"internal/foo.go", `target := "blade:sso"`, ruleInternalInfra},
		{"internal/foo.go", `msg := "blade sso expired"`, ruleInternalInfra},
		{"internal/foo.go", `target := "blade:other-service"`, ruleInternalInfra},
		{"internal/foo.go", `label := "cloudtop-64c"`, ruleInternalInfra},
		{"docs/guide.md", `see g3doc, citc workspace, or buganizer`, ruleInternalInfra},
		{"internal/foo.go", `url := "blade%3Asso"`, ruleInternalInfra},
		{"internal/foo.go", `bucket := "developer-transform/shared-g3-gemini-quota"`, ruleInternalInfra},
		{"internal/foo.go", `host := "beyond-api-gateway"`, ruleInternalInfra},
		{"internal/foo.go", `svc := "decision-snap.service"`, ruleInternalInfra},
		// go.mod / go.work replace directives.
		{"go.mod", `replace github.com/WillBeebe/nexum/v2 => ../nexum`, ruleGoModReplace},
		{"go.mod", `replace (`, ruleGoModReplace},
		{"tools/go.mod", `replace example.com/x => ../x`, ruleGoModReplace},
		{"go.work", `replace example.com/x => ../x`, ruleGoModReplace},
	}
	for _, tc := range mustCatch {
		if got := scanContentForPublicHygiene(tc.rel, tc.line); !hasHygieneRule(got, tc.rule) {
			t.Errorf("expected %s finding for %s line %q, got %v", tc.rule, tc.rel, tc.line, got)
		}
	}

	mustAllow := []struct {
		rel  string
		line string
	}{
		{"go.mod", `module github.com/WillBeebe/nectere/v2`},
		{"go.mod", `// replace comment is ignored`},
		{"docs/guide.md", `replace the binary and restart`},
		{"internal/lsclient/client.go", "\tproductServicePrefix = \"/jetski.product.v1.ConversationService/\""},
		{"internal/activeconv/meta.go", `AntigravityHostID = "jetski"`},
		{"internal/foo_test.go", `dir := "/home/user/project"`},
		{"internal/foo_test.go", `dir := "/Users/example/project"`},
		{"docs/guide.md", `cp -r testdata/home/alice/ out/ && ls ~/.gemini/antigravity`},
		{"docs/guide.md", `/home/$USER/x, /Users/<you>/y and $HOME/z are placeholders`},
		{"docs/guide.md", `https://cloud.google.com/docs and https://github.com/google/uuid`},
		{"README.md", `Apache-2.0 open-source plugin for Antigravity by WillBeebe.`},
		// Ordinary words that merely contain a codename or infra fragment.
		{"internal/foo.go", `const explicitConv, explicitCount = "a", 1`},
		{"LICENSE", `      means any form of electronic, verbal, or written communication sent`},
		{"docs/guide.md", `an affable narrator told ineffable fables about neonatal electronics`},
		{"internal/foo_test.go", `t.Run("EnvEnabledAutoBindsRoutesBulkAndKeepsPrimaryOnlineOnAnswer", func(t *testing.T) {`},
		{"internal/foo_test.go", `t.Run("SendTransferFallsBackToPrimaryLaneOnBulkDialError", func(t *testing.T) {`},
		// Pinned public vocabulary in its allowlisted files.
		{"internal/mcp/prefs.go", `	GraphBgThemeNeon = "neon"`},
		{"internal/mcp/prefs.go", `	// GraphBgThemeHydrogen renders the living ASCII graph background in Hydrogen Balmer rose-crimson plasma.`},
		{"internal/server/assets/js/04_graph.js", `  function drawGyroElectron(ctx, x, y, r, col, core, coreHex, alpha, glowMul) {`},
		// Numbers that are not internal M-codes.
		{"docs/guide.md", `M100 M1984 M6740 M50 ARM500 arm674 rem500 0x1M5000`},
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

func TestPublicHygieneScannerModelCodes(t *testing.T) {
	if len(internalModelCodes) != 21 {
		t.Fatalf("expected 21 internal M-codes, got %d", len(internalModelCodes))
	}
	for _, code := range internalModelCodes {
		for _, line := range []string{
			"M" + code,
			"m" + code,
			"route to M" + code + ".",
			"(m" + code + ")",
			"`M" + code + "`/`M" + code + "`",
			"MODEL_PLACEHOLDER_M" + code + "_HIGH",
			"testModelEnum(\"M" + code + "\")",
			"placeholderM" + code + "Budget",
			"M" + code + "-M" + code,
		} {
			if got := scanContentForPublicHygiene("docs/guide.md", line); !hasHygieneRule(got, ruleModelCode) {
				t.Errorf("expected %s finding for line %q, got %v", ruleModelCode, line, got)
			}
		}
		for _, line := range []string{
			"M" + code + "0",
			"ARM" + code,
			"arm" + code,
			"0" + "M" + code,
			code,
		} {
			if got := scanContentForPublicHygiene("docs/guide.md", line); hasHygieneRule(got, ruleModelCode) {
				t.Errorf("unexpected %s finding for line %q: %v", ruleModelCode, line, got)
			}
		}
	}
	// Adjacent codes sharing a separator are all reported.
	got := scanContentForPublicHygiene("docs/guide.md", "M483/M484/M674")
	if len(got) != 3 {
		t.Errorf("expected 3 findings for adjacent codes, got %v", got)
	}
}

func TestPublicHygieneScannerWireConstantIsSingleUse(t *testing.T) {
	for _, tc := range []struct{ file, line string }{
		{allowedWireFile, "\t" + allowedWireLine},
		{allowedHostIDFile, "\t" + allowedHostIDLine},
	} {
		if got := scanContentForPublicHygiene(tc.file, tc.line); len(got) != 0 {
			t.Fatalf("allowlisted constant in %s must pass once, got %v", tc.file, got)
		}
		res := scanFileForPublicHygiene(tc.file, tc.line+"\n"+tc.line+"\n")
		if res.wireLines != 1 || len(res.findings) != 1 || !hasHygieneRule(res.findings, ruleBrand) {
			t.Fatalf("second copy of constant in %s must be flagged: wireLines=%d findings=%v", tc.file, res.wireLines, res.findings)
		}
		if got := scanContentForPublicHygiene(tc.file, tc.line+" // legacy brand"); !hasHygieneRule(got, ruleBrand) {
			t.Fatalf("decorated constant line in %s must be flagged, got %v", tc.file, got)
		}
	}
}

func TestPublicHygieneScannerPathsAndVocabularyPins(t *testing.T) {
	for _, rel := range []string{
		"internal/jetski/adapter.go",
		"docs/hydrogen-notes.md",
		"internal/swarm/neon_router.go",
		"docs/M674.md",
		"testdata/teamfood.json",
	} {
		if got := scanPathForPublicHygiene(rel); len(got) == 0 {
			t.Errorf("expected hygiene match for file path %q, got none", rel)
		}
	}
	for _, rel := range []string{
		"internal/schema/schema.go",
		"internal/server/assets/js/04_graph.js",
		"internal/lsclient/client.go",
		"internal/comlinkbridge/auto_routing_test.go",
	} {
		if got := scanPathForPublicHygiene(rel); len(got) != 0 {
			t.Errorf("unexpected hygiene match for file path %q: %v", rel, got)
		}
	}

	// Allowlisted vocabulary is counted per line, never reported.
	res := scanFileForPublicHygiene("internal/mcp/prefs.go", "GraphBgThemeHydrogen = \"hydrogen\"\nGraphBgThemeNeon = \"neon\"\n// neon and hydrogen\n")
	if len(res.findings) != 0 || res.vocabHits["hydrogen"] != 2 || res.vocabHits["neon"] != 2 {
		t.Errorf("unexpected vocabulary accounting: findings=%v hits=%v", res.findings, res.vocabHits)
	}
	// The same words in a file without an allowlist entry are findings.
	res = scanFileForPublicHygiene("internal/mcp/other.go", "GraphBgThemeHydrogen = \"hydrogen\"\n")
	if len(res.findings) != 1 || len(res.vocabHits) != 0 {
		t.Errorf("non-allowlisted file must report codename: findings=%v hits=%v", res.findings, res.vocabHits)
	}
	for rel, pins := range publicVocabularyAllowlist {
		for word, lines := range pins {
			if !internalCodenameSet[word] || lines <= 0 {
				t.Errorf("publicVocabularyAllowlist[%q][%q]=%d must pin a positive line count for a known codename", rel, word, lines)
			}
		}
	}
}

func TestPublicHygieneIdentifierWords(t *testing.T) {
	for line, want := range map[string][]string{
		"GraphBgThemeNeon":            {"graph", "bg", "theme", "neon"},
		"MODEL_GEMINI_4_NEON_HIGH":    {"model", "gemini", "neon", "high"},
		"KeepsPrimaryOnlineOnAnswer":  {"keeps", "primary", "online", "on", "answer"},
		"HTTPServer neon10 fable's":   {"http", "server", "neon", "fable", "s"},
		"hydrogen_review, electronic": {"hydrogen", "review", "electronic"},
	} {
		if got := identifierWords(line); !slices.Equal(got, want) {
			t.Errorf("identifierWords(%q) = %v, want %v", line, got, want)
		}
	}
}
