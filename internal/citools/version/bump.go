// Package version bumps and checks the Nectere release version across tracked manifests.
package version

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

const (
	RuntimeVersionFile  = ".runtime_version"
	BinaryVersionGoFile = "internal/activeconv/env.go"
	SidecarManifestFile = "sidecars/dag_runner/sidecar.json"
)

type ManifestSpec struct {
	RelPath         string
	HasPluginsArray bool
}

var TrackedJSONManifests = []ManifestSpec{
	{"plugin.json", false},
	{"agent-plugins/plugin.json", false},
	{".claude-plugin/marketplace.json", true},
	{"claude/.claude-plugin/plugin.json", false},
	{"claude/mcpb/manifest.json", false},
	{"codex/plugin.json", false},
	{"codex/.codex-plugin/plugin.json", false},
	{"cursor/.cursor-plugin/plugin.json", false},
}

var TrackedMarkdownGuides = []string{
	"codex/AGENTS.md",
	"opencode/AGENTS.md",
}

const (
	semverCore       = `(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)`
	semverPrerelease = `(?:0|[1-9][0-9]*|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*)`
	semverPattern    = semverCore + `(?:-` + semverPrerelease + `(?:\.` + semverPrerelease + `)*)?`
)

var (
	semverRe        = regexp.MustCompile(`^` + semverPattern + `$`)
	nectereBannerRe = regexp.MustCompile(`\bNectere v([0-9A-Za-z+-]+(?:\.[0-9A-Za-z+-]+)*)`)
	binaryVersionRe = regexp.MustCompile(`(?m)^(var BinaryVersion = ")([^"]+)(")$`)
)

// ValidateSemver validates X.Y.Z with optional pre-release (without leading 'v').
func ValidateSemver(v string) (string, error) {
	if !semverRe.MatchString(v) {
		return "", fmt.Errorf("invalid semver %q: expected X.Y.Z or X.Y.Z-prerelease without leading 'v'", v)
	}
	return v, nil
}

// orderedJSON preserves JSON object key ordering across edits so serialized output matches Python json.dumps(..., indent=2, ensure_ascii=False).
type jsonPair struct {
	Key   string
	Value any
}

type jsonObject struct {
	Fields []jsonPair
}

func (o *jsonObject) indexOf(key string) int {
	for i, f := range o.Fields {
		if f.Key == key {
			return i
		}
	}
	return -1
}

func (o *jsonObject) get(key string) (any, bool) {
	if idx := o.indexOf(key); idx >= 0 {
		return o.Fields[idx].Value, true
	}
	return nil, false
}

func (o *jsonObject) set(key string, val any) {
	if idx := o.indexOf(key); idx >= 0 {
		o.Fields[idx].Value = val
		return
	}
	o.Fields = append(o.Fields, jsonPair{Key: key, Value: val})
}

func parseOrderedJSON(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	val, err := decodeJSONValue(dec)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("unexpected trailing JSON content")
	}
	return val, nil
}

func decodeJSONValue(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return tok, nil
	}
	switch delim {
	case '{':
		obj := &jsonObject{}
		for dec.More() {
			kTok, err := dec.Token()
			if err != nil {
				return nil, err
			}
			key, ok := kTok.(string)
			if !ok {
				return nil, fmt.Errorf("expected object key, got %T", kTok)
			}
			val, err := decodeJSONValue(dec)
			if err != nil {
				return nil, err
			}
			obj.set(key, val)
		}
		endTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		if d, ok := endTok.(json.Delim); !ok || d != '}' {
			return nil, fmt.Errorf("expected '}', got %v", endTok)
		}
		return obj, nil
	case '[':
		var arr []any
		for dec.More() {
			val, err := decodeJSONValue(dec)
			if err != nil {
				return nil, err
			}
			arr = append(arr, val)
		}
		endTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		if d, ok := endTok.(json.Delim); !ok || d != ']' {
			return nil, fmt.Errorf("expected ']', got %v", endTok)
		}
		return arr, nil
	default:
		return nil, fmt.Errorf("unexpected delimiter %q", delim)
	}
}

func encodeOrderedJSON(val any, indentLevel int) (string, error) {
	var b strings.Builder
	if err := writeOrderedJSON(&b, val, indentLevel); err != nil {
		return "", err
	}
	return b.String(), nil
}

func writeOrderedJSON(b *strings.Builder, val any, indentLevel int) error {
	indent := strings.Repeat("  ", indentLevel)
	childIndent := strings.Repeat("  ", indentLevel+1)
	switch v := val.(type) {
	case *jsonObject:
		if len(v.Fields) == 0 {
			b.WriteString("{}")
			return nil
		}
		b.WriteString("{\n")
		for i, f := range v.Fields {
			if i > 0 {
				b.WriteString(",\n")
			}
			b.WriteString(childIndent)
			b.WriteString(marshalJSONString(f.Key))
			b.WriteString(": ")
			if err := writeOrderedJSON(b, f.Value, indentLevel+1); err != nil {
				return err
			}
		}
		b.WriteByte('\n')
		b.WriteString(indent)
		b.WriteByte('}')
		return nil
	case []any:
		if len(v) == 0 {
			b.WriteString("[]")
			return nil
		}
		b.WriteString("[\n")
		for i, elem := range v {
			if i > 0 {
				b.WriteString(",\n")
			}
			b.WriteString(childIndent)
			if err := writeOrderedJSON(b, elem, indentLevel+1); err != nil {
				return err
			}
		}
		b.WriteByte('\n')
		b.WriteString(indent)
		b.WriteByte(']')
		return nil
	case string:
		b.WriteString(marshalJSONString(v))
		return nil
	case json.Number:
		b.WriteString(v.String())
		return nil
	case bool:
		b.WriteString(strconv.FormatBool(v))
		return nil
	case nil:
		b.WriteString("null")
		return nil
	default:
		return fmt.Errorf("unsupported JSON value type %T", val)
	}
}

func marshalJSONString(s string) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	return strings.TrimSuffix(buf.String(), "\n")
}

func readJSONObject(path string) (*jsonObject, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	v, err := parseOrderedJSON(raw)
	if err != nil {
		return nil, err
	}
	obj, ok := v.(*jsonObject)
	if !ok {
		return nil, fmt.Errorf("%s: expected top-level JSON object", path)
	}
	return obj, nil
}

func writeJSONObjectIfChanged(path string, obj *jsonObject) (bool, error) {
	rendered, err := encodeOrderedJSON(obj, 0)
	if err != nil {
		return false, err
	}
	rendered += "\n"
	return writeTextIfChanged(path, rendered)
}

func writeTextIfChanged(path, content string) (bool, error) {
	existing, err := os.ReadFile(path)
	if err == nil && string(existing) == content {
		return false, nil
	}
	if err != nil && !os.IsNotExist(err) {
		return false, err
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		return false, err
	}
	return true, nil
}

func replaceNectereBanners(text, ver string) string {
	return nectereBannerRe.ReplaceAllString(text, "Nectere v"+ver)
}

func checkNectereBanners(label, text, expected string, requirePresent bool) []string {
	matches := nectereBannerRe.FindAllStringSubmatch(text, -1)
	if requirePresent && len(matches) == 0 {
		return []string{fmt.Sprintf("%s: missing 'Nectere v%s' banner", label, expected)}
	}
	var errs []string
	for _, m := range matches {
		if m[1] != expected {
			errs = append(errs, fmt.Sprintf("%s: banner has Nectere v%s, expected Nectere v%s", label, m[1], expected))
		}
	}
	return errs
}

func updateJSONManifest(path, ver string, hasPluginsArray, requireBanner bool) (bool, error) {
	obj, err := readJSONObject(path)
	if err != nil {
		return false, err
	}
	if _, ok := obj.get("version"); !ok {
		return false, fmt.Errorf("%s: missing 'version' field", path)
	}
	obj.set("version", ver)

	if descVal, ok := obj.get("description"); ok {
		if desc, isStr := descVal.(string); isStr {
			if requireBanner && !nectereBannerRe.MatchString(desc) {
				return false, fmt.Errorf("%s: description missing 'Nectere v...' banner", path)
			}
			if nectereBannerRe.MatchString(desc) {
				obj.set("description", replaceNectereBanners(desc, ver))
			}
		}
	}

	if hasPluginsArray {
		pluginsVal, ok := obj.get("plugins")
		plugins, isArr := pluginsVal.([]any)
		if !ok || !isArr || len(plugins) == 0 {
			return false, fmt.Errorf("%s: missing non-empty 'plugins' array", path)
		}
		for idx, item := range plugins {
			entry, isObj := item.(*jsonObject)
			if !isObj {
				return false, fmt.Errorf("%s: plugins[%d] missing 'version' field", path, idx)
			}
			if _, ok := entry.get("version"); !ok {
				return false, fmt.Errorf("%s: plugins[%d] missing 'version' field", path, idx)
			}
			entry.set("version", ver)
			if edVal, ok := entry.get("description"); ok {
				if ed, isStr := edVal.(string); isStr && nectereBannerRe.MatchString(ed) {
					entry.set("description", replaceNectereBanners(ed, ver))
				}
			}
		}
	}
	return writeJSONObjectIfChanged(path, obj)
}

func checkJSONManifest(label, path, expected string, hasPluginsArray, requireBanner bool) []string {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return []string{fmt.Sprintf("%s: missing file (%s)", label, path)}
	}
	obj, err := readJSONObject(path)
	if err != nil {
		return []string{fmt.Sprintf("%s: %v", label, err)}
	}

	var errs []string
	gotVer, _ := obj.get("version")
	if gotStr, ok := gotVer.(string); !ok || gotStr != expected {
		errs = append(errs, fmt.Sprintf("%s: version=%#v, expected %q", label, gotVer, expected))
	}

	if descVal, ok := obj.get("description"); ok {
		if desc, isStr := descVal.(string); isStr {
			errs = append(errs, checkNectereBanners(label+".description", desc, expected, requireBanner)...)
		} else if requireBanner {
			errs = append(errs, fmt.Sprintf("%s: missing string 'description' field", label))
		}
	} else if requireBanner {
		errs = append(errs, fmt.Sprintf("%s: missing string 'description' field", label))
	}

	if hasPluginsArray {
		pluginsVal, ok := obj.get("plugins")
		plugins, isArr := pluginsVal.([]any)
		if !ok || !isArr || len(plugins) == 0 {
			errs = append(errs, fmt.Sprintf("%s: missing non-empty 'plugins' array", label))
		} else {
			for idx, item := range plugins {
				entry, isObj := item.(*jsonObject)
				if !isObj {
					errs = append(errs, fmt.Sprintf("%s.plugins[%d]: expected object", label, idx))
					continue
				}
				pVer, _ := entry.get("version")
				if pStr, ok := pVer.(string); !ok || pStr != expected {
					errs = append(errs, fmt.Sprintf("%s.plugins[%d]: version=%#v, expected %q", label, idx, pVer, expected))
				}
				if pdVal, ok := entry.get("description"); ok {
					if pd, isStr := pdVal.(string); isStr {
						errs = append(errs, checkNectereBanners(fmt.Sprintf("%s.plugins[%d].description", label, idx), pd, expected, requireBanner)...)
					} else if requireBanner {
						errs = append(errs, fmt.Sprintf("%s.plugins[%d]: missing string 'description' field", label, idx))
					}
				} else if requireBanner {
					errs = append(errs, fmt.Sprintf("%s.plugins[%d]: missing string 'description' field", label, idx))
				}
			}
		}
	}
	return errs
}

func updateMarkdownGuide(path, ver string) (bool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	text := string(raw)
	if !nectereBannerRe.MatchString(text) {
		return false, fmt.Errorf("%s: missing 'Nectere v...' header banner", path)
	}
	return writeTextIfChanged(path, replaceNectereBanners(text, ver))
}

func checkMarkdownGuide(label, path, expected string) []string {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return []string{fmt.Sprintf("%s: missing file (%s)", label, path)}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return []string{fmt.Sprintf("%s: %v", label, err)}
	}
	return checkNectereBanners(label, string(raw), expected, true)
}

func updateBinaryVersionGo(path, ver string) (bool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	text := string(raw)
	matches := binaryVersionRe.FindAllStringSubmatch(text, -1)
	if len(matches) != 1 {
		return false, fmt.Errorf("%s: expected exactly 1 'var BinaryVersion = \"...\"' line, found %d", path, len(matches))
	}
	idx := binaryVersionRe.FindStringSubmatchIndex(text)
	updated := text[:idx[4]] + ver + text[idx[5]:]
	return writeTextIfChanged(path, updated)
}

func checkBinaryVersionGo(label, path, expected string) []string {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return []string{fmt.Sprintf("%s: missing file (%s)", label, path)}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return []string{fmt.Sprintf("%s: %v", label, err)}
	}
	matches := binaryVersionRe.FindAllStringSubmatch(string(raw), -1)
	if len(matches) != 1 {
		return []string{fmt.Sprintf("%s: expected exactly 1 'var BinaryVersion = \"...\"' line, found %d", label, len(matches))}
	}
	if matches[0][2] != expected {
		return []string{fmt.Sprintf("%s: BinaryVersion=%q, expected %q", label, matches[0][2], expected)}
	}
	return nil
}

func updateSidecarManifest(path, ver string) (bool, error) {
	obj, err := readJSONObject(path)
	if err != nil {
		return false, err
	}
	descVal, ok := obj.get("description")
	desc, isStr := descVal.(string)
	if !ok || !isStr {
		return false, fmt.Errorf("%s: missing string 'description' field", path)
	}
	if !nectereBannerRe.MatchString(desc) {
		return false, nil
	}
	obj.set("description", replaceNectereBanners(desc, ver))
	return writeJSONObjectIfChanged(path, obj)
}

func checkSidecarManifest(label, path, expected string) []string {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return []string{fmt.Sprintf("%s: missing file (%s)", label, path)}
	}
	obj, err := readJSONObject(path)
	if err != nil {
		return []string{fmt.Sprintf("%s: %v", label, err)}
	}
	descVal, ok := obj.get("description")
	desc, isStr := descVal.(string)
	if !ok || !isStr {
		return []string{fmt.Sprintf("%s: missing string 'description' field", label)}
	}
	return checkNectereBanners(label+".description", desc, expected, false)
}

// BumpVersion updates .runtime_version and all tracked manifests to ver.
func BumpVersion(repoRoot, ver, overlayDir string) ([]string, error) {
	if _, err := ValidateSemver(ver); err != nil {
		return nil, err
	}
	var changed []string

	if ok, err := writeTextIfChanged(filepath.Join(repoRoot, RuntimeVersionFile), ver+"\n"); err != nil {
		return nil, err
	} else if ok {
		changed = append(changed, RuntimeVersionFile)
	}

	bvPath := filepath.Join(repoRoot, filepath.FromSlash(BinaryVersionGoFile))
	if _, err := os.Stat(bvPath); err != nil {
		return nil, fmt.Errorf("tracked Go version file missing: %s", bvPath)
	}
	if ok, err := updateBinaryVersionGo(bvPath, ver); err != nil {
		return nil, err
	} else if ok {
		changed = append(changed, BinaryVersionGoFile)
	}

	scPath := filepath.Join(repoRoot, filepath.FromSlash(SidecarManifestFile))
	if _, err := os.Stat(scPath); err != nil {
		return nil, fmt.Errorf("tracked sidecar manifest missing: %s", scPath)
	}
	if ok, err := updateSidecarManifest(scPath, ver); err != nil {
		return nil, err
	} else if ok {
		changed = append(changed, SidecarManifestFile)
	}

	for _, spec := range TrackedJSONManifests {
		p := filepath.Join(repoRoot, filepath.FromSlash(spec.RelPath))
		if _, err := os.Stat(p); err != nil {
			return nil, fmt.Errorf("tracked manifest missing: %s", p)
		}
		if ok, err := updateJSONManifest(p, ver, spec.HasPluginsArray, false); err != nil {
			return nil, err
		} else if ok {
			changed = append(changed, spec.RelPath)
		}
	}

	for _, rel := range TrackedMarkdownGuides {
		p := filepath.Join(repoRoot, filepath.FromSlash(rel))
		if _, err := os.Stat(p); err != nil {
			return nil, fmt.Errorf("tracked guide missing: %s", p)
		}
		if ok, err := updateMarkdownGuide(p, ver); err != nil {
			return nil, err
		} else if ok {
			changed = append(changed, rel)
		}
	}

	if overlayDir != "" {
		overlayManifest := filepath.Join(overlayDir, "plugin.json")
		if _, err := os.Stat(overlayManifest); err != nil {
			return nil, fmt.Errorf("overlay plugin.json missing: %s", overlayManifest)
		}
		if ok, err := updateJSONManifest(overlayManifest, ver, false, false); err != nil {
			return nil, err
		} else if ok {
			changed = append(changed, overlayManifest)
		}
		overlaySidecar := filepath.Join(overlayDir, filepath.FromSlash(SidecarManifestFile))
		if info, err := os.Stat(overlaySidecar); err == nil && info.Mode().IsRegular() {
			if ok, err := updateSidecarManifest(overlaySidecar, ver); err != nil {
				return nil, err
			} else if ok {
				changed = append(changed, overlaySidecar)
			}
		}
	}
	return changed, nil
}

// CheckVersions verifies all tracked version fields match .runtime_version.
func CheckVersions(repoRoot, overlayDir string) (string, []string) {
	rvPath := filepath.Join(repoRoot, RuntimeVersionFile)
	raw, err := os.ReadFile(rvPath)
	if err != nil {
		return "", []string{fmt.Sprintf("%s: missing file (%s)", RuntimeVersionFile, rvPath)}
	}
	expected := strings.TrimSpace(string(raw))
	if _, err := ValidateSemver(expected); err != nil {
		return expected, []string{fmt.Sprintf("%s: %v", RuntimeVersionFile, err)}
	}

	var errs []string
	errs = append(errs, checkBinaryVersionGo(BinaryVersionGoFile, filepath.Join(repoRoot, filepath.FromSlash(BinaryVersionGoFile)), expected)...)
	errs = append(errs, checkSidecarManifest(SidecarManifestFile, filepath.Join(repoRoot, filepath.FromSlash(SidecarManifestFile)), expected)...)
	for _, spec := range TrackedJSONManifests {
		errs = append(errs, checkJSONManifest(spec.RelPath, filepath.Join(repoRoot, filepath.FromSlash(spec.RelPath)), expected, spec.HasPluginsArray, false)...)
	}
	for _, rel := range TrackedMarkdownGuides {
		errs = append(errs, checkMarkdownGuide(rel, filepath.Join(repoRoot, filepath.FromSlash(rel)), expected)...)
	}
	if overlayDir != "" {
		overlayManifest := filepath.Join(overlayDir, "plugin.json")
		errs = append(errs, checkJSONManifest(overlayManifest, overlayManifest, expected, false, false)...)
		overlaySidecar := filepath.Join(overlayDir, filepath.FromSlash(SidecarManifestFile))
		if info, err := os.Stat(overlaySidecar); err == nil && info.Mode().IsRegular() {
			errs = append(errs, checkSidecarManifest(overlaySidecar, overlaySidecar, expected)...)
		}
	}
	return expected, errs
}

// RunCLI runs the bump-version CLI and returns process exit code.
func RunCLI(args []string, defaultRepo string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("bump-version", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		targetVer  string
		checkOnly  bool
		overlayDir string
		repoRoot   string
	)
	fs.StringVar(&targetVer, "version", "", "Target semver X.Y.Z (with optional -prerelease, no leading 'v')")
	fs.BoolVar(&checkOnly, "check", false, "Verify all tracked version fields match .runtime_version")
	fs.StringVar(&overlayDir, "overlay-dir", "", "Optional overlay directory containing plugin.json to bump or check")
	fs.StringVar(&repoRoot, "repo", defaultRepo, "Repository root directory")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if (targetVer == "" && !checkOnly) || (targetVer != "" && checkOnly) {
		fmt.Fprintln(stderr, "bump-version: specify exactly one of --version or --check")
		return 2
	}

	absRepo, err := filepath.Abs(repoRoot)
	if err != nil {
		fmt.Fprintf(stderr, "bump-version: %v\n", err)
		return 1
	}
	absOverlay := ""
	if overlayDir != "" {
		absOverlay, err = filepath.Abs(overlayDir)
		if err != nil {
			fmt.Fprintf(stderr, "bump-version: %v\n", err)
			return 1
		}
	}

	if checkOnly {
		expected, errs := CheckVersions(absRepo, absOverlay)
		if len(errs) > 0 {
			for _, e := range errs {
				fmt.Fprintf(stderr, "version-check: %s\n", e)
			}
			return 1
		}
		checkedCount := 3 + len(TrackedJSONManifests) + len(TrackedMarkdownGuides)
		if absOverlay != "" {
			checkedCount++
		}
		fmt.Fprintf(stdout, "version-check: OK (%s across %d tracked manifests)\n", expected, checkedCount)
		return 0
	}

	if _, err := ValidateSemver(targetVer); err != nil {
		fmt.Fprintf(stderr, "bump-version: %v\n", err)
		return 2
	}
	changed, err := BumpVersion(absRepo, targetVer, absOverlay)
	if err != nil {
		fmt.Fprintf(stderr, "bump-version: %v\n", err)
		return 1
	}
	if len(changed) > 0 {
		fmt.Fprintf(stdout, "bump-version: set %s (updated: %s)\n", targetVer, strings.Join(changed, ", "))
	} else {
		fmt.Fprintf(stdout, "bump-version: already at %s\n", targetVer)
	}
	return 0
}
