package depcheck

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

var (
	moduleLineRe = regexp.MustCompile(`^module\s+(\S+)`)
	goLineRe     = regexp.MustCompile(`^go\s+(\S+)`)
)

// GoModReplacement represents a single `replace` directive in go.mod.
type GoModReplacement struct {
	OldPath string `json:"old_path"`
	OldVer  string `json:"old_ver,omitempty"`
	NewPath string `json:"new_path"`
	NewVer  string `json:"new_ver,omitempty"`
}

// GoModData captures parsed fields from a go.mod file.
type GoModData struct {
	Module           string             `json:"module"`
	GoVersion        string             `json:"go_version,omitempty"`
	DirectRequires   map[string]string  `json:"direct_requires"`
	IndirectRequires map[string]string  `json:"indirect_requires"`
	AllRequires      map[string]string  `json:"all_requires"`
	Replacements     []GoModReplacement `json:"replacements"`
}

// ModuleEntry represents one resolved module line from `go list -m all`.
type ModuleEntry struct {
	Path               string `json:"path"`
	Version            string `json:"version,omitempty"`
	Main               bool   `json:"main,omitempty"`
	Indirect           bool   `json:"indirect,omitempty"`
	ReplacementPath    string `json:"replacement_path,omitempty"`
	ReplacementVersion string `json:"replacement_version,omitempty"`
}

// ModuleChange describes a version or replacement change between two module graphs.
type ModuleChange struct {
	Module string       `json:"module"`
	Before *ModuleEntry `json:"before,omitempty"`
	After  *ModuleEntry `json:"after,omitempty"`
}

// ModuleGraphDiff summarizes differences between base and head module graphs.
type ModuleGraphDiff struct {
	Added            []ModuleEntry  `json:"added"`
	Removed          []ModuleEntry  `json:"removed"`
	Changed          []ModuleChange `json:"changed"`
	UnchangedCount   int            `json:"unchanged_count"`
	DirectChanges    []ModuleChange `json:"direct_changes,omitempty"`
	ReplacementCount int            `json:"replacement_count"`
}

// ParseGoMod parses a go.mod file into module identity, go version, require maps,
// and replace directives.
func ParseGoMod(content string) GoModData {
	data := GoModData{
		DirectRequires:   make(map[string]string),
		IndirectRequires: make(map[string]string),
		AllRequires:      make(map[string]string),
	}
	lines := strings.Split(content, "\n")
	block := ""
	for _, rawLine := range lines {
		line := strings.TrimSpace(rawLine)
		comment := ""
		if idx := strings.Index(line, "//"); idx >= 0 {
			comment = strings.TrimSpace(line[idx+2:])
			line = strings.TrimSpace(line[:idx])
		}
		if line == "" {
			continue
		}
		if line == ")" {
			block = ""
			continue
		}
		if strings.HasPrefix(line, "require (") || line == "require(" {
			block = "require"
			continue
		}
		if strings.HasPrefix(line, "replace (") || line == "replace(" {
			block = "replace"
			continue
		}
		if block == "" {
			if m := moduleLineRe.FindStringSubmatch(line); m != nil {
				data.Module = m[1]
				continue
			}
			if m := goLineRe.FindStringSubmatch(line); m != nil {
				data.GoVersion = m[1]
				continue
			}
			if strings.HasPrefix(line, "require ") {
				parseRequireFields(strings.TrimSpace(strings.TrimPrefix(line, "require ")), comment, &data)
				continue
			}
			if strings.HasPrefix(line, "replace ") {
				if rep, ok := parseReplaceLine(strings.TrimSpace(strings.TrimPrefix(line, "replace "))); ok {
					data.Replacements = append(data.Replacements, rep)
				}
				continue
			}
			continue
		}
		switch block {
		case "require":
			parseRequireFields(line, comment, &data)
		case "replace":
			if rep, ok := parseReplaceLine(line); ok {
				data.Replacements = append(data.Replacements, rep)
			}
		}
	}
	return data
}

func parseRequireFields(line, comment string, out *GoModData) {
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return
	}
	modPath := unquoteGoModToken(fields[0])
	ver := unquoteGoModToken(fields[1])
	out.AllRequires[modPath] = ver
	if strings.Contains(strings.ToLower(comment), "indirect") {
		out.IndirectRequires[modPath] = ver
	} else {
		out.DirectRequires[modPath] = ver
	}
}

func parseReplaceLine(line string) (GoModReplacement, bool) {
	parts := strings.SplitN(line, "=>", 2)
	if len(parts) != 2 {
		return GoModReplacement{}, false
	}
	left := strings.Fields(strings.TrimSpace(parts[0]))
	right := strings.Fields(strings.TrimSpace(parts[1]))
	if len(left) == 0 || len(right) == 0 {
		return GoModReplacement{}, false
	}
	rep := GoModReplacement{
		OldPath: unquoteGoModToken(left[0]),
		NewPath: unquoteGoModToken(right[0]),
	}
	if len(left) > 1 {
		rep.OldVer = unquoteGoModToken(left[1])
	}
	if len(right) > 1 {
		rep.NewVer = unquoteGoModToken(right[1])
	}
	return rep, true
}

func unquoteGoModToken(s string) string {
	return strings.Trim(s, `"`+"`")
}

// ParseGoListMAll parses the textual output of `go list -mod=readonly -m all`.
// Non-main modules are returned keyed by module path; replacements (`=>`) are preserved.
func ParseGoListMAll(output string, mainModule string) (map[string]ModuleEntry, error) {
	entries := make(map[string]ModuleEntry)
	for _, rawLine := range strings.Split(output, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		var repPath, repVer string
		mainPart := line
		if idx := strings.Index(line, "=>"); idx >= 0 {
			mainPart = strings.TrimSpace(line[:idx])
			repFields := strings.Fields(strings.TrimSpace(line[idx+2:]))
			if len(repFields) >= 1 {
				repPath = repFields[0]
			}
			if len(repFields) >= 2 {
				repVer = repFields[1]
			}
		}
		fields := strings.Fields(mainPart)
		if len(fields) == 0 {
			continue
		}
		modPath := fields[0]
		if len(fields) == 1 && (modPath == mainModule || repPath == "") {
			// Skip the unversioned main module line.
			continue
		}
		ver := ""
		if len(fields) >= 2 {
			ver = fields[1]
		}
		entries[modPath] = ModuleEntry{
			Path:               modPath,
			Version:            ver,
			ReplacementPath:    repPath,
			ReplacementVersion: repVer,
		}
	}
	return entries, nil
}

// DiffModuleMaps computes added, removed, and changed modules between base and head.
func DiffModuleMaps(base, head map[string]ModuleEntry) ModuleGraphDiff {
	diff := ModuleGraphDiff{}
	seen := make(map[string]struct{}, len(base)+len(head))
	for k := range base {
		seen[k] = struct{}{}
	}
	for k := range head {
		seen[k] = struct{}{}
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		b, hasB := base[k]
		h, hasH := head[k]
		if hasH && (h.ReplacementPath != "" || h.ReplacementVersion != "") {
			diff.ReplacementCount++
		}
		switch {
		case !hasB && hasH:
			diff.Added = append(diff.Added, h)
		case hasB && !hasH:
			diff.Removed = append(diff.Removed, b)
		case b.Version != h.Version || b.ReplacementPath != h.ReplacementPath || b.ReplacementVersion != h.ReplacementVersion:
			bCopy := b
			hCopy := h
			diff.Changed = append(diff.Changed, ModuleChange{
				Module: k,
				Before: &bCopy,
				After:  &hCopy,
			})
		default:
			diff.UnchangedCount++
		}
	}
	return diff
}

// PackageDiff represents a change to one locked extension package.
type PackageDiff struct {
	Name   string            `json:"name"`
	Before *ExtensionLockPkg `json:"before,omitempty"`
	After  *ExtensionLockPkg `json:"after,omitempty"`
}

// ExtensionLockDiff compares two extensions.lock.json manifests.
type ExtensionLockDiff struct {
	IndexChanged bool               `json:"index_changed"`
	BeforeIndex  string             `json:"before_index_sha256,omitempty"`
	AfterIndex   string             `json:"after_index_sha256,omitempty"`
	Added        []ExtensionLockPkg `json:"added"`
	Removed      []ExtensionLockPkg `json:"removed"`
	Changed      []PackageDiff      `json:"changed"`
}

// DiffExtensionLocks compares base and head extension lock manifests.
func DiffExtensionLocks(base, head *ExtensionLock) ExtensionLockDiff {
	out := ExtensionLockDiff{}
	if base == nil && head == nil {
		return out
	}
	if base != nil {
		out.BeforeIndex = base.IndexSHA256
	}
	if head != nil {
		out.AfterIndex = head.IndexSHA256
	}
	out.IndexChanged = out.BeforeIndex != out.AfterIndex

	bMap := make(map[string]ExtensionLockPkg)
	hMap := make(map[string]ExtensionLockPkg)
	if base != nil {
		for _, p := range base.Packages {
			bMap[p.Name] = p
		}
	}
	if head != nil {
		for _, p := range head.Packages {
			hMap[p.Name] = p
		}
	}
	seen := make(map[string]struct{}, len(bMap)+len(hMap))
	for k := range bMap {
		seen[k] = struct{}{}
	}
	for k := range hMap {
		seen[k] = struct{}{}
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, name := range keys {
		bp, hasB := bMap[name]
		hp, hasH := hMap[name]
		switch {
		case !hasB && hasH:
			out.Added = append(out.Added, hp)
		case hasB && !hasH:
			out.Removed = append(out.Removed, bp)
		case bp.Version != hp.Version || bp.ManifestSHA256 != hp.ManifestSHA256 || bp.Witness != hp.Witness:
			bCopy := bp
			hCopy := hp
			out.Changed = append(out.Changed, PackageDiff{Name: name, Before: &bCopy, After: &hCopy})
		}
	}
	return out
}

// ResolveBaseModuleGraph resolves the base module graph for comparison against a git ref.
// In offline mode, if `go list` fails against a sparse/cold offline cache, it falls back
// gracefully to direct/all requirements from the base go.mod. In clean-cache mode, any
// failure in `go list` fails loudly so incomplete comparisons cannot pass silently.
func ResolveBaseModuleGraph(repoRoot, moduleDir, compareBase, mode, goProxy string, env []string) (map[string]ModuleEntry, string, error) {
	relMod := "go.mod"
	relSum := "go.sum"
	if moduleDir != "" && moduleDir != "." {
		relMod = filepath.ToSlash(filepath.Join(moduleDir, "go.mod"))
		relSum = filepath.ToSlash(filepath.Join(moduleDir, "go.sum"))
	}
	modBytes, err := gitShowFile(repoRoot, compareBase, relMod)
	if err != nil {
		return nil, "", fmt.Errorf("read base %s at %s: %w", relMod, compareBase, err)
	}
	parsedMod := ParseGoMod(string(modBytes))

	tmpDir, err := os.MkdirTemp("", "depcheck-base-*")
	if err != nil {
		return nil, "", err
	}
	defer os.RemoveAll(tmpDir)

	if err := os.WriteFile(filepath.Join(tmpDir, "go.mod"), modBytes, 0o600); err != nil {
		return nil, "", err
	}
	if sumBytes, sumErr := gitShowFile(repoRoot, compareBase, relSum); sumErr == nil {
		_ = os.WriteFile(filepath.Join(tmpDir, "go.sum"), sumBytes, 0o600)
	}

	cmd := exec.Command("go", "list", "-mod=readonly", "-m", "all")
	cmd.Dir = tmpDir
	cmd.Env = mergeEnv(env, map[string]string{
		"GOWORK":  "off",
		"GOPROXY": goProxy,
	})
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if runErr := cmd.Run(); runErr != nil {
		if mode == ModeCleanCache {
			return nil, "", fmt.Errorf("clean-cache base graph failed for %s@%s: %v (%s)", relMod, compareBase, runErr, strings.TrimSpace(stderr.String()))
		}
		fallback := make(map[string]ModuleEntry, len(parsedMod.AllRequires))
		for path, ver := range parsedMod.AllRequires {
			_, isIndirect := parsedMod.IndirectRequires[path]
			fallback[path] = ModuleEntry{
				Path:     path,
				Version:  ver,
				Indirect: isIndirect,
			}
		}
		return fallback, "go_mod_fallback", nil
	}

	entries, parseErr := ParseGoListMAll(stdout.String(), parsedMod.Module)
	if parseErr != nil {
		return nil, "", parseErr
	}
	return entries, "go_list", nil
}

func gitShowFile(repoRoot, ref, relPath string) ([]byte, error) {
	cmd := exec.Command("git", "show", fmt.Sprintf("%s:%s", ref, relPath))
	cmd.Dir = repoRoot
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git show %s:%s: %v (%s)", ref, relPath, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

// ParseManifestModuleMap reads a previously generated dependencies-manifest.json
// and extracts the selected module maps for the root and TUI modules.
func ParseManifestModuleMap(path string, key string) (map[string]ModuleEntry, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	rawMod, ok := doc[key]
	if !ok {
		return map[string]ModuleEntry{}, nil
	}
	var modStruct struct {
		Selected map[string]ModuleEntry `json:"selected"`
	}
	if err := json.Unmarshal(rawMod, &modStruct); err != nil {
		return nil, err
	}
	if modStruct.Selected == nil {
		modStruct.Selected = map[string]ModuleEntry{}
	}
	return modStruct.Selected, nil
}
