package depcheck

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	SiblingPrefix        = "github.com/WillBeebe/"
	RootModulePath       = "github.com/WillBeebe/nectere/v2"
	TUIModulePath        = "github.com/WillBeebe/nectere/claude/tui"
	NexumModulePath      = "github.com/WillBeebe/nexum/v3"
	ExtensionsModulePath = "github.com/WillBeebe/nectere-extensions"

	ScheduleDoc          = "docs/dependencies.md"
	RuntimeVersionFile   = ".runtime_version"
	BinaryVersionGoFile  = "internal/activeconv/env.go"
	ExtensionsLockFile   = "extensions.lock.json"
	ExtensionsIndexFile  = "extensions/index.json"
	ExtensionsObjectsDir = "extensions/objects"

	ModeStatic     = "static"
	ModeOffline    = "offline"
	ModeCleanCache = "clean-cache"
)

var (
	binaryVersionRe = regexp.MustCompile(`BinaryVersion\s*=\s*"([^"]+)"`)
	approvalsDocCandidates = []string{
		"docs/2.0-approvals.md",
		"docs/v2-approvals.md",
	}
)

// ScheduleRow captures one row of the Pinned Sibling Modules Markdown table.
type ScheduleRow struct {
	Module        string `json:"module"`
	PinnedVersion string `json:"pinned_version"`
	Kind          string `json:"kind"`
	Revision      string `json:"revision"`
	Capability    string `json:"capability"`
	Coupled       string `json:"coupled"`
	Owner         string `json:"owner"`
	NextReview    string `json:"next_review"`
}

// ScheduleCheckResult captures alignment findings between go.mod and docs/dependencies.md.
type ScheduleCheckResult struct {
	OK           bool          `json:"ok"`
	TableRows    []ScheduleRow `json:"table_rows"`
	Errors       []string      `json:"errors,omitempty"`
	Warnings     []string      `json:"warnings,omitempty"`
	SiblingCount int           `json:"sibling_count"`
}

// VersionAlignment captures .runtime_version and BinaryVersion readings.
type VersionAlignment struct {
	RuntimeVersion string   `json:"runtime_version"`
	BinaryVersion  string   `json:"binary_version"`
	MajorVersion   int      `json:"major_version"`
	IsStableV2Plus bool     `json:"is_stable_v2_plus"`
	ReleaseScope   string   `json:"release_scope"`
	Errors         []string `json:"errors,omitempty"`
}

// ExtensionLockPkg mirrors one entry inside extensions.lock.json and extensions/index.json.
type ExtensionLockPkg struct {
	Name           string `json:"name"`
	Version        string `json:"version"`
	ManifestSHA256 string `json:"manifest_sha256"`
	Witness        bool   `json:"witness,omitempty"`
}

// ExtensionLock mirrors extensions.lock.json.
type ExtensionLock struct {
	IndexSHA256 string             `json:"index_sha256"`
	Packages    []ExtensionLockPkg `json:"packages"`
}

// ExtensionIndex mirrors extensions/index.json.
type ExtensionIndex struct {
	Schema    int                `json:"schema"`
	Sequence  int                `json:"sequence"`
	Packages  []ExtensionLockPkg `json:"packages"`
	Signature string             `json:"signature"`
}

// ExtensionCompatWindow represents min/max_exclusive SemVer bounds in a manifest.
type ExtensionCompatWindow struct {
	Min          string `json:"min"`
	MaxExclusive string `json:"max_exclusive"`
}

// ExtensionObjectManifest represents one file under extensions/objects/<sha256>.
type ExtensionObjectManifest struct {
	Schema       int                   `json:"schema"`
	Name         string                `json:"name"`
	Version      string                `json:"version"`
	Revision     string                `json:"revision"`
	Nectere      ExtensionCompatWindow `json:"nectere"`
	Nexum        ExtensionCompatWindow `json:"nexum"`
	Capabilities []string              `json:"capabilities"`
	Entry        string                `json:"entry"`
}

// ExtensionsCheckResult reports lock/index/manifest/compat verification.
type ExtensionsCheckResult struct {
	OK          bool     `json:"ok"`
	IndexSHA256 string   `json:"index_sha256"`
	Packages    int      `json:"packages"`
	Errors      []string `json:"errors,omitempty"`
	Warnings    []string `json:"warnings,omitempty"`
}

// ApprovalsResult checks stable 2.0+ signoff requirements via Fari policy.
type ApprovalsResult struct {
	OK           bool     `json:"ok"`
	Required     bool     `json:"required"`
	ReleaseScope string   `json:"release_scope"`
	GateRuling   string   `json:"gate_ruling"`
	GateReason   string   `json:"gate_reason"`
	ApprovalDoc  string   `json:"approval_doc,omitempty"`
	Errors       []string `json:"errors,omitempty"`
}

// ParseScheduleDoc extracts the sibling module pin table from docs/dependencies.md.
func ParseScheduleDoc(content string) []ScheduleRow {
	var rows []ScheduleRow
	inSection := false
	inTable := false
	for _, rawLine := range strings.Split(content, "\n") {
		line := strings.TrimSpace(rawLine)
		if strings.HasPrefix(line, "## ") {
			if strings.Contains(line, "Pinned Sibling Modules") {
				inSection = true
				inTable = false
				continue
			}
			if inSection {
				break
			}
		}
		if !inSection || !strings.HasPrefix(line, "|") {
			if inTable && line == "" {
				inTable = false
			}
			continue
		}
		cells := splitMarkdownRow(line)
		if len(cells) < 4 {
			continue
		}
		if cells[0] == "Module" || strings.HasPrefix(cells[0], "---") {
			inTable = true
			continue
		}
		inTable = true
		row := ScheduleRow{
			Module:        cleanCell(cells[0]),
			PinnedVersion: cleanCell(cells[1]),
			Kind:          cleanCell(cells[2]),
			Revision:      cleanCell(cells[3]),
		}
		if len(cells) > 4 {
			row.Capability = cleanCell(cells[4])
		}
		if len(cells) > 5 {
			row.Coupled = cleanCell(cells[5])
		}
		if len(cells) > 6 {
			row.Owner = cleanCell(cells[6])
		}
		if len(cells) > 7 {
			row.NextReview = cleanCell(cells[7])
		}
		if row.Module != "" {
			rows = append(rows, row)
		}
	}
	return rows
}

func splitMarkdownRow(line string) []string {
	trimmed := strings.Trim(line, "|")
	parts := strings.Split(trimmed, "|")
	out := make([]string, len(parts))
	for i, p := range parts {
		out[i] = strings.TrimSpace(p)
	}
	return out
}

func cleanCell(s string) string {
	return strings.Trim(strings.TrimSpace(s), "`")
}

// CheckScheduleAlignment validates root and TUI go.mod files against docs/dependencies.md.
func CheckScheduleAlignment(rootMod, tuiMod GoModData, rows []ScheduleRow) ScheduleCheckResult {
	res := ScheduleCheckResult{
		OK:        true,
		TableRows: rows,
	}
	if len(rootMod.Replacements) > 0 {
		res.Errors = append(res.Errors, fmt.Sprintf("root go.mod must not contain replace directives (found %d)", len(rootMod.Replacements)))
	}
	if len(tuiMod.Replacements) > 0 {
		res.Errors = append(res.Errors, fmt.Sprintf("claude/tui/go.mod must not contain replace directives (found %d)", len(tuiMod.Replacements)))
	}
	for mod := range tuiMod.AllRequires {
		if strings.HasPrefix(mod, SiblingPrefix) {
			res.Errors = append(res.Errors, fmt.Sprintf("claude/tui/go.mod must stay isolated from sibling module %s", mod))
		}
	}

	tableMap := make(map[string]ScheduleRow, len(rows))
	for _, row := range rows {
		if _, dup := tableMap[row.Module]; dup {
			res.Errors = append(res.Errors, fmt.Sprintf("duplicate row in docs/dependencies.md for %s", row.Module))
		}
		tableMap[row.Module] = row
	}

	for mod, ver := range rootMod.DirectRequires {
		if !strings.HasPrefix(mod, SiblingPrefix) {
			continue
		}
		res.SiblingCount++
		row, ok := tableMap[mod]
		if !ok {
			res.Errors = append(res.Errors, fmt.Sprintf("sibling module %s (%s) in go.mod missing from docs/dependencies.md", mod, ver))
			continue
		}
		if row.PinnedVersion != ver {
			res.Errors = append(res.Errors, fmt.Sprintf("version drift for %s: go.mod=%s docs/dependencies.md=%s", mod, ver, row.PinnedVersion))
		}
		pv, isPseudo := ParsePseudoVersion(ver)
		switch row.Kind {
		case "tag":
			if isPseudo {
				res.Errors = append(res.Errors, fmt.Sprintf("kind drift for %s: docs says tag but go.mod version %s is pseudo-version", mod, ver))
			} else if row.Revision != "" && row.Revision != ver {
				res.Errors = append(res.Errors, fmt.Sprintf("tag revision drift for %s: expected %s got %s", mod, ver, row.Revision))
			}
		case "pseudo-version":
			if !isPseudo {
				res.Errors = append(res.Errors, fmt.Sprintf("kind drift for %s: docs says pseudo-version but go.mod version %s is tagged", mod, ver))
			} else if row.Revision != pv.Revision {
				res.Errors = append(res.Errors, fmt.Sprintf("pseudo-version revision drift for %s: go.mod=%s docs=%s", mod, pv.Revision, row.Revision))
			}
		default:
			res.Warnings = append(res.Warnings, fmt.Sprintf("unrecognized schedule kind %q for %s", row.Kind, mod))
		}
	}

	for mod := range tableMap {
		if _, ok := rootMod.DirectRequires[mod]; !ok {
			if _, indirect := rootMod.IndirectRequires[mod]; indirect {
				res.Warnings = append(res.Warnings, fmt.Sprintf("docs/dependencies.md row %s is indirect in go.mod", mod))
			} else {
				res.Errors = append(res.Errors, fmt.Sprintf("stale row in docs/dependencies.md for %s (not in go.mod)", mod))
			}
		}
	}

	res.OK = len(res.Errors) == 0
	return res
}

// ReadNectereVersions reads .runtime_version and internal/activeconv/env.go BinaryVersion.
func ReadNectereVersions(repoRoot string, isTag bool, extensionsMode string) VersionAlignment {
	out := VersionAlignment{}
	rtRaw, err := os.ReadFile(filepath.Join(repoRoot, RuntimeVersionFile))
	if err != nil {
		out.Errors = append(out.Errors, fmt.Sprintf("read %s: %v", RuntimeVersionFile, err))
	} else {
		out.RuntimeVersion = strings.TrimSpace(string(rtRaw))
	}

	envRaw, err := os.ReadFile(filepath.Join(repoRoot, BinaryVersionGoFile))
	if err != nil {
		out.Errors = append(out.Errors, fmt.Sprintf("read %s: %v", BinaryVersionGoFile, err))
	} else {
		if m := binaryVersionRe.FindStringSubmatch(string(envRaw)); m != nil {
			out.BinaryVersion = m[1]
		} else {
			out.Errors = append(out.Errors, fmt.Sprintf("BinaryVersion not found in %s", BinaryVersionGoFile))
		}
	}

	if out.RuntimeVersion != "" && out.BinaryVersion != "" && out.RuntimeVersion != out.BinaryVersion {
		out.Errors = append(out.Errors, fmt.Sprintf("version mismatch: %s=%s vs %s BinaryVersion=%s", RuntimeVersionFile, out.RuntimeVersion, BinaryVersionGoFile, out.BinaryVersion))
	}

	if out.RuntimeVersion != "" {
		if sv, err := ParseSemver(out.RuntimeVersion); err == nil {
			out.MajorVersion = sv.Major
			out.IsStableV2Plus = sv.Major >= 2 && sv.Prerelease == ""
		} else {
			out.Errors = append(out.Errors, fmt.Sprintf("invalid %s semver: %v", RuntimeVersionFile, err))
		}
	}

	scopeIn := ReleaseScopeInput{
		MajorVersion:   uint64(maxInt(out.MajorVersion, 0)),
		IsTag:          isTag,
		ExtensionsMode: sanitizeFariASCII(extensionsMode),
	}
	if res, err := ReleaseScope(scopeIn); err == nil && res.Value != "" {
		out.ReleaseScope = res.Value
	}
	return out
}

// Check20Approvals evaluates Fari policy and optional 2.0 approvals document.
func Check20Approvals(repoRoot, mode string, versions VersionAlignment, requireApprovals bool) ApprovalsResult {
	res := ApprovalsResult{
		OK:           true,
		ReleaseScope: versions.ReleaseScope,
	}
	var approvalDoc string
	hasApproval := !requireApprovals
	for _, rel := range approvalsDocCandidates {
		p := filepath.Join(repoRoot, rel)
		if raw, err := os.ReadFile(p); err == nil && strings.Contains(string(raw), "Approved") {
			approvalDoc = rel
			hasApproval = true
			break
		}
	}
	if requireApprovals && versions.IsStableV2Plus {
		res.Required = true
	}
	gateRes, err := ApprovalGate(ApprovalGateInput{
		Mode:           sanitizeFariASCII(mode),
		ReleaseScope:   sanitizeFariASCII(versions.ReleaseScope),
		HasV2Approvals: hasApproval,
	})
	if err != nil {
		res.OK = false
		res.Errors = append(res.Errors, err.Error())
		return res
	}
	res.GateRuling = gateRes.Ruling
	res.GateReason = gateRes.Reason
	res.ApprovalDoc = approvalDoc
	if gateRes.Ruling != "grant" && requireApprovals {
		res.OK = false
		res.Errors = append(res.Errors, gateRes.Reason)
	}
	return res
}

// CheckExtensions verifies extensions.lock.json, extensions/index.json, and all
// extension object manifests against Nectere and Nexum versions.
func CheckExtensions(repoRoot string, rootMod GoModData, nectereVer string) ExtensionsCheckResult {
	res := ExtensionsCheckResult{OK: true}
	lockPath := filepath.Join(repoRoot, ExtensionsLockFile)
	indexPath := filepath.Join(repoRoot, ExtensionsIndexFile)

	lockBytes, err := os.ReadFile(lockPath)
	if err != nil {
		res.OK = false
		res.Errors = append(res.Errors, fmt.Sprintf("read %s: %v", ExtensionsLockFile, err))
		return res
	}
	var lock ExtensionLock
	if err := json.Unmarshal(lockBytes, &lock); err != nil {
		res.OK = false
		res.Errors = append(res.Errors, fmt.Sprintf("parse %s: %v", ExtensionsLockFile, err))
		return res
	}

	indexBytes, err := os.ReadFile(indexPath)
	if err != nil {
		res.OK = false
		res.Errors = append(res.Errors, fmt.Sprintf("read %s: %v", ExtensionsIndexFile, err))
		return res
	}
	actualIndexSHA := sha256Hex(indexBytes)
	res.IndexSHA256 = actualIndexSHA
	if lock.IndexSHA256 != actualIndexSHA {
		res.Errors = append(res.Errors, fmt.Sprintf("extensions.lock.json index_sha256 mismatch: lock=%s actual=%s", lock.IndexSHA256, actualIndexSHA))
	}

	var index ExtensionIndex
	if err := json.Unmarshal(indexBytes, &index); err != nil {
		res.OK = false
		res.Errors = append(res.Errors, fmt.Sprintf("parse %s: %v", ExtensionsIndexFile, err))
		return res
	}

	idxMap := make(map[string]ExtensionLockPkg, len(index.Packages))
	for _, p := range index.Packages {
		idxMap[p.Name] = p
	}

	nexumVer := rootMod.DirectRequires[NexumModulePath]
	if nexumVer == "" {
		nexumVer = rootMod.AllRequires[NexumModulePath]
	}
	extPinVer := rootMod.DirectRequires[ExtensionsModulePath]
	extPseudo, extIsPseudo := ParsePseudoVersion(extPinVer)

	res.Packages = len(lock.Packages)
	for _, pkg := range lock.Packages {
		ip, ok := idxMap[pkg.Name]
		if !ok {
			res.Errors = append(res.Errors, fmt.Sprintf("locked extension %s missing from %s", pkg.Name, ExtensionsIndexFile))
			continue
		}
		if pkg.Version != ip.Version || pkg.ManifestSHA256 != ip.ManifestSHA256 || pkg.Witness != ip.Witness {
			res.Errors = append(res.Errors, fmt.Sprintf("locked extension %s disagrees with %s", pkg.Name, ExtensionsIndexFile))
			continue
		}
		objPath := filepath.Join(repoRoot, ExtensionsObjectsDir, pkg.ManifestSHA256)
		objBytes, err := os.ReadFile(objPath)
		if err != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("missing object manifest for %s: %s", pkg.Name, objPath))
			continue
		}
		if gotSHA := sha256Hex(objBytes); gotSHA != pkg.ManifestSHA256 {
			res.Errors = append(res.Errors, fmt.Sprintf("object digest mismatch for %s: expected=%s got=%s", pkg.Name, pkg.ManifestSHA256, gotSHA))
			continue
		}
		var manifest ExtensionObjectManifest
		if err := json.Unmarshal(objBytes, &manifest); err != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("parse manifest for %s: %v", pkg.Name, err))
			continue
		}
		if manifest.Name != pkg.Name || manifest.Version != pkg.Version {
			res.Errors = append(res.Errors, fmt.Sprintf("manifest identity mismatch for %s (%s vs %s)", pkg.Name, manifest.Name, manifest.Version))
		}
		if extIsPseudo && manifest.Revision != "" && !strings.HasPrefix(manifest.Revision, extPseudo.Revision) {
			res.Errors = append(res.Errors, fmt.Sprintf("manifest revision %s does not match pseudo-version %s for %s", manifest.Revision, extPseudo.Revision, pkg.Name))
		}
		if !extIsPseudo && extPinVer != "" && strings.TrimPrefix(extPinVer, "v") != pkg.Version {
			res.Warnings = append(res.Warnings, fmt.Sprintf("extension %s version %s differs from module tag %s", pkg.Name, pkg.Version, extPinVer))
		}
		if nectereVer != "" {
			ok, err := CheckCompatWindow(nectereVer, manifest.Nectere.Min, manifest.Nectere.MaxExclusive)
			if err != nil || !ok {
				res.Errors = append(res.Errors, fmt.Sprintf("extension %s nectere range [%s, %s) incompatible with %s (err=%v)", pkg.Name, manifest.Nectere.Min, manifest.Nectere.MaxExclusive, nectereVer, err))
			}
		}
		if nexumVer != "" {
			ok, err := CheckCompatWindow(nexumVer, manifest.Nexum.Min, manifest.Nexum.MaxExclusive)
			if err != nil || !ok {
				res.Errors = append(res.Errors, fmt.Sprintf("extension %s nexum range [%s, %s) incompatible with %s (err=%v)", pkg.Name, manifest.Nexum.Min, manifest.Nexum.MaxExclusive, nexumVer, err))
			}
		}
	}

	if len(lock.Packages) != len(index.Packages) {
		res.Errors = append(res.Errors, fmt.Sprintf("extension package count mismatch: lock=%d index=%d", len(lock.Packages), len(index.Packages)))
	}

	res.OK = len(res.Errors) == 0
	return res
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func sanitizeFariASCII(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] >= 32 && s[i] <= 126 {
			b.WriteByte(s[i])
		} else {
			b.WriteByte(' ')
		}
	}
	return b.String()
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
