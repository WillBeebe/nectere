package depcheck

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

var (
	semverRe        = regexp.MustCompile(`^v?(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+([0-9A-Za-z.-]+))?$`)
	pseudoVersionRe = regexp.MustCompile(`^v(\d+)\.(\d+)\.(\d+)-(?:(?:([0-9A-Za-z.-]+?)\.)?0\.)?(\d{14})-([0-9a-f]{12})(?:\+incompatible)?$`)
	clauseRe        = regexp.MustCompile(`^(>=|<=|!=|==|>|<|=)?\s*(.+)$`)
	numericIDRe     = regexp.MustCompile(`^\d+$`)
)

// Semver represents a parsed semantic version.
type Semver struct {
	Major      int    `json:"major"`
	Minor      int    `json:"minor"`
	Patch      int    `json:"patch"`
	Prerelease string `json:"prerelease,omitempty"`
	Build      string `json:"build,omitempty"`
}

// ParseSemver parses a Go or SemVer version string into components.
func ParseSemver(raw string) (Semver, error) {
	trimmed := strings.TrimSpace(raw)
	m := semverRe.FindStringSubmatch(trimmed)
	if m == nil {
		return Semver{}, fmt.Errorf("invalid semver %q", raw)
	}
	major, _ := strconv.Atoi(m[1])
	minor, _ := strconv.Atoi(m[2])
	patch, _ := strconv.Atoi(m[3])
	return Semver{
		Major:      major,
		Minor:      minor,
		Patch:      patch,
		Prerelease: m[4],
		Build:      m[5],
	}, nil
}

// CompareSemver compares two semantic version strings according to SemVer 2.0.0.
// Returns -1 if a < b, 0 if a == b, and +1 if a > b.
func CompareSemver(a, b string) (int, error) {
	sa, err := ParseSemver(a)
	if err != nil {
		return 0, err
	}
	sb, err := ParseSemver(b)
	if err != nil {
		return 0, err
	}
	return compareParsedSemver(sa, sb), nil
}

func compareParsedSemver(a, b Semver) int {
	if a.Major != b.Major {
		return cmpInt(a.Major, b.Major)
	}
	if a.Minor != b.Minor {
		return cmpInt(a.Minor, b.Minor)
	}
	if a.Patch != b.Patch {
		return cmpInt(a.Patch, b.Patch)
	}
	if a.Prerelease == b.Prerelease {
		return 0
	}
	if a.Prerelease == "" {
		return 1
	}
	if b.Prerelease == "" {
		return -1
	}
	partsA := strings.Split(a.Prerelease, ".")
	partsB := strings.Split(b.Prerelease, ".")
	n := len(partsA)
	if len(partsB) < n {
		n = len(partsB)
	}
	for i := 0; i < n; i++ {
		pa, pb := partsA[i], partsB[i]
		if pa == pb {
			continue
		}
		aNum := numericIDRe.MatchString(pa)
		bNum := numericIDRe.MatchString(pb)
		if aNum && bNum {
			ia, _ := strconv.Atoi(pa)
			ib, _ := strconv.Atoi(pb)
			return cmpInt(ia, ib)
		}
		if aNum {
			return -1
		}
		if bNum {
			return 1
		}
		if pa < pb {
			return -1
		}
		return 1
	}
	return cmpInt(len(partsA), len(partsB))
}

func cmpInt(a, b int) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

// CheckSemverRange checks whether version satisfies a comma- or whitespace-separated
// constraint expression (e.g. ">=1.29.0 <3.0.0" or "[1.29.0, 3.0.0)").
func CheckSemverRange(version, expr string) (bool, error) {
	v, err := ParseSemver(version)
	if err != nil {
		return false, err
	}
	cleanExpr := strings.TrimSpace(expr)
	if cleanExpr == "" {
		return false, fmt.Errorf("empty semver range expression")
	}
	if len(cleanExpr) >= 2 && (cleanExpr[0] == '[' || cleanExpr[0] == '(') && (cleanExpr[len(cleanExpr)-1] == ']' || cleanExpr[len(cleanExpr)-1] == ')') {
		leftIncl := cleanExpr[0] == '['
		rightIncl := cleanExpr[len(cleanExpr)-1] == ']'
		bounds := strings.Split(cleanExpr[1:len(cleanExpr)-1], ",")
		if len(bounds) != 2 {
			return false, fmt.Errorf("invalid interval range %q", expr)
		}
		lo := strings.TrimSpace(bounds[0])
		hi := strings.TrimSpace(bounds[1])
		if lo != "" {
			lop := ">"
			if leftIncl {
				lop = ">="
			}
			ok, err := checkSingleClause(v, lop+lo)
			if err != nil || !ok {
				return ok, err
			}
		}
		if hi != "" {
			hop := "<"
			if rightIncl {
				hop = "<="
			}
			return checkSingleClause(v, hop+hi)
		}
		return true, nil
	}

	normalized := strings.ReplaceAll(cleanExpr, ",", " ")
	fields := strings.Fields(normalized)
	if len(fields) == 0 {
		return false, fmt.Errorf("empty semver range expression")
	}
	for _, field := range fields {
		ok, err := checkSingleClause(v, field)
		if err != nil || !ok {
			return ok, err
		}
	}
	return true, nil
}

func checkSingleClause(v Semver, clause string) (bool, error) {
	m := clauseRe.FindStringSubmatch(strings.TrimSpace(clause))
	if m == nil {
		return false, fmt.Errorf("invalid range clause %q", clause)
	}
	op := m[1]
	if op == "" || op == "=" {
		op = "=="
	}
	target, err := ParseSemver(m[2])
	if err != nil {
		return false, err
	}
	cmp := compareParsedSemver(v, target)
	switch op {
	case ">=":
		return cmp >= 0, nil
	case "<=":
		return cmp <= 0, nil
	case ">":
		return cmp > 0, nil
	case "<":
		return cmp < 0, nil
	case "==":
		return cmp == 0, nil
	case "!=":
		return cmp != 0, nil
	default:
		return false, fmt.Errorf("unsupported operator %q in %q", op, clause)
	}
}

// CheckCompatWindow checks whether version satisfies optional min (inclusive) and
// maxExclusive bounds.
func CheckCompatWindow(version, minVer, maxExclusive string) (bool, error) {
	var clauses []string
	if strings.TrimSpace(minVer) != "" {
		clauses = append(clauses, ">="+strings.TrimSpace(minVer))
	}
	if strings.TrimSpace(maxExclusive) != "" {
		clauses = append(clauses, "<"+strings.TrimSpace(maxExclusive))
	}
	if len(clauses) == 0 {
		return true, nil
	}
	return CheckSemverRange(version, strings.Join(clauses, " "))
}

// PseudoVersion captures parsed Go pseudo-version components.
type PseudoVersion struct {
	BaseVersion string `json:"base_version"`
	Prerelease  string `json:"prerelease,omitempty"`
	Timestamp   string `json:"timestamp"`
	Revision    string `json:"revision"`
}

// ParsePseudoVersion extracts the timestamp and 12-char commit revision from a Go
// pseudo-version, returning ok=false if raw is not a Go pseudo-version.
func ParsePseudoVersion(raw string) (PseudoVersion, bool) {
	trimmed := strings.TrimSpace(raw)
	if !strings.HasPrefix(trimmed, "v") || !strings.Contains(trimmed, "-") {
		return PseudoVersion{}, false
	}
	m := pseudoVersionRe.FindStringSubmatch(trimmed)
	if m == nil || m[5] == "" || m[6] == "" {
		return PseudoVersion{}, false
	}
	return PseudoVersion{
		BaseVersion: fmt.Sprintf("v%s.%s.%s", m[1], m[2], m[3]),
		Prerelease:  m[4],
		Timestamp:   m[5],
		Revision:    m[6],
	}, true
}
