package harness

import (
	"cmp"
	"strings"
)

// ParseModelVersion extracts the first major(.|-)minor generation pair from a
// model ID or label while skipping parameter sizes (120b, 20b), context sizes
// (1m, 200k), and calendar dates (20261201).
func ParseModelVersion(raw string) (major, minor int, ok bool) {
	low := strings.ToLower(strings.TrimSpace(raw))
	n := len(low)
	for i := 0; i < n; {
		b := low[i]
		if b < '0' || b > '9' || !hasVerLeftBoundary(low, i) {
			i++
			continue
		}
		maj := int(b - '0')
		j := i + 1
		tooLong := false
		if j < n && low[j] >= '0' && low[j] <= '9' {
			maj = maj*10 + int(low[j]-'0')
			j = i + 2
			if j < n && low[j] >= '0' && low[j] <= '9' {
				tooLong = true
			}
		}
		if tooLong || maj <= 0 {
			i = j
			continue
		}
		if j >= n {
			return maj, 0, true
		}
		sep := low[j]
		if sep == '.' || sep == '-' {
			if j+1 < n && low[j+1] >= '0' && low[j+1] <= '9' {
				minV := int(low[j+1] - '0')
				k := j + 2
				minLong := false
				if k < n && low[k] >= '0' && low[k] <= '9' {
					minV = minV*10 + int(low[k]-'0')
					k = j + 3
					if k < n && low[k] >= '0' && low[k] <= '9' {
						minLong = true
					}
				}
				if !minLong && (k >= n || isVerSep(low[k])) {
					return maj, minV, true
				}
				if sep == '-' {
					return maj, 0, true
				}
				i = k
				continue
			}
			if sep == '-' {
				return maj, 0, true
			}
			i = j + 1
			continue
		}
		if isVerSep(sep) {
			return maj, 0, true
		}
		if sep >= 'a' && sep <= 'z' && !isUnitLetter(sep) && (j+1 >= n || isVerSep(low[j+1])) {
			return maj, 0, true
		}
		i = j + 1
	}
	return 0, 0, false
}

// CompareModelVersions orders two model identifiers/labels by extracted
// (major, minor) generation, returning >0 when a is newer than b.
func CompareModelVersions(a, b string) int {
	majA, minA, okA := ParseModelVersion(a)
	majB, minB, okB := ParseModelVersion(b)
	if okA != okB {
		if okA {
			return 1
		}
		return -1
	}
	return cmp.Or(cmp.Compare(majA, majB), cmp.Compare(minA, minB))
}

func isVerSep(b byte) bool {
	switch b {
	case '-', ' ', '_', '/', ':', '(', ')', '[', ']', '@', ',', '.':
		return true
	default:
		return false
	}
}

func isUnitLetter(b byte) bool {
	switch b {
	case 'b', 'm', 'k', 't', 'g', 'x':
		return true
	default:
		return false
	}
}

func hasVerLeftBoundary(low string, i int) bool {
	if i <= 0 {
		return true
	}
	prev := low[i-1]
	if isVerSep(prev) {
		return true
	}
	if prev == 'o' || prev == 'v' || prev == 'r' {
		return i == 1 || isVerSep(low[i-2])
	}
	return false
}
