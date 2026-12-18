// Package comlinkconfig shares Comlink peer selection and environment parsing
// between the live bridge and offline tools. It has no transport or storage.
package comlinkconfig

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
)

const (
	EnvComlinkMode             = "NECTERE_COMLINK_MODE"
	EnvComlinkInProcess        = "NECTERE_COMLINK_INPROCESS"
	EnvWorkspacePeers          = "NECTERE_COMLINK_WORKSPACE_PEERS"
	EnvAllowedParents          = "NECTERE_COMLINK_ALLOWED_PARENTS"
	EnvAllowedWorkers          = "NECTERE_COMLINK_ALLOWED_WORKERS"
	EnvAllowedOperators        = "NECTERE_COMLINK_ALLOWED_OPERATORS"
	EnvOperatorsInheritParents = "NECTERE_COMLINK_OPERATORS_INHERIT_PARENTS"
	PeerNumberPattern          = `^[0-9a-z]{128}$`
)

var (
	numberBase36Regex     = regexp.MustCompile(PeerNumberPattern)
	sha256HexRegex        = regexp.MustCompile(`^[0-9a-f]{64}$`)
	ErrPeerKeyPinMismatch = errors.New("comlinkbridge: peer Ed25519 key does not match allowlist pin")
)

// Connection holds just the settings needed to decide if a bridge can start.
type Connection struct {
	InProcess     bool
	HandsetBinary string
	StateDir      string
}

// ConnectionFromEnv only checks configuration. It never opens state or runs a handset.
func ConnectionFromEnv() (Connection, bool) {
	c := Connection{
		InProcess:     comlinkInProcessFromEnv(),
		HandsetBinary: strings.TrimSpace(os.Getenv("NECTERE_COMLINK_HANDSET")),
		StateDir:      strings.TrimSpace(os.Getenv("NECTERE_COMLINK_STATE")),
	}
	return c, c.StateDir != "" && (c.InProcess || c.HandsetBinary != "")
}

func comlinkInProcessFromEnv() bool {
	if mode := strings.ToLower(strings.TrimSpace(os.Getenv(EnvComlinkMode))); mode != "" {
		switch mode {
		case "inproc":
			return true
		case "subprocess":
			return false
		default:
			return false
		}
	}
	return parseEnvFlag(os.Getenv(EnvComlinkInProcess))
}

// ParsePeerAllowlist parses comma-separated peer numbers with optional key pins.
func ParsePeerAllowlist(raw, envName string) (map[string]string, error) {
	out := make(map[string]string)
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return out, nil
	}
	for _, part := range strings.Split(raw, ",") {
		entry := strings.TrimSpace(part)
		if entry == "" {
			continue
		}
		peerNum := entry
		pubPin := ""
		if idx := strings.IndexByte(entry, '='); idx >= 0 {
			peerNum = strings.TrimSpace(entry[:idx])
			pubPin = strings.ToLower(strings.TrimSpace(entry[idx+1:]))
			if !sha256HexRegex.MatchString(pubPin) {
				return nil, fmt.Errorf("invalid Ed25519 key pin %q for peer %q in %s (want 64 lowercase hex)", pubPin, peerNum, envName)
			}
		}
		if !numberBase36Regex.MatchString(peerNum) {
			return nil, fmt.Errorf("invalid Comlink peer number %q in %s (want 128-char base36)", peerNum, envName)
		}
		out[peerNum] = pubPin
	}
	return out, nil
}

// ParseAllowedOperators parses a NECTERE_COMLINK_ALLOWED_OPERATORS specification using
// the same fail-closed syntax as NECTERE_COMLINK_ALLOWED_PARENTS (<peer128>[=<pubhex>],...).
func ParseAllowedOperators(raw string) (map[string]string, error) {
	return ParsePeerAllowlist(raw, EnvAllowedOperators)
}

// OperatorsInheritParentsFromEnv reports whether NECTERE_COMLINK_OPERATORS_INHERIT_PARENTS
// explicitly opts into inheriting parent peers as operators. Defaults to false.
func OperatorsInheritParentsFromEnv() bool {
	return parseEnvFlag(os.Getenv(EnvOperatorsInheritParents))
}

func parseEnvFlag(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// ParseAllowedOperatorsFromEnv reads both NECTERE_COMLINK_ALLOWED_OPERATORS and
// NECTERE_COMLINK_OPERATORS_INHERIT_PARENTS from the environment.
func ParseAllowedOperatorsFromEnv() (map[string]string, bool, error) {
	allowed, err := ParseAllowedOperators(os.Getenv(EnvAllowedOperators))
	if err != nil {
		return nil, false, err
	}
	return allowed, OperatorsInheritParentsFromEnv(), nil
}

// MergeOperatorAllowlists merges explicit operator allowlist entries with parent peers
// when inheritParents is true, failing closed on conflicting Ed25519 key pins.
func MergeOperatorAllowlists(explicit, parents map[string]string, inheritParents bool) (map[string]string, error) {
	out := make(map[string]string, len(explicit)+len(parents))
	if inheritParents {
		for peerNum, pin := range parents {
			out[peerNum] = pin
		}
	}
	for peerNum, pin := range explicit {
		if existingPin, ok := out[peerNum]; ok && existingPin != "" && pin != "" && existingPin != pin {
			return nil, fmt.Errorf("%w: conflicting key pins for peer %.16s across %s and %s",
				ErrPeerKeyPinMismatch, peerNum, EnvAllowedOperators, EnvAllowedParents)
		}
		if pin != "" {
			out[peerNum] = pin
		} else if _, ok := out[peerNum]; !ok {
			out[peerNum] = ""
		}
	}
	return out, nil
}
