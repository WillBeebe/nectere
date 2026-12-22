package supervisor

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	poolTagDomain    = "nectere/pool-tag/v1\x00"
	scopeNameDomain  = "nectere/scope/v1\x00"
	maxScopeNameLen  = 128
	leaseUnitPrefix  = "nectere-lease-"
	leaseUnitSuffix  = ".service"
)

// PoolScopeTag returns the deterministic 8-lowercase-hex pool prefix used in
// Package F/G ScopeName generation (`nectere-lease-<poolTag8><attempt24>.service`).
func PoolScopeTag(poolID string) string {
	sum := sha256.Sum256([]byte(poolTagDomain + poolID))
	return hex.EncodeToString(sum[:4])
}

// ScopeNameForAttempt derives the deterministic, leaseworker.ValidateUnit-compatible
// transient unit name agreed between Package F (f_owner) and Package G (g_supervisor):
//
//	nectere-lease-<poolTag8><attempt24>.service
//
// where poolTag8 is 8 lowercase hex chars derived from poolID and attempt24 is
// 24 lowercase hex chars derived from (poolID, canonicalKey, ownerEpoch,
// reservationID, fenceToken).
func ScopeNameForAttempt(poolID, canonicalKey string, ownerEpoch uint64, reservationID string, fenceToken uint64) string {
	tag := PoolScopeTag(poolID)
	h := sha256.New()
	h.Write([]byte(scopeNameDomain))
	h.Write([]byte(poolID))
	h.Write([]byte{0})
	h.Write([]byte(canonicalKey))
	h.Write([]byte{0})
	h.Write([]byte(strconv.FormatUint(ownerEpoch, 10)))
	h.Write([]byte{0})
	h.Write([]byte(reservationID))
	h.Write([]byte{0})
	h.Write([]byte(strconv.FormatUint(fenceToken, 10)))
	attempt24 := hex.EncodeToString(h.Sum(nil)[:12])
	return leaseUnitPrefix + tag + attempt24 + leaseUnitSuffix
}

// ScopeMatchesPoolTag reports whether scopeName is a valid leaseworker unit
// name carrying the deterministic 8-hex tag for poolID.
func ScopeMatchesPoolTag(scopeName, poolID string) bool {
	if leaseworker.ValidateUnit(scopeName) != nil {
		return false
	}
	return strings.HasPrefix(scopeName, leaseUnitPrefix+PoolScopeTag(poolID))
}

// ValidateScopeName enforces fail-closed scope identifier validation for mode.
// Under EnforcementCgroupV2SystemdBwrap, scopeName must strictly satisfy
// leaseworker.ValidateUnit ("nectere-lease-<32 lowercase hex>.service").
func ValidateScopeName(mode contract.EnforcementMode, scopeName string) error {
	if !mode.Valid() {
		return fmt.Errorf("%w: unknown enforcement mode %q", contract.ErrInvalidGrant, mode)
	}
	if mode == contract.EnforcementCgroupV2SystemdBwrap {
		if err := leaseworker.ValidateUnit(scopeName); err != nil {
			return fmt.Errorf("%w: %v", contract.ErrInvalidGrant, err)
		}
		return nil
	}
	if scopeName == "" || len(scopeName) > maxScopeNameLen {
		return fmt.Errorf("%w: invalid scope name length %d", contract.ErrInvalidGrant, len(scopeName))
	}
	if strings.Contains(scopeName, "..") {
		return fmt.Errorf("%w: scope name %q contains path traversal", contract.ErrInvalidGrant, scopeName)
	}
	for i := 0; i < len(scopeName); i++ {
		c := scopeName[i]
		ok := (c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == ':' || c == '@'
		if !ok {
			return fmt.Errorf("%w: scope name %q contains disallowed byte %q", contract.ErrInvalidGrant, scopeName, c)
		}
	}
	return nil
}
