package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/eventum/trigger"
)

func resolveLegacyProvenanceDBPath(cfg eventumProvenanceConfig) (string, error) {
	dbPath := strings.TrimSpace(cfg.DBPath)
	if dbPath == "" {
		dataDir := strings.TrimSpace(cfg.DataDir)
		if dataDir == "" {
			return "", fmt.Errorf("eventum provenance reconciler requires DataDir or DBPath")
		}
		dbPath = filepath.Join(dataDir, "eventum", "provenance_recheck.db")
	}
	return dbPath, nil
}

func resolveShadowProvenanceDBPath(cfg eventumProvenanceConfig) (string, error) {
	shadowDBPath := ""
	if cfg.Wake != nil {
		shadowDBPath = strings.TrimSpace(cfg.Wake.ShadowDBPath)
	}
	if shadowDBPath == "" {
		dataDir := strings.TrimSpace(cfg.DataDir)
		if dataDir == "" {
			return "", fmt.Errorf("shadow provenance reconciler requires DataDir or Wake.ShadowDBPath")
		}
		shadowDBPath = filepath.Join(dataDir, "eventum", "provenance_shadow.db")
	}
	return shadowDBPath, nil
}

func resolveProvenanceWakeHostDBPath(cfg eventumProvenanceConfig, isShadow bool) (string, error) {
	hostDBPath := ""
	if cfg.Wake != nil {
		hostDBPath = strings.TrimSpace(cfg.Wake.HostDBPath)
	}
	if hostDBPath == "" {
		dataDir := strings.TrimSpace(cfg.DataDir)
		if dataDir == "" {
			return "", fmt.Errorf("eventum provenance wake requires DataDir or HostDBPath")
		}
		name := "provenance_host.db"
		if isShadow {
			name = "provenance_shadow_host.db"
		}
		hostDBPath = filepath.Join(dataDir, "eventum", name)
	}
	return hostDBPath, nil
}

func resolveProvenanceWakePortDBPath(cfg eventumProvenanceConfig, isShadow bool) (string, bool, error) {
	if cfg.Wake != nil && cfg.Wake.WakePort != nil {
		return "", false, nil
	}
	wakeDBPath := ""
	if cfg.Wake != nil {
		wakeDBPath = strings.TrimSpace(cfg.Wake.WakeDBPath)
	}
	if wakeDBPath == "" {
		dataDir := strings.TrimSpace(cfg.DataDir)
		if dataDir == "" {
			return "", false, fmt.Errorf("eventum provenance wake requires DataDir or WakeDBPath")
		}
		name := "provenance_wake.db"
		if isShadow {
			name = "provenance_shadow_wake.db"
		}
		wakeDBPath = filepath.Join(dataDir, "eventum", name)
	}
	return wakeDBPath, true, nil
}

func defaultEventumReviewReservedRoles(dataDir string) []eventumReviewDBRole {
	dir := strings.TrimSpace(dataDir)
	if dir == "" {
		return nil
	}
	base := filepath.Join(dir, "eventum")
	return []eventumReviewDBRole{
		{role: "reserved legacy reviewwatch DB", path: filepath.Join(base, "reviewwatch.db")},
		{role: "reserved shadow reviewwatch DB", path: filepath.Join(base, "reviewwatch_shadow.db")},
		{role: "reserved review wake host DB", path: filepath.Join(base, "review_host.db")},
		{role: "reserved review shadow host DB", path: filepath.Join(base, "review_shadow_host.db")},
		{role: "reserved review wake port DB", path: filepath.Join(base, "review_wake.db")},
		{role: "reserved review shadow wake DB", path: filepath.Join(base, "review_shadow_wake.db")},
	}
}

func defaultEventumProvenanceReservedRoles(dataDir string) []eventumReviewDBRole {
	dir := strings.TrimSpace(dataDir)
	if dir == "" {
		return nil
	}
	base := filepath.Join(dir, "eventum")
	return []eventumReviewDBRole{
		{role: "reserved legacy provenance DB", path: filepath.Join(base, "provenance_recheck.db")},
		{role: "reserved shadow provenance DB", path: filepath.Join(base, "provenance_shadow.db")},
		{role: "reserved provenance wake host DB", path: filepath.Join(base, "provenance_host.db")},
		{role: "reserved provenance shadow host DB", path: filepath.Join(base, "provenance_shadow_host.db")},
		{role: "reserved provenance wake port DB", path: filepath.Join(base, "provenance_wake.db")},
		{role: "reserved provenance shadow wake DB", path: filepath.Join(base, "provenance_shadow_wake.db")},
	}
}

func extractWakePortDBPath(wp trigger.WakePort) string {
	if wp == nil {
		return ""
	}
	type dbPather interface{ DBPath() string }
	if p, ok := wp.(dbPather); ok {
		return strings.TrimSpace(p.DBPath())
	}
	type pather interface{ Path() string }
	if p, ok := wp.(pather); ok {
		return strings.TrimSpace(p.Path())
	}
	return ""
}

func resolveReservedCanonicalDBPath(role, raw string) (resolvedEventumDBPath, bool, error) {
	if res, err := resolveCanonicalDBPath(role, raw); err == nil {
		return res, true, nil
	}
	cleanInput, err := validateEventumReviewDBPathSyntax(raw)
	if err != nil {
		return resolvedEventumDBPath{}, false, fmt.Errorf("%s database path: %w", role, err)
	}
	absPath, err := filepath.Abs(cleanInput)
	if err != nil {
		return resolvedEventumDBPath{}, false, nil
	}
	absPath = filepath.Clean(absPath)
	info, lerr := os.Lstat(absPath)
	if lerr != nil || info.Mode()&os.ModeSymlink == 0 {
		return resolvedEventumDBPath{}, false, nil
	}
	linkTarget, rerr := os.Readlink(absPath)
	if rerr != nil {
		return resolvedEventumDBPath{}, false, nil
	}
	if !filepath.IsAbs(linkTarget) {
		linkTarget = filepath.Join(filepath.Dir(absPath), linkTarget)
	}
	targetRes, terr := resolveCanonicalDBPath(role, linkTarget)
	if terr != nil {
		return resolvedEventumDBPath{
			role:  role,
			raw:   raw,
			abs:   absPath,
			canon: filepath.Clean(linkTarget),
		}, true, nil
	}
	return resolvedEventumDBPath{
		role:  role,
		raw:   raw,
		abs:   absPath,
		canon: targetRes.canon,
	}, true, nil
}

// validateDistinctEventumDBRolesWithReserved enforces strict pre-open isolation:
// every active role must be syntax-valid, symlink-free, non-directory, and
// pairwise distinct across normalized, canonicalized-ancestor, hardlink, and
// -wal/-shm sidecar paths; and no active role may alias any reserved peer default path.
func validateDistinctEventumDBRolesWithReserved(active, reserved []eventumReviewDBRole) error {
	resolvedActive := make([]resolvedEventumDBPath, 0, len(active))
	for _, entry := range active {
		if err := rejectSymlinksInPath(entry.path); err != nil {
			return fmt.Errorf("%s (%q): %w", entry.role, entry.path, err)
		}
		res, err := resolveCanonicalDBPath(entry.role, entry.path)
		if err != nil {
			return err
		}
		resolvedActive = append(resolvedActive, res)
	}
	for i := 0; i < len(resolvedActive); i++ {
		for j := i + 1; j < len(resolvedActive); j++ {
			if err := assertDistinctResolvedDBPaths(resolvedActive[i], resolvedActive[j]); err != nil {
				return err
			}
		}
	}
	for _, entry := range reserved {
		resPeer, ok, err := resolveReservedCanonicalDBPath(entry.role, entry.path)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		for _, act := range resolvedActive {
			if err := assertDistinctResolvedDBPaths(act, resPeer); err != nil {
				return err
			}
		}
	}
	return nil
}

func appendConfiguredInjectedWakeRoles(
	roles []eventumReviewDBRole,
	prefix string,
	wp trigger.WakePort,
	explicitWakeDBPath string,
) []eventumReviewDBRole {
	seen := ""
	if p := strings.TrimSpace(explicitWakeDBPath); p != "" {
		roles = append(roles, eventumReviewDBRole{role: prefix + "configured wake port DB", path: p})
		seen = p
	}
	if p := extractWakePortDBPath(wp); p != "" && p != seen {
		roles = append(roles, eventumReviewDBRole{role: prefix + "injected wake port DB", path: p})
	}
	return roles
}

func collectEventumReviewActiveDBRoles(cfg eventumReviewConfig) ([]eventumReviewDBRole, error) {
	switch cfg.Mode {
	case eventumReviewModeLegacy, eventumReviewModeShadow, eventumReviewModeEventumScheduler:
	default:
		return nil, fmt.Errorf("unsupported eventum review mode %q", cfg.Mode)
	}
	legacyDBPath, err := resolveLegacyReviewDBPath(cfg)
	if err != nil {
		return nil, err
	}
	roles := []eventumReviewDBRole{
		{role: "legacy reviewwatch DB", path: legacyDBPath},
	}
	shadowEnabled := cfg.Mode == eventumReviewModeShadow || (cfg.Wake != nil && cfg.Wake.EnableShadow)
	schedulerEnabled := cfg.Mode == eventumReviewModeEventumScheduler
	if schedulerEnabled {
		hostDBPath, err := resolveWakeHostDBPath(cfg, false)
		if err != nil {
			return nil, err
		}
		roles = append(roles, eventumReviewDBRole{role: "wake host DB", path: hostDBPath})
		if wakeDBPath, needsFile, err := resolveWakePortDBPath(cfg, false); err != nil {
			return nil, err
		} else if needsFile {
			roles = append(roles, eventumReviewDBRole{role: "wake port DB", path: wakeDBPath})
		}
	}
	if shadowEnabled {
		shadowDBPath, err := resolveShadowReviewDBPath(cfg)
		if err != nil {
			return nil, err
		}
		roles = append(roles, eventumReviewDBRole{role: "shadow reviewwatch DB", path: shadowDBPath})
		shadowHostDBPath, err := resolveWakeHostDBPath(cfg, true)
		if err != nil {
			return nil, err
		}
		roles = append(roles, eventumReviewDBRole{role: "shadow host DB", path: shadowHostDBPath})
		if shadowWakeDBPath, needsFile, err := resolveWakePortDBPath(cfg, true); err != nil {
			return nil, err
		} else if needsFile {
			roles = append(roles, eventumReviewDBRole{role: "shadow wake DB", path: shadowWakeDBPath})
		}
	}
	if (schedulerEnabled || shadowEnabled) && cfg.Wake != nil && cfg.Wake.WakePort != nil {
		roles = appendConfiguredInjectedWakeRoles(roles, "review ", cfg.Wake.WakePort, cfg.Wake.WakeDBPath)
	}
	return roles, nil
}

func collectEventumProvenanceActiveDBRoles(cfg eventumProvenanceConfig) ([]eventumReviewDBRole, error) {
	switch cfg.Mode {
	case eventumProvenanceModeLegacy, eventumProvenanceModeShadow, eventumProvenanceModeEventumScheduler:
	default:
		return nil, fmt.Errorf("unsupported eventum provenance mode %q", cfg.Mode)
	}
	provDBPath, err := resolveLegacyProvenanceDBPath(cfg)
	if err != nil {
		return nil, err
	}
	roles := []eventumReviewDBRole{
		{role: "legacy provenance DB", path: provDBPath},
	}
	shadowEnabled := cfg.Mode == eventumProvenanceModeShadow || (cfg.Wake != nil && cfg.Wake.EnableShadow)
	schedulerEnabled := cfg.Mode == eventumProvenanceModeEventumScheduler
	if schedulerEnabled {
		hostDBPath, err := resolveProvenanceWakeHostDBPath(cfg, false)
		if err != nil {
			return nil, err
		}
		roles = append(roles, eventumReviewDBRole{role: "provenance wake host DB", path: hostDBPath})
		if wakeDBPath, needsFile, err := resolveProvenanceWakePortDBPath(cfg, false); err != nil {
			return nil, err
		} else if needsFile {
			roles = append(roles, eventumReviewDBRole{role: "provenance wake port DB", path: wakeDBPath})
		}
	}
	if shadowEnabled {
		shadowDBPath, err := resolveShadowProvenanceDBPath(cfg)
		if err != nil {
			return nil, err
		}
		roles = append(roles, eventumReviewDBRole{role: "shadow provenance DB", path: shadowDBPath})
		shadowHostDBPath, err := resolveProvenanceWakeHostDBPath(cfg, true)
		if err != nil {
			return nil, err
		}
		roles = append(roles, eventumReviewDBRole{role: "shadow provenance host DB", path: shadowHostDBPath})
		if shadowWakeDBPath, needsFile, err := resolveProvenanceWakePortDBPath(cfg, true); err != nil {
			return nil, err
		} else if needsFile {
			roles = append(roles, eventumReviewDBRole{role: "shadow provenance wake DB", path: shadowWakeDBPath})
		}
	}
	if (schedulerEnabled || shadowEnabled) && cfg.Wake != nil && cfg.Wake.WakePort != nil {
		roles = appendConfiguredInjectedWakeRoles(roles, "provenance ", cfg.Wake.WakePort, cfg.Wake.WakeDBPath)
	}
	return roles, nil
}

func validateEventumProvenanceDBIsolation(cfg eventumProvenanceConfig) error {
	roles, err := collectEventumProvenanceActiveDBRoles(cfg)
	if err != nil {
		return err
	}
	return validateDistinctEventumDBRolesWithReserved(roles, defaultEventumReviewReservedRoles(cfg.DataDir))
}

// validateEventumAllDBIsolation validates strict pre-open isolation across all
// active review and provenance DB roles simultaneously (even when explicit custom
// paths sit outside a shared DataDir).
func validateEventumAllDBIsolation(revCfg *eventumReviewConfig, provCfg *eventumProvenanceConfig) error {
	var active []eventumReviewDBRole
	var sharedWakePaths []eventumReviewDBRole
	if revCfg != nil {
		rr, err := collectEventumReviewActiveDBRoles(*revCfg)
		if err != nil {
			return err
		}
		for _, r := range rr {
			if strings.Contains(r.role, "injected wake port DB") {
				sharedWakePaths = append(sharedWakePaths, r)
				continue
			}
			active = append(active, r)
		}
	}
	if provCfg != nil {
		pr, err := collectEventumProvenanceActiveDBRoles(*provCfg)
		if err != nil {
			return err
		}
		for _, r := range pr {
			if strings.Contains(r.role, "injected wake port DB") {
				sharedWakePaths = append(sharedWakePaths, r)
				continue
			}
			active = append(active, r)
		}
	}
	if err := validateDistinctEventumDBRoles(active); err != nil {
		return err
	}
	// An intentionally shared injected WakePort instance may serve both review and
	// provenance consumers (with distinct ConsumerScope keys), so only require it
	// not to alias any non-wake DB role.
	for _, wpRole := range sharedWakePaths {
		if err := rejectSymlinksInPath(wpRole.path); err != nil {
			return fmt.Errorf("%s (%q): %w", wpRole.role, wpRole.path, err)
		}
		wpRes, err := resolveCanonicalDBPath(wpRole.role, wpRole.path)
		if err != nil {
			return err
		}
		for _, act := range active {
			actRes, err := resolveCanonicalDBPath(act.role, act.path)
			if err != nil {
				return err
			}
			if err := assertDistinctResolvedDBPaths(wpRes, actRes); err != nil {
				return err
			}
		}
	}
	if revCfg != nil && provCfg != nil && revCfg.DataDir != "" && revCfg.DataDir == provCfg.DataDir {
		// Guard against either side colliding with the other side's implicit defaults
		// when one side overrides its own DBPath away from the default name.
		if err := validateEventumReviewDBIsolation(*revCfg); err != nil {
			return err
		}
		if err := validateEventumProvenanceDBIsolation(*provCfg); err != nil {
			return err
		}
	}
	return nil
}
