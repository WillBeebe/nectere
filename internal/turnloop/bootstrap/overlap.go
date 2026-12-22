package bootstrap

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// InventoryCheckReport records the verified preflight outcome for GPU-free
// strict enforcement and non-overlap against legacy fabricaadmit and compute
// exchange inventories.
type InventoryCheckReport struct {
	CPUOnlyVerified        bool   `json:"cpu_only_verified"`
	LegacyFabricaChecked   bool   `json:"legacy_fabrica_checked"`
	LegacyStatePathChecked string `json:"legacy_state_path_checked,omitempty"`
	ExchangeConfigChecked  bool   `json:"exchange_config_checked"`
	ExchangeEnabled        bool   `json:"exchange_enabled"`
	ExchangeDisjointProven bool   `json:"exchange_disjoint_proven"`
	ExchangeCPUMilli       int64  `json:"exchange_cpu_milli,omitempty"`
	ExchangeMemoryMiB      int64  `json:"exchange_memory_mib,omitempty"`
}

// ValidateCPUOnlyVectors rejects any configured GPU/accelerator capacity on
// operator caps or parent limits fail-closed. Strict Linux systemd+bwrap and
// PGID fallback backends have no verified GPU device isolation and must never
// advertise unsupported accelerators.
func ValidateCPUOnlyVectors(operatorCaps, parentLimits contract.ResourceVector) error {
	if len(operatorCaps.Accelerators) > 0 {
		return fmt.Errorf("%w: operator_caps declares %d accelerator pool(s)", ErrUnsupportedGPUAdvertising, len(operatorCaps.Accelerators))
	}
	if len(parentLimits.Accelerators) > 0 {
		return fmt.Errorf("%w: parent_limits declares %d accelerator pool(s)", ErrUnsupportedGPUAdvertising, len(parentLimits.Accelerators))
	}
	return nil
}

// ValidateCPUOnlyProfiles rejects any profile declaring accelerators, invalid
// bounds, map key mismatch, or demands exceeding the effective pool envelope.
func ValidateCPUOnlyProfiles(profiles map[string]contract.ResourceProfile, effective contract.ResourceVector) error {
	if len(profiles) == 0 {
		return fmt.Errorf("%w: at least one fixed CPU/RAM profile is required", ErrInvalidConfig)
	}
	keys := make([]string, 0, len(profiles))
	for k := range profiles {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, id := range keys {
		prof := profiles[id]
		if prof.ProfileID != id {
			return fmt.Errorf("%w: profile key %q != profile_id %q", ErrInvalidConfig, id, prof.ProfileID)
		}
		if len(prof.Vector.Accelerators) > 0 {
			return fmt.Errorf("%w: profile %q advertises %d accelerator requirement(s)", ErrUnsupportedGPUAdvertising, id, len(prof.Vector.Accelerators))
		}
		if err := prof.Validate(); err != nil {
			return fmt.Errorf("%w: profile %q: %v", ErrInvalidConfig, id, err)
		}
		if prof.Vector.CPUMilli > effective.CPUMilli || prof.Vector.MemoryMiB > effective.MemoryMiB {
			return fmt.Errorf("%w: profile %q demand (%dm CPU, %d MiB) exceeds effective pool envelope (%dm CPU, %d MiB)",
				ErrInvalidConfig, id, prof.Vector.CPUMilli, prof.Vector.MemoryMiB, effective.CPUMilli, effective.MemoryMiB)
		}
	}
	return nil
}

// ValidateInventoryNonOverlap enforces Revision 5 §3:169 non-overlapping local
// compute inventory ownership fail-closed against both legacy fabricaadmit
// (NECTERE_FABRICA_INVENTORY / NECTERE_FABRICA_STATE / active legacy state
// file) and the Comlink compute exchange provider (NECTERE_COMPUTE_CONFIG).
func ValidateInventoryNonOverlap(
	cfg Config,
	mode contract.EnforcementMode,
	env contract.PoolEnvelope,
	commonsDBPath string,
) (InventoryCheckReport, error) {
	report := InventoryCheckReport{
		CPUOnlyVerified:      true,
		LegacyFabricaChecked: true,
	}

	// 1. Legacy fabricaadmit env variables cannot coexist with Fabrica Commons.
	if invPath := strings.TrimSpace(cfg.LegacyFabricaInventoryPath); invPath != "" {
		return report, fmt.Errorf("%w: legacy fabricaadmit (%s=%q) cannot coexist with Fabrica Commons; drain legacy reservations and unset %s before cutover",
			ErrInventoryOverlap, "NECTERE_FABRICA_INVENTORY", invPath, "NECTERE_FABRICA_INVENTORY")
	}
	if stEnv := strings.TrimSpace(cfg.LegacyFabricaStateEnvPath); stEnv != "" {
		return report, fmt.Errorf("%w: legacy fabricaadmit state (%s=%q) cannot coexist with Fabrica Commons; unset %s after draining legacy work",
			ErrInventoryOverlap, "NECTERE_FABRICA_STATE", stEnv, "NECTERE_FABRICA_STATE")
	}

	// 2. Inspect any leftover legacy fabricaadmit state file read-only on disk
	// so unreleased legacy holds cannot overlap Commons admission after cutover.
	legacyStatePath := strings.TrimSpace(cfg.LegacyFabricaStateDiskPath)
	if legacyStatePath == "" && cfg.DataDir != "" {
		legacyStatePath = filepath.Join(cfg.DataDir, "fabrica", "state.json")
	}
	if legacyStatePath != "" {
		report.LegacyStatePathChecked = legacyStatePath
		if err := checkLegacyFabricaStateReadOnly(legacyStatePath); err != nil {
			return report, err
		}
	}

	// 3. Validate compute exchange provider (NECTERE_COMPUTE_CONFIG) non-overlap.
	computeCfgPath := strings.TrimSpace(cfg.ComputeConfigPath)
	if computeCfgPath == "" {
		return report, nil
	}
	report.ExchangeConfigChecked = true

	exCfg, err := exchange.Load(computeCfgPath)
	if err != nil {
		return report, fmt.Errorf("%w: unable to load compute exchange config %q to prove non-overlap: %v",
			ErrInventoryOverlap, computeCfgPath, err)
	}
	if !exCfg.Enabled {
		report.ExchangeEnabled = false
		return report, nil
	}
	report.ExchangeEnabled = true
	report.ExchangeCPUMilli = exCfg.Machine.CPUMilli
	report.ExchangeMemoryMiB = exCfg.Machine.MemoryMiB

	// Under Linux systemd+bwrap confinement, both exchange.Serve (via
	// leaseworker) and Commons share the user systemd nectere-lease-*.service
	// namespace (where foreign units trigger unknown-scope pool cordoning), and
	// Revision 5 §8.4 disables P2P lending for local production cutover.
	if mode == contract.EnforcementCgroupV2SystemdBwrap {
		return report, fmt.Errorf("%w: active compute exchange provider (%q) conflicts with strict Linux Fabrica Commons systemd unit namespace and P2P lending is disabled for local cutover; disable exchange (enabled=false) before enabling TurnLoop",
			ErrInventoryOverlap, computeCfgPath)
	}

	if !cfg.AllowDisjointExchange {
		return report, fmt.Errorf("%w: active compute exchange provider (%q, cpu_milli=%d memory_mib=%d) overlaps local host pool; disable exchange or explicitly partition with %s=true",
			ErrInventoryOverlap, computeCfgPath, exCfg.Machine.CPUMilli, exCfg.Machine.MemoryMiB, EnvAllowDisjointExchange)
	}

	if exCfg.Machine.CPUMilli <= 0 || exCfg.Machine.MemoryMiB <= 0 {
		return report, fmt.Errorf("%w: active compute exchange machine declares non-positive bounds (cpu_milli=%d memory_mib=%d)",
			ErrInventoryOverlap, exCfg.Machine.CPUMilli, exCfg.Machine.MemoryMiB)
	}

	// State directories must be strictly disjoint.
	commonsDir := filepath.Dir(commonsDBPath)
	if pathsOverlap(exCfg.Dir, commonsDir) {
		return report, fmt.Errorf("%w: compute exchange dir %q overlaps Commons state dir %q",
			ErrInventoryOverlap, exCfg.Dir, commonsDir)
	}
	if tlDB := strings.TrimSpace(cfg.TurnLoopDBPath); tlDB != "" && pathsOverlap(exCfg.Dir, filepath.Dir(tlDB)) {
		return report, fmt.Errorf("%w: compute exchange dir %q overlaps TurnLoop state dir %q",
			ErrInventoryOverlap, exCfg.Dir, filepath.Dir(tlDB))
	}

	// Prove non-overlapping CPU & RAM partitions within parent limits.
	totalCPU, okCPU := checkedAddPos(env.Effective.CPUMilli, exCfg.Machine.CPUMilli)
	totalMem, okMem := checkedAddPos(env.Effective.MemoryMiB, exCfg.Machine.MemoryMiB)
	if !okCPU || totalCPU > env.ParentLimits.CPUMilli {
		return report, fmt.Errorf("%w: Commons effective CPU (%dm) + exchange CPU (%dm) exceeds parent limit (%dm)",
			ErrInventoryOverlap, env.Effective.CPUMilli, exCfg.Machine.CPUMilli, env.ParentLimits.CPUMilli)
	}
	if !okMem || totalMem > env.ParentLimits.MemoryMiB {
		return report, fmt.Errorf("%w: Commons effective memory (%d MiB) + exchange memory (%d MiB) exceeds parent limit (%d MiB)",
			ErrInventoryOverlap, env.Effective.MemoryMiB, exCfg.Machine.MemoryMiB, env.ParentLimits.MemoryMiB)
	}

	report.ExchangeDisjointProven = true
	return report, nil
}

func checkLegacyFabricaStateReadOnly(statePath string) error {
	info, err := os.Stat(statePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("%w: stat legacy fabrica state %q: %v", ErrInventoryOverlap, statePath, err)
	}
	if info.IsDir() {
		return fmt.Errorf("%w: legacy fabrica state path %q is a directory", ErrInventoryOverlap, statePath)
	}
	raw, err := os.ReadFile(statePath)
	if err != nil {
		return fmt.Errorf("%w: read legacy fabrica state %q: %v", ErrInventoryOverlap, statePath, err)
	}
	var st fabrica.State
	if err := json.Unmarshal(raw, &st); err != nil {
		return fmt.Errorf("%w: parse legacy fabrica state %q (cannot prove zero active holds): %v", ErrInventoryOverlap, statePath, err)
	}
	activeCount := 0
	for _, r := range st.Reservations {
		if r.Status == fabrica.StatusActive {
			activeCount++
		}
	}
	if activeCount > 0 {
		return fmt.Errorf("%w: legacy fabrica state %q retains %d active reservation(s); drain/reconcile legacy holds before cutover",
			ErrInventoryOverlap, statePath, activeCount)
	}
	return nil
}

func pathsOverlap(a, b string) bool {
	ca := canonicalCleanPath(a)
	cb := canonicalCleanPath(b)
	if ca == "" || cb == "" {
		return true
	}
	if ca == cb {
		return true
	}
	sep := string(filepath.Separator)
	return strings.HasPrefix(ca, cb+sep) || strings.HasPrefix(cb, ca+sep)
}

func canonicalCleanPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		abs = filepath.Clean(p)
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return filepath.Clean(resolved)
	}
	return filepath.Clean(abs)
}

func checkedAddPos(a, b int64) (int64, bool) {
	if a < 0 || b < 0 || a > math.MaxInt64-b {
		return 0, false
	}
	return a + b, true
}
