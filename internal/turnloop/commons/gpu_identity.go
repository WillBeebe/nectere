package commons

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// AcceleratorAssignment records the concrete per-model accelerator allocation
// committed by Fabrica for one execution grant. DeviceIDs are 0-based
// model-local logical ordinals within (PoolID, Model), never host-global
// physical GPU ordinals.
type AcceleratorAssignment struct {
	PoolID    string  `json:"pool_id"`
	Model     string  `json:"model"`
	VRAMMiB   int64   `json:"vram_mib,omitempty"`
	DeviceIDs []int64 `json:"device_ids"`
}

func cloneAcceleratorAssignments(src []AcceleratorAssignment) []AcceleratorAssignment {
	if len(src) == 0 {
		return nil
	}
	out := make([]AcceleratorAssignment, len(src))
	for i, a := range src {
		out[i] = AcceleratorAssignment{
			PoolID:    a.PoolID,
			Model:     a.Model,
			VRAMMiB:   a.VRAMMiB,
			DeviceIDs: slices.Clone(a.DeviceIDs),
		}
	}
	return out
}

func cloneDeviceMap(m map[string][]int64) map[string][]int64 {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string][]int64, len(m))
	for k, v := range m {
		out[k] = slices.Clone(v)
	}
	return out
}

func deviceMapsEqual(a, b map[string][]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !slices.Equal(av, bv) {
			return false
		}
	}
	return true
}

func isStrictEnforcementMode(mode contract.EnforcementMode) bool {
	switch mode {
	case contract.EnforcementCgroupV2SystemdBwrap, contract.EnforcementProcessGroupBounded:
		return true
	default:
		return false
	}
}

// normalizeAndValidateDeviceMap validates an explicit operator-supplied mapping
// from concrete accelerator model -> host physical GPU ordinals (indexed by
// Fabrica's 0-based model-local DeviceID). A non-empty map must cover every
// accelerator model in env.Effective with exact count match, non-negative
// ordinals, and global uniqueness across all models so physical GPUs can never
// be aliased across models. An empty map returns (nil, nil).
func normalizeAndValidateDeviceMap(env contract.PoolEnvelope, raw map[string][]int64) (map[string][]int64, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if len(env.Effective.Accelerators) == 0 {
		return nil, fmt.Errorf("%w: %w: accelerator_device_map configured for CPU-only pool envelope", ErrInvalidConfig, ErrDeviceMappingAmbiguous)
	}

	effByModel := make(map[string]contract.AcceleratorReq, len(env.Effective.Accelerators))
	for _, a := range env.Effective.Accelerators {
		effByModel[a.Model] = a
	}

	out := make(map[string][]int64, len(raw))
	seenPhysical := make(map[int64]string)
	models := make([]string, 0, len(raw))
	for model := range raw {
		models = append(models, model)
	}
	slices.Sort(models)

	for _, model := range models {
		if strings.TrimSpace(model) == "" || model != strings.TrimSpace(model) {
			return nil, fmt.Errorf("%w: %w: invalid accelerator model key %q in device map", ErrInvalidConfig, ErrDeviceMappingAmbiguous, model)
		}
		eff, ok := effByModel[model]
		if !ok {
			return nil, fmt.Errorf("%w: %w: accelerator_device_map model %q not present in pool effective envelope", ErrInvalidConfig, ErrDeviceMappingAmbiguous, model)
		}
		ords := raw[model]
		if int64(len(ords)) != eff.Count {
			return nil, fmt.Errorf("%w: %w: accelerator_device_map[%q] has %d physical ordinals, want %d", ErrInvalidConfig, ErrDeviceMappingAmbiguous, model, len(ords), eff.Count)
		}
		cloned := make([]int64, len(ords))
		for i, phys := range ords {
			if phys < 0 {
				return nil, fmt.Errorf("%w: %w: accelerator_device_map[%q][%d] has negative physical ordinal %d", ErrInvalidConfig, ErrDeviceMappingAmbiguous, model, i, phys)
			}
			if prevModel, dup := seenPhysical[phys]; dup {
				return nil, fmt.Errorf("%w: %w: physical ordinal %d duplicated across %q and %q", ErrInvalidConfig, ErrDeviceMappingAmbiguous, phys, prevModel, model)
			}
			seenPhysical[phys] = model
			cloned[i] = phys
		}
		out[model] = cloned
	}

	for _, eff := range env.Effective.Accelerators {
		if _, ok := out[eff.Model]; !ok {
			return nil, fmt.Errorf("%w: %w: partial accelerator_device_map omits model %q", ErrInvalidConfig, ErrDeviceMappingAmbiguous, eff.Model)
		}
	}
	return out, nil
}

func hasCompleteDeviceMap(env contract.PoolEnvelope, dm map[string][]int64) bool {
	if len(env.Effective.Accelerators) == 0 {
		return true
	}
	if len(dm) == 0 {
		return false
	}
	_, err := normalizeAndValidateDeviceMap(env, dm)
	return err == nil
}

// concreteAssignmentsFromReservation extracts and validates the exact concrete
// (PoolID, Model, DeviceIDs) assignments from a Fabrica reservation. Wildcard
// demands are already resolved to concrete models by Fabrica; any missing or
// malformed concrete identity fails closed.
func concreteAssignmentsFromReservation(res fabrica.Reservation, poolID string) ([]AcceleratorAssignment, error) {
	if len(res.Accelerators) == 0 {
		return nil, nil
	}
	if strings.TrimSpace(res.MachineID) == "" || res.MachineID != poolID {
		return nil, fmt.Errorf("%w: fabrica reservation %q machine_id %q != pool_id %q", contract.ErrInvalidGrant, res.ID, res.MachineID, poolID)
	}
	seenModel := make(map[string]struct{}, len(res.Accelerators))
	out := make([]AcceleratorAssignment, 0, len(res.Accelerators))
	for i, g := range res.Accelerators {
		if strings.TrimSpace(g.Model) == "" || g.Model != strings.TrimSpace(g.Model) {
			return nil, fmt.Errorf("%w: fabrica reservation %q accelerator[%d] missing concrete model", contract.ErrInvalidGrant, res.ID, i)
		}
		if _, dup := seenModel[g.Model]; dup {
			return nil, fmt.Errorf("%w: fabrica reservation %q duplicate concrete model %q", contract.ErrInvalidGrant, res.ID, g.Model)
		}
		seenModel[g.Model] = struct{}{}
		if g.Count <= 0 || int64(len(g.DeviceIDs)) != g.Count {
			return nil, fmt.Errorf("%w: fabrica reservation %q model %q count=%d != device_ids=%d", contract.ErrInvalidGrant, res.ID, g.Model, g.Count, len(g.DeviceIDs))
		}
		ids := slices.Clone(g.DeviceIDs)
		slices.Sort(ids)
		for j, id := range ids {
			if id < 0 {
				return nil, fmt.Errorf("%w: fabrica reservation %q model %q negative device_id %d", contract.ErrInvalidGrant, res.ID, g.Model, id)
			}
			if j > 0 && ids[j-1] == id {
				return nil, fmt.Errorf("%w: fabrica reservation %q model %q duplicate device_id %d", contract.ErrInvalidGrant, res.ID, g.Model, id)
			}
		}
		out = append(out, AcceleratorAssignment{
			PoolID:    res.MachineID,
			Model:     g.Model,
			VRAMMiB:   g.VRAMMiB,
			DeviceIDs: ids,
		})
	}
	slices.SortFunc(out, func(a, b AcceleratorAssignment) int {
		if a.PoolID != b.PoolID {
			return strings.Compare(a.PoolID, b.PoolID)
		}
		return strings.Compare(a.Model, b.Model)
	})
	return out, nil
}

// validateConcreteAssignments checks that concrete assignments strictly match
// poolID and grantedVec (concrete non-empty models, exact per-model device
// counts, valid non-negative unique model-local device IDs).
func validateConcreteAssignments(assignments []AcceleratorAssignment, poolID string, grantedVec contract.ResourceVector) error {
	if len(grantedVec.Accelerators) == 0 {
		if len(assignments) != 0 {
			return fmt.Errorf("%w: unexpected concrete accelerator assignments on CPU-only grant", contract.ErrInvalidGrant)
		}
		return nil
	}
	if len(assignments) != len(grantedVec.Accelerators) {
		return fmt.Errorf("%w: concrete accelerator assignments count %d != granted vector %d", contract.ErrInvalidGrant, len(assignments), len(grantedVec.Accelerators))
	}

	byModel := make(map[string]AcceleratorAssignment, len(assignments))
	for _, a := range assignments {
		if a.PoolID != poolID {
			return fmt.Errorf("%w: assignment pool_id %q != %q", contract.ErrInvalidGrant, a.PoolID, poolID)
		}
		if strings.TrimSpace(a.Model) == "" || a.Model != strings.TrimSpace(a.Model) {
			return fmt.Errorf("%w: assignment missing concrete model", contract.ErrInvalidGrant)
		}
		if _, dup := byModel[a.Model]; dup {
			return fmt.Errorf("%w: duplicate concrete assignment model %q", contract.ErrInvalidGrant, a.Model)
		}
		if len(a.DeviceIDs) == 0 {
			return fmt.Errorf("%w: concrete assignment %q has empty device_ids", contract.ErrInvalidGrant, a.Model)
		}
		seenID := make(map[int64]struct{}, len(a.DeviceIDs))
		for _, id := range a.DeviceIDs {
			if id < 0 {
				return fmt.Errorf("%w: concrete assignment %q has negative device_id %d", contract.ErrInvalidGrant, a.Model, id)
			}
			if _, dup := seenID[id]; dup {
				return fmt.Errorf("%w: concrete assignment %q has duplicate device_id %d", contract.ErrInvalidGrant, a.Model, id)
			}
			seenID[id] = struct{}{}
		}
		byModel[a.Model] = a
	}

	for _, req := range grantedVec.Accelerators {
		if req.Model == "" {
			return fmt.Errorf("%w: granted vector contains unresolved wildcard accelerator", contract.ErrInvalidGrant)
		}
		a, ok := byModel[req.Model]
		if !ok {
			return fmt.Errorf("%w: concrete assignment missing granted model %q", contract.ErrInvalidGrant, req.Model)
		}
		if int64(len(a.DeviceIDs)) != req.Count {
			return fmt.Errorf("%w: concrete assignment %q device count %d != granted count %d", contract.ErrInvalidGrant, req.Model, len(a.DeviceIDs), req.Count)
		}
		if req.MinVRAMMiB != a.VRAMMiB {
			return fmt.Errorf("%w: concrete assignment %q vram_mib %d != granted %d", contract.ErrInvalidGrant, req.Model, a.VRAMMiB, req.MinVRAMMiB)
		}
	}
	return nil
}

func concreteAssignmentsEqual(a, b []AcceleratorAssignment) bool {
	if len(a) != len(b) {
		return false
	}
	na := cloneAcceleratorAssignments(a)
	nb := cloneAcceleratorAssignments(b)
	norm := func(xs []AcceleratorAssignment) {
		for i := range xs {
			slices.Sort(xs[i].DeviceIDs)
		}
		slices.SortFunc(xs, func(x, y AcceleratorAssignment) int {
			if x.PoolID != y.PoolID {
				return strings.Compare(x.PoolID, y.PoolID)
			}
			return strings.Compare(x.Model, y.Model)
		})
	}
	norm(na)
	norm(nb)
	for i := range na {
		if na[i].PoolID != nb[i].PoolID || na[i].Model != nb[i].Model || na[i].VRAMMiB != nb[i].VRAMMiB || !slices.Equal(na[i].DeviceIDs, nb[i].DeviceIDs) {
			return false
		}
	}
	return true
}

// resolveVisibleDevices translates concrete model-local Fabrica assignments into
// host-global physical device ordinals using ONLY an explicit operator-supplied
// deviceMap. It NEVER fabricates or infers physical ordinals from model-local
// Fabrica DeviceIDs.
//
// When deviceMap is empty:
//   - under strict enforcement modes, fails closed with ErrInvalidGrant + ErrDeviceMappingAmbiguous;
//   - under EnforcementTestDouble, returns (nil, nil) so logical multi-GPU
//     scheduling and replay operate cleanly without aliasing physical GPU 0.
func resolveVisibleDevices(assignments []AcceleratorAssignment, deviceMap map[string][]int64, strictMode bool) ([]int64, error) {
	if len(assignments) == 0 {
		return nil, nil
	}
	if len(deviceMap) == 0 {
		if strictMode {
			return nil, fmt.Errorf("%w: %w: no explicit physical device map configured for strict launch", contract.ErrInvalidGrant, ErrDeviceMappingAmbiguous)
		}
		return nil, nil
	}

	var out []int64
	seenPhys := make(map[int64]string)
	for _, a := range assignments {
		ords, ok := deviceMap[a.Model]
		if !ok {
			return nil, fmt.Errorf("%w: %w: missing physical device mapping for model %q", contract.ErrInvalidGrant, ErrDeviceMappingAmbiguous, a.Model)
		}
		for _, localID := range a.DeviceIDs {
			if localID < 0 || int(localID) >= len(ords) {
				return nil, fmt.Errorf("%w: %w: model %q local device_id %d out of range for device map len %d", contract.ErrInvalidGrant, ErrDeviceMappingAmbiguous, a.Model, localID, len(ords))
			}
			phys := ords[localID]
			if phys < 0 {
				return nil, fmt.Errorf("%w: %w: model %q local device_id %d maps to negative physical ordinal %d", contract.ErrInvalidGrant, ErrDeviceMappingAmbiguous, a.Model, localID, phys)
			}
			if prev, dup := seenPhys[phys]; dup {
				return nil, fmt.Errorf("%w: %w: ambiguous physical ordinal %d mapped by both %q and %q", contract.ErrInvalidGrant, ErrDeviceMappingAmbiguous, phys, prev, a.Model)
			}
			seenPhys[phys] = a.Model
			out = append(out, phys)
		}
	}
	slices.Sort(out)
	return out, nil
}

type concreteDeviceKey struct {
	poolID   string
	model    string
	deviceID int64
}

// resolveRowConcreteAssignments returns the concrete Fabrica assignments for an
// unsettled execution row, using persisted AccelAssignments as primary truth
// and falling back to staged.Get(row.ReservationID) only for legacy pre-patch
// rows that predate accel_assignments_json. If an unsettled GPU row has neither
// valid persisted assignments nor a matching Fabrica reservation, it fails
// closed with contract.ErrPoolCordoned.
func resolveRowConcreteAssignments(row *execRow, poolID string, staged *fabrica.Scheduler) ([]AcceleratorAssignment, error) {
	if row == nil || row.Grant == nil || len(row.Grant.GrantedVector.Accelerators) == 0 {
		return nil, nil
	}
	if len(row.AccelAssignments) > 0 {
		if err := validateConcreteAssignments(row.AccelAssignments, poolID, row.Grant.GrantedVector); err != nil {
			return nil, fmt.Errorf("%w: invalid persisted accelerator assignments for %s: %v", contract.ErrPoolCordoned, row.CanonKey, err)
		}
		return row.AccelAssignments, nil
	}
	if staged != nil && row.ReservationID != "" {
		if res, ok := staged.Get(row.ReservationID); ok {
			assigns, err := concreteAssignmentsFromReservation(res, poolID)
			if err == nil {
				if valErr := validateConcreteAssignments(assigns, poolID, row.Grant.GrantedVector); valErr == nil {
					return assigns, nil
				}
			}
		}
	}
	return nil, fmt.Errorf("%w: unsettled GPU hold %s missing concrete accelerator assignments", contract.ErrPoolCordoned, row.CanonKey)
}

// hasConcreteDeviceOverlap checks whether a candidate Fabrica reservation's
// concrete (PoolID, Model, DeviceID) allocations — or explicit physical
// VisibleDevices when both sides are mapped — overlap any unsettled execution
// hold (including holds whose Fabrica reservation expired while still draining
// or quarantined).
func hasConcreteDeviceOverlap(
	poolID string,
	candidate []AcceleratorAssignment,
	candidateVisible []int64,
	unsettled []*execRow,
	staged *fabrica.Scheduler,
) (bool, error) {
	if len(candidate) == 0 || len(unsettled) == 0 {
		return false, nil
	}
	wantedConcrete := make(map[concreteDeviceKey]struct{})
	for _, a := range candidate {
		for _, id := range a.DeviceIDs {
			wantedConcrete[concreteDeviceKey{
				poolID:   a.PoolID,
				model:    a.Model,
				deviceID: id,
			}] = struct{}{}
		}
	}
	wantedPhys := make(map[int64]struct{}, len(candidateVisible))
	for _, phys := range candidateVisible {
		wantedPhys[phys] = struct{}{}
	}

	for _, u := range unsettled {
		if u.Grant == nil || len(u.Grant.GrantedVector.Accelerators) == 0 {
			continue
		}
		heldAssigns, err := resolveRowConcreteAssignments(u, poolID, staged)
		if err != nil {
			return false, err
		}
		for _, a := range heldAssigns {
			for _, id := range a.DeviceIDs {
				if _, clash := wantedConcrete[concreteDeviceKey{
					poolID:   a.PoolID,
					model:    a.Model,
					deviceID: id,
				}]; clash {
					return true, nil
				}
			}
		}
		if len(wantedPhys) > 0 && len(u.Grant.VisibleDevices) > 0 {
			for _, phys := range u.Grant.VisibleDevices {
				if _, clash := wantedPhys[phys]; clash {
					return true, nil
				}
			}
		}
	}
	return false, nil
}

func findDuplicateUnsettledAssignments(poolID string, unsettled []*execRow) []string {
	owners := make(map[concreteDeviceKey]string)
	var mismatches []string
	for _, row := range unsettled {
		if row.Grant == nil || len(row.Grant.GrantedVector.Accelerators) == 0 {
			continue
		}
		for _, a := range row.AccelAssignments {
			for _, id := range a.DeviceIDs {
				k := concreteDeviceKey{poolID: a.PoolID, model: a.Model, deviceID: id}
				if prev, dup := owners[k]; dup {
					mismatches = append(mismatches, fmt.Sprintf("duplicate_accel_assignment:%s:%s[%d]:%s:%s", a.PoolID, a.Model, id, prev, row.CanonKey))
				} else {
					owners[k] = row.CanonKey
				}
			}
		}
	}
	return mismatches
}

func assignmentsToFabricaGrants(assigns []AcceleratorAssignment) []fabrica.AcceleratorGrant {
	if len(assigns) == 0 {
		return nil
	}
	out := make([]fabrica.AcceleratorGrant, 0, len(assigns))
	for _, a := range assigns {
		out = append(out, fabrica.AcceleratorGrant{
			Model:     a.Model,
			Count:     int64(len(a.DeviceIDs)),
			VRAMMiB:   a.VRAMMiB,
			DeviceIDs: slices.Clone(a.DeviceIDs),
		})
	}
	return out
}

// reserveExcludingUnsettled evaluates fReq against a temporary probe scheduler
// where every unsettled hold (including expired-yet-draining or quarantined
// holds whose Fabrica reservation already expired) is kept active with its
// concrete (Model, DeviceIDs) marked occupied so Fabrica allocates onto clean
// remaining devices/models. On success, ONLY the newly created reservation,
// request record, NextSeq, and TotalSpent/OwnerSpent delta are spliced onto
// staged's original state, preserving real StatusExpired entries intact.
func reserveExcludingUnsettled(
	staged *fabrica.Scheduler,
	poolID string,
	clock contract.Clock,
	fReq fabrica.ReserveRequest,
	unsettled []*execRow,
	nowUTC time.Time,
) (*fabrica.Scheduler, fabrica.Reservation, error) {
	if len(unsettled) == 0 {
		res, err := staged.Reserve(fReq)
		return staged, res, err
	}

	baseState := staged.ExportState()
	probeState := staged.ExportState()

	resIdxByID := make(map[string]int, len(probeState.Reservations))
	for i := range probeState.Reservations {
		resIdxByID[probeState.Reservations[i].ID] = i
	}

	nowProbe := nowUTC.UTC()
	if liveNow := clock.NowUTC(); liveNow.After(nowProbe) {
		nowProbe = liveNow
	}

	for idx, u := range unsettled {
		if u.Grant == nil || u.ReservationID == "" {
			return nil, fabrica.Reservation{}, fmt.Errorf("%w: unsettled execution %s missing grant/reservation_id", contract.ErrPoolCordoned, u.CanonKey)
		}
		var heldAssigns []AcceleratorAssignment
		if len(u.Grant.GrantedVector.Accelerators) > 0 {
			var err error
			heldAssigns, err = resolveRowConcreteAssignments(u, poolID, staged)
			if err != nil {
				return nil, fabrica.Reservation{}, err
			}
		}

		if pos, exists := resIdxByID[u.ReservationID]; exists {
			r := &probeState.Reservations[pos]
			probeExp := nowProbe
			if r.CreatedAt.After(probeExp) {
				probeExp = r.CreatedAt
			}
			if r.ExpiresAt.After(probeExp) {
				probeExp = r.ExpiresAt
			}
			probeExp = probeExp.Add(time.Hour)

			r.Status = fabrica.StatusActive
			r.ReleasedAt = nil
			r.PreemptedAt = nil
			r.PreemptedBy = ""
			r.ExpiresAt = probeExp
			if len(r.Accelerators) == 0 && len(heldAssigns) > 0 {
				r.Accelerators = assignmentsToFabricaGrants(heldAssigns)
			}
			continue
		}

		createdAt := nowProbe
		if u.HeldAtUTC != nil && !u.HeldAtUTC.IsZero() {
			createdAt = u.HeldAtUTC.UTC()
		}
		probeExp := nowProbe
		if createdAt.After(probeExp) {
			probeExp = createdAt
		}
		probeExp = probeExp.Add(time.Hour)
		probeState.Reservations = append(probeState.Reservations, fabrica.Reservation{
			ID:              fmt.Sprintf("__probe_hold_%d", idx),
			RequestID:       fmt.Sprintf("__probe_req_%d", idx),
			Owner:           u.RootSwarmID,
			MachineID:       poolID,
			CPUMilli:        u.Grant.GrantedVector.CPUMilli,
			MemoryMiB:       u.Grant.GrantedVector.MemoryMiB,
			Accelerators:    assignmentsToFabricaGrants(heldAssigns),
			CreatedAt:       createdAt,
			ExpiresAt:       probeExp,
			DurationSeconds: 1,
			Cost:            0,
			FinalCost:       0,
			Packing:         fabrica.PackingBestFit,
			Status:          fabrica.StatusActive,
		})
	}

	probeSched, err := fabrica.RestoreScheduler(probeState, fabrica.WithClock(clock))
	if err != nil {
		return nil, fabrica.Reservation{}, fmt.Errorf("%w: restore probe fabrica scheduler: %v", contract.ErrPoolCordoned, err)
	}

	res, err := probeSched.Reserve(fReq)
	if err != nil {
		return nil, fabrica.Reservation{}, err
	}
	if res.Replayed || res.Status != fabrica.StatusActive || res.FenceToken == 0 {
		return nil, res, nil
	}

	probeAfter := probeSched.ExportState()
	var newRes *fabrica.Reservation
	for i := range probeAfter.Reservations {
		if probeAfter.Reservations[i].ID == res.ID {
			cp := probeAfter.Reservations[i]
			newRes = &cp
			break
		}
	}
	if newRes == nil {
		return nil, fabrica.Reservation{}, fmt.Errorf("%w: probe reservation %q missing from exported state", ErrStorageFailure, res.ID)
	}

	var newReqRec *fabrica.RequestRecordState
	for i := range probeAfter.Requests {
		if probeAfter.Requests[i].RequestID == fReq.RequestID {
			cp := probeAfter.Requests[i]
			newReqRec = &cp
			break
		}
	}
	if newReqRec == nil || newReqRec.ReservationID != res.ID {
		return nil, fabrica.Reservation{}, fmt.Errorf("%w: probe request record %q missing or mismatched", ErrStorageFailure, fReq.RequestID)
	}

	baseState.NextSeq = probeAfter.NextSeq
	baseState.Reservations = append(baseState.Reservations, *newRes)
	baseState.Requests = append(baseState.Requests, *newReqRec)
	if !slices.Contains(baseState.RequestOrder, fReq.RequestID) {
		baseState.RequestOrder = append(baseState.RequestOrder, fReq.RequestID)
	}
	if newRes.FinalCost != 0 {
		baseState.TotalSpent += newRes.FinalCost
		if baseState.OwnerSpent == nil {
			baseState.OwnerSpent = make(map[string]int64)
		}
		baseState.OwnerSpent[newRes.Owner] += newRes.FinalCost
	}

	nextStaged, err := fabrica.RestoreScheduler(baseState, fabrica.WithClock(clock))
	if err != nil {
		return nil, fabrica.Reservation{}, fmt.Errorf("%w: restore spliced fabrica state: %v", ErrStorageFailure, err)
	}
	return nextStaged, res, nil
}

// ensureSchemaColumns idempotently adds newly introduced schema columns when
// reopening durable SQLite pool databases created before those columns existed.
func ensureSchemaColumns(ctx context.Context, q sqlQueryer) error {
	migrations := []struct {
		table   string
		column  string
		ddlType string
	}{
		{table: "pool_meta", column: "device_map_json", ddlType: "TEXT NOT NULL DEFAULT ''"},
		{table: "executions", column: "accel_assignments_json", ddlType: "TEXT NOT NULL DEFAULT ''"},
	}
	for _, m := range migrations {
		hasCol, err := tableHasColumn(ctx, q, m.table, m.column)
		if err != nil {
			return err
		}
		if !hasCol {
			stmt := fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", m.table, m.column, m.ddlType)
			if _, err := q.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("%w: migrate %s.%s: %v", ErrStorageFailure, m.table, m.column, err)
			}
		}
	}
	return nil
}

func tableHasColumn(ctx context.Context, q sqlQueryer, table, column string) (bool, error) {
	rows, err := q.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return false, fmt.Errorf("%w: inspect table_info(%s): %v", ErrStorageFailure, table, err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			cid        int
			name       string
			colType    string
			notNull    int
			defaultVal any
			pk         int
		)
		if err := rows.Scan(&cid, &name, &colType, &notNull, &defaultVal, &pk); err != nil {
			return false, fmt.Errorf("%w: scan table_info(%s): %v", ErrStorageFailure, table, err)
		}
		if name == column {
			return true, nil
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("%w: iterate table_info(%s): %v", ErrStorageFailure, table, err)
	}
	return false, nil
}
