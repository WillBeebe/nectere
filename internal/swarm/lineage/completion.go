package lineage

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
	"github.com/WillBeebe/nexum/v3/nex"
)

func DeriveParentBaseEnvelope(parentOwned, parentEnvelope []string) ([]string, error) {
	if len(parentOwned) == 0 {
		return slices.Clone(parentEnvelope), nil
	}
	cleanOwned, err := workspace.SanitizePathList(parentOwned)
	if err != nil {
		return nil, fmt.Errorf("parent owned_paths invalid: %w", err)
	}
	if len(cleanOwned) == 0 {
		return slices.Clone(parentEnvelope), nil
	}
	if len(parentEnvelope) == 0 {
		return cleanOwned, nil
	}
	var narrowed []string
	for _, p := range cleanOwned {
		if workspace.PathCoveredByEnvelope(p, parentEnvelope) {
			if !slices.Contains(narrowed, p) {
				narrowed = append(narrowed, p)
			}
			continue
		}
		matchedAncestor := false
		for _, rawEnv := range parentEnvelope {
			if strings.TrimSpace(rawEnv) == "" {
				continue
			}
			env, collapsed, eErr := workspace.SanitizePathPattern(rawEnv)
			if eErr != nil || collapsed {
				continue
			}
			if p == "." || strings.HasPrefix(env, p+"/") {
				matchedAncestor = true
				if !slices.Contains(narrowed, env) {
					narrowed = append(narrowed, env)
				}
			}
		}
		if !matchedAncestor {
			return nil, fmt.Errorf("parent owned_paths entry %q escapes parent path_envelope %v", p, parentEnvelope)
		}
	}
	return narrowed, nil
}

func UnfinishedForCompletionLocked(st *model.SwarmSnapshot) (openTasks []string, openAccords []string) {
	if st == nil {
		return nil, nil
	}
	seenTasks := make(map[string]struct{}, len(st.TaskOrder))
	checkTask := func(tn string, t *model.TaskRecord) {
		if t == nil {
			return
		}
		if !lifecycle.IsTaskTerminalStatus(t.Status) {
			openTasks = append(openTasks, fmt.Sprintf("%s (%s)", nonEmpty(t.Name, tn), t.Status))
		}
	}
	for _, tn := range st.TaskOrder {
		seenTasks[tn] = struct{}{}
		checkTask(tn, st.Tasks[tn])
	}
	if len(st.Tasks) > len(seenTasks) {
		var extra []string
		for tn := range st.Tasks {
			if _, ok := seenTasks[tn]; !ok {
				extra = append(extra, tn)
			}
		}
		sort.Strings(extra)
		for _, tn := range extra {
			checkTask(tn, st.Tasks[tn])
		}
	}
	if len(st.Accords) > 0 {
		keys := make([]string, 0, len(st.Accords))
		for k := range st.Accords {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			ac := st.Accords[k]
			if ac != nil && ac.Phase == nex.AccordPhaseOpen {
				openAccords = append(openAccords, nonEmpty(ac.GateID, k))
			}
		}
	}
	return openTasks, openAccords
}

func FormatBoundedSample(items []string, limit int) string {
	if len(items) <= limit {
		return strings.Join(items, ", ")
	}
	return fmt.Sprintf("%s (+%d more)", strings.Join(items[:limit], ", "), len(items)-limit)
}

func ErrIncompleteFinish(swarmID string, openTasks, openAccords []string) error {
	var parts []string
	if len(openTasks) > 0 {
		parts = append(parts, fmt.Sprintf("%d non-terminal task(s) remain (%s)", len(openTasks), FormatBoundedSample(openTasks, 5)))
	}
	if len(openAccords) > 0 {
		parts = append(parts, fmt.Sprintf("%d open accord gate(s) remain (%s)", len(openAccords), FormatBoundedSample(openAccords, 5)))
	}
	return fmt.Errorf("cannot mark swarm %q completed: %s; wait via nex_wait until witness review/accords finalize, resolve them explicitly, pass status=\"cancelled\", or pass force=true",
		swarmID, strings.Join(parts, " and "))
}

func NormalizePruneDisposition(reason, disposition string) string {
	d := strings.ToLower(strings.TrimSpace(disposition))
	if d != "" {
		return d
	}
	r := strings.ToLower(strings.TrimSpace(reason))
	if r == model.PruneDispositionTournamentEliminated || strings.HasPrefix(r, model.PruneDispositionTournamentEliminated+":") {
		return model.PruneDispositionTournamentEliminated
	}
	return ""
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}
