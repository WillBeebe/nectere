package mcp

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// CompactBoardEntry is a lean representation of a board entry used in
// StructuredContent when format="compact" to avoid duplicating entry text blobs
// already rendered in Content[0].Text.
type CompactBoardEntry struct {
	Seq          uint64    `json:"seq"`
	Kind         string    `json:"kind"`
	Action       string    `json:"action,omitempty"`
	Author       string    `json:"author"`
	Mentions     []string  `json:"mentions,omitempty"`
	TaskName     string    `json:"task_name,omitempty"`
	AccordGateID string    `json:"accord_gate_id,omitempty"`
	Channel      string    `json:"channel,omitempty"`
	ThreadID     string    `json:"thread_id,omitempty"`
	Intent       string    `json:"intent,omitempty"`
	TTLHops      int       `json:"ttl_hops,omitempty"`
	Digest       string    `json:"digest,omitempty"`
	ReceiptHash  string    `json:"receipt_hash,omitempty"`
	Head         string    `json:"head,omitempty"`
	Timestamp    time.Time `json:"timestamp"`
}

// DefaultArtifactReadMaxBytes is the authoritative per-artifact read cap (64 KiB)
// applied by nex_artifact_read when max_bytes is omitted or 0 (pass -1 for unbounded).
const DefaultArtifactReadMaxBytes = 65536

// ArtifactReadItem is one verified artifact payload returned by nex_artifact_read.
type ArtifactReadItem struct {
	SwarmID   string                        `json:"swarm_id,omitempty"`
	TaskName  string                        `json:"task_name,omitempty"`
	Slot      string                        `json:"slot,omitempty"`
	Digest    string                        `json:"digest,omitempty"`
	TotalSize int                           `json:"total_size"`
	Size      int                           `json:"size"`
	Offset    int                           `json:"offset,omitempty"`
	Truncated bool                          `json:"truncated,omitempty"`
	Content   string                        `json:"content,omitempty"`
	Diff      *swarm.ArtifactDiffAttachment `json:"diff,omitempty"`
	Error     string                        `json:"error,omitempty"`
}

func (e *Executor) dispatchBoardPost(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	silent := boolArg(args, "silent")
	notify := strSliceArg(args, "notify")
	var ttlHops *int
	if rawTTL, hasTTL := args["ttl_hops"]; hasTTL && rawTTL != nil {
		v := intFromAny(rawTTL)
		ttlHops = &v
	}
	entry, err := e.Swarms.PostBoard(swarm.PostBoardRequest{
		SwarmID:      swarmID,
		CallerConvID: callerConvID,
		Text:         strArg(args, "text"),
		TaskName:     strArg(args, "task_name"),
		AccordGateID: strArg(args, "accord_gate_id"),
		Channel:      strArg(args, "channel"),
		ThreadID:     strArg(args, "thread_id"),
		Intent:       strArg(args, "intent"),
		TTLHops:      ttlHops,
		Silent:       silent,
		Notify:       notify,
	})
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Posted #%d to Two-Plane board", entry.Seq)
	if entry.Channel != "" {
		txt += fmt.Sprintf(" [#%s]", entry.Channel)
	}
	if entry.Meta != nil && entry.Meta["silent"] == "true" {
		txt += " (silent=true, zero wakes)"
	} else if len(notify) > 0 {
		txt += fmt.Sprintf(" (notify=@%s)", strings.Join(notify, ",@"))
	}
	txt += "."
	return entry, txt, nil
}

func (e *Executor) dispatchBoardRead(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	_, hasSince := args["since_seq"]
	rawSince := intFromAny(args["since_seq"])
	if rawSince < 0 {
		rawSince = 0
	}
	opts := swarm.ReadBoardOptions{
		SwarmID:          swarmID,
		CallerConvID:     callerConvID,
		SinceSeq:         uint64(rawSince),
		SinceSeqExplicit: hasSince,
		Author:           strArg(args, "author"),
		TaskName:         strArg(args, "task_name"),
		AccordGateID:     strArg(args, "accord_gate_id"),
		Channel:          strArg(args, "channel"),
		ThreadID:         strArg(args, "thread_id"),
		Intent:           strArg(args, "intent"),
		Kinds:            strSliceArg(args, "kinds"),
		Actions:          strSliceArg(args, "actions"),
		Mention:          strArg(args, "mention"),
		Format:           strArg(args, "format"),
		IncludePreview:   intFromAny(args["include_preview"]),
		Limit:            intFromAny(args["limit"]),
	}
	if _, hasUnread := args["unread_only"]; hasUnread {
		u := boolArg(args, "unread_only")
		opts.UnreadOnly = &u
	}
	if _, hasTail := args["tail"]; hasTail {
		tl := boolArg(args, "tail")
		opts.Tail = &tl
	}

	res, err := e.Swarms.ReadBoardWithOptions(opts)
	if err != nil {
		return nil, "", err
	}

	var b strings.Builder
	fmt.Fprintf(&b, "Board feed (mode=%s, format=%s, unread_only=%t, applied_since_seq=%d, head=#%d, returned=%d, total_matching=%d, truncated=%t, has_more=%t, omitted_count=%d, omitted_before_seq=%d, next_since_seq=%d, cursor_advanced=%t",
		res.Mode, res.Format, res.UnreadOnly, res.AppliedSinceSeq, res.HeadSeq, len(res.Entries), res.TotalMatching, res.Truncated, res.HasMore, res.OmittedCount, res.OmittedBeforeSeq, res.NextSinceSeq, res.CursorAdvanced)
	if res.TailRequested && res.Mode == "forward" {
		b.WriteString("; note: tail=true ignored because since_seq>0, using mode=forward")
	}
	b.WriteString("):\n")

	if res.Format == "digest" && res.Digest != nil {
		if len(res.Digest.KindCounts) > 0 {
			kinds := make([]string, 0, len(res.Digest.KindCounts))
			for k := range res.Digest.KindCounts {
				kinds = append(kinds, k)
			}
			sort.Strings(kinds)
			var kParts []string
			for _, k := range kinds {
				kParts = append(kParts, fmt.Sprintf("%s=%d", k, res.Digest.KindCounts[k]))
			}
			fmt.Fprintf(&b, "- **Kind counts:** %s\n", strings.Join(kParts, ", "))
		}
		if len(res.Digest.ActionCounts) > 0 {
			acts := make([]string, 0, len(res.Digest.ActionCounts))
			for a := range res.Digest.ActionCounts {
				acts = append(acts, a)
			}
			sort.Strings(acts)
			var aParts []string
			for _, a := range acts {
				aParts = append(aParts, fmt.Sprintf("%s=%d", a, res.Digest.ActionCounts[a]))
			}
			fmt.Fprintf(&b, "- **Action counts:** %s\n", strings.Join(aParts, ", "))
		}
		if len(res.Digest.PendingActions) > 0 {
			fmt.Fprintf(&b, "- **Pending actions:** %s\n", strings.Join(res.Digest.PendingActions, ", "))
		}
		if len(res.Digest.MentionsForMe) > 0 {
			b.WriteString("- **Mentions for you:**\n")
			for _, en := range res.Digest.MentionsForMe {
				fmt.Fprintf(&b, "  - **#%d** [@%s]: %s\n", en.Seq, en.Author, en.Text)
			}
		}
	} else {
		for _, en := range res.Entries {
			tag := en.Kind
			if en.Action != "" {
				tag += "/" + en.Action
			}
			fmt.Fprintf(&b, "- **#%d** [%s] **@%s**", en.Seq, tag, en.Author)
			if en.TaskName != "" {
				fmt.Fprintf(&b, " (task=%s)", en.TaskName)
			}
			if en.AccordGateID != "" {
				fmt.Fprintf(&b, " (accord=%s)", en.AccordGateID)
			}
			fmt.Fprintf(&b, ": %s", en.Text)
			if en.Digest != "" {
				fmt.Fprintf(&b, " [sha256:%.12s]", en.Digest)
			}
			b.WriteString("\n")
			if en.Meta != nil && en.Meta["artifact_preview"] != "" {
				fmt.Fprintf(&b, "  > preview: %s\n", en.Meta["artifact_preview"])
			}
		}
	}

	structured := map[string]any{
		"head_seq":           res.HeadSeq,
		"mode":               res.Mode,
		"format":             res.Format,
		"unread_only":        res.UnreadOnly,
		"applied_since_seq":  res.AppliedSinceSeq,
		"tail_requested":     res.TailRequested,
		"total_matching":     res.TotalMatching,
		"truncated":          res.Truncated,
		"has_more":           res.HasMore,
		"omitted_count":      res.OmittedCount,
		"omitted_before_seq": res.OmittedBeforeSeq,
		"next_since_seq":     res.NextSinceSeq,
		"cursor_advanced":    res.CursorAdvanced,
	}
	switch res.Format {
	case "digest":
		structured["digest"] = res.Digest
	case "compact":
		// Keep StructuredContent lean by omitting duplicated Text/Meta blobs already rendered in Content[0].Text.
		compact := make([]CompactBoardEntry, len(res.Entries))
		for i, en := range res.Entries {
			compact[i] = CompactBoardEntry{
				Seq:          en.Seq,
				Kind:         en.Kind,
				Action:       en.Action,
				Author:       en.Author,
				Mentions:     en.Mentions,
				TaskName:     en.TaskName,
				AccordGateID: en.AccordGateID,
				Channel:      en.Channel,
				ThreadID:     en.ThreadID,
				Intent:       en.Intent,
				TTLHops:      en.TTLHops,
				Digest:       en.Digest,
				ReceiptHash:  en.ReceiptHash,
				Head:         en.Head,
				Timestamp:    en.Timestamp,
			}
		}
		structured["entries"] = compact
	default:
		structured["entries"] = res.Entries
	}
	if res.TailRequested && res.Mode == "forward" {
		structured["mode_note"] = "tail=true applies only when since_seq=0; using forward mode"
	}
	return structured, b.String(), nil
}

type artifactTaskReq struct {
	TaskName string
	SwarmID  string
	Slot     string
}

type artifactDigestReq struct {
	Digest  string
	SwarmID string
}

func parseArtifactTaskItems(raw any, defaultSwarmID, defaultSlot string) []artifactTaskReq {
	if raw == nil {
		return nil
	}
	var out []artifactTaskReq
	switch xs := raw.(type) {
	case []string:
		for _, s := range xs {
			if tn := strings.TrimSpace(s); tn != "" {
				out = append(out, artifactTaskReq{TaskName: tn, SwarmID: defaultSwarmID, Slot: defaultSlot})
			}
		}
	case []any:
		for _, el := range xs {
			switch v := el.(type) {
			case string:
				if tn := strings.TrimSpace(v); tn != "" {
					out = append(out, artifactTaskReq{TaskName: tn, SwarmID: defaultSwarmID, Slot: defaultSlot})
				}
			case map[string]any:
				tn := nonEmpty(strArg(v, "task_name"), strArg(v, "name"))
				if tn != "" {
					out = append(out, artifactTaskReq{
						TaskName: tn,
						SwarmID:  nonEmpty(strArg(v, "swarm_id"), defaultSwarmID),
						Slot:     nonEmpty(strArg(v, "slot"), defaultSlot),
					})
				}
			}
		}
	case []map[string]any:
		for _, v := range xs {
			tn := nonEmpty(strArg(v, "task_name"), strArg(v, "name"))
			if tn != "" {
				out = append(out, artifactTaskReq{
					TaskName: tn,
					SwarmID:  nonEmpty(strArg(v, "swarm_id"), defaultSwarmID),
					Slot:     nonEmpty(strArg(v, "slot"), defaultSlot),
				})
			}
		}
	}
	return out
}

func parseArtifactDigestItems(raw any, defaultSwarmID string) []artifactDigestReq {
	if raw == nil {
		return nil
	}
	var out []artifactDigestReq
	switch xs := raw.(type) {
	case []string:
		for _, s := range xs {
			if d := strings.TrimSpace(s); d != "" {
				out = append(out, artifactDigestReq{Digest: d, SwarmID: defaultSwarmID})
			}
		}
	case []any:
		for _, el := range xs {
			switch v := el.(type) {
			case string:
				if d := strings.TrimSpace(v); d != "" {
					out = append(out, artifactDigestReq{Digest: d, SwarmID: defaultSwarmID})
				}
			case map[string]any:
				if d := strArg(v, "digest"); d != "" {
					out = append(out, artifactDigestReq{
						Digest:  d,
						SwarmID: nonEmpty(strArg(v, "swarm_id"), defaultSwarmID),
					})
				}
			}
		}
	case []map[string]any:
		for _, v := range xs {
			if d := strArg(v, "digest"); d != "" {
				out = append(out, artifactDigestReq{
					Digest:  d,
					SwarmID: nonEmpty(strArg(v, "swarm_id"), defaultSwarmID),
				})
			}
		}
	}
	return out
}

func (e *Executor) dispatchArtifactRead(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	slot := strArg(args, "slot")
	maxBytes := DefaultArtifactReadMaxBytes
	if rawMax, hasMax := args["max_bytes"]; hasMax && rawMax != nil {
		parsed := intFromAny(rawMax)
		switch {
		case parsed < 0:
			// Explicit negative (e.g. max_bytes=-1) requests unbounded full-artifact read.
			maxBytes = 0
		case parsed > 0:
			maxBytes = parsed
		default:
			// max_bytes=0 uses the authoritative 64 KiB default.
			maxBytes = DefaultArtifactReadMaxBytes
		}
	}
	offset := intFromAny(args["offset"])
	if offset < 0 {
		offset = 0
	}
	includeDiff := boolArg(args, "include_diff")
	diffMaxBytes := intArg(args, "diff_max_bytes")

	explicitTop := strArg(args, "swarm_id")
	taskItems := parseArtifactTaskItems(args["task_names"], explicitTop, slot)
	digestItems := parseArtifactDigestItems(args["digests"], explicitTop)
	singleTask := strArg(args, "task_name")
	singleDigest := strArg(args, "digest")
	explicitURI := strArg(args, "uri")

	rawURI := explicitURI
	if rawURI != "" {
		if singleTask != "" || singleDigest != "" || len(taskItems) > 0 || len(digestItems) > 0 {
			return nil, "", errors.New("uri cannot be combined with digest, task_name, digests[], or task_names[]")
		}
	} else if len(taskItems) == 0 && len(digestItems) == 0 && singleTask == "" && strings.HasPrefix(strings.ToLower(singleDigest), "nectere://") {
		rawURI = singleDigest
	}
	if rawURI != "" {
		return e.dispatchArtifactURIRead(ctx, rawURI, offset, maxBytes)
	}

	if e.Swarms == nil {
		return nil, "", errors.New("swarm manager unavailable")
	}

	if len(taskItems) > 0 || len(digestItems) > 0 {
		if singleTask != "" {
			taskItems = append([]artifactTaskReq{{TaskName: singleTask, SwarmID: explicitTop, Slot: slot}}, taskItems...)
		}
		if singleDigest != "" {
			digestItems = append([]artifactDigestReq{{Digest: singleDigest, SwarmID: explicitTop}}, digestItems...)
		}
		items := make([]ArtifactReadItem, 0, len(taskItems)+len(digestItems))
		var errs []string
		var b strings.Builder
		fmt.Fprintf(&b, "Batch verified artifacts (%d requested):\n", len(taskItems)+len(digestItems))

		for _, it := range taskItems {
			targetSID, rErr := e.Swarms.ResolveTargetSwarm(callerConvID, it.SwarmID, "nex_artifact_read", "", it.TaskName, "")
			if rErr != nil {
				msg := fmt.Sprintf("task %q: %v", it.TaskName, rErr)
				errs = append(errs, msg)
				items = append(items, ArtifactReadItem{SwarmID: it.SwarmID, TaskName: it.TaskName, Slot: it.Slot, Error: rErr.Error()})
				fmt.Fprintf(&b, "\n### Task `%s` — Error: %v\n", it.TaskName, rErr)
				continue
			}
			dig, resolvedSlot, diagErr := e.Swarms.TaskArtifactDigestWithDiagnostic(targetSID, it.TaskName, it.Slot)
			if diagErr != nil {
				msg := diagErr.Error()
				errs = append(errs, msg)
				items = append(items, ArtifactReadItem{SwarmID: targetSID, TaskName: it.TaskName, Slot: it.Slot, Error: msg})
				fmt.Fprintf(&b, "\n### Task `%s` — Error: %s\n", it.TaskName, msg)
				continue
			}
			fullDig, raw, err := e.Swarms.GetArtifactResolved(targetSID, dig)
			if err != nil {
				msg := fmt.Sprintf("task %q: %v", it.TaskName, err)
				errs = append(errs, msg)
				items = append(items, ArtifactReadItem{SwarmID: targetSID, TaskName: it.TaskName, Slot: resolvedSlot, Digest: dig, Error: err.Error()})
				fmt.Fprintf(&b, "\n### Task `%s` — Error: %v\n", it.TaskName, err)
				continue
			}
			sliced, trunc := sliceArtifactBytes(raw, offset, maxBytes)
			item := ArtifactReadItem{
				SwarmID:   targetSID,
				TaskName:  it.TaskName,
				Slot:      resolvedSlot,
				Digest:    fullDig,
				TotalSize: len(raw),
				Size:      len(sliced),
				Offset:    offset,
				Truncated: trunc,
				Content:   string(sliced),
			}
			if includeDiff {
				item.Diff = readTaskDiffAttachment(e.Swarms, targetSID, it.TaskName, diffMaxBytes)
			}
			items = append(items, item)
			fmt.Fprintf(&b, "\n### Task `%s` (slot=`%s`, `sha256:%s`, %d/%d bytes, offset=%d, truncated=%t)\n\n%s\n",
				it.TaskName, resolvedSlot, fullDig, len(sliced), len(raw), offset, trunc, string(sliced))
			if item.Diff != nil {
				b.WriteString(formatArtifactDiffMarkdown(item.Diff))
			}
		}
		for _, it := range digestItems {
			targetSID, rErr := e.Swarms.ResolveTargetSwarm(callerConvID, it.SwarmID, "nex_artifact_read", "", "", "")
			if rErr != nil {
				msg := fmt.Sprintf("digest %q: %v", it.Digest, rErr)
				errs = append(errs, msg)
				items = append(items, ArtifactReadItem{SwarmID: it.SwarmID, Digest: it.Digest, Error: rErr.Error()})
				fmt.Fprintf(&b, "\n### Digest `%s` — Error: %v\n", it.Digest, rErr)
				continue
			}
			fullDig, raw, err := e.Swarms.GetArtifactResolved(targetSID, it.Digest)
			if err != nil {
				msg := fmt.Sprintf("digest %q: %v", it.Digest, err)
				errs = append(errs, msg)
				items = append(items, ArtifactReadItem{SwarmID: targetSID, Digest: it.Digest, Error: err.Error()})
				fmt.Fprintf(&b, "\n### Digest `%s` — Error: %v\n", it.Digest, err)
				continue
			}
			sliced, trunc := sliceArtifactBytes(raw, offset, maxBytes)
			item := ArtifactReadItem{
				SwarmID:   targetSID,
				Digest:    fullDig,
				TotalSize: len(raw),
				Size:      len(sliced),
				Offset:    offset,
				Truncated: trunc,
				Content:   string(sliced),
			}
			items = append(items, item)
			fmt.Fprintf(&b, "\n### Artifact `sha256:%s` (%d/%d bytes, offset=%d, truncated=%t)\n\n%s\n",
				fullDig, len(sliced), len(raw), offset, trunc, string(sliced))
		}
		out := map[string]any{
			"count":     len(items),
			"artifacts": items,
		}
		if len(errs) > 0 {
			out["errors"] = errs
		}
		return out, b.String(), nil
	}

	digest := singleDigest
	resolvedSlot := slot
	if digest == "" && singleTask != "" {
		dig, sl, diagErr := e.Swarms.TaskArtifactDigestWithDiagnostic(swarmID, singleTask, slot)
		if diagErr != nil {
			return nil, "", diagErr
		}
		digest = dig
		resolvedSlot = sl
	}
	if digest == "" {
		return nil, "", errors.New("provide digest, task_name, digests[], or task_names[] with a reported artifact")
	}
	fullDigest, raw, err := e.Swarms.GetArtifactResolved(swarmID, digest)
	if err != nil {
		return nil, "", err
	}
	sliced, trunc := sliceArtifactBytes(raw, offset, maxBytes)
	out := map[string]any{
		"digest":     fullDigest,
		"total_size": len(raw),
		"size":       len(sliced),
		"offset":     offset,
		"truncated":  trunc,
		"content":    string(sliced),
	}
	if singleTask != "" {
		out["task_name"] = singleTask
	}
	if resolvedSlot != "" {
		out["slot"] = resolvedSlot
	}
	var diffAtt *swarm.ArtifactDiffAttachment
	if includeDiff && singleTask != "" {
		diffAtt = readTaskDiffAttachment(e.Swarms, swarmID, singleTask, diffMaxBytes)
		out["diff"] = diffAtt
	}
	header := fmt.Sprintf("Verified artifact `sha256:%s`", fullDigest)
	if singleTask != "" {
		header += fmt.Sprintf(" (task=`%s`, slot=`%s`)", singleTask, resolvedSlot)
	}
	if offset > 0 || trunc {
		header += fmt.Sprintf(" (%d/%d bytes, offset=%d, truncated=%t)", len(sliced), len(raw), offset, trunc)
	} else {
		header += fmt.Sprintf(" (%d bytes)", len(raw))
	}
	txt := fmt.Sprintf("%s:\n\n%s", header, string(sliced))
	if diffAtt != nil {
		txt += "\n" + formatArtifactDiffMarkdown(diffAtt)
	}
	return out, txt, nil
}

func (e *Executor) dispatchArtifactURIRead(ctx context.Context, rawURI string, offset, maxBytes int) (any, string, error) {
	if err := validateSupportedArtifactURI(rawURI); err != nil {
		return nil, "", err
	}
	if boundSwarm, isExecScoped := execBoundSwarmFromContext(ctx); isExecScoped {
		scopedDigest, scopeErr := AuthorizeContextURIForExecToken(rawURI, boundSwarm)
		if scopeErr != nil {
			return nil, "", scopeErr
		}
		if scopedDigest != "" {
			if e.Swarms == nil {
				return nil, "", errors.New("swarm manager unavailable")
			}
			fullDigest, raw, err := e.Swarms.GetArtifactResolved(boundSwarm, scopedDigest)
			if err != nil {
				return nil, "", err
			}
			sliced, trunc := sliceArtifactBytes(raw, offset, maxBytes)
			out := map[string]any{
				"uri":        strings.TrimSpace(rawURI),
				"kind":       "artifact",
				"swarm_id":   boundSwarm,
				"digest":     fullDigest,
				"media_type": "text/markdown",
				"total_size": len(raw),
				"size":       len(sliced),
				"offset":     offset,
				"truncated":  trunc,
				"content":    string(sliced),
			}
			header := fmt.Sprintf("Verified artifact `sha256:%s` (swarm=`%s`)", fullDigest, boundSwarm)
			if offset > 0 || trunc {
				header += fmt.Sprintf(" (%d/%d bytes, offset=%d, truncated=%t)", len(sliced), len(raw), offset, trunc)
			} else {
				header += fmt.Sprintf(" (%d bytes)", len(raw))
			}
			return out, fmt.Sprintf("%s:\n\n%s", header, string(sliced)), nil
		}
	}
	if e.ContextResolver == nil {
		return nil, "", errors.New("context URI resolver unavailable")
	}
	res, err := e.ContextResolver(ctx, strings.TrimSpace(rawURI))
	if err != nil {
		return nil, "", err
	}
	resolvedURI := nonEmpty(res.URI, strings.TrimSpace(rawURI))
	raw := []byte(res.Content)
	sliced, trunc := sliceArtifactBytes(raw, offset, maxBytes)
	out := map[string]any{
		"uri":        resolvedURI,
		"total_size": len(raw),
		"size":       len(sliced),
		"offset":     offset,
		"truncated":  trunc,
		"content":    string(sliced),
	}
	if res.Kind != "" {
		out["kind"] = res.Kind
	}
	if res.Title != "" {
		out["title"] = res.Title
	}
	if res.MediaType != "" {
		out["media_type"] = res.MediaType
	}
	if len(res.Meta) > 0 {
		out["meta"] = res.Meta
	}
	label := nonEmpty(res.Title, resolvedURI)
	header := fmt.Sprintf("Resolved context `%s` (%s)", resolvedURI, label)
	if offset > 0 || trunc {
		header += fmt.Sprintf(" (%d/%d bytes, offset=%d, truncated=%t)", len(sliced), len(raw), offset, trunc)
	} else {
		header += fmt.Sprintf(" (%d bytes)", len(raw))
	}
	return out, fmt.Sprintf("%s:\n\n%s", header, string(sliced)), nil
}

func readTaskDiffAttachment(mgr *swarm.Manager, swarmID, taskName string, maxBytes int) *swarm.ArtifactDiffAttachment {
	att, err := mgr.TaskScopedDiff(swarmID, taskName, maxBytes)
	if err != nil {
		return &swarm.ArtifactDiffAttachment{Unavailable: err.Error()}
	}
	return att
}

func formatArtifactDiffMarkdown(att *swarm.ArtifactDiffAttachment) string {
	if att == nil {
		return ""
	}
	if att.Unavailable != "" {
		return fmt.Sprintf("\n#### Scoped Diff (`owned_paths`)\nUnavailable: %s\n", att.Unavailable)
	}
	sum := nonEmpty(att.Summary.Summary, "no changes")
	if strings.TrimSpace(att.Diff) == "" {
		return fmt.Sprintf("\n#### Scoped Diff (%s)\nClean (0 diff bytes).\n", sum)
	}
	truncNote := ""
	if att.Truncated {
		truncNote = ", truncated=true"
	}
	return fmt.Sprintf("\n#### Scoped Diff (%s, %d bytes%s)\n```diff\n%s\n```\n", sum, att.TotalBytes, truncNote, strings.TrimRight(att.Diff, "\n"))
}

func sliceArtifactBytes(raw []byte, offset, maxBytes int) ([]byte, bool) {
	if offset < 0 {
		offset = 0
	}
	if offset >= len(raw) {
		return []byte{}, false
	}
	sub := raw[offset:]
	if maxBytes > 0 && len(sub) > maxBytes {
		return sub[:maxBytes], true
	}
	return sub, false
}

func (e *Executor) dispatchBlackboardPut(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	var req swarm.PutBlackboardRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	entry, warnings, err := e.Swarms.PutBlackboardEntryWithWarnings(ctx, req)
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Recorded Blackboard entry `%s` (#%d, kind=%s, domain=%s, status=%s, sha256=`%.12s`): %s",
		entry.ID, entry.Seq, entry.Kind, nonEmpty(entry.Domain, "-"), entry.Status, entry.EntrySHA256, entry.Title)
	if req.PromoteToParent && len(warnings) == 0 {
		txt += " [promoted to parent]"
	}
	if ch := strArg(args, "notify_channel"); ch != "" {
		txt += fmt.Sprintf(" [notified #%s]", ch)
	}
	if len(warnings) > 0 {
		for _, w := range warnings {
			txt += "\nWarning: " + w
		}
		return map[string]any{"entry": entry, "warnings": warnings}, txt, nil
	}
	return entry, txt, nil
}

func (e *Executor) dispatchBlackboardQuery(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	var req swarm.QueryBlackboardRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	if req.FilePrefix == "" {
		req.FilePrefix = nonEmpty(strArg(args, "file"), strArg(args, "file_prefix"))
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	entries, err := e.Swarms.QueryBlackboard(req)
	if err != nil {
		return nil, "", err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Blackboard query returned **%d** entry(s):\n", len(entries))
	for _, en := range entries {
		fmt.Fprintf(&b, "- **#%d** `%s` [%s/%s · %s] @%s: %s",
			en.Seq, en.ID, en.Kind, nonEmpty(en.Domain, "-"), en.Status, en.Author, en.Title)
		if len(en.Files) > 0 {
			fmt.Fprintf(&b, " (files=%s)", strings.Join(en.Files, ","))
		}
		if en.SupersedesID != "" {
			fmt.Fprintf(&b, " (supersedes=%s)", en.SupersedesID)
		}
		b.WriteString("\n")
		if strings.TrimSpace(en.Body) != "" {
			fmt.Fprintf(&b, "  > %s\n", en.Body)
		}
	}
	return map[string]any{"count": len(entries), "entries": entries}, b.String(), nil
}
