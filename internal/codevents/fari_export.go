package codevents

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

var safeIdentRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

type eventGroupKey struct {
	component, action, outcome string
}

type eventGroup struct {
	key        eventGroupKey
	target     string
	count      int64
	lastMs     int64
	lastDigest string
}

// ExportFari renders a deterministic, standalone Fari 2 program summarizing
// verified actionable events grouped by (component, action, outcome, target).
// The output passes `faric check` directly and can be shared, replayed, or
// fed into an optimizer/LLM without leaking raw payloads or paths.
func ExportFari(envelopes []Envelope, decisionName string) (string, error) {
	if decisionName == "" {
		decisionName = "observed_signal"
	}
	if !safeIdentRe.MatchString(decisionName) {
		return "", fmt.Errorf("codevents: invalid decision name %q", decisionName)
	}
	groups := make(map[eventGroupKey]*eventGroup)
	var total int64
	for _, env := range envelopes {
		if err := env.Verify(); err != nil {
			continue
		}
		r := env.Record
		c := r.Count
		if c <= 0 {
			c = 1
		}
		total += c
		k := eventGroupKey{
			component: r.Component,
			action:    r.Action,
			outcome:   r.Outcome,
		}
		g := groups[k]
		if g == nil {
			g = &eventGroup{key: k, target: r.CodifyTarget}
			groups[k] = g
		} else if g.target == "" && r.CodifyTarget != "" {
			g.target = r.CodifyTarget
		}
		g.count += c
		if r.ObservedAtUnixMs >= g.lastMs {
			g.lastMs = r.ObservedAtUnixMs
			if d, err := env.Digest(); err == nil && len(d) >= 12 {
				g.lastDigest = d[:12]
			}
		}
	}
	keys := make([]eventGroupKey, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].component != keys[j].component {
			return keys[i].component < keys[j].component
		}
		if keys[i].action != keys[j].action {
			return keys[i].action < keys[j].action
		}
		return keys[i].outcome < keys[j].outcome
	})

	var sb strings.Builder
	sb.WriteString("fari 2\n")
	fmt.Fprintf(&sb, "# Generated codifiable telemetry export (%d verified envelopes, %d total events, %d unique signals).\n",
		len(envelopes), total, len(keys))
	sb.WriteString("# Spoken config snapshot: review, verify with `faric check`, or import into a policy optimizer.\n\n")

	fmt.Fprintf(&sb, "decision %s\n", decisionName)
	sb.WriteString("    input component \"\"\n")
	sb.WriteString("    input action \"\"\n")
	sb.WriteString("    input outcome \"\"\n\n")
	sb.WriteString("    match component | action | outcome\n")
	for _, k := range keys {
		g := groups[k]
		target := g.target
		if target == "" {
			target = TargetProtocolPolicy
		}
		why := fmt.Sprintf("count=%d target=%s last_ms=%d head=%s", g.count, target, g.lastMs, g.lastDigest)
		fmt.Fprintf(&sb, "        %s | %s | %s -> grant %s because %s\n",
			strconv.Quote(k.component),
			strconv.Quote(k.action),
			strconv.Quote(k.outcome),
			strconv.Quote(target),
			strconv.Quote(why),
		)
	}
	sb.WriteString("        _ | _ | _ -> grant \"none\" because \"No matching codifiable signal in this snapshot.\"\n")
	sb.WriteString("    end\n")
	sb.WriteString("end\n\n")

	sb.WriteString("decision signal_count\n")
	sb.WriteString("    input component \"\"\n")
	sb.WriteString("    input action \"\"\n")
	sb.WriteString("    input outcome \"\"\n\n")
	sb.WriteString("    match component | action | outcome\n")
	for _, k := range keys {
		g := groups[k]
		fmt.Fprintf(&sb, "        %s | %s | %s -> grant %s because \"observed event count\"\n",
			strconv.Quote(k.component),
			strconv.Quote(k.action),
			strconv.Quote(k.outcome),
			strconv.Quote(strconv.FormatInt(g.count, 10)),
		)
	}
	sb.WriteString("        _ | _ | _ -> grant \"0\" because \"unobserved signal\"\n")
	sb.WriteString("    end\n")
	sb.WriteString("end\n")
	return sb.String(), nil
}

// WriteFariSnapshot exports envelopes to <dir>/latest_events.fari atomically
// and returns the path and SHA-256 hex digest.
func WriteFariSnapshot(dir string, envelopes []Envelope) (string, string, error) {
	src, err := ExportFari(envelopes, "observed_signal")
	if err != nil {
		return "", "", err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", "", err
	}
	outPath := filepath.Join(dir, "latest_events.fari")
	if err := refuseSymlink(outPath); err != nil {
		return "", "", err
	}
	tmp, err := os.CreateTemp(dir, ".events-fari-*")
	if err != nil {
		return "", "", err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return "", "", err
	}
	if _, err := tmp.WriteString(src); err != nil {
		_ = tmp.Close()
		return "", "", err
	}
	if err := tmp.Close(); err != nil {
		return "", "", err
	}
	if err := os.Rename(tmp.Name(), outPath); err != nil {
		return "", "", err
	}
	sum := sha256.Sum256([]byte(src))
	return outPath, hex.EncodeToString(sum[:]), nil
}
