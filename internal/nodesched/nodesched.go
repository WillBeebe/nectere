// Package nodesched implements Kubernetes-inspired node labels, taints,
// tolerations, and label selectors for Nectere Comlink mesh scheduling.
// It is a dependency-free leaf package shared by comlinkbridge, swarm, and mcp.
package nodesched

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const (
	// SystemLabelPrefix is reserved for coordinator-derived labels.
	SystemLabelPrefix = "nectere.io/"

	// TaintEffectNoSchedule makes a host ineligible unless tolerated.
	TaintEffectNoSchedule = "NoSchedule"
	// TaintEffectPreferNoSchedule penalizes a host unless tolerated.
	TaintEffectPreferNoSchedule = "PreferNoSchedule"

	// MaxNodeLabels bounds labels per node.
	MaxNodeLabels = 64
	// MaxNodeTaints bounds taints per node.
	MaxNodeTaints = 16

	maxLabelNameLen   = 63
	maxLabelPrefixLen = 253
	maxLabelValueLen  = 63
	maxSelectorTerms  = 32
)

// NodeTaint repels workloads that do not tolerate it.
type NodeTaint struct {
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Effect string `json:"effect"`
}

// String renders the taint in "key=value:Effect" form.
func (t NodeTaint) String() string {
	if t.Value != "" {
		return t.Key + "=" + t.Value + ":" + t.Effect
	}
	return t.Key + ":" + t.Effect
}

// NodeToleration allows scheduling onto hosts carrying a matching taint.
type NodeToleration struct {
	Key      string // empty with Operator "Exists" tolerates every taint
	Operator string // "Equal" | "Exists"
	Value    string
	Effect   string // empty tolerates every effect
}

// SelectorOp is a label selector requirement operator.
type SelectorOp string

const (
	SelectorOpEquals       SelectorOp = "="
	SelectorOpNotEquals    SelectorOp = "!="
	SelectorOpIn           SelectorOp = "in"
	SelectorOpNotIn        SelectorOp = "notin"
	SelectorOpExists       SelectorOp = "exists"
	SelectorOpDoesNotExist SelectorOp = "!exists"
	SelectorOpGt           SelectorOp = ">"
	SelectorOpLt           SelectorOp = "<"
)

// SelectorRequirement is one AND-ed term of a NodeSelector.
type SelectorRequirement struct {
	Key    string
	Op     SelectorOp
	Values []string
}

// NodeSelector is a conjunction of label requirements (Kubernetes selector syntax).
type NodeSelector struct {
	Requirements []SelectorRequirement
	raw          string
}

// Empty reports whether the selector matches every node.
func (s *NodeSelector) Empty() bool { return s == nil || len(s.Requirements) == 0 }

// String returns the original selector text.
func (s *NodeSelector) String() string {
	if s == nil {
		return ""
	}
	return s.raw
}

// Matches reports whether labels satisfy every requirement.
func (s *NodeSelector) Matches(labels map[string]string) bool {
	if s.Empty() {
		return true
	}
	for _, r := range s.Requirements {
		v, ok := labels[r.Key]
		switch r.Op {
		case SelectorOpEquals:
			if !ok || v != r.Values[0] {
				return false
			}
		case SelectorOpNotEquals:
			if ok && v == r.Values[0] {
				return false
			}
		case SelectorOpIn:
			if !ok || !containsString(r.Values, v) {
				return false
			}
		case SelectorOpNotIn:
			if ok && containsString(r.Values, v) {
				return false
			}
		case SelectorOpExists:
			if !ok {
				return false
			}
		case SelectorOpDoesNotExist:
			if ok {
				return false
			}
		case SelectorOpGt, SelectorOpLt:
			if !ok {
				return false
			}
			have, err1 := strconv.ParseFloat(v, 64)
			want, err2 := strconv.ParseFloat(r.Values[0], 64)
			if err1 != nil || err2 != nil {
				return false
			}
			if r.Op == SelectorOpGt && !(have > want) {
				return false
			}
			if r.Op == SelectorOpLt && !(have < want) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func containsString(list []string, v string) bool {
	for _, s := range list {
		if s == v {
			return true
		}
	}
	return false
}

// ParseNodeSelector parses Kubernetes-style selector text, e.g.
//
//	"nectere.io/size=large,team in (raj,wbeebe),!dedicated,nectere.io/cpu-cores>16"
//
// Supported terms: k=v, k==v, k!=v, k in (a,b), k notin (a,b), k, !k, k>N, k<N.
func ParseNodeSelector(raw string) (*NodeSelector, error) {
	raw = strings.TrimSpace(raw)
	sel := &NodeSelector{raw: raw}
	if raw == "" {
		return sel, nil
	}
	terms, err := splitSelectorTerms(raw)
	if err != nil {
		return nil, err
	}
	if len(terms) > maxSelectorTerms {
		return nil, fmt.Errorf("node selector has %d terms (max %d)", len(terms), maxSelectorTerms)
	}
	for _, term := range terms {
		req, err := parseSelectorTerm(term)
		if err != nil {
			return nil, err
		}
		sel.Requirements = append(sel.Requirements, req)
	}
	return sel, nil
}

func splitSelectorTerms(raw string) ([]string, error) {
	var terms []string
	depth := 0
	start := 0
	for i, r := range raw {
		switch r {
		case '(':
			depth++
			if depth > 1 {
				return nil, fmt.Errorf("nested parentheses in node selector %q", raw)
			}
		case ')':
			depth--
			if depth < 0 {
				return nil, fmt.Errorf("unbalanced parentheses in node selector %q", raw)
			}
		case ',':
			if depth == 0 {
				terms = append(terms, strings.TrimSpace(raw[start:i]))
				start = i + 1
			}
		}
	}
	if depth != 0 {
		return nil, fmt.Errorf("unbalanced parentheses in node selector %q", raw)
	}
	terms = append(terms, strings.TrimSpace(raw[start:]))
	for _, t := range terms {
		if t == "" {
			return nil, fmt.Errorf("empty term in node selector %q", raw)
		}
	}
	return terms, nil
}

func parseSelectorTerm(term string) (SelectorRequirement, error) {
	lower := strings.ToLower(term)
	for _, kw := range []struct {
		word string
		op   SelectorOp
	}{{" notin ", SelectorOpNotIn}, {" in ", SelectorOpIn}} {
		if idx := strings.Index(lower, kw.word); idx > 0 {
			key := strings.TrimSpace(term[:idx])
			rest := strings.TrimSpace(term[idx+len(kw.word):])
			if !strings.HasPrefix(rest, "(") || !strings.HasSuffix(rest, ")") {
				return SelectorRequirement{}, fmt.Errorf("selector term %q: %s values must be parenthesized", term, strings.TrimSpace(kw.word))
			}
			inner := strings.TrimSpace(rest[1 : len(rest)-1])
			if inner == "" {
				return SelectorRequirement{}, fmt.Errorf("selector term %q: empty value set", term)
			}
			var vals []string
			for _, v := range strings.Split(inner, ",") {
				v = strings.TrimSpace(v)
				if err := ValidateLabelValue(v); err != nil {
					return SelectorRequirement{}, fmt.Errorf("selector term %q: %w", term, err)
				}
				vals = append(vals, v)
			}
			if len(vals) == 0 {
				return SelectorRequirement{}, fmt.Errorf("selector term %q: empty value set", term)
			}
			if err := ValidateLabelKey(key); err != nil {
				return SelectorRequirement{}, fmt.Errorf("selector term %q: %w", term, err)
			}
			return SelectorRequirement{Key: key, Op: kw.op, Values: vals}, nil
		}
	}
	for _, op := range []SelectorOp{"!=", "==", "=", ">", "<"} {
		if idx := strings.Index(term, string(op)); idx > 0 {
			key := strings.TrimSpace(term[:idx])
			val := strings.TrimSpace(term[idx+len(op):])
			if err := ValidateLabelKey(key); err != nil {
				return SelectorRequirement{}, fmt.Errorf("selector term %q: %w", term, err)
			}
			norm := op
			if op == "==" {
				norm = SelectorOpEquals
			}
			if norm == SelectorOpGt || norm == SelectorOpLt {
				if _, err := strconv.ParseFloat(val, 64); err != nil {
					return SelectorRequirement{}, fmt.Errorf("selector term %q: %s needs a number", term, op)
				}
			} else if err := ValidateLabelValue(val); err != nil {
				return SelectorRequirement{}, fmt.Errorf("selector term %q: %w", term, err)
			}
			return SelectorRequirement{Key: key, Op: norm, Values: []string{val}}, nil
		}
	}
	if strings.HasPrefix(term, "!") {
		key := strings.TrimSpace(term[1:])
		if err := ValidateLabelKey(key); err != nil {
			return SelectorRequirement{}, fmt.Errorf("selector term %q: %w", term, err)
		}
		return SelectorRequirement{Key: key, Op: SelectorOpDoesNotExist}, nil
	}
	if err := ValidateLabelKey(term); err != nil {
		return SelectorRequirement{}, fmt.Errorf("selector term %q: %w", term, err)
	}
	return SelectorRequirement{Key: term, Op: SelectorOpExists}, nil
}

func IsLabelNameChar(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.'
}

func ValidateLabelKey(key string) error {
	if key == "" {
		return errors.New("empty label key")
	}
	name := key
	if idx := strings.LastIndexByte(key, '/'); idx >= 0 {
		prefix := key[:idx]
		name = key[idx+1:]
		if prefix == "" || len(prefix) > maxLabelPrefixLen {
			return fmt.Errorf("invalid label key prefix in %q", key)
		}
		for _, r := range prefix {
			if !IsLabelNameChar(r) && r != '/' {
				return fmt.Errorf("invalid character %q in label key %q", r, key)
			}
		}
	}
	if name == "" || len(name) > maxLabelNameLen {
		return fmt.Errorf("invalid label key name in %q", key)
	}
	for _, r := range name {
		if !IsLabelNameChar(r) {
			return fmt.Errorf("invalid character %q in label key %q", r, key)
		}
	}
	return nil
}

func ValidateLabelValue(v string) error {
	if len(v) > maxLabelValueLen {
		return fmt.Errorf("label value %q too long", v)
	}
	for _, r := range v {
		if !IsLabelNameChar(r) {
			return fmt.Errorf("invalid character %q in label value %q", r, v)
		}
	}
	return nil
}

// ParseNodeLabels parses "k=v,k2=v2" (or "k" meaning k="") into a validated map.
// Keys using the reserved "nectere.io/" prefix are rejected.
func ParseNodeLabels(raw string) (map[string]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		key, val, _ := strings.Cut(part, "=")
		key, val = strings.TrimSpace(key), strings.TrimSpace(val)
		if err := ValidateCustomLabel(key, val); err != nil {
			return nil, err
		}
		out[key] = val
	}
	if len(out) > MaxNodeLabels {
		return nil, fmt.Errorf("too many node labels (%d > %d)", len(out), MaxNodeLabels)
	}
	return out, nil
}

func ValidateCustomLabel(key, val string) error {
	if err := ValidateLabelKey(key); err != nil {
		return err
	}
	if strings.HasPrefix(key, SystemLabelPrefix) {
		return fmt.Errorf("label key %q uses reserved prefix %q", key, SystemLabelPrefix)
	}
	return ValidateLabelValue(val)
}

// ParseNodeTaints parses "k=v:NoSchedule,k2:PreferNoSchedule".
func ParseNodeTaints(raw string) ([]NodeTaint, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var out []NodeTaint
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		t, err := parseNodeTaint(part)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	if len(out) > MaxNodeTaints {
		return nil, fmt.Errorf("too many node taints (%d > %d)", len(out), MaxNodeTaints)
	}
	return out, nil
}

func parseNodeTaint(s string) (NodeTaint, error) {
	kv, effect, ok := strings.Cut(s, ":")
	if !ok {
		return NodeTaint{}, fmt.Errorf("taint %q needs an effect (key[=value]:NoSchedule|PreferNoSchedule)", s)
	}
	effect = NormalizeTaintEffect(effect)
	if effect == "" {
		return NodeTaint{}, fmt.Errorf("taint %q has an unknown effect", s)
	}
	key, val, _ := strings.Cut(kv, "=")
	key, val = strings.TrimSpace(key), strings.TrimSpace(val)
	if err := ValidateLabelKey(key); err != nil {
		return NodeTaint{}, fmt.Errorf("taint %q: %w", s, err)
	}
	if err := ValidateLabelValue(val); err != nil {
		return NodeTaint{}, fmt.Errorf("taint %q: %w", s, err)
	}
	return NodeTaint{Key: key, Value: val, Effect: effect}, nil
}

func NormalizeTaintEffect(e string) string {
	s := strings.ToLower(strings.TrimSpace(e))
	if len(s) > 2048 || !isPrintableASCIITaint(s) {
		return ""
	}
	in := DefaultDecideTaintEffectInput()
	in.Effect = s
	res, err := DecideTaintEffect(in)
	if err != nil {
		return ""
	}
	switch res {
	case "NoSchedule":
		return TaintEffectNoSchedule
	case "PreferNoSchedule":
		return TaintEffectPreferNoSchedule
	default:
		return ""
	}
}

func isPrintableASCIITaint(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

// ParseNodeTolerations parses "k=v:NoSchedule,k:PreferNoSchedule,k,*".
//   - "k=v[:Effect]" tolerates taint k with value v (Equal).
//   - "k[:Effect]"   tolerates taint k with any value (Exists).
//   - "*"            tolerates every taint.
func ParseNodeTolerations(raw string) ([]NodeToleration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var out []NodeToleration
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if part == "*" {
			out = append(out, NodeToleration{Operator: "Exists"})
			continue
		}
		kv, effect, hasEffect := strings.Cut(part, ":")
		tol := NodeToleration{}
		if hasEffect {
			tol.Effect = NormalizeTaintEffect(effect)
			if tol.Effect == "" {
				return nil, fmt.Errorf("toleration %q has an unknown effect", part)
			}
		}
		key, val, hasVal := strings.Cut(kv, "=")
		tol.Key = strings.TrimSpace(key)
		if err := ValidateLabelKey(tol.Key); err != nil {
			return nil, fmt.Errorf("toleration %q: %w", part, err)
		}
		if hasVal {
			tol.Operator, tol.Value = "Equal", strings.TrimSpace(val)
			if err := ValidateLabelValue(tol.Value); err != nil {
				return nil, fmt.Errorf("toleration %q: %w", part, err)
			}
		} else {
			tol.Operator = "Exists"
		}
		out = append(out, tol)
	}
	return out, nil
}

func (tol NodeToleration) Tolerates(t NodeTaint) bool {
	if tol.Effect != "" && tol.Effect != t.Effect {
		return false
	}
	if tol.Key == "" {
		return tol.Operator == "Exists"
	}
	if tol.Key != t.Key {
		return false
	}
	if tol.Operator == "Exists" {
		return true
	}
	return tol.Value == t.Value
}

func TaintTolerated(t NodeTaint, tols []NodeToleration) bool {
	for _, tol := range tols {
		if tol.Tolerates(t) {
			return true
		}
	}
	return false
}

// ValidatePlacement checks node_selector / preferred_node_selector / tolerations
// syntax at API boundaries (nil when all are valid or empty).
func ValidatePlacement(selector, preferred, tolerations string) error {
	if _, err := ParseNodeSelector(selector); err != nil {
		return fmt.Errorf("node_selector: %w", err)
	}
	if _, err := ParseNodeSelector(preferred); err != nil {
		return fmt.Errorf("preferred_node_selector: %w", err)
	}
	if _, err := ParseNodeTolerations(tolerations); err != nil {
		return fmt.Errorf("tolerations: %w", err)
	}
	return nil
}
