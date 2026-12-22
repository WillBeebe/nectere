package comlinkbridge

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/nodesched"
)

// Node labels, taints, and selectors ("nectere node scheduling").
//
// Parsing/matching lives in the dependency-free internal/nodesched package.
// This file adds the comlinkbridge side:
//
//   - System labels (prefix "nectere.io/") are derived by the scheduling
//     coordinator from verified HostCapacity telemetry. Peers cannot set them.
//   - Self labels / taints are advertised by each host via NECTERE_NODE_LABELS
//     and NECTERE_NODE_TAINTS and travel inside HostCapacity frames.
//   - Operator labels / taints live in a coordinator-local file
//     (NECTERE_NODE_LABELS_FILE) keyed by host label or Comlink peer number and
//     override self labels. Use operator labels for trust-sensitive selectors.
//
// Precedence for a key: system > operator > self.

const (
	// EnvNodeLabels advertises this host's self labels ("k=v,k2=v2").
	EnvNodeLabels = "NECTERE_NODE_LABELS"
	// EnvNodeTaints advertises this host's self taints ("k=v:NoSchedule,k2:PreferNoSchedule").
	EnvNodeTaints = "NECTERE_NODE_TAINTS"
	// EnvNodeLabelsFile points at the coordinator-local operator label file.
	EnvNodeLabelsFile = "NECTERE_NODE_LABELS_FILE"
	// NodeLabelsFileVersion is the operator file schema identifier.
	NodeLabelsFileVersion = "nectere/node-labels/v1"

	// SystemLabelPrefix is reserved for coordinator-derived labels.
	SystemLabelPrefix = nodesched.SystemLabelPrefix
	// TaintEffectNoSchedule / TaintEffectPreferNoSchedule re-export nodesched effects.
	TaintEffectNoSchedule       = nodesched.TaintEffectNoSchedule
	TaintEffectPreferNoSchedule = nodesched.TaintEffectPreferNoSchedule

	// ScoreNodePreferredSelectorBonus is added when PreferredNodeSelector matches.
	ScoreNodePreferredSelectorBonus = 250
	// ScoreNodePreferNoSchedulePenalty is subtracted per untolerated PreferNoSchedule taint.
	ScoreNodePreferNoSchedulePenalty = 300

	nodeLabelsFileMaxBytes = 1 << 20
	nodeLabelsReloadEvery  = 5 * time.Second
	maxLabelNameLen        = 63
)

// NodeTaint, NodeToleration, NodeSelector re-export the nodesched types.
type (
	NodeTaint      = nodesched.NodeTaint
	NodeToleration = nodesched.NodeToleration
	NodeSelector   = nodesched.NodeSelector
)

var (
	ParseNodeSelector    = nodesched.ParseNodeSelector
	ParseNodeLabels      = nodesched.ParseNodeLabels
	ParseNodeTaints      = nodesched.ParseNodeTaints
	ParseNodeTolerations = nodesched.ParseNodeTolerations
)

// nodeLabelOverride is one operator entry in NECTERE_NODE_LABELS_FILE.
type nodeLabelOverride struct {
	Labels map[string]string `json:"labels,omitempty"`
	Taints []string          `json:"taints,omitempty"`
}

type nodeLabelsFile struct {
	Version string                       `json:"version"`
	Nodes   map[string]nodeLabelOverride `json:"nodes"`
}

// operatorNodeConfig is the parsed, validated operator overlay.
type operatorNodeConfig struct {
	labels map[string]map[string]string // node key -> labels
	taints map[string][]NodeTaint       // node key -> taints
	err    error
}

type operatorNodeCache struct {
	mu       sync.Mutex
	path     string
	modTime  time.Time
	size     int64
	checked  time.Time
	snapshot atomic.Pointer[operatorNodeConfig]
}

var globalOperatorNodeCache operatorNodeCache

// InvalidateNodeLabelsCache clears the cached NECTERE_NODE_LABELS_FILE
// snapshot so the next scheduling or diagnostics lookup reloads from disk immediately.
func InvalidateNodeLabelsCache() {
	c := &globalOperatorNodeCache
	c.mu.Lock()
	c.path = ""
	c.modTime = time.Time{}
	c.size = 0
	c.checked = time.Time{}
	c.snapshot.Store(nil)
	c.mu.Unlock()
}

// loadOperatorNodeConfig returns the cached operator overlay, reloading the file
// at most every nodeLabelsReloadEvery when its mtime/size changes.
func loadOperatorNodeConfig(now time.Time) *operatorNodeConfig {
	c := &globalOperatorNodeCache
	path := strings.TrimSpace(os.Getenv(EnvNodeLabelsFile))
	if path == "" {
		return nil
	}
	if snap := c.snapshot.Load(); snap != nil && c.path == path {
		if elapsed := now.Sub(c.checked); elapsed >= 0 && elapsed < nodeLabelsReloadEvery {
			return snap
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if snap := c.snapshot.Load(); snap != nil && c.path == path {
		if elapsed := now.Sub(c.checked); elapsed >= 0 && elapsed < nodeLabelsReloadEvery {
			return snap
		}
	}
	c.checked = now
	st, err := os.Stat(path)
	if err != nil {
		cfg := &operatorNodeConfig{err: fmt.Errorf("read %s: %w", EnvNodeLabelsFile, err)}
		c.path, c.modTime, c.size = path, time.Time{}, 0
		c.snapshot.Store(cfg)
		return cfg
	}
	if snap := c.snapshot.Load(); snap != nil && c.path == path && st.ModTime().Equal(c.modTime) && st.Size() == c.size {
		return snap
	}
	cfg := parseOperatorNodeFile(path, st.Size())
	c.path, c.modTime, c.size = path, st.ModTime(), st.Size()
	c.snapshot.Store(cfg)
	return cfg
}

func parseOperatorNodeFile(path string, size int64) *operatorNodeConfig {
	if size > nodeLabelsFileMaxBytes {
		return &operatorNodeConfig{err: fmt.Errorf("%s exceeds %d bytes", path, nodeLabelsFileMaxBytes)}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return &operatorNodeConfig{err: err}
	}
	cfg, err := ParseOperatorNodeLabels(raw)
	if err != nil {
		return &operatorNodeConfig{err: err}
	}
	return cfg
}

// ParseOperatorNodeLabels validates a nectere/node-labels/v1 document.
func ParseOperatorNodeLabels(raw []byte) (*operatorNodeConfig, error) {
	var doc nodeLabelsFile
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("parse node labels file: %w", err)
	}
	if doc.Version != NodeLabelsFileVersion {
		return nil, fmt.Errorf("node labels file version %q (want %q)", doc.Version, NodeLabelsFileVersion)
	}
	cfg := &operatorNodeConfig{labels: map[string]map[string]string{}, taints: map[string][]NodeTaint{}}
	for node, ov := range doc.Nodes {
		node = strings.TrimSpace(node)
		if node == "" {
			return nil, errors.New("node labels file has an empty node key")
		}
		if len(ov.Labels) > nodesched.MaxNodeLabels {
			return nil, fmt.Errorf("node %q has too many labels", node)
		}
		labels := make(map[string]string, len(ov.Labels))
		for k, v := range ov.Labels {
			if err := nodesched.ValidateCustomLabel(k, v); err != nil {
				return nil, fmt.Errorf("node %q: %w", node, err)
			}
			labels[k] = v
		}
		taints, err := ParseNodeTaints(strings.Join(ov.Taints, ","))
		if err != nil {
			return nil, fmt.Errorf("node %q: %w", node, err)
		}
		cfg.labels[node] = labels
		cfg.taints[node] = taints
	}
	return cfg, nil
}

func (c *operatorNodeConfig) lookup(peerID, hostLabel string) (map[string]string, []NodeTaint) {
	if c == nil || c.err != nil {
		return nil, nil
	}
	var labels map[string]string
	var taints []NodeTaint
	for _, key := range []string{hostLabel, peerID} {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		if l, ok := c.labels[key]; ok {
			if labels == nil {
				labels = map[string]string{}
			}
			for k, v := range l {
				labels[k] = v
			}
		}
		taints = append(taints, c.taints[key]...)
	}
	return labels, taints
}

// localNodeSelfConfig reads NECTERE_NODE_LABELS / NECTERE_NODE_TAINTS for
// advertisement inside HostCapacity, failing closed with NoSchedule taints
// if either environment variable has a syntax error.
func localNodeSelfConfig() (map[string]string, []NodeTaint) {
	labels, taints, _ := localNodeSelfConfigStrict()
	return labels, taints
}

func localNodeSelfConfigStrict() (map[string]string, []NodeTaint, error) {
	var errs []error
	labels, lErr := ParseNodeLabels(os.Getenv(EnvNodeLabels))
	if lErr != nil {
		errs = append(errs, fmt.Errorf("%s: %w", EnvNodeLabels, lErr))
		labels = nil
	}
	taints, tErr := ParseNodeTaints(os.Getenv(EnvNodeTaints))
	if tErr != nil {
		errs = append(errs, fmt.Errorf("%s: %w", EnvNodeTaints, tErr))
		taints = nil
	}
	if len(errs) > 0 {
		if lErr != nil {
			taints = append(taints, NodeTaint{Key: SystemLabelPrefix + "invalid-node-labels", Effect: TaintEffectNoSchedule})
		}
		if tErr != nil {
			taints = append(taints, NodeTaint{Key: SystemLabelPrefix + "invalid-node-taints", Effect: TaintEffectNoSchedule})
		}
		return labels, taints, errors.Join(errs...)
	}
	return labels, taints, nil
}

// operatorNodeLabelsConfigured reports whether NECTERE_NODE_LABELS_FILE is set
// so peer-directory queries bypass pre-scored cache entries that may predate a
// hot-reloaded operator taint or override.
func operatorNodeLabelsConfigured() bool {
	return strings.TrimSpace(os.Getenv(EnvNodeLabelsFile)) != ""
}

// NodeConfigErrors validates node label env/file settings for startup diagnostics.
func NodeConfigErrors() []error {
	var errs []error
	if _, err := ParseNodeLabels(os.Getenv(EnvNodeLabels)); err != nil {
		errs = append(errs, fmt.Errorf("%s: %w", EnvNodeLabels, err))
	}
	if _, err := ParseNodeTaints(os.Getenv(EnvNodeTaints)); err != nil {
		errs = append(errs, fmt.Errorf("%s: %w", EnvNodeTaints, err))
	}
	if cfg := loadOperatorNodeConfig(time.Now()); cfg != nil && cfg.err != nil {
		errs = append(errs, cfg.err)
	}
	return errs
}

func sanitizeLabelName(s string) string {
	s = strings.TrimSpace(s)
	var b strings.Builder
	for _, r := range s {
		if nodesched.IsLabelNameChar(r) {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-._")
	if len(out) > maxLabelNameLen {
		out = out[:maxLabelNameLen]
	}
	return out
}

func boolLabel(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

// nodeSizeClass buckets CPU cores into small (<16), medium (<48), large.
func nodeSizeClass(cores int) string {
	if cores < 0 {
		cores = 0
	}
	res, err := DecideNodeSizeClass(DecideNodeSizeClassInput{
		Cores: uint64(cores),
	})
	if err != nil {
		return "unknown"
	}
	return res
}

// SystemNodeLabels derives coordinator-trusted labels from HostCapacity telemetry.
func SystemNodeLabels(capInfo *HostCapacity, isLocal bool) map[string]string {
	labels := make(map[string]string, 16+len(capInfo.HostKinds)+len(capInfo.AvailableTools))
	if hl := sanitizeLabelName(capInfo.HostLabel); hl != "" {
		labels[SystemLabelPrefix+"host"] = hl
	}
	role := strings.ToLower(strings.TrimSpace(capInfo.RoleHint))
	if role == "" {
		role = "general"
	}
	labels[SystemLabelPrefix+"role"] = sanitizeLabelName(role)
	if isLocal {
		labels[SystemLabelPrefix+"locality"] = "local"
	} else {
		labels[SystemLabelPrefix+"locality"] = "remote"
	}
	labels[SystemLabelPrefix+"size"] = nodeSizeClass(capInfo.CPUCores)
	if capInfo.CPUCores > 0 {
		labels[SystemLabelPrefix+"cpu-cores"] = strconv.Itoa(capInfo.CPUCores)
	}
	if capInfo.MemTotalBytes > 0 {
		labels[SystemLabelPrefix+"mem-gib"] = strconv.FormatUint(capInfo.MemTotalBytes>>30, 10)
	}
	labels[SystemLabelPrefix+"git-ref"] = boolLabel(capInfo.SupportsGitRefRemote)
	labels[SystemLabelPrefix+"dual-lane"] = boolLabel(capInfo.DualLaneReady)
	if capInfo.GoCacheWarm {
		labels[SystemLabelPrefix+"gocache"] = "warm"
	} else {
		labels[SystemLabelPrefix+"gocache"] = "cold"
	}
	labels[SystemLabelPrefix+"accepts-work"] = boolLabel(isLocal || capInfo.AcceptsSelf)
	for _, hk := range capInfo.HostKinds {
		if n := sanitizeLabelName(strings.ToLower(hk)); n != "" {
			labels[SystemLabelPrefix+"host-kind."+n] = "true"
		}
	}
	for _, tool := range capInfo.AvailableTools {
		if n := sanitizeLabelName(tool); n != "" {
			labels[SystemLabelPrefix+"tool."+n] = "true"
		}
	}
	for _, c := range capInfo.Capabilities {
		if n := sanitizeLabelName(c); n != "" {
			labels[SystemLabelPrefix+"capability."+n] = "true"
		}
	}
	return labels
}

// EffectiveNode returns merged labels (system > operator > self) and taints
// (self + operator) for one host candidate.
func EffectiveNode(peerID string, capInfo *HostCapacity, isLocal bool, now time.Time) (map[string]string, []NodeTaint) {
	labels := make(map[string]string)
	selfLabels, selfTaints := capInfo.Labels, capInfo.Taints
	if isLocal && len(selfLabels) == 0 && len(selfTaints) == 0 {
		selfLabels, selfTaints = localNodeSelfConfig()
	}
	// Self-advertised values are peer-controlled: drop oversized sets entirely
	// rather than admitting an arbitrary subset.
	if len(selfLabels) > nodesched.MaxNodeLabels {
		selfLabels = nil
	}
	if len(selfTaints) > nodesched.MaxNodeTaints {
		selfTaints = nil
	}
	for k, v := range selfLabels {
		if nodesched.ValidateCustomLabel(k, v) == nil {
			labels[k] = v
		}
	}
	opLabels, opTaints := loadOperatorNodeConfig(now).lookup(peerID, capInfo.HostLabel)
	for k, v := range opLabels {
		labels[k] = v
	}
	for k, v := range SystemNodeLabels(capInfo, isLocal) {
		labels[k] = v
	}
	taints := make([]NodeTaint, 0, len(selfTaints)+len(opTaints))
	for _, t := range selfTaints {
		if nodesched.NormalizeTaintEffect(t.Effect) != "" && nodesched.ValidateLabelKey(t.Key) == nil {
			taints = append(taints, t)
		}
	}
	taints = append(taints, opTaints...)
	return labels, taints
}

// nodePlacement is the parsed scheduling intent attached to a TaskProfile.
type nodePlacement struct {
	selector    *NodeSelector
	preferred   *NodeSelector
	tolerations []NodeToleration
	err         error
}

func (p *nodePlacement) active() bool {
	return p != nil && (p.err != nil || !p.selector.Empty() || !p.preferred.Empty() || len(p.tolerations) > 0)
}

func parseNodePlacement(selector, preferred, tolerations string) nodePlacement {
	var out nodePlacement
	var err error
	if out.selector, err = ParseNodeSelector(selector); err != nil {
		out.err = fmt.Errorf("node_selector: %w", err)
		return out
	}
	if out.preferred, err = ParseNodeSelector(preferred); err != nil {
		out.err = fmt.Errorf("preferred_node_selector: %w", err)
		return out
	}
	if out.tolerations, err = ParseNodeTolerations(tolerations); err != nil {
		out.err = fmt.Errorf("tolerations: %w", err)
	}
	return out
}

// ValidateNodePlacement checks selector / preferred selector / toleration syntax
// for API-boundary validation (returns nil when all are valid or empty).
func ValidateNodePlacement(selector, preferred, tolerations string) error {
	p := parseNodePlacement(selector, preferred, tolerations)
	return p.err
}

// evaluateNodePlacement applies selector, taints, and preferences to one host.
// Returns a score delta and a fail-closed reject reason ("" when eligible).
func evaluateNodePlacement(h *HostCandidate, placement *nodePlacement, now time.Time) (int64, string) {
	if placement != nil && placement.err != nil {
		return 0, "invalid_node_placement"
	}
	cfg := loadOperatorNodeConfig(now)
	if cfg != nil && cfg.err != nil {
		return 0, "invalid_node_config"
	}
	hasLocalTaints := false
	if h.IsLocal {
		_, selfTaints, err := localNodeSelfConfigStrict()
		if err != nil {
			return 0, "invalid_node_config"
		}
		hasLocalTaints = len(selfTaints) > 0
	}
	capInfo := &h.Capacity
	needLabels := placement.active()
	if !needLabels && len(capInfo.Taints) == 0 && !hasLocalTaints && (cfg == nil || len(cfg.taints) == 0) {
		return 0, ""
	}
	labels, taints := EffectiveNode(h.PeerID, capInfo, h.IsLocal, now)
	var tols []NodeToleration
	if placement != nil {
		tols = placement.tolerations
	}
	var delta int64
	for _, t := range taints {
		if nodesched.TaintTolerated(t, tols) {
			continue
		}
		switch t.Effect {
		case TaintEffectNoSchedule:
			return 0, "untolerated_taint"
		case TaintEffectPreferNoSchedule:
			delta -= ScoreNodePreferNoSchedulePenalty
		}
	}
	if placement != nil {
		if !placement.selector.Matches(labels) {
			return 0, "node_selector_mismatch"
		}
		if !placement.preferred.Empty() && placement.preferred.Matches(labels) {
			delta += ScoreNodePreferredSelectorBonus
		}
	}
	return delta, ""
}

// SortedLabelPairs renders labels as sorted "k=v" strings.
func SortedLabelPairs(labels map[string]string, includeSystem bool) []string {
	out := make([]string, 0, len(labels))
	for k, v := range labels {
		if !includeSystem && strings.HasPrefix(k, SystemLabelPrefix) {
			continue
		}
		out = append(out, k+"="+v)
	}
	sort.Strings(out)
	return out
}

// TaintStrings renders taints as "k=v:Effect" strings.
func TaintStrings(taints []NodeTaint) []string {
	out := make([]string, 0, len(taints))
	for _, t := range taints {
		out = append(out, t.String())
	}
	return out
}
