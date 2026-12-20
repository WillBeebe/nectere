package swarm

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/internal/buildbroker"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// VerifyReceiptSlotName is the server-generated content-addressed artifact slot
	// carrying the Ed25519-signed BuildBroker ExecutionReceipt attached on ReportWork.
	VerifyReceiptSlotName = "verify_receipt"

	// VerifyReceiptMediaType is the MIME type for ReportVerifyReceipt JSON payloads.
	VerifyReceiptMediaType = "application/vnd.nectere.verify-receipt+json"

	// ReportVerifyReceiptSchema is the versioned schema identifier for auto-verify receipts.
	ReportVerifyReceiptSchema = "nectere/report-verify-receipt/v1"

	// AutoVerifyOnReportEnv controls engine-side BuildBroker auto-verification on ReportWork.
	// Enabled by default whenever a BuildBroker is attached; set to "0" to disable,
	// or "vet" to run go vet instead of go test -count=1 -short.
	AutoVerifyOnReportEnv = "NECTERE_AUTO_VERIFY_ON_REPORT"

	// AutoVerifyTimeoutSecEnv optionally bounds auto-verification timeout in seconds [5..300].
	AutoVerifyTimeoutSecEnv = "NECTERE_AUTO_VERIFY_TIMEOUT_SEC"

	defaultAutoVerifyTimeout = 60 * time.Second
	minAutoVerifyTimeout     = 5 * time.Second
	maxAutoVerifyTimeout     = 300 * time.Second
	maxAutoVerifyPackages    = 8
)

var (
	managerBuildBrokersMu sync.RWMutex
	managerBuildBrokers   = make(map[weak.Pointer[Manager]]*buildbroker.Broker)
)

func cleanupManagerBuildBroker(key weak.Pointer[Manager]) {
	managerBuildBrokersMu.Lock()
	delete(managerBuildBrokers, key)
	managerBuildBrokersMu.Unlock()
}

// SetBuildBroker attaches or clears the Phase 0B single-flight BuildBroker used
// for zero-LLM-token auto-verification receipts on ReportWork.
func (m *Manager) SetBuildBroker(b *buildbroker.Broker) {
	if m == nil {
		return
	}
	key := weak.Make(m)
	managerBuildBrokersMu.Lock()
	if b == nil {
		delete(managerBuildBrokers, key)
		managerBuildBrokersMu.Unlock()
		return
	}
	_, existed := managerBuildBrokers[key]
	managerBuildBrokers[key] = b
	managerBuildBrokersMu.Unlock()
	if !existed {
		runtime.AddCleanup(m, cleanupManagerBuildBroker, key)
	}
}

// BuildBroker returns the Phase 0B BuildBroker attached to this Manager, or nil.
func (m *Manager) BuildBroker() *buildbroker.Broker {
	if m == nil {
		return nil
	}
	key := weak.Make(m)
	managerBuildBrokersMu.RLock()
	b := managerBuildBrokers[key]
	managerBuildBrokersMu.RUnlock()
	return b
}

// ReportVerifyReceipt is the content-addressed JSON evidence record attached to
// TaskTerminalBindingV3.Manifest (slot="verify_receipt") so cross-family
// witnesses share one verified zero-LLM-token BuildBroker execution receipt.
type ReportVerifyReceipt struct {
	SchemaVersion      string                       `json:"schema_version"`
	TaskName           string                       `json:"task_name"`
	Generation         uint64                       `json:"generation"`
	Packages           []string                     `json:"packages"`
	Status             string                       `json:"status"` // "pass" | "fail"
	ExitCode           int                          `json:"exit_code"`
	DurationMs         int64                        `json:"duration_ms"`
	CacheKey           string                       `json:"cache_key,omitempty"`
	CacheHit           bool                         `json:"cache_hit"`
	Coalesced          bool                         `json:"coalesced"`
	BrokerPublicKeyHex string                       `json:"broker_public_key_hex"`
	ReceiptDigest      string                       `json:"receipt_digest"`
	Summary            string                       `json:"summary"`
	Receipt            buildbroker.ExecutionReceipt `json:"receipt"`
}

// ParseReportVerifyReceipt decodes a stored verify_receipt artifact payload.
func ParseReportVerifyReceipt(raw []byte) (ReportVerifyReceipt, error) {
	var att ReportVerifyReceipt
	if err := json.Unmarshal(raw, &att); err != nil {
		return ReportVerifyReceipt{}, fmt.Errorf("decode verify_receipt: %w", err)
	}
	if att.SchemaVersion != ReportVerifyReceiptSchema {
		return ReportVerifyReceipt{}, fmt.Errorf("unexpected verify_receipt schema %q", att.SchemaVersion)
	}
	return att, nil
}

// VerifyReportReceipt verifies the embedded Ed25519 BuildBroker signature and
// ReceiptDigest offline using BrokerPublicKeyHex.
func VerifyReportReceipt(att ReportVerifyReceipt) error {
	if att.SchemaVersion != ReportVerifyReceiptSchema {
		return fmt.Errorf("unexpected verify_receipt schema %q", att.SchemaVersion)
	}
	pubKey, err := hex.DecodeString(strings.TrimSpace(att.BrokerPublicKeyHex))
	if err != nil {
		return fmt.Errorf("decode broker_public_key_hex: %w", err)
	}
	if err := buildbroker.VerifyExecutionReceipt(att.Receipt, pubKey); err != nil {
		return err
	}
	wantDigest := nex.Hash(att.Receipt)
	if att.ReceiptDigest != "" && att.ReceiptDigest != wantDigest {
		return fmt.Errorf("verify_receipt digest mismatch: got %q want %q", att.ReceiptDigest, wantDigest)
	}
	return nil
}

func autoVerifyOnReportMode() (enabled bool, vetOnly bool) {
	raw := strings.TrimSpace(strings.ToLower(os.Getenv(AutoVerifyOnReportEnv)))
	switch raw {
	case "0", "false", "off":
		return false, false
	case "vet":
		return true, true
	default:
		return true, false
	}
}

func autoVerifyTimeout() time.Duration {
	raw := strings.TrimSpace(os.Getenv(AutoVerifyTimeoutSecEnv))
	if raw == "" {
		return defaultAutoVerifyTimeout
	}
	sec, err := strconv.Atoi(raw)
	if err != nil || sec <= 0 {
		return defaultAutoVerifyTimeout
	}
	d := time.Duration(sec) * time.Second
	if d < minAutoVerifyTimeout {
		return minAutoVerifyTimeout
	}
	if d > maxAutoVerifyTimeout {
		return maxAutoVerifyTimeout
	}
	return d
}

func resolveWorkspaceRootURI(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(s, "file://") {
		if u, err := url.Parse(s); err == nil && u.Path != "" {
			return filepath.Clean(u.Path)
		}
		return filepath.Clean(strings.TrimPrefix(s, "file://"))
	}
	return filepath.Clean(s)
}

func resolveTaskWorkspaceAndBaseRefLocked(ls *liveSwarm, mem *MemberRecord) (wsRoot, baseRef string) {
	if mem != nil && mem.Worktree != nil && strings.TrimSpace(mem.Worktree.Path) != "" {
		return resolveWorkspaceRootURI(mem.Worktree.Path),
			firstNonEmptyStr(strings.TrimSpace(mem.Worktree.SnapshotParent), strings.TrimSpace(mem.Worktree.BaseCommit))
	}
	if ls != nil {
		if uris := ls.aggregate.WorkspaceURIs(); len(uris) > 0 {
			return resolveWorkspaceRootURI(uris[0]), ""
		}
	}
	return "", ""
}

func cleanRelativeOwnedPath(raw string) (string, bool) {
	p := strings.TrimSpace(strings.ReplaceAll(raw, `\`, "/"))
	if p == "" || strings.IndexByte(p, 0) >= 0 {
		return "", false
	}
	for strings.HasPrefix(p, "./") {
		p = strings.TrimPrefix(p, "./")
	}
	p = strings.TrimSuffix(p, "/")
	if p == "" || p == "." {
		return ".", true
	}
	if strings.HasPrefix(p, "/") || strings.HasPrefix(p, "-") || filepath.IsAbs(p) {
		return "", false
	}
	if len(p) >= 2 && p[1] == ':' {
		return "", false
	}
	clean := path.Clean(p)
	if clean == ".." || strings.HasPrefix(clean, "../") || strings.Contains(clean, "/../") || strings.HasSuffix(clean, "/..") {
		return "", false
	}
	return clean, true
}

func dirHasGoFiles(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".go") {
			return true
		}
	}
	return false
}

// affectedGoPackages derives a sorted, deduplicated, bounded list of Go package
// patterns (e.g. "./internal/swarm", ".") from a task's owned_paths.
func affectedGoPackages(wsRoot string, ownedPaths []string) []string {
	if len(ownedPaths) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(ownedPaths))
	var pkgs []string
	addPkg := func(dir string) {
		pkg := "."
		if dir != "" && dir != "." {
			pkg = "./" + dir
		}
		if !seen[pkg] {
			seen[pkg] = true
			pkgs = append(pkgs, pkg)
		}
	}
	for _, raw := range ownedPaths {
		trimmed := strings.TrimSpace(strings.ReplaceAll(raw, `\`, "/"))
		isGlob := false
		for _, suffix := range []string{"/**/*", "/**", "/...", "/*"} {
			if strings.HasSuffix(trimmed, suffix) {
				trimmed = strings.TrimSuffix(trimmed, suffix)
				isGlob = true
				break
			}
		}
		if trimmed == "**" || trimmed == "..." || trimmed == "*" {
			trimmed = "."
			isGlob = true
		}
		clean, ok := cleanRelativeOwnedPath(trimmed)
		if !ok {
			continue
		}
		if strings.HasSuffix(clean, ".go") {
			addPkg(path.Dir(clean))
			continue
		}
		if wsRoot == "" {
			continue
		}
		candidateDir := wsRoot
		if clean != "." {
			candidateDir = filepath.Join(wsRoot, filepath.FromSlash(clean))
		}
		if isGlob || dirHasGoFiles(candidateDir) {
			if dirHasGoFiles(candidateDir) {
				addPkg(clean)
			}
		}
	}
	if len(pkgs) == 0 {
		return nil
	}
	slices.Sort(pkgs)
	if len(pkgs) > maxAutoVerifyPackages {
		pkgs = pkgs[:maxAutoVerifyPackages]
	}
	return pkgs
}

func buildAutoVerifyArgv(pkgs []string, vetOnly bool) []string {
	if vetOnly {
		out := make([]string, 0, 2+len(pkgs))
		out = append(out, "go", "vet")
		return append(out, pkgs...)
	}
	out := make([]string, 0, 4+len(pkgs))
	out = append(out, "go", "test", "-count=1", "-short")
	return append(out, pkgs...)
}

// maybeAutoVerifyOnReport executes one bounded zero-LLM-token BuildBroker run
// for the Go packages owned by the reported task (strictly outside ls.mu),
// verifies the Ed25519 signature, and stores the signed ReportVerifyReceipt in
// arts for binding into TaskTerminalBindingV3.Manifest.
func (m *Manager) maybeAutoVerifyOnReport(
	arts *ArtifactStore,
	swarmID, taskName string,
	generation uint64,
	outcome nex.WorkOutcome,
	readOnly bool,
	wsRoot string,
	ownedPaths []string,
) (*ReportVerifyReceipt, nex.ArtifactRef, error) {
	if m == nil || arts == nil || outcome != nex.WorkCompleted || readOnly || strings.TrimSpace(wsRoot) == "" {
		return nil, nex.ArtifactRef{}, nil
	}
	broker := m.BuildBroker()
	if broker == nil {
		return nil, nex.ArtifactRef{}, nil
	}
	enabled, vetOnly := autoVerifyOnReportMode()
	if !enabled {
		return nil, nex.ArtifactRef{}, nil
	}
	pkgs := affectedGoPackages(wsRoot, ownedPaths)
	if len(pkgs) == 0 {
		return nil, nex.ArtifactRef{}, nil
	}

	timeout := autoVerifyTimeout()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	argv := buildAutoVerifyArgv(pkgs, vetOnly)
	res, err := broker.Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsRoot,
		Argv:         argv,
		Timeout:      timeout,
	})
	if err != nil {
		return nil, nex.ArtifactRef{}, fmt.Errorf("buildbroker auto-verify %s/%s: %w", swarmID, taskName, err)
	}
	pubKey := broker.PublicKey()
	if err := buildbroker.VerifyExecutionReceipt(res.Receipt, pubKey); err != nil {
		return nil, nex.ArtifactRef{}, fmt.Errorf("verify buildbroker receipt %s/%s: %w", swarmID, taskName, err)
	}

	status := "pass"
	statusTag := "PASS"
	if res.Receipt.ExitCode != 0 {
		status = "fail"
		statusTag = "FAIL"
	}
	cmdStr := strings.Join(res.Receipt.CommandArgv, " ")
	receiptDigest := nex.Hash(res.Receipt)
	summary := fmt.Sprintf("BuildBroker [%s exit=%d, %dms, cache_hit=%t]: %s (runner=%s, tree=%.12s)",
		statusTag, res.Receipt.ExitCode, res.Receipt.DurationMs, res.CacheHit, cmdStr,
		res.Receipt.RunnerID, res.Receipt.TreeSHA256)

	att := ReportVerifyReceipt{
		SchemaVersion:      ReportVerifyReceiptSchema,
		TaskName:           taskName,
		Generation:         generation,
		Packages:           pkgs,
		Status:             status,
		ExitCode:           res.Receipt.ExitCode,
		DurationMs:         res.Receipt.DurationMs,
		CacheKey:           res.CacheKey,
		CacheHit:           res.CacheHit,
		Coalesced:          res.Coalesced,
		BrokerPublicKeyHex: hex.EncodeToString(pubKey),
		ReceiptDigest:      receiptDigest,
		Summary:            summary,
		Receipt:            res.Receipt.Clone(),
	}
	raw, err := json.Marshal(att)
	if err != nil {
		return nil, nex.ArtifactRef{}, fmt.Errorf("marshal verify_receipt: %w", err)
	}
	ref, err := arts.Put(raw, VerifyReceiptMediaType)
	if err != nil {
		return nil, nex.ArtifactRef{}, fmt.Errorf("store verify_receipt: %w", err)
	}
	if ref.Digest == "" {
		return nil, nex.ArtifactRef{}, errors.New("stored verify_receipt has empty digest")
	}
	return &att, ref, nil
}

func formatAutoVerifyWakeHint(vr *ReportVerifyReceipt, ref nex.ArtifactRef) string {
	if vr == nil || ref.Digest == "" {
		return ""
	}
	shortDig := ref.Digest
	if len(shortDig) > 12 {
		shortDig = shortDig[:12]
	}
	return fmt.Sprintf(" | Auto-Verify: %s [slot=%q, sha256=%s]", vr.Summary, VerifyReceiptSlotName, shortDig)
}
