package mcp

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	// ModelIconPackElements renders #3 Cut-Gem Bezel + Twin-Streak Bolt icons in #10 shapes (default).
	ModelIconPackElements = "elements"
	// ModelIconPackPhysics renders #7 Nerd Physics orbital/atomic diagrams inside #10 shapes.
	ModelIconPackPhysics = "physics"
	// ModelIconPackText renders compact legacy model label pills.
	ModelIconPackText = "text"

	// EnvModelIcons specifies the fallback model icon pack when ui_prefs.json is absent.
	EnvModelIcons = "NECTERE_MODEL_ICONS"

	uiPrefsFileName = "ui_prefs.json"
)

// UIPrefs stores persistent UI presentation preferences shared across AuxPane and MCP App cards.
type UIPrefs struct {
	ModelIconPack string `json:"model_icon_pack"`
}

var (
	uiPrefsMu     sync.RWMutex
	uiPrefsTmpSeq atomic.Uint64
)

// IsValidModelIconPack reports whether raw (after trimming and lowercasing)
// matches a supported model icon pack ("elements", "physics", or "text").
func IsValidModelIconPack(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case ModelIconPackElements, ModelIconPackPhysics, ModelIconPackText:
		return true
	default:
		return false
	}
}

// NormalizeModelIconPack normalizes raw into a supported model icon pack,
// falling back to "elements" when empty or unrecognized.
func NormalizeModelIconPack(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case ModelIconPackPhysics:
		return ModelIconPackPhysics
	case ModelIconPackText:
		return ModelIconPackText
	default:
		return ModelIconPackElements
	}
}

// DefaultUIPrefs returns baseline UIPrefs seeded from NECTERE_MODEL_ICONS
// (falling back to "elements" when unset or invalid).
func DefaultUIPrefs() UIPrefs {
	return UIPrefs{
		ModelIconPack: NormalizeModelIconPack(os.Getenv(EnvModelIcons)),
	}
}

// UIPrefsPath returns the ui_prefs.json path under dataDir (or "" when empty).
func UIPrefsPath(dataDir string) string {
	dir := strings.TrimSpace(dataDir)
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, uiPrefsFileName)
}

// LoadUIPrefs loads UIPrefs from filepath.Join(dataDir, "ui_prefs.json"),
// falling back to DefaultUIPrefs() (NECTERE_MODEL_ICONS -> "elements") when
// dataDir is empty, the file is missing/unreadable/corrupt, or model_icon_pack is empty.
func LoadUIPrefs(dataDir string) UIPrefs {
	def := DefaultUIPrefs()
	target := UIPrefsPath(dataDir)
	if target == "" {
		return def
	}

	uiPrefsMu.RLock()
	defer uiPrefsMu.RUnlock()

	info, err := os.Lstat(target)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || info.IsDir() {
		return def
	}
	raw, err := os.ReadFile(target)
	if err != nil || len(bytes.TrimSpace(raw)) == 0 {
		return def
	}
	var disk UIPrefs
	if err := json.Unmarshal(raw, &disk); err != nil {
		return def
	}
	if strings.TrimSpace(disk.ModelIconPack) == "" {
		return def
	}
	return UIPrefs{
		ModelIconPack: NormalizeModelIconPack(disk.ModelIconPack),
	}
}

// SaveUIPrefs atomically persists normalized UIPrefs to
// filepath.Join(dataDir, "ui_prefs.json") with mode 0600.
func SaveUIPrefs(dataDir string, prefs UIPrefs) error {
	target := UIPrefsPath(dataDir)
	if target == "" {
		return errors.New("save ui prefs: data dir is required")
	}
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create ui prefs dir: %w", err)
	}
	norm := UIPrefs{
		ModelIconPack: NormalizeModelIconPack(prefs.ModelIconPack),
	}
	payload, err := json.MarshalIndent(norm, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal ui prefs: %w", err)
	}
	payload = append(payload, '\n')

	uiPrefsMu.Lock()
	defer uiPrefsMu.Unlock()

	if info, err := os.Lstat(target); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return errors.New("refusing to overwrite ui_prefs.json symlink")
		}
		if info.IsDir() {
			return errors.New("refusing to overwrite ui_prefs.json directory")
		}
	}

	tmp := fmt.Sprintf("%s.tmp.%d.%d", target, os.Getpid(), uiPrefsTmpSeq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create ui prefs temp: %w", err)
	}
	if _, werr := f.Write(payload); werr != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("write ui prefs temp: %w", werr)
	}
	if cerr := f.Close(); cerr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("close ui prefs temp: %w", cerr)
	}
	if rerr := os.Rename(tmp, target); rerr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename ui prefs: %w", rerr)
	}
	if chErr := os.Chmod(target, 0o600); chErr != nil {
		return fmt.Errorf("chmod ui prefs: %w", chErr)
	}
	return nil
}
