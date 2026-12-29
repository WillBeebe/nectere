package mcp

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	// ModelIconPackElements renders #3 Cut-Gem Bezel + Twin-Streak Bolt icons in #10 shapes.
	ModelIconPackElements = "elements"
	// ModelIconPackPhysics renders #7 Nerd Physics orbital/atomic diagrams inside #10 shapes (default).
	ModelIconPackPhysics = "physics"
	// ModelIconPackText renders compact legacy model label pills.
	ModelIconPackText = "text"
	// DefaultModelIconPack is the default model icon pack ("physics").
	DefaultModelIconPack = ModelIconPackPhysics

	// EnvModelIcons specifies the fallback model icon pack when ui_prefs.json is absent.
	EnvModelIcons = "NECTERE_MODEL_ICONS"

	// MeshPlacementAutoResource routes light tasks locally while offloading HeavyCompute and degraded hosts.
	MeshPlacementAutoResource = "auto_resource"
	// MeshPlacementPreferMesh biases scheduling toward healthy remote mesh peers.
	MeshPlacementPreferMesh = "prefer_mesh"
	// MeshPlacementLocalOnly disables remote mesh offloading.
	MeshPlacementLocalOnly = "local_only"
	// MeshPlacementMeshOnly requires an eligible remote mesh peer (fail-closed).
	MeshPlacementMeshOnly = "mesh_only"

	// EnvMeshPlacementPolicy specifies the fallback mesh placement policy when ui_prefs.json is absent.
	EnvMeshPlacementPolicy = "NECTERE_MESH_PLACEMENT_POLICY"

	// GraphOrientationTD lays out dependency graphs top-down (default).
	GraphOrientationTD = "TD"
	// GraphOrientationLR lays out dependency graphs left-to-right.
	GraphOrientationLR = "LR"

	// EnvGraphOrientation specifies the fallback graph orientation when ui_prefs.json is absent.
	EnvGraphOrientation = "NECTERE_GRAPH_ORIENTATION"

	// ProgressStyleBreakout renders top-lit beveled LED bricks inside a recessed tray with a bouncing white spark on active tasks (default).
	ProgressStyleBreakout = "breakout"
	// ProgressStyleStudio renders the recessed tray with beveled bricks, diagonal active hatch + spark, and hatched issue sockets.
	ProgressStyleStudio = "studio"
	// ProgressStylePulse renders beveled done bricks, hollow glass channels with bouncing cyan orb on active tasks, and split amber double-pips on issues.
	ProgressStylePulse = "pulse"
	// ProgressStyleEqualizer renders stacked 3-pixel LED equalizer columns inside a recessed rack.
	ProgressStyleEqualizer = "equalizer"
	// ProgressStyleHatch renders beveled bricks inside a hardware tray with moving diagonal cobalt stripes on active tasks.
	ProgressStyleHatch = "hatch"
	// ProgressStyleCharge renders retro beveled 3-step charge cells on active tasks.
	ProgressStyleCharge = "charge"

	// EnvProgressStyle specifies the fallback progress bar style when ui_prefs.json is absent.
	EnvProgressStyle = "NECTERE_PROGRESS_STYLE"

	// GraphBgThemeKrypton renders the living ASCII graph background in Krypton emerald-mint plasma.
	GraphBgThemeKrypton = "krypton"
	// GraphBgThemeHydrogen renders the living ASCII graph background in Hydrogen Balmer rose-crimson plasma.
	GraphBgThemeHydrogen = "hydrogen"
	// GraphBgThemeHelium renders the living ASCII graph background in Helium D3 solar-gold plasma.
	GraphBgThemeHelium = "helium"
	// GraphBgThemeNeon renders the living ASCII graph background in Neon electric vermilion-amber plasma.
	GraphBgThemeNeon = "neon"
	// GraphBgThemeTitanium renders the living ASCII graph background in Titanium sapphire-cobalt plasma (default).
	GraphBgThemeTitanium = "titanium"
	// GraphBgThemeArgon renders the living ASCII graph background in Argon amethyst-indigo plasma.
	GraphBgThemeArgon = "argon"
	// GraphBgThemeOff disables the living ASCII flow field and restores the static 20px CSS grid.
	GraphBgThemeOff = "off"

	// DefaultGraphBgTheme is the default Living Plasma graph background theme ("titanium").
	DefaultGraphBgTheme = GraphBgThemeTitanium

	// EnvGraphBgTheme specifies the fallback graph background theme when ui_prefs.json is absent.
	EnvGraphBgTheme = "NECTERE_GRAPH_BG_THEME"

	// GraphBgTextureStrokes renders the living plasma flow strokes texture.
	GraphBgTextureStrokes = "strokes"
	// GraphBgTextureASCII renders the living plasma background with ASCII density glyphs (default).
	GraphBgTextureASCII = "ascii"
	// GraphBgTextureBraille renders the living plasma background with Braille dot-matrix glyphs.
	GraphBgTextureBraille = "braille"
	// GraphBgTextureHex renders the living plasma background with hexadecimal / binary glyphs.
	GraphBgTextureHex = "hex"
	// GraphBgTextureKatakana renders the living plasma background with Katakana rain glyphs.
	GraphBgTextureKatakana = "katakana"
	// GraphBgTextureCircuit renders the living plasma background with circuit-trace glyphs.
	GraphBgTextureCircuit = "circuit"
	// GraphBgTextureHalftone renders the living plasma background with halftone dot glyphs.
	GraphBgTextureHalftone = "halftone"
	// GraphBgTextureBlocks renders the living plasma background with block-shade glyphs.
	GraphBgTextureBlocks = "blocks"
	// GraphBgTextureRunes renders the living plasma background with runic glyphs.
	GraphBgTextureRunes = "runes"
	// GraphBgTextureTopo renders the living plasma background with topographic contour glyphs.
	GraphBgTextureTopo = "topo"
	// DefaultGraphBgTexture is the default Living Plasma background texture ("ascii").
	DefaultGraphBgTexture = GraphBgTextureASCII
	// EnvGraphBgTexture specifies the fallback graph background texture when ui_prefs.json is absent.
	EnvGraphBgTexture = "NECTERE_GRAPH_BG_TEXTURE"

	// DefaultGraphStatePools enables state-colored radial glow pools behind graph cards by default.
	DefaultGraphStatePools = true
	// EnvGraphStatePools specifies the fallback state-colored pools toggle when ui_prefs.json is absent.
	EnvGraphStatePools = "NECTERE_GRAPH_STATE_POOLS"

	// DefaultPlasmaBrightness is the calibrated 100% elemental plasma brightness level.
	DefaultPlasmaBrightness = 100
	// MinPlasmaBrightness is the minimum elemental plasma brightness percentage.
	MinPlasmaBrightness = 20
	// MaxPlasmaBrightness is the maximum elemental plasma brightness percentage.
	MaxPlasmaBrightness = 200
	// EnvPlasmaBrightness specifies the fallback elemental brightness percentage (20..200) when ui_prefs.json is absent.
	EnvPlasmaBrightness = "NECTERE_PLASMA_BRIGHTNESS"

	// UIScaleAuto adapts board density automatically to viewport size (default).
	UIScaleAuto = "auto"
	// UIScale100 renders the board at fixed 100% scale.
	UIScale100 = "100"
	// UIScale125 renders the board at fixed 125% scale.
	UIScale125 = "125"
	// UIScale150 renders the board at fixed 150% scale.
	UIScale150 = "150"
	// DefaultUIScale is the default board UI scale ("auto").
	DefaultUIScale = UIScaleAuto
	// EnvUIScale specifies the fallback UI scale when ui_prefs.json is absent.
	EnvUIScale = "NECTERE_UI_SCALE"

	uiPrefsFileName = "ui_prefs.json"
)

// UIPrefs stores persistent UI presentation preferences shared across AuxPane and MCP App cards.
type UIPrefs struct {
	ModelIconPack       string `json:"model_icon_pack"`
	MeshPlacementPolicy string `json:"mesh_placement_policy,omitempty"`
	GraphOrientation    string `json:"graph_orientation,omitempty"`
	ProgressStyle       string `json:"progress_style,omitempty"`
	GraphBgTheme        string `json:"graph_bg_theme,omitempty"`
	GraphBgTexture      string `json:"graph_bg_texture,omitempty"`
	GraphStatePools     bool   `json:"graph_state_pools"`
	PlasmaBrightness    int    `json:"plasma_brightness,omitempty"`
	UIScale             string `json:"ui_scale,omitempty"`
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
// falling back to DefaultModelIconPack ("physics") when empty or unrecognized.
func NormalizeModelIconPack(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case ModelIconPackElements:
		return ModelIconPackElements
	case ModelIconPackPhysics:
		return ModelIconPackPhysics
	case ModelIconPackText:
		return ModelIconPackText
	default:
		return DefaultModelIconPack
	}
}

// ParseGraphStatePoolsEnv parses an environment variable string into the state-colored pools boolean,
// returning DefaultGraphStatePools (true) when empty or unrecognized.
func ParseGraphStatePoolsEnv(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "0", "false", "off", "no":
		return false
	default:
		return DefaultGraphStatePools
	}
}

// DefaultUIPrefs returns baseline UIPrefs seeded from NECTERE_MODEL_ICONS
// (falling back to "physics" when unset or invalid) and sibling UI env vars.
func DefaultUIPrefs() UIPrefs {
	return UIPrefs{
		ModelIconPack:       NormalizeModelIconPack(os.Getenv(EnvModelIcons)),
		MeshPlacementPolicy: NormalizeMeshPlacementPolicy(os.Getenv(EnvMeshPlacementPolicy)),
		GraphOrientation:    NormalizeGraphOrientation(os.Getenv(EnvGraphOrientation)),
		ProgressStyle:       NormalizeProgressStyle(os.Getenv(EnvProgressStyle)),
		GraphBgTheme:        NormalizeGraphBgTheme(os.Getenv(EnvGraphBgTheme)),
		GraphBgTexture:      NormalizeGraphBgTexture(os.Getenv(EnvGraphBgTexture)),
		GraphStatePools:     ParseGraphStatePoolsEnv(os.Getenv(EnvGraphStatePools)),
		PlasmaBrightness:    ParsePlasmaBrightnessEnv(os.Getenv(EnvPlasmaBrightness)),
		UIScale:             NormalizeUIScale(os.Getenv(EnvUIScale)),
	}
}

// IsValidUIScale reports whether raw (after trimming and lowercasing) matches
// a supported UI scale ("auto", "100", "125", or "150", optionally with a trailing '%' on numeric presets).
func IsValidUIScale(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case UIScaleAuto,
		UIScale100, UIScale100 + "%",
		UIScale125, UIScale125 + "%",
		UIScale150, UIScale150 + "%":
		return true
	default:
		return false
	}
}

// NormalizeUIScale canonicalizes raw into "auto", "100", "125", or "150",
// stripping a trailing '%' on numeric presets and defaulting empty or invalid input to "auto".
func NormalizeUIScale(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case UIScale100, UIScale100 + "%":
		return UIScale100
	case UIScale125, UIScale125 + "%":
		return UIScale125
	case UIScale150, UIScale150 + "%":
		return UIScale150
	default:
		return DefaultUIScale
	}
}

// IsValidPlasmaBrightness reports whether v is within the supported 20..200 percentage range.
func IsValidPlasmaBrightness(v int) bool {
	res, err := PlasmaBrightnessValid(PlasmaBrightnessValidInput{Brightness: uint64(max(0, v))})
	return err == nil && res.Valid
}

// NormalizePlasmaBrightness clamps v to [MinPlasmaBrightness, MaxPlasmaBrightness],
// falling back to DefaultPlasmaBrightness (100) when unset (<= 0).
func NormalizePlasmaBrightness(v int) int {
	res, err := PlasmaBrightnessNormalize(PlasmaBrightnessNormalizeInput{Brightness: uint64(max(0, v))})
	if err != nil {
		return DefaultPlasmaBrightness
	}
	switch res.Action {
	case "default":
		return DefaultPlasmaBrightness
	case "min":
		return MinPlasmaBrightness
	case "max":
		return MaxPlasmaBrightness
	case "keep":
		return v
	default:
		return DefaultPlasmaBrightness
	}
}

// ParsePlasmaBrightnessEnv parses an environment variable string (e.g. "135" or "135%")
// into a normalized plasma brightness percentage, falling back to DefaultPlasmaBrightness (100).
func ParsePlasmaBrightnessEnv(raw string) int {
	s := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(raw), "%"))
	if s == "" {
		return DefaultPlasmaBrightness
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return DefaultPlasmaBrightness
	}
	return NormalizePlasmaBrightness(n)
}

// IsValidGraphBgTheme reports whether raw matches one of the supported elemental graph background themes
// (krypton, hydrogen, neon, titanium, argon, off — or their element-symbol aliases kr, h, ne, ti, ar, static, none).
func IsValidGraphBgTheme(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case GraphBgThemeKrypton, "kr",
		GraphBgThemeHydrogen, "h",
		GraphBgThemeHelium, "he",
		GraphBgThemeNeon, "ne",
		GraphBgThemeTitanium, "ti",
		GraphBgThemeArgon, "ar",
		GraphBgThemeOff, "static", "none":
		return true
	default:
		return false
	}
}

// NormalizeGraphBgTheme canonicalizes raw into a supported elemental graph background theme,
// defaulting to DefaultGraphBgTheme ("titanium") when empty or unrecognized.
func NormalizeGraphBgTheme(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case GraphBgThemeKrypton, "kr":
		return GraphBgThemeKrypton
	case GraphBgThemeHydrogen, "h":
		return GraphBgThemeHydrogen
	case GraphBgThemeHelium, "he":
		return GraphBgThemeHelium
	case GraphBgThemeNeon, "ne":
		return GraphBgThemeNeon
	case GraphBgThemeTitanium, "ti":
		return GraphBgThemeTitanium
	case GraphBgThemeArgon, "ar":
		return GraphBgThemeArgon
	case GraphBgThemeOff, "static", "none":
		return GraphBgThemeOff
	default:
		return DefaultGraphBgTheme
	}
}

// IsValidGraphBgTexture reports whether raw matches one of the 10 supported Living Plasma
// graph background textures (or supported aliases: default, flow, dots, contour, contours, matrix, binary).
func IsValidGraphBgTexture(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case GraphBgTextureStrokes, "default", "flow",
		GraphBgTextureASCII,
		GraphBgTextureBraille,
		GraphBgTextureHex, "binary",
		GraphBgTextureKatakana, "matrix",
		GraphBgTextureCircuit,
		GraphBgTextureHalftone, "dots",
		GraphBgTextureBlocks,
		GraphBgTextureRunes,
		GraphBgTextureTopo, "contour", "contours":
		return true
	default:
		return false
	}
}

// NormalizeGraphBgTexture canonicalizes raw into one of the 10 supported Living Plasma
// graph background textures, falling back to DefaultGraphBgTexture ("ascii") when empty or unrecognized.
func NormalizeGraphBgTexture(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case GraphBgTextureStrokes, "default", "flow":
		return GraphBgTextureStrokes
	case GraphBgTextureASCII:
		return GraphBgTextureASCII
	case GraphBgTextureBraille:
		return GraphBgTextureBraille
	case GraphBgTextureHex, "binary":
		return GraphBgTextureHex
	case GraphBgTextureKatakana, "matrix":
		return GraphBgTextureKatakana
	case GraphBgTextureCircuit:
		return GraphBgTextureCircuit
	case GraphBgTextureHalftone, "dots":
		return GraphBgTextureHalftone
	case GraphBgTextureBlocks:
		return GraphBgTextureBlocks
	case GraphBgTextureRunes:
		return GraphBgTextureRunes
	case GraphBgTextureTopo, "contour", "contours":
		return GraphBgTextureTopo
	default:
		return DefaultGraphBgTexture
	}
}

// ResolveGraphBgTexture resolves the effective Living Plasma background texture for dataDir
// from ui_prefs.json or NECTERE_GRAPH_BG_TEXTURE, defaulting to "ascii".
func ResolveGraphBgTexture(dataDir string) string {
	return LoadUIPrefs(dataDir).GraphBgTexture
}

// IsValidProgressStyle reports whether raw matches one of the 6 supported progress bar styles.
func IsValidProgressStyle(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case ProgressStyleStudio, ProgressStyleBreakout, ProgressStylePulse, ProgressStyleEqualizer, ProgressStyleHatch, ProgressStyleCharge:
		return true
	default:
		return false
	}
}

// NormalizeProgressStyle canonicalizes raw into one of the 6 supported progress bar styles, defaulting to "breakout".
func NormalizeProgressStyle(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case ProgressStyleStudio:
		return ProgressStyleStudio
	case ProgressStylePulse:
		return ProgressStylePulse
	case ProgressStyleEqualizer:
		return ProgressStyleEqualizer
	case ProgressStyleHatch:
		return ProgressStyleHatch
	case ProgressStyleCharge:
		return ProgressStyleCharge
	default:
		return ProgressStyleBreakout
	}
}

// IsValidGraphOrientation reports whether raw matches "TD" or "LR" (case-insensitive).
func IsValidGraphOrientation(raw string) bool {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case GraphOrientationTD, GraphOrientationLR:
		return true
	default:
		return false
	}
}

// NormalizeGraphOrientation canonicalizes raw into "TD" or "LR", defaulting to "TD".
func NormalizeGraphOrientation(raw string) string {
	if strings.EqualFold(strings.TrimSpace(raw), GraphOrientationLR) {
		return GraphOrientationLR
	}
	return GraphOrientationTD
}

// IsValidMeshPlacementPolicy reports whether raw (after trimming and lowercasing)
// matches a supported mesh placement policy ("", "auto_resource", "prefer_mesh", "local_only", or "mesh_only").
func IsValidMeshPlacementPolicy(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", MeshPlacementAutoResource, MeshPlacementPreferMesh, MeshPlacementLocalOnly, MeshPlacementMeshOnly:
		return true
	default:
		return false
	}
}

// NormalizeMeshPlacementPolicy canonicalizes raw into a supported mesh placement policy
// ("auto_resource", "prefer_mesh", "local_only", "mesh_only") or "" when empty/unrecognized.
func NormalizeMeshPlacementPolicy(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case MeshPlacementAutoResource:
		return MeshPlacementAutoResource
	case MeshPlacementPreferMesh:
		return MeshPlacementPreferMesh
	case MeshPlacementLocalOnly:
		return MeshPlacementLocalOnly
	case MeshPlacementMeshOnly:
		return MeshPlacementMeshOnly
	default:
		return ""
	}
}

// EffectiveMeshPlacementPolicy returns the active placement policy, defaulting "" to "auto_resource".
func (p UIPrefs) EffectiveMeshPlacementPolicy() string {
	if norm := NormalizeMeshPlacementPolicy(p.MeshPlacementPolicy); norm != "" {
		return norm
	}
	return MeshPlacementAutoResource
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
// falling back to DefaultUIPrefs() (NECTERE_MODEL_ICONS -> "physics", NECTERE_MESH_PLACEMENT_POLICY -> "")
// when dataDir is empty, the file is missing/unreadable/corrupt, or individual fields are empty/invalid.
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
	var diskPools struct {
		GraphStatePools *bool `json:"graph_state_pools"`
	}
	_ = json.Unmarshal(raw, &diskPools)
	pack := def.ModelIconPack
	if strings.TrimSpace(disk.ModelIconPack) != "" {
		pack = NormalizeModelIconPack(disk.ModelIconPack)
	}
	policy := def.MeshPlacementPolicy
	if diskPolicy := NormalizeMeshPlacementPolicy(disk.MeshPlacementPolicy); diskPolicy != "" {
		policy = diskPolicy
	}
	orient := def.GraphOrientation
	if strings.TrimSpace(disk.GraphOrientation) != "" {
		orient = NormalizeGraphOrientation(disk.GraphOrientation)
	}
	progStyle := def.ProgressStyle
	if strings.TrimSpace(disk.ProgressStyle) != "" {
		progStyle = NormalizeProgressStyle(disk.ProgressStyle)
	}
	graphBg := def.GraphBgTheme
	if strings.TrimSpace(disk.GraphBgTheme) != "" {
		graphBg = NormalizeGraphBgTheme(disk.GraphBgTheme)
	}
	graphTexture := def.GraphBgTexture
	if IsValidGraphBgTexture(disk.GraphBgTexture) {
		graphTexture = NormalizeGraphBgTexture(disk.GraphBgTexture)
	}
	brightness := def.PlasmaBrightness
	if disk.PlasmaBrightness > 0 {
		brightness = NormalizePlasmaBrightness(disk.PlasmaBrightness)
	}
	uiScale := def.UIScale
	if IsValidUIScale(disk.UIScale) {
		uiScale = NormalizeUIScale(disk.UIScale)
	}
	statePools := def.GraphStatePools
	if diskPools.GraphStatePools != nil {
		statePools = *diskPools.GraphStatePools
	}
	return UIPrefs{
		ModelIconPack:       pack,
		MeshPlacementPolicy: policy,
		GraphOrientation:    orient,
		ProgressStyle:       progStyle,
		GraphBgTheme:        graphBg,
		GraphBgTexture:      graphTexture,
		GraphStatePools:     statePools,
		PlasmaBrightness:    brightness,
		UIScale:             uiScale,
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
		ModelIconPack:       NormalizeModelIconPack(prefs.ModelIconPack),
		MeshPlacementPolicy: NormalizeMeshPlacementPolicy(prefs.MeshPlacementPolicy),
		GraphOrientation:    NormalizeGraphOrientation(prefs.GraphOrientation),
		ProgressStyle:       NormalizeProgressStyle(prefs.ProgressStyle),
		GraphBgTheme:        NormalizeGraphBgTheme(prefs.GraphBgTheme),
		GraphBgTexture:      NormalizeGraphBgTexture(prefs.GraphBgTexture),
		GraphStatePools:     prefs.GraphStatePools,
		PlasmaBrightness:    NormalizePlasmaBrightness(prefs.PlasmaBrightness),
		UIScale:             NormalizeUIScale(prefs.UIScale),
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
