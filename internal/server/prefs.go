package server

import (
	"net/http"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

func (s *Server) currentUIPrefs() mcp.UIPrefs {
	if strings.TrimSpace(s.cfg.DataDir) != "" {
		return mcp.LoadUIPrefs(s.cfg.DataDir)
	}
	s.prefsMu.RLock()
	hasMem := s.hasMemPref
	mem := s.memPrefs
	s.prefsMu.RUnlock()
	if hasMem {
		def := mcp.DefaultUIPrefs()
		pack := def.ModelIconPack
		if strings.TrimSpace(mem.ModelIconPack) != "" {
			pack = mcp.NormalizeModelIconPack(mem.ModelIconPack)
		}
		policy := def.MeshPlacementPolicy
		if memPolicy := mcp.NormalizeMeshPlacementPolicy(mem.MeshPlacementPolicy); memPolicy != "" {
			policy = memPolicy
		}
		orient := def.GraphOrientation
		if strings.TrimSpace(mem.GraphOrientation) != "" {
			orient = mcp.NormalizeGraphOrientation(mem.GraphOrientation)
		}
		progStyle := def.ProgressStyle
		if strings.TrimSpace(mem.ProgressStyle) != "" {
			progStyle = mcp.NormalizeProgressStyle(mem.ProgressStyle)
		}
		graphBg := def.GraphBgTheme
		if strings.TrimSpace(mem.GraphBgTheme) != "" {
			graphBg = mcp.NormalizeGraphBgTheme(mem.GraphBgTheme)
		}
		graphTexture := def.GraphBgTexture
		if mcp.IsValidGraphBgTexture(mem.GraphBgTexture) {
			graphTexture = mcp.NormalizeGraphBgTexture(mem.GraphBgTexture)
		}
		brightness := def.PlasmaBrightness
		if mem.PlasmaBrightness > 0 {
			brightness = mcp.NormalizePlasmaBrightness(mem.PlasmaBrightness)
		}
		uiScale := def.UIScale
		if mcp.IsValidUIScale(mem.UIScale) {
			uiScale = mcp.NormalizeUIScale(mem.UIScale)
		}
		return mcp.UIPrefs{
			ModelIconPack:       pack,
			MeshPlacementPolicy: policy,
			GraphOrientation:    orient,
			ProgressStyle:       progStyle,
			GraphBgTheme:        graphBg,
			GraphBgTexture:      graphTexture,
			GraphStatePools:     mem.GraphStatePools,
			PlasmaBrightness:    brightness,
			UIScale:             uiScale,
		}
	}
	return mcp.DefaultUIPrefs()
}

func (s *Server) handleGetPrefs(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.currentUIPrefs())
}

type uiPrefsUpdateRequest struct {
	ModelIconPack       *string `json:"model_icon_pack"`
	MeshPlacementPolicy *string `json:"mesh_placement_policy"`
	GraphOrientation    *string `json:"graph_orientation"`
	ProgressStyle       *string `json:"progress_style"`
	GraphBgTheme        *string `json:"graph_bg_theme"`
	GraphBgTexture      *string `json:"graph_bg_texture"`
	GraphStatePools     *bool   `json:"graph_state_pools"`
	PlasmaBrightness    *int    `json:"plasma_brightness"`
	UIScale             *string `json:"ui_scale"`
}

func (s *Server) handleSavePrefs(w http.ResponseWriter, r *http.Request) {
	var req uiPrefsUpdateRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid request body"})
		return
	}
	var rawPack string
	if req.ModelIconPack != nil {
		rawPack = strings.TrimSpace(*req.ModelIconPack)
		if rawPack != "" && !mcp.IsValidModelIconPack(rawPack) {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "invalid model_icon_pack: must be elements, physics, or text",
			})
			return
		}
	}
	if req.MeshPlacementPolicy != nil {
		rawPolicy := strings.TrimSpace(*req.MeshPlacementPolicy)
		if !mcp.IsValidMeshPlacementPolicy(rawPolicy) {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "invalid mesh_placement_policy: must be auto_resource, prefer_mesh, local_only, mesh_only, or empty",
			})
			return
		}
	}
	var rawOrient string
	if req.GraphOrientation != nil {
		rawOrient = strings.TrimSpace(*req.GraphOrientation)
		if rawOrient != "" && !mcp.IsValidGraphOrientation(rawOrient) {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "invalid graph_orientation: must be TD or LR",
			})
			return
		}
	}
	var rawProgStyle string
	if req.ProgressStyle != nil {
		rawProgStyle = strings.TrimSpace(*req.ProgressStyle)
		if rawProgStyle != "" && !mcp.IsValidProgressStyle(rawProgStyle) {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "invalid progress_style: must be studio, breakout, pulse, equalizer, hatch, or charge",
			})
			return
		}
	}
	var rawGraphBg string
	if req.GraphBgTheme != nil {
		rawGraphBg = strings.TrimSpace(*req.GraphBgTheme)
		if rawGraphBg != "" && !mcp.IsValidGraphBgTheme(rawGraphBg) {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "invalid graph_bg_theme: must be krypton, hydrogen, helium, neon, titanium, argon, or off",
			})
			return
		}
	}
	var rawGraphTexture string
	if req.GraphBgTexture != nil {
		rawGraphTexture = strings.TrimSpace(*req.GraphBgTexture)
		if rawGraphTexture != "" && !mcp.IsValidGraphBgTexture(rawGraphTexture) {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "invalid graph_bg_texture: must be strokes, ascii, braille, hex, katakana, circuit, halftone, blocks, runes, or topo",
			})
			return
		}
	}
	if req.PlasmaBrightness != nil {
		if !mcp.IsValidPlasmaBrightness(*req.PlasmaBrightness) {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "invalid plasma_brightness: must be between 20 and 200",
			})
			return
		}
	}
	var rawUIScale string
	if req.UIScale != nil {
		rawUIScale = strings.TrimSpace(*req.UIScale)
		if rawUIScale != "" && !mcp.IsValidUIScale(rawUIScale) {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "invalid ui_scale: must be auto, 100, 125, or 150",
			})
			return
		}
	}

	prefs := s.currentUIPrefs()
	if rawPack != "" {
		prefs.ModelIconPack = mcp.NormalizeModelIconPack(rawPack)
	}
	if req.MeshPlacementPolicy != nil {
		prefs.MeshPlacementPolicy = mcp.NormalizeMeshPlacementPolicy(*req.MeshPlacementPolicy)
	}
	if rawOrient != "" {
		prefs.GraphOrientation = mcp.NormalizeGraphOrientation(rawOrient)
	}
	if rawProgStyle != "" {
		prefs.ProgressStyle = mcp.NormalizeProgressStyle(rawProgStyle)
	}
	if rawGraphBg != "" {
		prefs.GraphBgTheme = mcp.NormalizeGraphBgTheme(rawGraphBg)
	}
	if rawGraphTexture != "" {
		prefs.GraphBgTexture = mcp.NormalizeGraphBgTexture(rawGraphTexture)
	}
	if req.GraphStatePools != nil {
		prefs.GraphStatePools = *req.GraphStatePools
	}
	if req.PlasmaBrightness != nil {
		prefs.PlasmaBrightness = mcp.NormalizePlasmaBrightness(*req.PlasmaBrightness)
	}
	if rawUIScale != "" {
		prefs.UIScale = mcp.NormalizeUIScale(rawUIScale)
	}

	if strings.TrimSpace(s.cfg.DataDir) != "" {
		if err := mcp.SaveUIPrefs(s.cfg.DataDir, prefs); err != nil {
			logIfDiskError("save_ui_prefs", err)
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "could not persist ui preferences"})
			return
		}
	} else {
		s.prefsMu.Lock()
		s.memPrefs = prefs
		s.hasMemPref = true
		s.prefsMu.Unlock()
	}

	if s.events != nil {
		s.events.PublishPrefs(prefs)
	}
	writeJSON(w, http.StatusOK, prefs)
}
