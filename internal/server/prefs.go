package server

import (
	"net/http"
	"strings"

	"github.com/WillBeebe/nectere/internal/mcp"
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
		return mcp.UIPrefs{ModelIconPack: mcp.NormalizeModelIconPack(mem.ModelIconPack)}
	}
	return mcp.DefaultUIPrefs()
}

func (s *Server) handleGetPrefs(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.currentUIPrefs())
}

func (s *Server) handleSavePrefs(w http.ResponseWriter, r *http.Request) {
	var req mcp.UIPrefs
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid request body"})
		return
	}
	rawPack := strings.TrimSpace(req.ModelIconPack)
	if rawPack != "" && !mcp.IsValidModelIconPack(rawPack) {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error": "invalid model_icon_pack: must be elements, physics, or text",
		})
		return
	}

	var prefs mcp.UIPrefs
	if rawPack == "" {
		prefs = s.currentUIPrefs()
	} else {
		prefs = mcp.UIPrefs{ModelIconPack: mcp.NormalizeModelIconPack(rawPack)}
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

	writeJSON(w, http.StatusOK, prefs)
}
