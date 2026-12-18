package server

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"embed"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
)

//go:embed assets/* assets/js/*.js
var embeddedAssets embed.FS

type appJSFamily struct {
	name    string
	modules []string
}

// appJSManifest is the single ordered source of truth for /app.js module
// concatenation, live-asset signature tracking, and Go-backed JS test fixtures.
var appJSManifest = []appJSFamily{
	{
		name: "store",
		modules: []string{
			"assets/js/00_store.js",
			"assets/js/00_store_reducers.js",
			"assets/js/00_store_selectors.js",
		},
	},
	{
		name: "format",
		modules: []string{
			"assets/js/01_format.js",
			"assets/js/01_handoffs.js",
			"assets/js/01_narration.js",
			"assets/js/01_symphony.js",
			"assets/js/01_listen.js",
		},
	},
	{
		name:    "api",
		modules: []string{"assets/js/02_api.js"},
	},
	{
		name: "ui",
		modules: []string{
			"assets/js/03_ui.js",
			"assets/js/03_sound_picker.js",
			"assets/js/03_ui_prefs.js",
		},
	},
	{
		name: "graph",
		modules: []string{
			"assets/js/04_graph.js",
			"assets/js/04_graph_celestial.js",
			"assets/js/04_graph_layout.js",
			"assets/js/04_graph_nodes.js",
			"assets/js/04_graph_atlas.js",
			"assets/js/04_graph_backdrop.js",
			"assets/js/04_graph_canvas.js",
			"assets/js/04_graph_controller.js",
		},
	},
	{
		name: "swarm",
		modules: []string{
			"assets/js/05_swarm.js",
			"assets/js/05_swarm_chrome.js",
			"assets/js/05_swarm_outcome.js",
			"assets/js/05_example_plan.js",
			"assets/js/05_swarm_overview.js",
			"assets/js/05_swarm_panels.js",
			"assets/js/05_swarm_peers.js",
			"assets/js/05_swarm_timeline.js",
			"assets/js/05_swarm_events.js",
		},
	},
	{
		name: "workspace_graph",
		modules: []string{
			"assets/js/06_workspace_graph.js",
			"assets/js/06_workspace_graph_render.js",
		},
	},
	{
		name:    "playback",
		modules: []string{"assets/js/07_timeline.js", "assets/js/07_evidence.js", "assets/js/07_recording.js", "assets/js/07_flight.js", "assets/js/07_playback.js"},
	},
	{
		name:    "boot",
		modules: []string{"assets/js/07_boot.js"},
	},
}

var appJSModules = flattenAppJSManifest(appJSManifest)

// appJSChunkManifest defines the lazy-loaded JS chunks served alongside the
// full /app.js compatibility bundle. Its modules partition appJSModules.
var appJSChunkManifest = []appJSFamily{
	{
		name: "app-core.js",
		modules: []string{
			"assets/js/00_store.js",
			"assets/js/00_store_reducers.js",
			"assets/js/00_store_selectors.js",
			"assets/js/01_format.js",
			"assets/js/01_handoffs.js",
			"assets/js/01_narration.js",
			"assets/js/01_symphony.js",
			"assets/js/01_listen.js",
			"assets/js/02_api.js",
			"assets/js/03_ui.js",
			"assets/js/03_sound_picker.js",
			"assets/js/03_ui_prefs.js",
			"assets/js/04_graph.js",
			"assets/js/04_graph_layout.js",
			"assets/js/04_graph_nodes.js",
			"assets/js/04_graph_canvas.js",
			"assets/js/04_graph_controller.js",
			"assets/js/05_swarm.js",
			"assets/js/05_swarm_chrome.js",
			"assets/js/05_swarm_overview.js",
			"assets/js/05_swarm_timeline.js",
			"assets/js/05_swarm_events.js",
			"assets/js/07_timeline.js",
			"assets/js/07_evidence.js",
			"assets/js/07_recording.js",
			"assets/js/07_flight.js",
			"assets/js/07_playback.js",
			"assets/js/07_boot.js",
		},
	},
	{
		name: "app-backdrop.js",
		modules: []string{
			"assets/js/04_graph_atlas.js",
			"assets/js/04_graph_backdrop.js",
		},
	},
	{
		name: "app-celestial.js",
		modules: []string{
			"assets/js/04_graph_celestial.js",
		},
	},
	{
		name: "app-workspace-graph.js",
		modules: []string{
			"assets/js/06_workspace_graph.js",
			"assets/js/06_workspace_graph_render.js",
		},
	},
	{
		name: "app-panels.js",
		modules: []string{
			"assets/js/05_swarm_panels.js",
			"assets/js/05_swarm_peers.js",
			"assets/js/05_swarm_outcome.js",
		},
	},
	{
		name: "app-example.js",
		modules: []string{
			"assets/js/05_example_plan.js",
		},
	},
}

func appJSBundleModules(name string) ([]string, bool) {
	if name == "app.js" {
		return appJSModules, true
	}
	for _, chunk := range appJSChunkManifest {
		if chunk.name == name {
			return chunk.modules, true
		}
	}
	return nil, false
}

func flattenAppJSManifest(manifest []appJSFamily) []string {
	total := 0
	for _, fam := range manifest {
		total += len(fam.modules)
	}
	out := make([]string, 0, total)
	for _, fam := range manifest {
		out = append(out, fam.modules...)
	}
	return out
}

func appJSFamilyModules(families ...string) []string {
	return appJSFixtureAssets(families...)
}

func appJSFixtureAssets(entries ...string) []string {
	out := make([]string, 0, len(entries)*2)
	for _, entry := range entries {
		if strings.HasPrefix(entry, "js:") || strings.HasPrefix(entry, "assets/") {
			out = append(out, entry)
			continue
		}
		found := false
		for _, fam := range appJSManifest {
			if fam.name == entry {
				out = append(out, fam.modules...)
				found = true
				break
			}
		}
		if !found {
			panic(fmt.Sprintf("unknown app JS manifest family or asset entry %q", entry))
		}
	}
	return out
}

type (
	assetFileSig struct {
		modNano int64
		size    int64
	}
	liveAssetCacheEntry struct {
		dir       string
		sigs      []assetFileSig
		asset     cachedStaticAsset
		gzChecked bool
	}
	cachedStaticAsset struct {
		raw, gz           []byte
		etag, contentType string
	}
)

func buildAppJSBundle() []byte {
	return buildAppJSBundleFromFS(embeddedAssets, appJSModules)
}

func buildAppJSBundleFromFS(fsys fs.FS, modules []string) []byte {
	var buf bytes.Buffer
	for _, name := range modules {
		b, err := fs.ReadFile(fsys, name)
		if err != nil {
			log.Printf("[nectere/error] missing embedded asset %s: %v", name, err)
			continue
		}
		fmt.Fprintf(&buf, "\n/* --- %s --- */\n", filepath.Base(name))
		buf.Write(b)
		if len(b) == 0 || b[len(b)-1] != '\n' {
			buf.WriteByte('\n')
		}
	}
	return buf.Bytes()
}

var gzipWriterPool = sync.Pool{
	New: func() any {
		gw, _ := gzip.NewWriterLevel(io.Discard, gzip.DefaultCompression)
		return gw
	},
}

func gzipStaticBytes(raw []byte) []byte {
	if len(raw) == 0 {
		return nil
	}
	gw := gzipWriterPool.Get().(*gzip.Writer)
	var gzBuf bytes.Buffer
	gw.Reset(&gzBuf)
	_, werr := gw.Write(raw)
	cerr := gw.Close()
	gw.Reset(io.Discard)
	gzipWriterPool.Put(gw)
	if werr == nil && cerr == nil && gzBuf.Len() < len(raw) {
		return gzBuf.Bytes()
	}
	return nil
}

func computeETag(raw []byte) string {
	sum := sha256.Sum256(raw)
	return fmt.Sprintf(`"%x"`, sum[:16])
}

func buildStaticAsset(raw []byte, ct string) cachedStaticAsset {
	return cachedStaticAsset{raw: raw, gz: gzipStaticBytes(raw), etag: computeETag(raw), contentType: ct}
}

func buildStaticAssets(appJS []byte) map[string]cachedStaticAsset {
	assets := make(map[string]cachedStaticAsset, 6+len(appJSChunkManifest))
	for _, spec := range [][2]string{
		{"assets/index.html", "text/html; charset=utf-8"},
		{"assets/styles.css", "text/css; charset=utf-8"},
		{"assets/preload.js", "application/javascript; charset=utf-8"},
		{"assets/logo.svg", "image/svg+xml"},
		{"assets/shared-worker.js", "application/javascript; charset=utf-8"},
	} {
		if raw, err := fs.ReadFile(embeddedAssets, spec[0]); err == nil {
			if spec[0] == "assets/styles.css" {
				plan, err := fs.ReadFile(embeddedAssets, "assets/plan.css")
				if err != nil {
					log.Printf("[nectere/error] missing embedded plan stylesheet: %v", err)
				}
				raw = append(append(raw, '\n'), plan...)
			}
			assets[spec[0]] = buildStaticAsset(raw, spec[1])
		}
	}
	if len(appJS) > 0 {
		assets["app.js"] = buildStaticAsset(appJS, "application/javascript; charset=utf-8")
	}
	for _, chunk := range appJSChunkManifest {
		if raw := buildAppJSBundleFromFS(embeddedAssets, chunk.modules); len(raw) > 0 {
			assets[chunk.name] = buildStaticAsset(raw, "application/javascript; charset=utf-8")
		}
	}
	return assets
}

func staticAssetsTotalBytes(assets map[string]cachedStaticAsset) int64 {
	var total int64
	for _, a := range assets {
		total += int64(len(a.raw) + len(a.gz))
	}
	return total
}

func acceptsGzip(hdr string) bool {
	hdr = strings.TrimSpace(hdr)
	if hdr == "" {
		return false
	}
	if strings.EqualFold(hdr, "gzip") {
		return true
	}
	for hdr != "" {
		var part string
		part, hdr, _ = strings.Cut(hdr, ",")
		name, params, _ := strings.Cut(strings.TrimSpace(part), ";")
		if !strings.EqualFold(strings.TrimSpace(name), "gzip") {
			continue
		}
		for params != "" {
			var p string
			p, params, _ = strings.Cut(params, ";")
			if k, v, ok := strings.Cut(p, "="); ok && strings.EqualFold(strings.TrimSpace(k), "q") {
				if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil && f <= 0 {
					return false
				}
			}
		}
		return true
	}
	return false
}

func matchesETag(r *http.Request, etag string) bool {
	if r == nil || etag == "" {
		return false
	}
	inm := r.Header.Get("If-None-Match")
	for inm != "" {
		var part string
		part, inm, _ = strings.Cut(inm, ",")
		c := strings.TrimPrefix(strings.TrimSpace(part), "W/")
		if c == "*" || c == etag {
			return true
		}
	}
	return false
}

func serveCachedStaticAsset(w http.ResponseWriter, r *http.Request, asset cachedStaticAsset) {
	w.Header().Set("Content-Type", asset.contentType)
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("ETag", asset.etag)
	w.Header().Set("Vary", "Accept-Encoding")
	if matchesETag(r, asset.etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	body := asset.raw
	if r != nil && len(asset.gz) > 0 && acceptsGzip(r.Header.Get("Accept-Encoding")) {
		w.Header().Set("Content-Encoding", "gzip")
		body = asset.gz
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	_, _ = w.Write(body)
}

func statLiveAsset(liveDir, name string) ([]assetFileSig, bool) {
	modules, _ := appJSBundleModules(name)
	return statLiveAssetForModules(liveDir, name, modules)
}

func statLiveAssetForModules(liveDir, name string, modules []string) ([]assetFileSig, bool) {
	if name == "assets/styles.css" {
		modules = []string{name, "assets/plan.css"}
	}
	if _, isBundle := appJSBundleModules(name); isBundle || name == "assets/styles.css" {
		if len(modules) == 0 {
			return nil, false
		}
		sigs := make([]assetFileSig, len(modules))
		for i, mod := range modules {
			rel := strings.TrimPrefix(mod, "assets/")
			fi, err := os.Stat(filepath.Join(liveDir, rel))
			if err != nil || fi.IsDir() {
				return nil, false
			}
			sigs[i] = assetFileSig{modNano: fi.ModTime().UnixNano(), size: fi.Size()}
		}
		return sigs, true
	}
	if name == "assets/styles.css" {
		fi, err := os.Stat(filepath.Join(liveDir, "styles.css"))
		if err != nil || fi.IsDir() {
			return nil, false
		}
		sigs := []assetFileSig{{modNano: fi.ModTime().UnixNano(), size: fi.Size()}}
		planFI, planErr := os.Stat(filepath.Join(liveDir, "plan.css"))
		if planErr == nil {
			if planFI.IsDir() {
				return nil, false
			}
			sigs = append(sigs, assetFileSig{modNano: planFI.ModTime().UnixNano(), size: planFI.Size()})
		} else if !errors.Is(planErr, os.ErrNotExist) {
			return nil, false
		}
		return sigs, true
	}
	fi, err := os.Stat(filepath.Join(liveDir, strings.TrimPrefix(name, "assets/")))
	if err != nil || fi.IsDir() {
		return nil, false
	}
	return []assetFileSig{{modNano: fi.ModTime().UnixNano(), size: fi.Size()}}, true
}

func (s *Server) serveLiveAsset(w http.ResponseWriter, r *http.Request, liveDir, name, ct string) bool {
	modules, isBundle := appJSBundleModules(name)
	sigs, ok := statLiveAssetForModules(liveDir, name, modules)
	if !ok {
		return false
	}
	s.liveAssetsMu.RLock()
	entry, hit := s.liveAssets[name]
	s.liveAssetsMu.RUnlock()
	if hit && entry.dir == liveDir && slices.Equal(entry.sigs, sigs) {
		if matchesETag(r, entry.asset.etag) {
			serveCachedStaticAsset(w, r, entry.asset)
			return true
		}
		if r != nil && !entry.gzChecked && acceptsGzip(r.Header.Get("Accept-Encoding")) {
			s.liveAssetsMu.Lock()
			cur, curHit := s.liveAssets[name]
			if curHit && cur.dir == liveDir && slices.Equal(cur.sigs, sigs) && !cur.gzChecked {
				cur.asset.gz = gzipStaticBytes(cur.asset.raw)
				cur.gzChecked = true
				if s.liveAssets == nil {
					s.liveAssets = make(map[string]liveAssetCacheEntry)
				}
				s.liveAssets[name] = cur
				entry = cur
			} else if curHit && cur.dir == liveDir && slices.Equal(cur.sigs, sigs) {
				entry = cur
			}
			s.liveAssetsMu.Unlock()
		}
		serveCachedStaticAsset(w, r, entry.asset)
		return true
	}

	var (
		raw []byte
		err error
	)
	if isBundle {
		raw, err = buildAppJSFromDirModules(liveDir, modules)
	} else if name == "assets/styles.css" {
		raw, err = os.ReadFile(filepath.Join(liveDir, "styles.css"))
		if err == nil {
			plan, pErr := os.ReadFile(filepath.Join(liveDir, "plan.css"))
			if pErr == nil {
				raw = append(append(raw, '\n'), plan...)
			} else if errors.Is(pErr, os.ErrNotExist) {
				if embPlan, eErr := fs.ReadFile(embeddedAssets, "assets/plan.css"); eErr == nil {
					raw = append(append(raw, '\n'), embPlan...)
				}
			} else {
				err = pErr
			}
		}
	} else {
		raw, err = os.ReadFile(filepath.Join(liveDir, strings.TrimPrefix(name, "assets/")))
		// Keep checkout-backed dashboards identical to the embedded stylesheet.
		if err == nil && name == "assets/styles.css" {
			var plan []byte
			plan, err = os.ReadFile(filepath.Join(liveDir, "plan.css"))
			raw = append(append(raw, '\n'), plan...)
		}
	}
	if err != nil || len(raw) == 0 {
		return false
	}
	etag := computeETag(raw)
	newEntry := liveAssetCacheEntry{
		dir:  liveDir,
		sigs: sigs,
		asset: cachedStaticAsset{
			raw:         raw,
			etag:        etag,
			contentType: ct,
		},
	}
	if !matchesETag(r, etag) && r != nil && acceptsGzip(r.Header.Get("Accept-Encoding")) {
		newEntry.asset.gz = gzipStaticBytes(raw)
		newEntry.gzChecked = true
	}
	s.liveAssetsMu.Lock()
	if s.liveAssets == nil {
		s.liveAssets = make(map[string]liveAssetCacheEntry)
	}
	s.liveAssets[name] = newEntry
	s.liveAssetsMu.Unlock()
	serveCachedStaticAsset(w, r, newEntry.asset)
	return true
}

func (s *Server) liveAssetsDir() string {
	if strings.TrimSpace(os.Getenv("NECTERE_LIVE_ASSETS")) == "0" {
		return ""
	}
	if envDir := strings.TrimSpace(os.Getenv("NECTERE_LIVE_ASSETS_DIR")); envDir != "" {
		if st, err := os.Stat(filepath.Join(envDir, "index.html")); err == nil && !st.IsDir() {
			return envDir
		}
	}
	if s.cfg.PluginRoot != "" {
		cand := filepath.Join(s.cfg.PluginRoot, "internal", "server", "assets")
		if st, err := os.Stat(filepath.Join(cand, "index.html")); err == nil && !st.IsDir() {
			return cand
		}
	}
	return ""
}

func buildAppJSFromDir(assetsDir string) ([]byte, error) {
	return buildAppJSFromDirModules(assetsDir, appJSModules)
}

func buildAppJSFromDirModules(assetsDir string, modules []string) ([]byte, error) {
	var buf bytes.Buffer
	for _, name := range modules {
		rel := strings.TrimPrefix(name, "assets/")
		b, err := os.ReadFile(filepath.Join(assetsDir, rel))
		if err != nil {
			return nil, err
		}
		fmt.Fprintf(&buf, "\n/* --- %s --- */\n", filepath.Base(name))
		buf.Write(b)
		if len(b) == 0 || b[len(b)-1] != '\n' {
			buf.WriteByte('\n')
		}
	}
	return buf.Bytes(), nil
}

func (s *Server) serveStatic(name, ct string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if name == "assets/index.html" && r.URL.Path != "/" && r.URL.Path != "/index.html" {
			http.NotFound(w, r)
			return
		}
		if liveDir := s.liveAssetsDir(); liveDir != "" {
			if s.serveLiveAsset(w, r, liveDir, name, ct) {
				return
			}
		}
		if asset, ok := s.staticAssets[name]; ok {
			serveCachedStaticAsset(w, r, asset)
			return
		}
		if mods, ok := appJSBundleModules(name); ok {
			if raw := buildAppJSBundleFromFS(embeddedAssets, mods); len(raw) > 0 {
				serveCachedStaticAsset(w, r, buildStaticAsset(raw, ct))
				return
			}
		}
		if raw, err := fs.ReadFile(embeddedAssets, name); err == nil && len(raw) > 0 {
			if name == "assets/styles.css" {
				if plan, pErr := fs.ReadFile(embeddedAssets, "assets/plan.css"); pErr == nil {
					raw = append(append(raw, '\n'), plan...)
				}
			}
			serveCachedStaticAsset(w, r, buildStaticAsset(raw, ct))
			return
		}
		http.Error(w, "asset missing: "+name, http.StatusNotFound)
	}
}
