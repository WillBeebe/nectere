package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

var expectedFamilyOrderRules = map[string]struct {
	first string
	last  string
}{
	"00": {first: "00_store.js", last: "00_store_selectors.js"},
	"03": {first: "03_ui.js", last: "03_ui_prefs.js"},
	"04": {first: "04_graph.js", last: "04_graph_controller.js"},
	"05": {first: "05_swarm.js", last: "05_swarm_events.js"},
	"06": {first: "06_workspace_graph.js", last: "06_workspace_graph_render.js"},
}

// validateAppJSModuleOrder is an independent contract check for the ordered JS
// module manifest against a set of discovered embedded module paths.
func validateAppJSModuleOrder(modules, embedded []string) error {
	if len(modules) == 0 {
		return fmt.Errorf("manifest is empty")
	}
	embeddedSet := make(map[string]bool, len(embedded))
	for _, p := range embedded {
		embeddedSet[p] = true
	}
	seen := make(map[string]int, len(modules))
	byPrefix := make(map[string][]string)
	prevPrefix := -1
	for i, mod := range modules {
		if prevIdx, dup := seen[mod]; dup {
			return fmt.Errorf("duplicate module %q at indices %d and %d", mod, prevIdx, i)
		}
		seen[mod] = i
		if !embeddedSet[mod] {
			return fmt.Errorf("manifest module %q not found in embedded assets", mod)
		}
		base := filepath.Base(mod)
		prefixStr, _, ok := strings.Cut(base, "_")
		if !ok || len(prefixStr) != 2 {
			return fmt.Errorf("module %q missing two-digit numeric prefix", mod)
		}
		prefixNum, err := strconv.Atoi(prefixStr)
		if err != nil {
			return fmt.Errorf("module %q has non-numeric prefix %q: %w", mod, prefixStr, err)
		}
		if prefixNum < prevPrefix {
			return fmt.Errorf("misordered module %q (prefix %02d) after prefix %02d", mod, prefixNum, prevPrefix)
		}
		prevPrefix = prefixNum
		byPrefix[prefixStr] = append(byPrefix[prefixStr], base)
	}
	for _, p := range embedded {
		if _, ok := seen[p]; !ok {
			return fmt.Errorf("embedded asset %q missing from appJSModules manifest", p)
		}
	}
	for prefix, rule := range expectedFamilyOrderRules {
		fam := byPrefix[prefix]
		if len(fam) == 0 {
			return fmt.Errorf("expected family prefix %s missing from manifest", prefix)
		}
		if fam[0] != rule.first {
			return fmt.Errorf("family %s must start with %q, got %q", prefix, rule.first, fam[0])
		}
		if fam[len(fam)-1] != rule.last {
			return fmt.Errorf("family %s must end with %q, got %q", prefix, rule.last, fam[len(fam)-1])
		}
	}
	return nil
}

func TestAppJSManifest_OrderDuplicatesAndCompleteness(t *testing.T) {
	discovered, err := fs.Glob(embeddedAssets, "assets/js/*.js")
	if err != nil {
		t.Fatalf("glob embedded assets/js/*.js: %v", err)
	}
	if len(appJSModules) < 11 {
		t.Fatalf("expected >=11 split app JS modules, got %d", len(appJSModules))
	}
	if err := validateAppJSModuleOrder(appJSModules, discovered); err != nil {
		t.Fatalf("appJSModules failed independent manifest check: %v", err)
	}

	// Verify family helper matches flattened manifest order without drift.
	familyNames := make([]string, 0, len(appJSManifest))
	seenFam := make(map[string]bool, len(appJSManifest))
	for _, fam := range appJSManifest {
		if seenFam[fam.name] {
			t.Fatalf("duplicate family %q in appJSManifest", fam.name)
		}
		seenFam[fam.name] = true
		familyNames = append(familyNames, fam.name)
	}
	if got := appJSFamilyModules(familyNames...); !slices.Equal(got, appJSModules) {
		t.Fatalf("appJSFamilyModules mismatch:\ngot:  %v\nwant: %v", got, appJSModules)
	}

	// Verify /app.js bundle preserves exact banner ordering and non-empty bodies.
	bundle := string(buildAppJSBundle())
	lastPos := -1
	for _, mod := range appJSModules {
		raw, err := fs.ReadFile(embeddedAssets, mod)
		if err != nil || len(bytes.TrimSpace(raw)) == 0 {
			t.Fatalf("embedded module %s unreadable or empty: err=%v len=%d", mod, err, len(raw))
		}
		banner := "/* --- " + filepath.Base(mod) + " --- */"
		pos := strings.Index(bundle, banner)
		if pos < 0 {
			t.Fatalf("bundle missing banner %q", banner)
		}
		if pos <= lastPos {
			t.Fatalf("bundle banner %q out of order (pos=%d <= prev=%d)", banner, pos, lastPos)
		}
		lastPos = pos
	}
}

func TestValidateAppJSManifest_RejectsMissingDuplicateAndMisordered(t *testing.T) {
	discovered, err := fs.Glob(embeddedAssets, "assets/js/*.js")
	if err != nil {
		t.Fatalf("glob embedded assets/js/*.js: %v", err)
	}

	t.Run("missing_embedded_module", func(t *testing.T) {
		trimmed := slices.Clone(appJSModules[:len(appJSModules)-1])
		if err := validateAppJSModuleOrder(trimmed, discovered); err == nil || !strings.Contains(err.Error(), "missing from appJSModules") {
			t.Fatalf("expected missing-module error, got %v", err)
		}
	})

	t.Run("duplicate_module", func(t *testing.T) {
		dup := append(slices.Clone(appJSModules), appJSModules[0])
		if err := validateAppJSModuleOrder(dup, discovered); err == nil || !strings.Contains(err.Error(), "duplicate module") {
			t.Fatalf("expected duplicate-module error, got %v", err)
		}
	})

	t.Run("misordered_prefix", func(t *testing.T) {
		swapped := slices.Clone(appJSModules)
		iGraph := slices.Index(swapped, "assets/js/04_graph.js")
		iSwarm := slices.Index(swapped, "assets/js/05_swarm.js")
		swapped[iGraph], swapped[iSwarm] = swapped[iSwarm], swapped[iGraph]
		if err := validateAppJSModuleOrder(swapped, discovered); err == nil || !strings.Contains(err.Error(), "misordered module") {
			t.Fatalf("expected misordered-prefix error, got %v", err)
		}
	})

	t.Run("sibling_before_family_root", func(t *testing.T) {
		swapped := slices.Clone(appJSModules)
		swapped[0], swapped[1] = swapped[1], swapped[0]
		if err := validateAppJSModuleOrder(swapped, discovered); err == nil || !strings.Contains(err.Error(), "must start with") {
			t.Fatalf("expected family-root order error, got %v", err)
		}
	})

	t.Run("terminal_module_before_sibling", func(t *testing.T) {
		swapped := slices.Clone(appJSModules)
		iCtrl := slices.Index(swapped, "assets/js/04_graph_controller.js")
		iNodes := slices.Index(swapped, "assets/js/04_graph_nodes.js")
		swapped[iCtrl], swapped[iNodes] = swapped[iNodes], swapped[iCtrl]
		if err := validateAppJSModuleOrder(swapped, discovered); err == nil || !strings.Contains(err.Error(), "must end with") {
			t.Fatalf("expected family-end order error, got %v", err)
		}
	})
}

func stageLiveAssetsDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	staticFiles := []string{
		"assets/index.html",
		"assets/styles.css",
		"assets/aurora.css",
		"assets/plan.css",
		"assets/preload.js",
		"assets/logo.svg",
		"assets/shared-worker.js",
	}
	for _, name := range append(staticFiles, appJSModules...) {
		raw, err := fs.ReadFile(embeddedAssets, name)
		if err != nil {
			t.Fatalf("read embedded %s: %v", name, err)
		}
		rel := strings.TrimPrefix(name, "assets/")
		dst := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dst, err)
		}
		if err := os.WriteFile(dst, raw, 0o600); err != nil {
			t.Fatalf("write %s: %v", dst, err)
		}
	}
	return dir
}

func TestLiveAuroraStyles(t *testing.T) {
	dir := stageLiveAssetsDir(t)
	srv := New(Config{PluginRoot: t.TempDir()})
	defer srv.Close()
	get := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		if !srv.serveLiveAsset(w, httptest.NewRequest("GET", "/aurora.css", nil), dir, "assets/aurora.css", "text/css") {
			t.Fatal("missing live Aurora styles")
		}
		return w
	}
	before := get()
	if !bytes.Equal(minifyCSS(before.Body.Bytes()), srv.staticAssets["assets/aurora.css"].rawBytes()) {
		t.Fatal("live and embedded Aurora styles differ")
	}
	mustWriteTestFile(t, filepath.Join(dir, "aurora.css"), []byte(".graph-surface { color: plum; }"))
	after := get()
	if before.Header().Get("ETag") == after.Header().Get("ETag") || !strings.Contains(after.Body.String(), "plum") {
		t.Fatal("theme changes did not invalidate live styles")
	}
}

func TestLivePlaybackStyles(t *testing.T) {
	dir := stageLiveAssetsDir(t)
	srv := New(Config{PluginRoot: t.TempDir()})
	defer srv.Close()
	get := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		if !srv.serveLiveAsset(w, httptest.NewRequest("GET", "/styles.css", nil), dir, "assets/styles.css", "text/css") {
			t.Fatal("missing live dashboard styles")
		}
		return w
	}
	before := get()
	if !bytes.Equal(minifyCSS(before.Body.Bytes()), srv.staticAssets["assets/styles.css"].rawBytes()) || !strings.Contains(before.Body.String(), "#replay-lanes") {
		t.Fatal("live and embedded dashboard styles differ")
	}
	mustWriteTestFile(t, filepath.Join(dir, "plan.css"), []byte("#replay { color: blue; }"))
	after := get()
	if before.Header().Get("ETag") == after.Header().Get("ETag") || !strings.Contains(after.Body.String(), "#replay { color: blue; }") {
		t.Fatal("plan changes did not invalidate live styles")
	}
}

func gunzipBody(t *testing.T, data []byte) []byte {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	defer zr.Close()
	out, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("gunzip ReadAll: %v", err)
	}
	return out
}

func TestLiveAssets_ModuleElevenReloadETagGzipAnd304(t *testing.T) {
	if len(appJSModules) < 11 {
		t.Fatalf("need at least 11 modules to test module 11 live reload, got %d", len(appJSModules))
	}
	liveDir := stageLiveAssetsDir(t)
	t.Setenv("NECTERE_LIVE_ASSETS", "")
	t.Setenv("NECTERE_LIVE_ASSETS_DIR", liveDir)

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      "tok-live-assets",
	})
	defer srv.Close()
	handler := srv.Handler()

	doReq := func(acceptGzip bool, ifNoneMatch string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/app.js", nil)
		if acceptGzip {
			req.Header.Set("Accept-Encoding", "gzip, deflate")
		}
		if ifNoneMatch != "" {
			req.Header.Set("If-None-Match", ifNoneMatch)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// 1. Initial plain + gzip responses and 304 validation.
	recPlain1 := doReq(false, "")
	if recPlain1.Code != http.StatusOK {
		t.Fatalf("initial GET /app.js status=%d", recPlain1.Code)
	}
	etag1 := recPlain1.Header().Get("ETag")
	if etag1 == "" {
		t.Fatal("initial GET /app.js missing ETag")
	}
	if recPlain1.Header().Get("Cache-Control") != "no-cache" {
		t.Fatalf("expected Cache-Control=no-cache, got %q", recPlain1.Header().Get("Cache-Control"))
	}
	if !strings.Contains(recPlain1.Header().Get("Vary"), "Accept-Encoding") {
		t.Fatalf("expected Vary: Accept-Encoding, got %q", recPlain1.Header().Get("Vary"))
	}

	recGz1 := doReq(true, "")
	if recGz1.Code != http.StatusOK || recGz1.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("initial gzip GET /app.js status=%d encoding=%q", recGz1.Code, recGz1.Header().Get("Content-Encoding"))
	}
	if recGz1.Header().Get("ETag") != etag1 {
		t.Fatalf("gzip ETag=%q != plain ETag=%q", recGz1.Header().Get("ETag"), etag1)
	}
	if !bytes.Equal(gunzipBody(t, recGz1.Body.Bytes()), recPlain1.Body.Bytes()) {
		t.Fatal("initial gunzipped /app.js does not match plain bytes")
	}

	for _, gz := range []bool{false, true} {
		rec304 := doReq(gz, etag1)
		if rec304.Code != http.StatusNotModified || rec304.Body.Len() != 0 {
			t.Fatalf("expected 304 empty body (gzip=%v), got status=%d len=%d", gz, rec304.Code, rec304.Body.Len())
		}
	}

	// 2. Edit module 11 (index 10) on disk; verify live reload, new ETag, gzip, and 304.
	mod11 := appJSModules[10]
	mod11Path := filepath.Join(liveDir, strings.TrimPrefix(mod11, "assets/"))
	origMod11, err := os.ReadFile(mod11Path)
	if err != nil {
		t.Fatalf("read staged module 11 (%s): %v", mod11, err)
	}
	marker11 := "\n/* live-reload-module-11-marker */\n"
	if err := os.WriteFile(mod11Path, append(origMod11, []byte(marker11)...), 0o600); err != nil {
		t.Fatalf("write module 11: %v", err)
	}
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(mod11Path, future, future); err != nil {
		t.Fatalf("chtimes module 11: %v", err)
	}

	// Sending old ETag with gzip must NOT return 304; it must rebuild and return 200 with a new ETag.
	recGz2 := doReq(true, etag1)
	if recGz2.Code != http.StatusOK {
		t.Fatalf("after editing module 11 (%s), expected 200 not %d (silent fallback or stale cache)", mod11, recGz2.Code)
	}
	if recGz2.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("reloaded gzip response missing Content-Encoding=gzip, got %q", recGz2.Header().Get("Content-Encoding"))
	}
	etag2 := recGz2.Header().Get("ETag")
	if etag2 == "" || etag2 == etag1 {
		t.Fatalf("expected new ETag after editing module 11, got old=%q new=%q", etag1, etag2)
	}
	body2FromGz := gunzipBody(t, recGz2.Body.Bytes())
	if !bytes.Contains(body2FromGz, []byte(marker11)) {
		t.Fatalf("reloaded gzipped /app.js missing module 11 edit marker")
	}

	recPlain2 := doReq(false, "")
	if recPlain2.Code != http.StatusOK || recPlain2.Header().Get("ETag") != etag2 || !bytes.Equal(recPlain2.Body.Bytes(), body2FromGz) {
		t.Fatalf("reloaded plain /app.js mismatch with gzipped response (code=%d etag=%q)", recPlain2.Code, recPlain2.Header().Get("ETag"))
	}
	rec304v2 := doReq(true, etag2)
	if rec304v2.Code != http.StatusNotModified || rec304v2.Body.Len() != 0 {
		t.Fatalf("expected 304 for updated ETag2, got status=%d len=%d", rec304v2.Code, rec304v2.Body.Len())
	}

	// 3. Edit the final module as well (beyond index 10) and confirm live reload.
	lastMod := appJSModules[len(appJSModules)-1]
	lastPath := filepath.Join(liveDir, strings.TrimPrefix(lastMod, "assets/"))
	origLast, err := os.ReadFile(lastPath)
	if err != nil {
		t.Fatalf("read staged last module (%s): %v", lastMod, err)
	}
	markerLast := "\n/* live-reload-last-module-marker */\n"
	if err := os.WriteFile(lastPath, append(origLast, []byte(markerLast)...), 0o600); err != nil {
		t.Fatalf("write last module: %v", err)
	}
	future2 := future.Add(2 * time.Second)
	if err := os.Chtimes(lastPath, future2, future2); err != nil {
		t.Fatalf("chtimes last module: %v", err)
	}
	recPlain3 := doReq(false, etag2)
	if recPlain3.Code != http.StatusOK || recPlain3.Header().Get("ETag") == etag2 || !bytes.Contains(recPlain3.Body.Bytes(), []byte(markerLast)) {
		t.Fatalf("expected live reload after editing last module (%s), status=%d etag=%q", lastMod, recPlain3.Code, recPlain3.Header().Get("ETag"))
	}

	// 4. Removing a live module cleanly falls back to embedded assets without error.
	if err := os.Remove(mod11Path); err != nil {
		t.Fatalf("remove module 11: %v", err)
	}
	recFallback := doReq(false, "")
	if recFallback.Code != http.StatusOK {
		t.Fatalf("fallback GET /app.js status=%d", recFallback.Code)
	}
	if bytes.Contains(recFallback.Body.Bytes(), []byte(marker11)) || bytes.Contains(recFallback.Body.Bytes(), []byte(markerLast)) {
		t.Fatal("expected embedded fallback when live module is missing")
	}
}

func TestStatLiveAssetForModules_DynamicCapacityAndMissingFallback(t *testing.T) {
	dir := t.TempDir()
	for _, count := range []int{12, 25} {
		mods := make([]string, count)
		for i := range count {
			rel := fmt.Sprintf("js/%02d_mod_%02d.js", i, i)
			mods[i] = "assets/" + rel
			full := filepath.Join(dir, rel)
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(full, []byte(fmt.Sprintf("// mod %d\n", i)), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		sigs, ok := statLiveAssetForModules(dir, "app.js", mods)
		if !ok {
			t.Fatalf("statLiveAssetForModules failed for %d modules", count)
		}
		if len(sigs) != count || cap(sigs) != count {
			t.Fatalf("signature storage capacity mismatch for %d modules: len=%d cap=%d", count, len(sigs), cap(sigs))
		}
	}
	if _, ok := statLiveAssetForModules(dir, "app.js", nil); ok {
		t.Fatal("expected empty module list to return ok=false")
	}
}

func TestAppJSChunkManifest_PartitionsAppJSModulesAndBuildsStaticAssets(t *testing.T) {
	// 04_graph_canvas.js must appear immediately before 04_graph_controller.js in appJSModules.
	iCanvas := slices.Index(appJSModules, "assets/js/04_graph_canvas.js")
	iCtrl := slices.Index(appJSModules, "assets/js/04_graph_controller.js")
	if iCanvas < 0 || iCtrl != iCanvas+1 {
		t.Fatalf("expected 04_graph_canvas.js immediately before 04_graph_controller.js, got indices canvas=%d ctrl=%d", iCanvas, iCtrl)
	}

	// Verify chunk manifest is an exact disjoint partition of appJSModules.
	wantChunks := []string{
		"app-core.js",
		"app-fari.js",
		"app-backdrop.js",
		"app-celestial.js",
		"app-workspace-graph.js",
		"app-panels.js",
		"app-example.js",
	}
	gotChunks := make([]string, 0, len(appJSChunkManifest))
	seenMod := make(map[string]string, len(appJSModules))
	for _, chunk := range appJSChunkManifest {
		gotChunks = append(gotChunks, chunk.name)
		if len(chunk.modules) == 0 {
			t.Fatalf("chunk %q has no modules", chunk.name)
		}
		for _, mod := range chunk.modules {
			if prev, dup := seenMod[mod]; dup {
				t.Fatalf("module %q duplicated in chunks %q and %q", mod, prev, chunk.name)
			}
			seenMod[mod] = chunk.name
		}
	}
	if !slices.Equal(gotChunks, wantChunks) {
		t.Fatalf("chunk names = %v, want %v", gotChunks, wantChunks)
	}
	for _, mod := range []string{"assets/js/03_fari_surface.js", "assets/js/03_fari_application.js", "assets/js/05_fari_controls.js", "assets/js/05_task_steps.js"} {
		if seenMod[mod] != "app-fari.js" {
			t.Fatalf("%s must load only on opt-in", mod)
		}
	}
	if len(seenMod) != len(appJSModules) {
		t.Fatalf("chunk partition count = %d, want %d", len(seenMod), len(appJSModules))
	}
	for _, mod := range appJSModules {
		if _, ok := seenMod[mod]; !ok {
			t.Fatalf("appJSModules entry %q missing from appJSChunkManifest", mod)
		}
	}

	// Verify buildStaticAssets builds all lazy chunks and shared-worker.js with
	// ETags, skips eager monolithic app.js, and stores gz-only when compressed.
	assets := buildStaticAssets()
	if _, hasApp := assets["app.js"]; hasApp {
		t.Fatal("buildStaticAssets must not eagerly cache monolithic app.js")
	}
	for _, key := range append(slices.Clone(wantChunks), "assets/shared-worker.js", "assets/styles.css") {
		a, ok := assets[key]
		if !ok || len(a.rawBytes()) == 0 || a.etag == "" || a.contentType == "" {
			t.Fatalf("staticAssets[%q] incomplete: ok=%v len=%d etag=%q ct=%q", key, ok, len(a.rawBytes()), a.etag, a.contentType)
		}
		if len(a.gz) > 0 && len(a.raw) != 0 {
			t.Fatalf("staticAssets[%q] stores both raw (%d) and gz (%d)", key, len(a.raw), len(a.gz))
		}
	}
	if staticAssetsTotalBytes(assets) <= 0 {
		t.Fatalf("expected positive staticAssetsTotalBytes")
	}
}

func TestLiveAssets_ChunksAndStylesPlanCSSReload(t *testing.T) {
	liveDir := stageLiveAssetsDir(t)
	t.Setenv("NECTERE_LIVE_ASSETS", "")
	t.Setenv("NECTERE_LIVE_ASSETS_DIR", liveDir)

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      "tok-live-chunks",
	})
	defer srv.Close()

	// 1. Live styles.css appends live plan.css and invalidates when plan.css changes.
	stylesHandler := srv.serveStatic("assets/styles.css", "text/css; charset=utf-8")
	reqCSS := func(gz bool, inm string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/styles.css", nil)
		if gz {
			req.Header.Set("Accept-Encoding", "gzip")
		}
		if inm != "" {
			req.Header.Set("If-None-Match", inm)
		}
		rec := httptest.NewRecorder()
		stylesHandler(rec, req)
		return rec
	}

	css1 := reqCSS(false, "")
	if css1.Code != http.StatusOK {
		t.Fatalf("initial live styles.css status=%d", css1.Code)
	}
	planRaw, err := os.ReadFile(filepath.Join(liveDir, "plan.css"))
	if err != nil {
		t.Fatalf("read staged plan.css: %v", err)
	}
	if !bytes.Contains(css1.Body.Bytes(), bytes.TrimSpace(planRaw)) {
		t.Fatal("live styles.css response did not append plan.css")
	}
	cssETag1 := css1.Header().Get("ETag")
	if css304 := reqCSS(true, cssETag1); css304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 for matching styles.css ETag, got %d", css304.Code)
	}

	planMarker := "\n/* live-plan-css-reload-marker { display: block; } */\n"
	planPath := filepath.Join(liveDir, "plan.css")
	if err := os.WriteFile(planPath, append(planRaw, []byte(planMarker)...), 0o600); err != nil {
		t.Fatalf("write plan.css: %v", err)
	}
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(planPath, future, future); err != nil {
		t.Fatalf("chtimes plan.css: %v", err)
	}

	css2 := reqCSS(true, cssETag1)
	if css2.Code != http.StatusOK || css2.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected 200 gzip after plan.css edit, got status=%d enc=%q", css2.Code, css2.Header().Get("Content-Encoding"))
	}
	if css2.Header().Get("ETag") == cssETag1 {
		t.Fatal("expected ETag change after live plan.css edit")
	}
	if !bytes.Contains(gunzipBody(t, css2.Body.Bytes()), []byte(planMarker)) {
		t.Fatal("reloaded styles.css missing updated plan.css marker")
	}

	// 2. Live lazy chunks (app-panels.js and shared-worker.js) support gzip, ETag, 304, and reload.
	panelsHandler := srv.serveStatic("app-panels.js", "application/javascript; charset=utf-8")
	reqChunk := func(h http.HandlerFunc, path string, gz bool, inm string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if gz {
			req.Header.Set("Accept-Encoding", "gzip")
		}
		if inm != "" {
			req.Header.Set("If-None-Match", inm)
		}
		rec := httptest.NewRecorder()
		h(rec, req)
		return rec
	}

	p1 := reqChunk(panelsHandler, "/app-panels.js", true, "")
	if p1.Code != http.StatusOK || p1.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("initial app-panels.js status=%d enc=%q", p1.Code, p1.Header().Get("Content-Encoding"))
	}
	pETag1 := p1.Header().Get("ETag")
	pBody1 := gunzipBody(t, p1.Body.Bytes())
	if !bytes.Contains(pBody1, []byte("/* --- 05_swarm_panels.js --- */")) || !bytes.Contains(pBody1, []byte("/* --- 05_swarm_outcome.js --- */")) {
		t.Fatal("app-panels.js missing expected module banners")
	}
	if p304 := reqChunk(panelsHandler, "/app-panels.js", true, pETag1); p304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 for app-panels.js, got %d", p304.Code)
	}

	panelsModPath := filepath.Join(liveDir, "js", "05_swarm_panels.js")
	origPanels, err := os.ReadFile(panelsModPath)
	if err != nil {
		t.Fatalf("read 05_swarm_panels.js: %v", err)
	}
	chunkMarker := "\n/* live-chunk-reload-marker */\n"
	if err := os.WriteFile(panelsModPath, append(origPanels, []byte(chunkMarker)...), 0o600); err != nil {
		t.Fatalf("write 05_swarm_panels.js: %v", err)
	}
	future2 := future.Add(2 * time.Second)
	if err := os.Chtimes(panelsModPath, future2, future2); err != nil {
		t.Fatalf("chtimes 05_swarm_panels.js: %v", err)
	}
	p2 := reqChunk(panelsHandler, "/app-panels.js", false, pETag1)
	if p2.Code != http.StatusOK || p2.Header().Get("ETag") == pETag1 || !bytes.Contains(p2.Body.Bytes(), []byte(chunkMarker)) {
		t.Fatalf("expected live reload for app-panels.js, status=%d etag=%q", p2.Code, p2.Header().Get("ETag"))
	}

	swHandler := srv.serveStatic("assets/shared-worker.js", "application/javascript; charset=utf-8")
	sw1 := reqChunk(swHandler, "/shared-worker.js", false, "")
	if sw1.Code != http.StatusOK || sw1.Body.Len() == 0 || sw1.Header().Get("ETag") == "" {
		t.Fatalf("live shared-worker.js status=%d len=%d etag=%q", sw1.Code, sw1.Body.Len(), sw1.Header().Get("ETag"))
	}
	if sw304 := reqChunk(swHandler, "/shared-worker.js", false, sw1.Header().Get("ETag")); sw304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 for shared-worker.js, got %d", sw304.Code)
	}
}

func TestStaticAssets_MinifiersAndRoutes(t *testing.T) {
	cssIn := `/* header */
.card {
  width: calc(100% - 12px);
  margin: calc(1rem + 2px);
  content: "/* keep */ a; b";
  color: red;
}
@media screen and (min-width: 600px) {
  div :hover > span { display: block; }
}
.x { border: 1px/*sep*/solid #000; }
`
	cssOut := string(minifyCSS([]byte(cssIn)))
	for _, want := range []string{
		"calc(100% - 12px)",
		"calc(1rem + 2px)",
		`"/* keep */ a; b"`,
		"and (min-width:600px)",
		"div :hover>span{display:block}",
		"color:red}",
		"1px solid #000}",
	} {
		if !strings.Contains(cssOut, want) {
			t.Fatalf("minifyCSS missing %q in %q", want, cssOut)
		}
	}
	if strings.Contains(cssOut, "header") || strings.Contains(cssOut, "sep") || strings.Contains(cssOut, ";}") {
		t.Fatalf("minifyCSS retained comment or trailing semicolon: %q", cssOut)
	}

	jsCases := []struct {
		name string
		in   string
		want string
	}{
		{"url_strings", "  const u = 'https://example.com/a//b'; // strip\n  const v = \"http://x/*y*/\";  \n\n", "const u = 'https://example.com/a//b';\nconst v = \"http://x/*y*/\";\n"},
		{"regex_and_class", "const r = /https?:\\/\\/[a-z/]+/gi; // c\n", "const r = /https?:\\/\\/[a-z/]+/gi;\n"},
		{"regex_after_kw_and_if", "function f(s) {\n  if (s) /a\\/b/.test(s)\n  return /c\\/d/.test(s)\n}\n", "function f(s) {\nif (s) /a\\/b/.test(s)\nreturn /c\\/d/.test(s)\n}\n"},
		{"division_not_regex", "const d = a / b / c;\nconst e = obj.return / 2;\nconst f = (a + b) / 2;\nx /= /a/.source.length;\n", "const d = a / b / c;\nconst e = obj.return / 2;\nconst f = (a + b) / 2;\nx /= /a/.source.length;\n"},
		{"nested_template", "const t = `https://a ${ /* c */ `nested ${x + 1}` } // keep`;\n", "const t = `https://a ${ `nested ${x + 1}` } // keep`;\n"},
		{"nested_template_tight", "const t = `a ${/*c*/`b`}`;\n", "const t = `a ${`b`}`;\n"},
		{"escaped_quotes", "const q = 'it\\'s // ok';\nconst w = \"say \\\"hi\\\"\";\nconst b = `\\`${1}\\``;\n", "const q = 'it\\'s // ok';\nconst w = \"say \\\"hi\\\"\";\nconst b = `\\`${1}\\``;\n"},
		{"asi_newlines", "function g() {\n  return\n  1\n}\nconst a = 1\nconst b = 2\nreturn/*\n*/3\n", "function g() {\nreturn\n1\n}\nconst a = 1\nconst b = 2\nreturn\n3\n"},
		{"comment_token_merge", "const x = return/*c*/1;\nconst y = a/*c*/b;\nconst z = a+/*c*/+b;\nconst m = a-/*c*/-b;\nfoo(/*c*/);\n", "const x = return 1;\nconst y = a b;\nconst z = a+ +b;\nconst m = a- -b;\nfoo();\n"},
	}
	for _, tc := range jsCases {
		if got := string(minifyJS([]byte(tc.in))); got != tc.want {
			t.Errorf("minifyJS(%s):\n got: %q\nwant: %q", tc.name, got, tc.want)
		}
	}

	// On-demand /app.js, gz-only inflation fallback, and /fari-audio-worklet.js route.
	t.Setenv("NECTERE_LIVE_ASSETS", "0")
	srv := New(Config{PluginRoot: t.TempDir()})
	defer srv.Close()
	if _, has := srv.staticAssets["app.js"]; has {
		t.Fatal("srv.staticAssets should not contain app.js")
	}

	get := func(path, ae, inm string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if ae != "" {
			req.Header.Set("Accept-Encoding", ae)
		}
		if inm != "" {
			req.Header.Set("If-None-Match", inm)
		}
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}

	css := get("/aurora.css", "gzip", "")
	if css.Code != http.StatusOK || !strings.HasPrefix(css.Header().Get("Content-Type"), "text/css") ||
		css.Header().Get("Content-Encoding") != "gzip" || !bytes.Contains(gunzipBody(t, css.Body.Bytes()), []byte("--fb-bg:#0c0d16")) {
		t.Fatalf("embedded Aurora styles missing: %d %v", css.Code, css.Header())
	}
	if etag := css.Header().Get("ETag"); etag == "" || get("/aurora.css", "gzip", etag).Code != http.StatusNotModified {
		t.Fatalf("Aurora conditional GET failed for ETag %q", etag)
	}

	appGz := get("/app.js", "gzip", "")
	if appGz.Code != http.StatusOK || appGz.Header().Get("Content-Encoding") != "gzip" || appGz.Header().Get("ETag") == "" {
		t.Fatalf("/app.js gzip failed: code=%d enc=%q etag=%q", appGz.Code, appGz.Header().Get("Content-Encoding"), appGz.Header().Get("ETag"))
	}
	appPlain := get("/app.js", "", "")
	if appPlain.Code != http.StatusOK || appPlain.Header().Get("Content-Encoding") != "" {
		t.Fatalf("/app.js plain failed: code=%d enc=%q", appPlain.Code, appPlain.Header().Get("Content-Encoding"))
	}
	if !bytes.Equal(gunzipBody(t, appGz.Body.Bytes()), appPlain.Body.Bytes()) {
		t.Fatal("/app.js gzip and plain responses differ")
	}
	if app304 := get("/app.js", "gzip", appGz.Header().Get("ETag")); app304.Code != http.StatusNotModified {
		t.Fatalf("/app.js 304 expected, got %d", app304.Code)
	}

	// Inflate gz-only cached chunk when client lacks Accept-Encoding: gzip.
	coreAsset := srv.staticAssets["app-core.js"]
	if len(coreAsset.gz) == 0 || len(coreAsset.raw) != 0 {
		t.Fatalf("expected app-core.js stored gz-only, got raw=%d gz=%d", len(coreAsset.raw), len(coreAsset.gz))
	}
	corePlain := get("/app-core.js", "", "")
	if corePlain.Code != http.StatusOK || corePlain.Header().Get("Content-Encoding") != "" {
		t.Fatalf("/app-core.js plain failed: code=%d enc=%q", corePlain.Code, corePlain.Header().Get("Content-Encoding"))
	}
	if !bytes.Equal(corePlain.Body.Bytes(), gunzipBody(t, coreAsset.gz)) {
		t.Fatal("/app-core.js inflated plain body mismatch")
	}

	// Measure static_assets_bytes against raw+gz unminified baseline.
	t.Logf("staticAssetsTotalBytes(minified gz-only, no app.js)=%d", staticAssetsTotalBytes(srv.staticAssets))

	// /fari-audio-worklet.js route serves cleanly from embedded (404 if absent) and liveAssetsDir.
	wEmb := get("/fari-audio-worklet.js", "", "")
	if _, err := fs.Stat(embeddedAssets, "assets/fari-audio-worklet.js"); err == nil {
		if wEmb.Code != http.StatusOK {
			t.Fatalf("embedded /fari-audio-worklet.js status=%d, want 200", wEmb.Code)
		}
	} else if wEmb.Code != http.StatusNotFound {
		t.Fatalf("absent embedded /fari-audio-worklet.js status=%d, want 404", wEmb.Code)
	}

	liveDir := stageLiveAssetsDir(t)
	workletSrc := []byte("class FariWorklet extends AudioWorkletProcessor { process() { return true; } }\n")
	mustWriteTestFile(t, filepath.Join(liveDir, "fari-audio-worklet.js"), workletSrc)
	t.Setenv("NECTERE_LIVE_ASSETS", "")
	t.Setenv("NECTERE_LIVE_ASSETS_DIR", liveDir)
	wLive := get("/fari-audio-worklet.js", "", "")
	if wLive.Code != http.StatusOK || wLive.Header().Get("Content-Type") != "application/javascript; charset=utf-8" || !bytes.Equal(wLive.Body.Bytes(), workletSrc) {
		t.Fatalf("live /fari-audio-worklet.js mismatch: code=%d ct=%q body=%q", wLive.Code, wLive.Header().Get("Content-Type"), wLive.Body.String())
	}
}

func TestStaticAssets_MinifiedJSParse(t *testing.T) {
	jsBin, jsName := findJSRuntime()
	if jsBin == "" {
		t.Skip("no local JS runtime (node or gjs) found on PATH")
	}
	assets := buildStaticAssets()
	targets := make([]struct {
		name string
		src  []byte
	}, 0, len(appJSChunkManifest)+3)
	for _, chunk := range appJSChunkManifest {
		targets = append(targets, struct {
			name string
			src  []byte
		}{chunk.name, assets[chunk.name].rawBytes()})
	}
	for _, name := range []string{"assets/preload.js", "assets/shared-worker.js", "assets/fari-audio-worklet.js"} {
		if a, ok := assets[name]; ok {
			targets = append(targets, struct {
				name string
				src  []byte
			}{name, a.rawBytes()})
		}
	}
	targets = append(targets, struct {
		name string
		src  []byte
	}{"app.js", minifyJS(buildAppJSBundle())})

	var script bytes.Buffer
	for _, tgt := range targets {
		enc, err := json.Marshal(string(tgt.src))
		if err != nil {
			t.Fatalf("marshal %s: %v", tgt.name, err)
		}
		fmt.Fprintf(&script, "try { new Function(%s); } catch (e) { throw new Error(%q + ': ' + e.message); }\n", enc, tgt.name)
	}
	scriptPath := filepath.Join(t.TempDir(), "parse_check.js")
	mustWriteTestFile(t, scriptPath, script.Bytes())
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, jsBin, scriptPath).CombinedOutput()
	if err != nil {
		t.Fatalf("%s minified JS parse check failed: %v\n%s", jsName, err, string(out))
	}
	t.Logf("verified %d minified JS bundles parse cleanly via %s", len(targets), jsName)
}
