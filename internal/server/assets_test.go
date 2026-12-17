package server

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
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
		"assets/plan.css",
		"assets/preload.js",
		"assets/logo.svg",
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
	if !bytes.Equal(before.Body.Bytes(), srv.staticAssets["assets/styles.css"].raw) || !strings.Contains(before.Body.String(), "#replay-lanes") {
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
