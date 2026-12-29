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
			"assets/js/03_picker.js",
			"assets/js/03_fari_surface.js",
			"assets/js/03_fari_application.js",
			"assets/js/03_sound_picker.js",
			"assets/js/03_ui_prefs.js",
		},
	},
	{
		name: "graph",
		modules: []string{
			"assets/js/04_graph.js",
			"assets/js/04_graph_cathedral.js",
			"assets/js/04_graph_providers.js",
			"assets/js/04_graph_celestial.js",
			"assets/js/04_graph_layout.js",
			"assets/js/04_graph_nodes.js",
			"assets/js/04_graph_motion_gen.js",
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
			"assets/js/05_task_steps.js",
			"assets/js/05_fari_controls.js",
			"assets/js/05_swarm_panels.js",
			"assets/js/05_swarm_peers.js",
			"assets/js/05_swarm_timeline.js",
			"assets/js/05_swarm_telemetry.js",
			"assets/js/05_decision_cards.js",
			"assets/js/05_question_inbox.js",
			"assets/js/05_swarm_events.js",
		},
	},
	{
		name: "workspace_graph",
		modules: []string{
			"assets/js/06_workspace_graph.js",
			"assets/js/06_posta_invitations.js",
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
			"assets/js/02_api.js",
			"assets/js/03_ui.js",
			"assets/js/03_picker.js",
			"assets/js/03_ui_prefs.js",
			"assets/js/04_graph.js",
			"assets/js/04_graph_cathedral.js",
			"assets/js/04_graph_providers.js",
			"assets/js/04_graph_layout.js",
			"assets/js/04_graph_nodes.js",
			"assets/js/04_graph_canvas.js",
			"assets/js/04_graph_controller.js",
			"assets/js/05_swarm.js",
			"assets/js/05_swarm_chrome.js",
			"assets/js/05_swarm_overview.js",
			"assets/js/05_swarm_timeline.js",
			"assets/js/05_swarm_telemetry.js",
			"assets/js/05_decision_cards.js",
			"assets/js/05_question_inbox.js",
			"assets/js/05_swarm_events.js",
			"assets/js/06_posta_invitations.js",
			"assets/js/07_boot.js",
		},
	},
	{
		name: "app-fari.js",
		modules: []string{
			"assets/js/03_fari_surface.js",
			"assets/js/03_fari_application.js",
			"assets/js/05_task_steps.js",
			"assets/js/05_fari_controls.js",
		},
	},
	{
		name: "app-backdrop.js",
		modules: []string{
			"assets/js/04_graph_motion_gen.js",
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
		name: "app-playback.js",
		modules: []string{
			"assets/js/07_timeline.js",
			"assets/js/07_evidence.js",
			"assets/js/07_recording.js",
			"assets/js/07_flight.js",
			"assets/js/07_playback.js",
		},
	},
	{
		name: "app-audio.js",
		modules: []string{
			"assets/js/01_handoffs.js",
			"assets/js/01_narration.js",
			"assets/js/01_symphony.js",
			"assets/js/01_listen.js",
			"assets/js/03_sound_picker.js",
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
		linkAppModule(&buf, name, b)
	}
	return buf.Bytes()
}

const maxPooledGzipBufCap = 2 << 20

var (
	gzipWriterPool = sync.Pool{
		New: func() any {
			gw, _ := gzip.NewWriterLevel(io.Discard, gzip.DefaultCompression)
			return gw
		},
	}
	gzipBufPool = sync.Pool{
		New: func() any {
			return new(bytes.Buffer)
		},
	}
	gzipReaderPool sync.Pool
)

func putPooledGzipBuf(buf *bytes.Buffer) {
	if buf.Cap() <= maxPooledGzipBufCap {
		buf.Reset()
		gzipBufPool.Put(buf)
	}
}

func gzipStaticBytes(raw []byte) []byte {
	if len(raw) == 0 {
		return nil
	}
	gzBuf := gzipBufPool.Get().(*bytes.Buffer)
	gzBuf.Reset()
	gw := gzipWriterPool.Get().(*gzip.Writer)
	gw.Reset(gzBuf)
	_, werr := gw.Write(raw)
	cerr := gw.Close()
	gw.Reset(io.Discard)
	gzipWriterPool.Put(gw)
	var out []byte
	if werr == nil && cerr == nil && gzBuf.Len() < len(raw) {
		out = append([]byte(nil), gzBuf.Bytes()...)
	}
	putPooledGzipBuf(gzBuf)
	return out
}

func gunzipStaticBytes(gz []byte) ([]byte, error) {
	if len(gz) == 0 {
		return nil, nil
	}
	var (
		zr  *gzip.Reader
		err error
	)
	if v := gzipReaderPool.Get(); v != nil {
		zr = v.(*gzip.Reader)
		err = zr.Reset(bytes.NewReader(gz))
	} else {
		zr, err = gzip.NewReader(bytes.NewReader(gz))
	}
	if err != nil {
		return nil, err
	}
	buf := gzipBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	_, rerr := io.Copy(buf, zr)
	cerr := zr.Close()
	if rerr == nil && cerr == nil {
		gzipReaderPool.Put(zr)
		out := append([]byte(nil), buf.Bytes()...)
		putPooledGzipBuf(buf)
		return out, nil
	}
	putPooledGzipBuf(buf)
	if rerr != nil {
		return nil, rerr
	}
	return nil, cerr
}

func (a cachedStaticAsset) rawBytes() []byte {
	if len(a.raw) > 0 || len(a.gz) == 0 {
		return a.raw
	}
	raw, err := gunzipStaticBytes(a.gz)
	if err != nil {
		return nil
	}
	return raw
}

func isCSSIdentChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b == '-' || b == '#' || b == '.' || b == '%' || b >= 0x80
}

func isCSSSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\f'
}

// cssNoSpaceAfter/Before strip whitespace around structural CSS punctuation
// while keeping spaces around + and - (for calc()), before '(' (for media
// queries like "and (...)"), and before ':' (for descendant ":hover" selectors).
func cssNoSpaceAfter(b byte) bool {
	switch b {
	case '{', '}', ';', ':', ',', '(', '>', '~':
		return true
	}
	return false
}

func cssNoSpaceBefore(b byte) bool {
	switch b {
	case '{', '}', ';', ',', ')', '>', '~':
		return true
	}
	return false
}

func minifyCSS(src []byte) []byte {
	out := make([]byte, 0, len(src))
	pendingSpace := false
	n := len(src)
	for i := 0; i < n; {
		c := src[i]
		if c == '/' && i+1 < n && src[i+1] == '*' {
			end := bytes.Index(src[i+2:], []byte("*/"))
			if end < 0 {
				break
			}
			next := i + 2 + end + 2
			if len(out) > 0 && next < n && isCSSIdentChar(out[len(out)-1]) && isCSSIdentChar(src[next]) {
				pendingSpace = true
			}
			i = next
			continue
		}
		if isCSSSpace(c) {
			pendingSpace = true
			i++
			continue
		}
		if pendingSpace {
			if len(out) > 0 && !cssNoSpaceAfter(out[len(out)-1]) && !cssNoSpaceBefore(c) {
				out = append(out, ' ')
			}
			pendingSpace = false
		}
		if c == '\'' || c == '"' {
			quote := c
			out = append(out, c)
			i++
			for i < n {
				ch := src[i]
				out = append(out, ch)
				i++
				if ch == '\\' && i < n {
					out = append(out, src[i])
					i++
					continue
				}
				if ch == quote {
					break
				}
			}
			continue
		}
		if c == '}' && len(out) > 0 && out[len(out)-1] == ';' {
			out = out[:len(out)-1]
		}
		out = append(out, c)
		i++
	}
	return out
}

func isJSIdentStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_' || b == '$' || b >= 0x80
}

func isJSIdentPart(b byte) bool {
	return isJSIdentStart(b) || (b >= '0' && b <= '9')
}

func isJSRegexKeyword(word string) bool {
	switch word {
	case "return", "case", "throw", "delete", "void", "typeof", "yield", "await",
		"in", "of", "instanceof", "new", "else", "do", "export", "default":
		return true
	}
	return false
}

func isJSControlParenKeyword(word string) bool {
	switch word {
	case "if", "while", "for", "with":
		return true
	}
	return false
}

func jsCommentNeedsSpace(prev, next byte) bool {
	if isJSIdentPart(prev) && isJSIdentPart(next) {
		return true
	}
	return (prev == '+' && next == '+') || (prev == '-' && next == '-') || (prev == '/' && next == '/') || (prev == '/' && next == '*') || (prev == '<' && next == '!')
}

// minifyJS strips JS comments, leading indentation, trailing whitespace, and
// blank lines while preserving newlines wherever code remains (so ASI cannot
// break) and strictly honoring strings, nested template literals, and regexes.
func minifyJS(src []byte) []byte {
	out := make([]byte, 0, len(src))
	n := len(src)
	allowRegex := true
	afterDot := false
	lineHasCode := false
	pendingSpace := false
	pendingCommentSpace := false
	inTemplate := false
	lastWord := ""
	var tmplBraces []int
	var parenStack []bool

	flushSpace := func(next byte) {
		if lineHasCode && len(out) > 0 {
			if pendingSpace || (pendingCommentSpace && jsCommentNeedsSpace(out[len(out)-1], next)) {
				out = append(out, ' ')
			}
		}
		pendingSpace = false
		pendingCommentSpace = false
	}

	for i := 0; i < n; {
		if inTemplate {
			ch := src[i]
			if ch == '\\' {
				out = append(out, ch)
				i++
				if i < n {
					out = append(out, src[i])
					i++
				}
				lineHasCode = true
				continue
			}
			if ch == '$' && i+1 < n && src[i+1] == '{' {
				out = append(out, '$', '{')
				i += 2
				tmplBraces = append(tmplBraces, 0)
				inTemplate = false
				allowRegex = true
				afterDot = false
				lastWord = ""
				lineHasCode = true
				continue
			}
			out = append(out, ch)
			i++
			lineHasCode = true
			if ch == '`' {
				inTemplate = false
				allowRegex = false
				afterDot = false
				lastWord = ""
			}
			continue
		}

		c := src[i]
		if c == ' ' || c == '\t' || c == '\v' || c == '\f' {
			if lineHasCode {
				pendingSpace = true
			}
			i++
			continue
		}
		if c == '\r' || c == '\n' {
			if c == '\n' && lineHasCode {
				out = append(out, '\n')
				lineHasCode = false
			}
			pendingSpace = false
			pendingCommentSpace = false
			i++
			continue
		}
		if c == '/' && i+1 < n && src[i+1] == '/' {
			i += 2
			for i < n && src[i] != '\n' {
				i++
			}
			pendingSpace = false
			pendingCommentSpace = false
			continue
		}
		if c == '/' && i+1 < n && src[i+1] == '*' {
			end := bytes.Index(src[i+2:], []byte("*/"))
			if end < 0 {
				break
			}
			if bytes.IndexByte(src[i+2:i+2+end], '\n') >= 0 {
				if lineHasCode {
					out = append(out, '\n')
					lineHasCode = false
				}
				pendingSpace = false
				pendingCommentSpace = false
			} else if lineHasCode {
				pendingCommentSpace = true
			}
			i = i + 2 + end + 2
			continue
		}
		if c == '\'' || c == '"' {
			flushSpace(c)
			quote := c
			out = append(out, c)
			i++
			for i < n {
				ch := src[i]
				out = append(out, ch)
				i++
				if ch == '\\' && i < n {
					out = append(out, src[i])
					i++
					continue
				}
				if ch == quote {
					break
				}
			}
			lineHasCode = true
			allowRegex = false
			afterDot = false
			lastWord = ""
			continue
		}
		if c == '`' {
			flushSpace(c)
			out = append(out, c)
			i++
			inTemplate = true
			lineHasCode = true
			continue
		}
		if c == '/' && allowRegex {
			flushSpace(c)
			out = append(out, c)
			i++
			inClass := false
			for i < n {
				ch := src[i]
				if ch == '\n' || ch == '\r' {
					break
				}
				out = append(out, ch)
				i++
				if ch == '\\' && i < n {
					out = append(out, src[i])
					i++
					continue
				}
				if ch == '[' {
					inClass = true
				} else if ch == ']' {
					inClass = false
				} else if ch == '/' && !inClass {
					for i < n && isJSIdentPart(src[i]) {
						out = append(out, src[i])
						i++
					}
					break
				}
			}
			lineHasCode = true
			allowRegex = false
			afterDot = false
			lastWord = ""
			continue
		}
		if isJSIdentStart(c) {
			flushSpace(c)
			start := i
			i++
			for i < n && isJSIdentPart(src[i]) {
				i++
			}
			word := string(src[start:i])
			out = append(out, src[start:i]...)
			lineHasCode = true
			if afterDot {
				allowRegex = false
				lastWord = ""
			} else {
				allowRegex = isJSRegexKeyword(word)
				lastWord = word
			}
			afterDot = false
			continue
		}
		if c >= '0' && c <= '9' {
			flushSpace(c)
			start := i
			i++
			for i < n {
				ch := src[i]
				if (ch == 'e' || ch == 'E') && i+1 < n && (src[i+1] == '+' || src[i+1] == '-') {
					i += 2
					continue
				}
				if !isJSIdentPart(ch) && ch != '.' {
					break
				}
				i++
			}
			out = append(out, src[start:i]...)
			lineHasCode = true
			allowRegex = false
			afterDot = false
			lastWord = ""
			continue
		}

		flushSpace(c)
		if (c == '+' || c == '-') && i+1 < n && src[i+1] == c {
			out = append(out, c, c)
			i += 2
			lineHasCode = true
			allowRegex = false
			afterDot = false
			lastWord = ""
			continue
		}
		if c == '.' && i+2 < n && src[i+1] == '.' && src[i+2] == '.' {
			out = append(out, '.', '.', '.')
			i += 3
			lineHasCode = true
			allowRegex = true
			afterDot = false
			lastWord = ""
			continue
		}
		if c == '/' && i+1 < n && src[i+1] == '=' {
			out = append(out, '/', '=')
			i += 2
			lineHasCode = true
			allowRegex = true
			afterDot = false
			lastWord = ""
			continue
		}
		out = append(out, c)
		i++
		lineHasCode = true
		afterDot = c == '.'
		switch c {
		case '(':
			parenStack = append(parenStack, isJSControlParenKeyword(lastWord))
			allowRegex = true
		case ')':
			allowRegex = false
			if len(parenStack) > 0 {
				allowRegex = parenStack[len(parenStack)-1]
				parenStack = parenStack[:len(parenStack)-1]
			}
		case ']':
			allowRegex = false
		case '{':
			if len(tmplBraces) > 0 {
				tmplBraces[len(tmplBraces)-1]++
			}
			allowRegex = true
		case '}':
			if len(tmplBraces) > 0 {
				top := len(tmplBraces) - 1
				if tmplBraces[top] == 0 {
					tmplBraces = tmplBraces[:top]
					inTemplate = true
				} else {
					tmplBraces[top]--
				}
			}
			allowRegex = true
		default:
			allowRegex = true
		}
		lastWord = ""
	}
	return out
}

func minifyStaticAsset(ct string, raw []byte) []byte {
	switch {
	case strings.HasPrefix(ct, "text/css"):
		return minifyCSS(raw)
	case strings.HasPrefix(ct, "application/javascript") || strings.HasPrefix(ct, "text/javascript"):
		return minifyJS(raw)
	default:
		return raw
	}
}

func computeETag(raw []byte) string {
	sum := sha256.Sum256(raw)
	return fmt.Sprintf(`"%x"`, sum[:16])
}

func buildStaticAsset(raw []byte, ct string) cachedStaticAsset {
	etag := computeETag(raw)
	if gz := gzipStaticBytes(raw); len(gz) > 0 {
		return cachedStaticAsset{gz: gz, etag: etag, contentType: ct}
	}
	return cachedStaticAsset{raw: raw, etag: etag, contentType: ct}
}

func buildStaticAssets() map[string]cachedStaticAsset {
	assets := make(map[string]cachedStaticAsset, 8+len(appJSChunkManifest))
	for _, spec := range [][2]string{
		{"assets/index.html", "text/html; charset=utf-8"},
		{"assets/styles.css", "text/css; charset=utf-8"},
		{"assets/aurora.css", "text/css; charset=utf-8"},
		{"assets/question_inbox.css", "text/css; charset=utf-8"},
		{"assets/posta_invitations.css", "text/css; charset=utf-8"},
		{"assets/preload.js", "application/javascript; charset=utf-8"},
		{"assets/logo.svg", "image/svg+xml"},
		{"assets/shared-worker.js", "application/javascript; charset=utf-8"},
		{"assets/fari-audio-worklet.js", "application/javascript; charset=utf-8"},
	} {
		if raw, err := fs.ReadFile(embeddedAssets, spec[0]); err == nil {
			if spec[0] == "assets/styles.css" {
				plan, err := fs.ReadFile(embeddedAssets, "assets/plan.css")
				if err != nil {
					log.Printf("[nectere/error] missing embedded plan stylesheet: %v", err)
				}
				raw = append(append(raw, '\n'), plan...)
			}
			raw = minifyStaticAsset(spec[1], raw)
			assets[spec[0]] = buildStaticAsset(raw, spec[1])
		}
	}
	for _, chunk := range appJSChunkManifest {
		if raw := buildAppJSBundleFromFS(embeddedAssets, chunk.modules); len(raw) > 0 {
			assets[chunk.name] = buildStaticAsset(minifyJS(raw), "application/javascript; charset=utf-8")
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
	if r != nil && len(asset.gz) > 0 && acceptsGzip(r.Header.Get("Accept-Encoding")) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", strconv.Itoa(len(asset.gz)))
		_, _ = w.Write(asset.gz)
		return
	}
	body := asset.raw
	if len(body) == 0 && len(asset.gz) > 0 {
		var err error
		body, err = gunzipStaticBytes(asset.gz)
		if err != nil {
			http.Error(w, "asset decode error", http.StatusInternalServerError)
			return
		}
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	_, _ = w.Write(body)
}

func serveOnDemandStaticAsset(w http.ResponseWriter, r *http.Request, raw []byte, ct string) {
	etag := computeETag(raw)
	w.Header().Set("Content-Type", ct)
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("ETag", etag)
	w.Header().Set("Vary", "Accept-Encoding")
	if matchesETag(r, etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	body := raw
	if r != nil && acceptsGzip(r.Header.Get("Accept-Encoding")) {
		if gz := gzipStaticBytes(raw); len(gz) > 0 {
			w.Header().Set("Content-Encoding", "gzip")
			body = gz
		}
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
				if len(cur.asset.gz) > 0 {
					cur.asset.raw = nil
				}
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
		if len(newEntry.asset.gz) > 0 {
			newEntry.asset.raw = nil
		}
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
		linkAppModule(&buf, name, b)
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
				// Keep legacy uncached monolithic /app.js unminified so contract tests
				// inspecting exact module contents match; lazy chunks are minified in buildStaticAssets.
				if name != "app.js" {
					raw = minifyJS(raw)
				}
				serveOnDemandStaticAsset(w, r, raw, ct)
				return
			}
		}
		if raw, err := fs.ReadFile(embeddedAssets, name); err == nil && len(raw) > 0 {
			if name == "assets/styles.css" {
				if plan, pErr := fs.ReadFile(embeddedAssets, "assets/plan.css"); pErr == nil {
					raw = append(append(raw, '\n'), plan...)
				}
			}
			serveOnDemandStaticAsset(w, r, minifyStaticAsset(ct, raw), ct)
			return
		}
		http.Error(w, "asset missing: "+name, http.StatusNotFound)
	}
}
