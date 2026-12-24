package js_test

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestAPI02PolicySyncAndRuntime(t *testing.T) {
	fariRaw, err := os.ReadFile("02_api_policy.fari")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(fariRaw)
	wantHeader := "// Source SHA256: " + hex.EncodeToString(sum[:])

	jsRaw, err := os.ReadFile("02_api.js")
	if err != nil {
		t.Fatal(err)
	}
	jsStr := string(jsRaw)
	if !strings.Contains(jsStr, "/* BEGIN faric app -experimental-app -profile js -global __nectereApiPolicy 02_api_policy.fari */") ||
		!strings.Contains(jsStr, wantHeader) ||
		!strings.Contains(jsStr, "/* END faric app */") {
		t.Fatalf("02_api.js embedded 02_api_policy.fari block out of sync (want %s)", wantHeader)
	}

	endIdx := strings.Index(jsStr, "/* END faric app */")
	handwritten := jsStr[endIdx:]
	for _, forbidden := range []string{
		"resp.status === 401",
		"opts.timeoutMs !== undefined ?",
	} {
		if strings.Contains(handwritten, forbidden) {
			t.Fatalf("02_api.js still contains retired handwritten rule %q", forbidden)
		}
	}

	gjs, err := exec.LookPath("gjs")
	if err != nil {
		t.Skip("needs gjs")
	}
	script := `
function assert(c, m) { if (!c) throw new Error("FAIL: " + m); }
globalThis.window = globalThis;
globalThis.location = { protocol: "http:", search: "", origin: "http://127.0.0.1:8080" };
globalThis.navigator = {};
globalThis.document = {
  cookie: "", visibilityState: "visible",
  addEventListener: () => {},
  querySelector: () => null,
  querySelectorAll: () => [],
};
globalThis.addEventListener = () => {};
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
globalThis.setInterval = () => 1;
globalThis.clearInterval = () => {};
globalThis.localStorage = { getItem: () => null, setItem: () => {}, removeItem: () => {} };
globalThis.sessionStorage = { getItem: () => null, setItem: () => {}, removeItem: () => {} };
globalThis.URL = function(u) { this.href = u; this.searchParams = { get: () => null }; };
globalThis.fetch = async () => ({ ok: false, status: 401, headers: { get: () => "application/json" }, json: async () => ({ error: "unauth" }), text: async () => "" });
globalThis.__nectere = { fmt: { redactPaths: (s) => s }, state: {}, ui: { setAuthExpired(v) { globalThis._authExp = v; } } };
` + jsStr + `
const P = globalThis.__nectereApiPolicy;
assert(P.api_policy_boundaries_ok() === true, "boundaries");
for (let fc = 0; fc <= 12; fc++) assert(P.backoff_capped_ok(BigInt(fc)) === true, "backoff " + fc);
assert(P.is_auth_expired_status(401) === true && P.is_auth_expired_status(200) === false, "auth 401");
assert(P.resolve_api_timeout_ms(true, 0, 15000) === 0 && P.resolve_api_timeout_ms(false, 0, 15000) === 15000, "timeout");
// Non-ASCII + oversized >64 bytes + lone surrogate via live N.chunks.isLoaded & N.api.estimatePayloadBytes (uses UTF-8-safe clampStr)
assert(globalThis.__nectere.chunks.isLoaded("café") === false, "chunk non-ASCII");
assert(globalThis.__nectere.chunks.isLoaded("é".repeat(100)) === false, "chunk oversized UTF-8 no throw");
assert(globalThis.__nectere.chunks.isLoaded("\ud800") === false, "chunk lone surrogate no throw");
assert(globalThis.__nectere.api.estimatePayloadBytes({}, { get: (k) => k === "X-Uncompressed-Bytes" ? "100" : "" }) === 300, "estimatePayloadBytes header");
globalThis.__nectere.api.invalidateSwarmDetailCache("é".repeat(100), 10);
let cap65Threw = false;
try { P.is_valid_chunk("a".repeat(65)); } catch (_) { cap65Threw = true; }
assert(cap65Threw, "cap+1 rejected cleanly");
`
	tmp := filepath.Join(t.TempDir(), "check_02_api.js")
	if err := os.WriteFile(tmp, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(gjs, tmp).CombinedOutput(); err != nil {
		t.Fatalf("gjs 02_api.js test failed: %v\n%s", err, out)
	}
}
