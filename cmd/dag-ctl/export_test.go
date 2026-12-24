package main

import (
	"bytes"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/htmlexport"
)

type testNexumEventRecord struct {
	Attrs            map[string]string `json:"attrs,omitempty"`
	Metrics          map[string]int64  `json:"metrics,omitempty"`
	Component        string            `json:"component"`
	Kind             string            `json:"kind"`
	Action           string            `json:"action"`
	Outcome          string            `json:"outcome,omitempty"`
	CodifyTarget     string            `json:"codify_target,omitempty"`
	SubjectDigest    string            `json:"subject_digest,omitempty"`
	PolicyDigest     string            `json:"policy_digest,omitempty"`
	PrevDigest       string            `json:"prev_digest,omitempty"`
	Origin           string            `json:"origin,omitempty"`
	Seq              uint64            `json:"seq,omitempty"`
	ObservedAtUnixMs int64             `json:"observed_at_unix_ms"`
	Count            int64             `json:"count,omitempty"`
}

func testSignNexumEvent(t *testing.T, signingPriv ed25519.PrivateKey, signingPub, encPub []byte, rec testNexumEventRecord) map[string]any {
	t.Helper()
	recBytes, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	recSum := sha256.Sum256(recBytes)
	msg := []byte(htmlexport.EventSignaturePrefix + hex.EncodeToString(recSum[:]))
	sig := ed25519.Sign(signingPriv, msg)
	return map[string]any{
		"schema": htmlexport.EventSchema,
		"author": map[string]any{
			"signing_key":    signingPub,
			"encryption_key": encPub,
		},
		"record":    rec,
		"signature": sig,
	}
}

func TestDagCTLExportDemoAndHTMLRoundTrip(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runExport([]string{"--demo"}, strings.NewReader(""), &stdout, &stderr)
	if code != exportExitOK {
		t.Fatalf("--demo failed: exit=%d stderr=%s", code, stderr.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("expected empty stderr on --demo, got %q", stderr.String())
	}

	raw := bytes.TrimSpace(stdout.Bytes())
	rep, resMap, _, errCode, err := htmlexport.ParseReport(raw)
	if err != nil {
		t.Fatalf("demo output invalid agent-report/v1 (%s): %v", errCode, err)
	}
	if rep.Project != htmlexport.ProjectName || rep.Status != htmlexport.StatusOK {
		t.Fatalf("unexpected demo report: %+v", rep)
	}
	if ok, _ := resMap["escaping_verified"].(bool); !ok {
		t.Fatalf("expected escaping_verified=true, got %v", resMap["escaping_verified"])
	}

	// Round-trip demo stdout into --html -stdin.
	tmp := t.TempDir()
	outHTML := filepath.Join(tmp, "from-demo.html")
	selfRep := filepath.Join(tmp, "self-report.json")
	evalAt := "2026-12-23T12:00:00Z"
	var hOut, hErr bytes.Buffer
	hCode := runExport([]string{"--html", "-out", outHTML, "-at", evalAt, "-self-report", selfRep, "-stdin"}, bytes.NewReader(raw), &hOut, &hErr)
	if hCode != exportExitOK {
		t.Fatalf("--html -stdin failed: exit=%d stderr=%s", hCode, hErr.String())
	}
	rendered, err := os.ReadFile(outHTML)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(rendered, []byte("2026-12-23T12:00:00Z")) || !bytes.Contains(rendered, []byte("offline-demo")) {
		t.Fatalf("rendered HTML missing pinned timestamp or report content")
	}
	if !bytes.Contains(rendered, []byte(`http-equiv="Content-Security-Policy"`)) {
		t.Fatalf("rendered HTML missing strict CSP meta tag")
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(outHTML)
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 permissions on %s, got %v / %v", outHTML, info.Mode().Perm(), err)
		}
	}

	// Post-render self-report validates cleanly with --validate -at.
	var vOut, vErr bytes.Buffer
	vCode := runExport([]string{"--validate", "-at", evalAt, selfRep}, strings.NewReader(""), &vOut, &vErr)
	if vCode != exportExitOK {
		t.Fatalf("self-report validation failed: exit=%d stderr=%s stdout=%s", vCode, vErr.String(), vOut.String())
	}
}

func TestDagCTLExportHTMLFixturesAndStrictGuard(t *testing.T) {
	fixturesDir := filepath.Join("..", "..", "internal", "htmlexport", "fixtures")
	tmp := t.TempDir()
	outHTML := filepath.Join(tmp, "console.html")

	var out, errBuf bytes.Buffer
	code := runExport([]string{
		"--html",
		"-o", outHTML,
		"-dir", fixturesDir,
		"-title", "Nectere Export Test",
		"-dedupe", "first",
	}, strings.NewReader(""), &out, &errBuf)
	if code != exportExitOK {
		t.Fatalf("--html fixtures failed: exit=%d stderr=%s", code, errBuf.String())
	}
	htmlBytes, err := os.ReadFile(outHTML)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(htmlBytes, []byte("Nectere Export Test")) {
		t.Errorf("missing custom title")
	}
	if bytes.Contains(htmlBytes, []byte("<script>alert(1)</script>")) {
		t.Errorf("untrusted script tag leaked unescaped")
	}

	// -strict must abort before writing output when an invalid fixture is present.
	strictHTML := filepath.Join(tmp, "strict-must-not-exist.html")
	var sOut, sErr bytes.Buffer
	if sCode := runExport([]string{"--html", "-strict", "-out", strictHTML, "-dir", fixturesDir}, strings.NewReader(""), &sOut, &sErr); sCode != exportExitError {
		t.Fatalf("expected exit %d on -strict with invalid input, got %d", exportExitError, sCode)
	}
	if _, err := os.Stat(strictHTML); !os.IsNotExist(err) {
		t.Fatalf("-strict wrote %s despite invalid inputs", strictHTML)
	}
}

func TestDagCTLExportValidateStrictEventsAtAndNoDuplicates(t *testing.T) {
	evalAt := time.Date(2026, 12, 23, 15, 0, 0, 0, time.UTC)
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	xPriv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	encPub := xPriv.PublicKey().Bytes()

	dig := strings.Repeat("a", 64)
	// Signed valid record expiring 1 minute AFTER evalAt.
	ev1 := testSignNexumEvent(t, edPriv, edPub, encPub, testNexumEventRecord{
		Component:        "nexum",
		Kind:             "approval",
		Action:           "release",
		PrevDigest:       "genesis",
		Seq:              1,
		ObservedAtUnixMs: evalAt.Add(-time.Minute).UnixMilli(),
		Attrs: map[string]string{
			"action_id":        "gate-1",
			"expires_at":       evalAt.Add(time.Minute).Format(time.RFC3339),
			"inspected_digest": dig,
			"approved_digest":  dig,
		},
	})

	writeReport := func(t *testing.T, dir, name, project string, resultObj any) string {
		t.Helper()
		b, err := json.Marshal(map[string]any{
			"schema":  htmlexport.SchemaVersion,
			"project": project,
			"status":  "ok",
			"summary": "Release gate check",
			"result":  resultObj,
		})
		if err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	dirValid := t.TempDir()
	writeReport(t, dirValid, "01-nexum.json", "nexum", map[string]any{
		"event_chain": []any{ev1},
	})

	// 1. Before expiry with -no-duplicates -strict-events -at -> PASS (exit 0)
	var okOut, okErr bytes.Buffer
	okCode := runExport([]string{
		"--validate",
		"-dir", dirValid,
		"-no-duplicates",
		"-strict-events",
		"-at", evalAt.Format(time.RFC3339),
		"-format", "json",
	}, strings.NewReader(""), &okOut, &okErr)
	if okCode != exportExitOK {
		t.Fatalf("expected valid -strict-events pass, got exit=%d stderr=%s stdout=%s", okCode, okErr.String(), okOut.String())
	}
	rep, resMap, _, _, err := htmlexport.ParseReport(bytes.TrimSpace(okOut.Bytes()))
	if err != nil || rep.Status != htmlexport.StatusOK {
		t.Fatalf("invalid validate JSON stdout: %+v err=%v", rep, err)
	}
	if resMap["strict_events"] != true || resMap["no_duplicates"] != true {
		t.Fatalf("expected strict_events & no_duplicates recorded in result: %+v", resMap)
	}

	// 2. Same directory evaluated 2 minutes later -> ACTION_EXPIRY expired (exit 1)
	laterAt := evalAt.Add(2 * time.Minute).Format(time.RFC3339)
	var expOut, expErr bytes.Buffer
	expCode := runExport([]string{
		"--validate",
		"-dir", dirValid,
		"-no-duplicates",
		"-strict-events",
		"-at", laterAt,
		"-format", "text",
	}, strings.NewReader(""), &expOut, &expErr)
	if expCode != exportExitError {
		t.Fatalf("expected exit %d on expired action at %s, got %d", exportExitError, laterAt, expCode)
	}
	if !strings.Contains(expOut.String(), "ACTION_EXPIRY") || !strings.Contains(expOut.String(), "expired") {
		t.Fatalf("expected ACTION_EXPIRY diagnostic in text output, got:\n%s", expOut.String())
	}

	// 3. Tampered event signature + duplicate project + broken JSON -> EVENT_CHAIN + DUPLICATE + INVALID in -format text
	dirMixed := t.TempDir()
	badEv := ev1
	sigCopy := append([]byte(nil), ev1["signature"].([]byte)...)
	sigCopy[0] ^= 0xff
	badEv["signature"] = sigCopy
	writeReport(t, dirMixed, "01-a.json", "nexum", map[string]any{"event_chain": []any{badEv}})
	writeReport(t, dirMixed, "02-dup.json", "nexum", map[string]any{})
	if err := os.WriteFile(filepath.Join(dirMixed, "03-bad.json"), []byte(`{"schema":`), 0o600); err != nil {
		t.Fatal(err)
	}

	var mixOut, mixErr bytes.Buffer
	mixCode := runExport([]string{
		"--validate",
		"-dir", dirMixed,
		"-no-duplicates",
		"-strict-events",
		"-at", evalAt.Format(time.RFC3339),
		"-format", "text",
	}, strings.NewReader(""), &mixOut, &mixErr)
	if mixCode != exportExitError {
		t.Fatalf("expected exit %d on mixed failures, got %d", exportExitError, mixCode)
	}
	txt := mixOut.String()
	for _, marker := range []string{"INVALID\t", "DUPLICATE\t", "EVENT_CHAIN\t"} {
		if !strings.Contains(txt, marker) {
			t.Errorf("expected diagnostic prefix %q in validate text output:\n%s", marker, txt)
		}
	}
}

func TestDagCTLExportVerificationMapReproAndSafetyGuards(t *testing.T) {
	tmp := t.TempDir()
	repBytes := []byte(`{"schema":"agent-report/v1","project":"speculum","status":"ok","summary":"Signed report","result":{"verdict":"reproduced"}}`)
	repPath := filepath.Join(tmp, "rep.json")
	if err := os.WriteFile(repPath, repBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(repBytes)
	vm := htmlexport.VerificationMap{
		Schema:         htmlexport.VerificationMapSchema,
		GeneratedAtUTC: "2026-12-23T15:00:00Z",
		Entries: []htmlexport.ReportVerification{
			{
				State:        htmlexport.VerificationCurrent,
				Source:       repPath,
				ReportSHA256: hex.EncodeToString(sum[:]),
				ReportSize:   int64(len(repBytes)),
				PacketID:     strings.Repeat("1", 64),
				SignerID:     strings.Repeat("2", 64),
			},
		},
	}
	vmBytes, _ := json.Marshal(vm)
	vmPath := filepath.Join(tmp, "vm.json")
	if err := os.WriteFile(vmPath, vmBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	// Alias rejection: -out equals input report.
	var aOut, aErr bytes.Buffer
	if aCode := runExport([]string{"--html", "-out", repPath, repPath}, strings.NewReader(""), &aOut, &aErr); aCode != exportExitError {
		t.Fatalf("expected alias rejection exit %d, got %d", exportExitError, aCode)
	}
	gotRep, _ := os.ReadFile(repPath)
	if !bytes.Equal(gotRep, repBytes) {
		t.Fatalf("input report was modified on alias error")
	}

	// Symlink output refusal.
	if runtime.GOOS != "windows" {
		symOut := filepath.Join(tmp, "link.html")
		if err := syscall.Symlink(filepath.Join(tmp, "real.html"), symOut); err == nil {
			var lOut, lErr bytes.Buffer
			if lCode := runExport([]string{"--html", "-out", symOut, repPath}, strings.NewReader(""), &lOut, &lErr); lCode != exportExitError {
				t.Fatalf("expected symlink refusal exit %d, got %d", exportExitError, lCode)
			}
		}
	}

	// Render with verification map.
	outHTML := filepath.Join(tmp, "verified.html")
	var vOut, vErr bytes.Buffer
	if vCode := runExport([]string{"--html", "-out", outHTML, "-verification", vmPath, repPath}, strings.NewReader(""), &vOut, &vErr); vCode != exportExitOK {
		t.Fatalf("verified render failed: exit=%d stderr=%s", vCode, vErr.String())
	}
	htmlBytes, _ := os.ReadFile(outHTML)
	if !bytes.Contains(htmlBytes, []byte("VERIFIED · CURRENT")) {
		t.Errorf("missing VERIFIED · CURRENT badge in HTML")
	}

	// Repro mode with standalone Speculum quorum JSON + fail-closed -strict on corrupt ZIP.
	specJSONPath := filepath.Join(tmp, "quorum.json")
	specJSON := `{
  "schema": "` + htmlexport.SchemaSpeculumQuorum + `",
  "verdict": "reproduced",
  "status": "ok",
  "method": "byte",
  "k": 2,
  "n": 3,
  "valid_count": 3,
  "agreeing_count": 2,
  "distinct_operators": 2,
  "distinct_hosts": 2,
  "artifact_name": "artifact-x",
  "agreed_artifact_sha256": "` + strings.Repeat("c", 64) + `",
  "source_revision": "rev-1",
  "evaluated_at_utc": "2026-12-23T14:55:00Z"
}`
	if err := os.WriteFile(specJSONPath, []byte(specJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	var rOut, rErr bytes.Buffer
	if rCode := runExport([]string{"--repro", "-format", "text", "-at", "2026-12-23T15:00:00Z", "-speculum", specJSONPath}, strings.NewReader(""), &rOut, &rErr); rCode != exportExitOK {
		t.Fatalf("--repro text failed: exit=%d stderr=%s", rCode, rErr.String())
	}
	if !strings.Contains(rOut.String(), "reproduced=1") {
		t.Errorf("expected reproduced=1 in repro text, got:\n%s", rOut.String())
	}

	corruptCapPath := filepath.Join(tmp, "corrupt.speculum")
	if err := os.WriteFile(corruptCapPath, []byte("PK\x03\x04corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	strictReproHTML := filepath.Join(tmp, "repro-strict.html")
	var srOut, srErr bytes.Buffer
	if srCode := runExport([]string{"--repro", "-strict", "-out", strictReproHTML, "-capsule", corruptCapPath}, strings.NewReader(""), &srOut, &srErr); srCode != exportExitError {
		t.Fatalf("--repro -strict on corrupt capsule expected exit %d, got %d", exportExitError, srCode)
	}
	if _, err := os.Stat(strictReproHTML); !os.IsNotExist(err) {
		t.Fatalf("--repro -strict must not write %s on corrupt capsule", strictReproHTML)
	}

	// Usage error cases: missing mode, bad -at timestamp, conflicting -out/-o.
	var uOut, uErr bytes.Buffer
	if uCode := runExport(nil, strings.NewReader(""), &uOut, &uErr); uCode != exportExitUsage {
		t.Fatalf("expected exitUsage on empty args, got %d", uCode)
	}
	if uCode := runExport([]string{"--validate", "-at", "not-a-timestamp", repPath}, strings.NewReader(""), &uOut, &uErr); uCode != exportExitUsage {
		t.Fatalf("expected exitUsage on bad -at, got %d", uCode)
	}
	if uCode := runExport([]string{"--html", "-out", filepath.Join(tmp, "a.html"), "-o", filepath.Join(tmp, "b.html"), repPath}, strings.NewReader(""), &uOut, &uErr); uCode != exportExitUsage {
		t.Fatalf("expected exitUsage on conflicting -out/-o, got %d", uCode)
	}
}

func TestDagCTLExportAllowEmptyAndReproParity(t *testing.T) {
	tmp := t.TempDir()
	emptyDir := filepath.Join(tmp, "empty")
	if err := os.Mkdir(emptyDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// 1. -allow-empty works with zero inputs across --validate, --html, and --repro.
	{
		var out, errBuf bytes.Buffer
		if code := runExport([]string{"--validate", "-allow-empty"}, strings.NewReader(""), &out, &errBuf); code != exportExitOK {
			t.Fatalf("--validate -allow-empty failed: exit=%d stderr=%s", code, errBuf.String())
		}
		rep, res, _, _, err := htmlexport.ParseReport(bytes.TrimSpace(out.Bytes()))
		if err != nil || rep.Status != htmlexport.StatusOK || res["fleet_status"] != string(htmlexport.FleetEmpty) {
			t.Fatalf("unexpected empty validate report: rep=%+v res=%+v err=%v", rep, res, err)
		}
	}
	{
		outHTML := filepath.Join(tmp, "empty.html")
		var out, errBuf bytes.Buffer
		if code := runExport([]string{"--html", "-allow-empty", "-out", outHTML}, strings.NewReader(""), &out, &errBuf); code != exportExitOK {
			t.Fatalf("--html -allow-empty failed: exit=%d stderr=%s", code, errBuf.String())
		}
		b, err := os.ReadFile(outHTML)
		if err != nil || !bytes.Contains(b, []byte(`http-equiv="Content-Security-Policy"`)) {
			t.Fatalf("expected valid empty strict-CSP HTML at %s: err=%v", outHTML, err)
		}
	}
	{
		var out, errBuf bytes.Buffer
		if code := runExport([]string{"--repro", "-allow-empty"}, strings.NewReader(""), &out, &errBuf); code != exportExitOK {
			t.Fatalf("--repro -allow-empty failed: exit=%d stderr=%s", code, errBuf.String())
		}
		if _, _, _, _, err := htmlexport.ParseReport(bytes.TrimSpace(out.Bytes())); err != nil {
			t.Fatalf("--repro -allow-empty invalid JSON: %v", err)
		}
	}
	// Empty -dir without -allow-empty must still fail with usage exit 2; with -allow-empty exits 0.
	for _, mode := range []string{"--validate", "--html", "--repro"} {
		var out, errBuf bytes.Buffer
		if code := runExport([]string{mode, "-dir", emptyDir}, strings.NewReader(""), &out, &errBuf); code != exportExitUsage {
			t.Fatalf("%s on empty -dir without -allow-empty expected exit %d, got %d", mode, exportExitUsage, code)
		}
	}
	{
		var out, errBuf bytes.Buffer
		if code := runExport([]string{"--validate", "-allow-empty", "-dir", emptyDir}, strings.NewReader(""), &out, &errBuf); code != exportExitOK {
			t.Fatalf("--validate -allow-empty -dir empty failed: exit=%d stderr=%s", code, errBuf.String())
		}
	}

	// 2. --repro -stdin and --repro -self-report parity.
	specJSON := `{
  "schema": "` + htmlexport.SchemaSpeculumQuorum + `",
  "verdict": "reproduced",
  "status": "ok",
  "method": "byte",
  "k": 2,
  "n": 3,
  "valid_count": 3,
  "agreeing_count": 2,
  "distinct_operators": 2,
  "distinct_hosts": 2,
  "artifact_name": "artifact-stdin",
  "agreed_artifact_sha256": "` + strings.Repeat("d", 64) + `",
  "source_revision": "rev-stdin",
  "evaluated_at_utc": "2026-12-23T14:55:00Z"
}`
	reproSelf := filepath.Join(tmp, "repro-self.json")
	reproHTML := filepath.Join(tmp, "repro-stdin.html")
	{
		var out, errBuf bytes.Buffer
		code := runExport([]string{
			"--repro",
			"-stdin",
			"-format", "text",
			"-at", "2026-12-23T15:00:00Z",
			"-out", reproHTML,
			"-self-report", reproSelf,
		}, strings.NewReader(specJSON), &out, &errBuf)
		if code != exportExitOK {
			t.Fatalf("--repro -stdin failed: exit=%d stderr=%s", code, errBuf.String())
		}
		txt := out.String()
		for _, want := range []string{"reproduced=1", "[REPRODUCED]", "artifact-stdin", "mode=byte", "source=<stdin>", "Rendered "} {
			if !strings.Contains(txt, want) {
				t.Errorf("--repro -stdin text missing %q in:\n%s", want, txt)
			}
		}
		selfBytes, err := os.ReadFile(reproSelf)
		if err != nil {
			t.Fatalf("read repro self-report: %v", err)
		}
		rep, res, _, _, err := htmlexport.ParseReport(selfBytes)
		if err != nil || rep.Status != htmlexport.StatusOK {
			t.Fatalf("repro self-report invalid: %+v err=%v", rep, err)
		}
		if res["mode"] != "repro" || res["dashboard_sha256"] == nil {
			t.Fatalf("unexpected repro self-report result: %+v", res)
		}
		if runtime.GOOS != "windows" {
			if info, err := os.Stat(reproSelf); err != nil || info.Mode().Perm() != 0o600 {
				t.Fatalf("expected 0600 on %s, got %v / %v", reproSelf, info.Mode().Perm(), err)
			}
		}
	}

	// -self-report aliasing an input in --repro must be refused.
	inPath := filepath.Join(tmp, "in-quorum.json")
	if err := os.WriteFile(inPath, []byte(specJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	{
		var out, errBuf bytes.Buffer
		if code := runExport([]string{"--repro", "-self-report", inPath, inPath}, strings.NewReader(""), &out, &errBuf); code != exportExitError {
			t.Fatalf("--repro -self-report aliasing input expected exit %d, got %d", exportExitError, code)
		}
	}

	// 3. --repro WITHOUT -strict on corrupt capsule exits 1 in both text (with INVALID line) and json formats.
	corruptCap := filepath.Join(tmp, "bad-non-strict.speculum")
	if err := os.WriteFile(corruptCap, []byte("PK\x03\x04corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	{
		var out, errBuf bytes.Buffer
		code := runExport([]string{"--repro", "-format", "text", corruptCap}, strings.NewReader(""), &out, &errBuf)
		if code != exportExitError {
			t.Fatalf("--repro non-strict text on corrupt capsule expected exit %d, got %d", exportExitError, code)
		}
		if !strings.Contains(out.String(), "INVALID [") {
			t.Fatalf("expected INVALID line in --repro text output, got:\n%s", out.String())
		}
	}
	{
		var out, errBuf bytes.Buffer
		code := runExport([]string{"--repro", "-format", "json", corruptCap}, strings.NewReader(""), &out, &errBuf)
		if code != exportExitError {
			t.Fatalf("--repro non-strict json on corrupt capsule expected exit %d, got %d", exportExitError, code)
		}
		rep, res, _, _, err := htmlexport.ParseReport(bytes.TrimSpace(out.Bytes()))
		if err != nil || rep.Status != htmlexport.StatusError || res["invalid_reports"] != json.Number("1") {
			t.Fatalf("unexpected non-strict corrupt repro JSON: rep=%+v res=%+v err=%v", rep, res, err)
		}
	}

	// 4. Multi-level nonexistent path under symlinked ancestor resolves canonically.
	if runtime.GOOS != "windows" {
		realDir := filepath.Join(tmp, "realdir")
		if err := os.Mkdir(realDir, 0o700); err != nil {
			t.Fatal(err)
		}
		symDir := filepath.Join(tmp, "symdir")
		if err := syscall.Symlink(realDir, symDir); err == nil {
			a := canonicalizeExportPath(filepath.Join(realDir, "a", "b", "out.html"))
			b := canonicalizeExportPath(filepath.Join(symDir, "a", "b", "out.html"))
			if a != b {
				t.Fatalf("canonicalizeExportPath ancestor mismatch: %q != %q", a, b)
			}
		}
	}
}
