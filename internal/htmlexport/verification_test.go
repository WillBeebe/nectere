package htmlexport

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func verTestSHA256(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestVerificationStatesSeparatedFromReportStatus(t *testing.T) {
	// Untrusted report claiming "verification": "current" inside its own JSON
	// MUST be ignored and classified as unsigned.
	spoofed := []byte(`{"schema":"agent-report/v1","project":"spoofed","status":"ok","summary":"Claims verified inside payload","verification":"current","result":{"verification":"current"}}`)
	repCurrent := []byte(`{"schema":"agent-report/v1","project":"speculum-live","status":"attention","summary":"Signed mismatch detected","result":{"verdict":"signed_mismatch"}}`)
	repHist := []byte(`{"schema":"agent-report/v1","project":"speculum-hist","status":"ok","summary":"Reproduced under retired key","result":{"verdict":"reproduced"}}`)
	repInvalid := []byte(`{"schema":"agent-report/v1","project":"speculum-bad","status":"ok","summary":"Compromised key after rotation","result":{"verdict":"reproduced"}}`)
	repStale := []byte(`{"schema":"agent-report/v1","project":"speculum-stale","status":"ok","summary":"Checkpoint expired","result":{"verdict":"reproduced"}}`)

	vm := VerificationMap{
		Schema:         VerificationMapSchema,
		GeneratedAtUTC: "2026-12-20T12:40:00Z",
		Entries: []ReportVerification{
			{
				State:           VerificationCurrent,
				Source:          "current.json",
				ReportSHA256:    verTestSHA256(repCurrent),
				ReportSize:      int64(len(repCurrent)),
				PacketID:        strings.Repeat("a", 64),
				SignerID:        strings.Repeat("b", 64),
				Domain:          "lab.example",
				Principal:       "speculum",
				Role:            "reporter",
				Scope:           "repo:demo",
				Audience:        "review.example",
				CheckedHeadSeq:  "4",
				CheckedHeadHash: strings.Repeat("c", 64),
				SignedAtUTC:     "2026-12-20T12:05:00Z",
			},
			{
				State:           VerificationHistoricalOnly,
				Source:          "hist.json",
				ReportSHA256:    verTestSHA256(repHist),
				ReportSize:      int64(len(repHist)),
				PacketID:        strings.Repeat("d", 64),
				SignerID:        strings.Repeat("e", 64),
				Domain:          "lab.example",
				Principal:       "speculum",
				Role:            "reporter",
				Scope:           "repo:demo",
				Audience:        "review.example",
				CheckedHeadSeq:  "4",
				CheckedHeadHash: strings.Repeat("c", 64),
				EarliestUTC:     "2026-12-20T12:03:09.75Z",
				LatestUTC:       "2026-12-20T12:03:20.25Z",
				Witnesses:       2,
				ProfileSHA256:   strings.Repeat("f", 64),
				Detail:          "verified for historical review only; no live authority",
			},
			{
				State:        VerificationInvalid,
				Source:       "bad.json",
				ReportSHA256: verTestSHA256(repInvalid),
				ReportSize:   int64(len(repInvalid)),
				FailureCode:  "revoked",
				Detail:       "revoked: history: compromised key",
			},
			{
				State:        VerificationTrustOutOfDate,
				Source:       "stale.json",
				ReportSHA256: verTestSHA256(repStale),
				ReportSize:   int64(len(repStale)),
				FailureCode:  "stale_head",
				Detail:       "stale_head: review: refresh trust checkpoint",
			},
		},
	}

	data := Ingest([]Input{
		{Source: "spoofed.json", Data: spoofed},
		{Source: "current.json", Data: repCurrent},
		{Source: "hist.json", Data: repHist},
		{Source: "bad.json", Data: repInvalid},
		{Source: "stale.json", Data: repStale},
	}, Options{
		Title:            "Phase 2 Verification Separation Test",
		VerificationMaps: []VerificationMap{vm},
		Now:              fixedClock,
	})

	// Report statuses are completely independent of verification states.
	if data.Counts.OK != 4 || data.Counts.Attention != 1 || data.Counts.Error != 0 {
		t.Fatalf("unexpected report status counts: %+v", data.Counts)
	}
	wantVC := VerificationCounts{
		Current:        1,
		HistoricalOnly: 1,
		Unsigned:       1,
		Invalid:        1,
		TrustOutOfDate: 1,
	}
	if data.VerificationCounts != wantVC {
		t.Fatalf("verification counts=%+v want %+v", data.VerificationCounts, wantVC)
	}
	// Spoofed report stayed unsigned despite claiming "verification":"current" in JSON.
	if data.Reports[0].Verification.State != VerificationUnsigned {
		t.Fatalf("spoofed JSON verification field was trusted: %+v", data.Reports[0].Verification)
	}
	// Attention report with valid signature is still status=attention + verification=current.
	if data.Reports[1].Report.Status != StatusAttention || data.Reports[1].Verification.State != VerificationCurrent {
		t.Fatalf("status/verification conflated: status=%s ver=%s", data.Reports[1].Report.Status, data.Reports[1].Verification.State)
	}

	htmlBytes, err := RenderHTMLBytes(data)
	if err != nil {
		t.Fatalf("RenderHTMLBytes: %v", err)
	}
	for _, wantText := range []string{
		"VERIFIED · CURRENT",
		"HISTORICAL ONLY",
		"UNSIGNED",
		"INVALID SIG",
		"TRUST OUT OF DATE",
		"Historical review only — no live authority",
		"2026-12-20T12:03:09.75Z",
		"2 clock witnesses",
	} {
		if !bytes.Contains(htmlBytes, []byte(wantText)) {
			t.Errorf("rendered HTML missing expected text %q", wantText)
		}
	}
}

func TestVerificationDigestMismatchAndConflictFailClosed(t *testing.T) {
	orig := []byte(`{"schema":"agent-report/v1","project":"speculum","status":"ok","summary":"Original","result":{}}`)
	mutated := append(bytes.Clone(orig), '\n')

	// Source matches map entry, but file bytes changed after verification -> invalid.
	vm := VerificationMap{
		Schema: VerificationMapSchema,
		Entries: []ReportVerification{{
			State:        VerificationCurrent,
			Source:       "report.json",
			ReportSHA256: verTestSHA256(orig),
			ReportSize:   int64(len(orig)),
		}},
	}
	data := Ingest([]Input{{Source: "report.json", Data: mutated}}, Options{
		VerificationMaps: []VerificationMap{vm},
		Now:              fixedClock,
	})
	if data.Reports[0].Verification.State != VerificationInvalid || data.Reports[0].Verification.FailureCode != "digest_mismatch" {
		t.Fatalf("post-verification mutation not caught: %+v", data.Reports[0].Verification)
	}

	// Conflicting entries for same digest -> invalid (conflict).
	vmConflict := VerificationMap{
		Schema: VerificationMapSchema,
		Entries: []ReportVerification{
			{State: VerificationCurrent, ReportSHA256: verTestSHA256(orig)},
			{State: VerificationInvalid, ReportSHA256: verTestSHA256(orig)},
		},
	}
	data2 := Ingest([]Input{{Source: "report.json", Data: orig}}, Options{
		VerificationMaps: []VerificationMap{vmConflict},
		Now:              fixedClock,
	})
	if data2.Reports[0].Verification.State != VerificationInvalid || data2.Reports[0].Verification.FailureCode != "conflict" {
		t.Fatalf("conflicting verification entries not caught: %+v", data2.Reports[0].Verification)
	}

	// ParseVerificationMap round-trip & file read.
	rawMap, err := json.Marshal(vm)
	if err != nil {
		t.Fatal(err)
	}
	mapPath := filepath.Join(t.TempDir(), "vermap.json")
	if err := os.WriteFile(mapPath, rawMap, 0o644); err != nil {
		t.Fatal(err)
	}
	loaded, err := ReadVerificationMapFile(mapPath, DefaultMaxInputBytes)
	if err != nil || len(loaded.Entries) != 1 || loaded.Entries[0].State != VerificationCurrent {
		t.Fatalf("ReadVerificationMapFile failed: %+v err=%v", loaded, err)
	}
}

func TestLegatusRemainsZeroExternalDependencies(t *testing.T) {
	fset := token.NewFileSet()
	const selfPrefix = "github.com/WillBeebe/nectere/v2/internal/htmlexport"
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".go") {
			return nil
		}
		f, parseErr := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if parseErr != nil {
			return parseErr
		}
		for _, imp := range f.Imports {
			impPath := strings.Trim(imp.Path.Value, `"`)
			if impPath == selfPrefix || strings.HasPrefix(impPath, selfPrefix+"/") {
				continue
			}
			firstSeg, _, _ := strings.Cut(impPath, "/")
			if strings.Contains(firstSeg, ".") {
				t.Errorf("%s imports external non-stdlib package %q", path, impPath)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
