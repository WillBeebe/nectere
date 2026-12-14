package compute

import (
	"bytes"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum"
	"github.com/WillBeebe/vestigium"
)

func testBuilderIdentity(t *testing.T) (nex.Identity, nex.Public) {
	t.Helper()
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity: %v", err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatalf("id.Public: %v", err)
	}
	return id, pub
}

func testJob(outputs ...string) Job {
	return Job{
		Request: fabrica.ReserveRequest{
			RequestID:       "req-evidence-1",
			Owner:           "mac",
			AllowedMachines: []string{"elora"},
			CPUMilli:        1000,
			MemoryMiB:       1024,
			DurationSeconds: 120,
		},
		TaskID:        "task-evidence-1",
		Generation:    3,
		Provider:      "elora",
		Profile:       "small-check/v1",
		Isolation:     Isolated,
		ProfileDigest: sha256Hex([]byte("small-check/v1")),
		Outputs:       outputs,
		MaxCharge:     50,
		Deadline:      time.Now().UTC().Add(5 * time.Minute).Truncate(time.Second),
	}
}

func writeTestFile(t *testing.T, root, rel string, data []byte) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", rel, err)
	}
	if err := os.WriteFile(full, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", rel, err)
	}
}

type decodedLegatusReport struct {
	Schema  string         `json:"schema"`
	Project string         `json:"project"`
	Status  string         `json:"status"`
	Summary string         `json:"summary"`
	Result  map[string]any `json:"result"`
}

func decodeLegatus(t *testing.T, raw []byte) decodedLegatusReport {
	t.Helper()
	var rep decodedLegatusReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		t.Fatalf("unmarshal legatus report: %v\nraw: %s", err, raw)
	}
	if rep.Schema != speculum.AgentReportSchema {
		t.Fatalf("schema = %q, want %q", rep.Schema, speculum.AgentReportSchema)
	}
	if strings.TrimSpace(rep.Project) == "" {
		t.Fatalf("project is empty")
	}
	if rep.Status != string(speculum.StatusOK) {
		t.Fatalf("status = %q, want %q", rep.Status, speculum.StatusOK)
	}
	if strings.TrimSpace(rep.Summary) == "" {
		t.Fatalf("summary is empty")
	}
	if rep.Result == nil {
		t.Fatalf("result object is nil")
	}
	return rep
}

func TestBuildAndVerifyEvidenceWithSmallFiles(t *testing.T) {
	ws := t.TempDir()
	// Include nested subdirectories, duplicate basenames in different dirs, and an empty 0-byte regular file.
	writeTestFile(t, ws, "a/out.txt", []byte("alpha result\n"))
	writeTestFile(t, ws, "b/out.txt", []byte("beta result\n"))
	writeTestFile(t, ws, "empty.txt", []byte{})

	id, pub := testBuilderIdentity(t)
	j := testJob("a/out.txt", "b/out.txt", "empty.txt")

	wire, err := BuildEvidence(j, ws, &id)
	if err != nil {
		t.Fatalf("BuildEvidence: %v", err)
	}
	if len(wire) > MaxEvidenceBytes {
		t.Fatalf("wire size %d exceeds %d", len(wire), MaxEvidenceBytes)
	}
	// Ensure substantial cross-platform headroom (Mac + Linux) under the 12 KiB wire cap.
	if len(wire) > MaxEvidenceBytes-512 {
		t.Fatalf("wire size %d leaves too little headroom under %d", len(wire), MaxEvidenceBytes)
	}
	t.Logf("evidence wire size: %d / %d bytes", len(wire), MaxEvidenceBytes)

	// Inspect raw wire structure: actual file bytes, real Speculum attestations, real Vestigium graph.
	var ev Evidence
	if err := decodeStrictJSON(wire, &ev); err != nil {
		t.Fatalf("decode wire evidence: %v", err)
	}
	if len(ev.Files) != 3 {
		t.Fatalf("len(ev.Files) = %d, want 3", len(ev.Files))
	}
	if !bytes.Equal(ev.Files[0].Content, []byte("alpha result\n")) ||
		!bytes.Equal(ev.Files[1].Content, []byte("beta result\n")) ||
		len(ev.Files[2].Content) != 0 {
		t.Fatalf("unexpected embedded file contents: %+v", ev.Files)
	}
	wantJobDigest := JobDigest(j)
	if ev.Receipt.JobDigest != wantJobDigest {
		t.Fatalf("ev.Receipt.JobDigest = %q, want JobDigest(j) %q", ev.Receipt.JobDigest, wantJobDigest)
	}
	if _, _, err := speculum.VerifyAttestation(&ev.ReceiptAttestation, pub); err != nil {
		t.Fatalf("speculum.VerifyAttestation(receipt): %v", err)
	}
	g, err := vestigium.UnmarshalJSONGraph(ev.Dependencies)
	if err != nil {
		t.Fatalf("vestigium.UnmarshalJSONGraph: %v", err)
	}
	if g.Len() != 5 {
		t.Fatalf("vestigium graph len = %d, want 5 (job + 3 files + delivery)", g.Len())
	}

	reportBytes, err := VerifyEvidence(j, wire, pub)
	if err != nil {
		t.Fatalf("VerifyEvidence: %v", err)
	}
	rep := decodeLegatus(t, reportBytes)
	if want := "nectere-compute-" + j.Provider; rep.Project != want {
		t.Fatalf("project = %q, want %q", rep.Project, want)
	}
	if rep.Result["job_digest"] != wantJobDigest {
		t.Fatalf("result.job_digest = %v, want JobDigest(j) %q", rep.Result["job_digest"], wantJobDigest)
	}
	if rep.Result["task_id"] != j.TaskID {
		t.Fatalf("result.task_id = %v, want %q", rep.Result["task_id"], j.TaskID)
	}
	if rep.Result["builder_id"] != pub.ID() {
		t.Fatalf("result.builder_id = %v, want %q", rep.Result["builder_id"], pub.ID())
	}
	if rep.Result["provenance_stale"] != false {
		t.Fatalf("result.provenance_stale = %v, want false", rep.Result["provenance_stale"])
	}
	files, ok := rep.Result["files"].([]any)
	if !ok || len(files) != 3 {
		t.Fatalf("result.files = %#v, want 3 entries", rep.Result["files"])
	}
}

func TestBuildAndVerifyEvidenceEmptyFileList(t *testing.T) {
	id, pub := testBuilderIdentity(t)

	// Allow nil Outputs and empty workspace when no files are requested.
	jNil := testJob()
	jNil.Outputs = nil
	wire, err := BuildEvidence(jNil, "", &id)
	if err != nil {
		t.Fatalf("BuildEvidence(empty outputs): %v", err)
	}
	if len(wire) > MaxEvidenceBytes {
		t.Fatalf("wire size %d exceeds %d", len(wire), MaxEvidenceBytes)
	}
	// Ensure substantial cross-platform headroom (Mac + Linux) under the 12 KiB wire cap.
	if len(wire) > MaxEvidenceBytes-512 {
		t.Fatalf("wire size %d leaves too little headroom under %d", len(wire), MaxEvidenceBytes)
	}
	t.Logf("evidence wire size: %d / %d bytes", len(wire), MaxEvidenceBytes)

	// Verify with empty slice Outputs and non-UTC timezone on Deadline.
	jEmpty := jNil
	jEmpty.Outputs = []string{}
	jEmpty.Deadline = jNil.Deadline.In(time.FixedZone("PST", -8*3600))

	reportBytes, err := VerifyEvidence(jEmpty, wire, pub)
	if err != nil {
		t.Fatalf("VerifyEvidence(empty outputs): %v", err)
	}
	rep := decodeLegatus(t, reportBytes)
	files, ok := rep.Result["files"].([]any)
	if !ok || len(files) != 0 {
		t.Fatalf("result.files = %#v, want empty JSON array", rep.Result["files"])
	}
	if claims, ok := rep.Result["provenance_claims"].(float64); !ok || int(claims) != 2 {
		t.Fatalf("provenance_claims = %v, want 2", rep.Result["provenance_claims"])
	}

	// Zero and past deadlines should also succeed cleanly for offline verification.
	jZeroDeadline := testJob()
	jZeroDeadline.Deadline = time.Time{}
	wire2, err := BuildEvidence(jZeroDeadline, t.TempDir(), &id)
	if err != nil {
		t.Fatalf("BuildEvidence(zero deadline): %v", err)
	}
	if _, err := VerifyEvidence(jZeroDeadline, wire2, pub); err != nil {
		t.Fatalf("VerifyEvidence(zero deadline): %v", err)
	}
}

func TestEvidenceWireSizeBound12KiB(t *testing.T) {
	id, pub := testBuilderIdentity(t)

	t.Run("reject oversize raw file", func(t *testing.T) {
		ws := t.TempDir()
		writeTestFile(t, ws, "huge.bin", bytes.Repeat([]byte("A"), MaxEvidenceBytes+1))
		_, err := BuildEvidence(testJob("huge.bin"), ws, &id)
		if !errors.Is(err, ErrEvidenceTooLarge) {
			t.Fatalf("got err %v, want ErrEvidenceTooLarge", err)
		}
	})

	t.Run("reject encoded wire > 12KiB even when raw file < 12KiB", func(t *testing.T) {
		ws := t.TempDir()
		// 7 KiB raw -> ~9.3 KiB base64 + ~4.5 KiB Speculum/Vestigium overhead > 12 KiB.
		writeTestFile(t, ws, "medium.bin", bytes.Repeat([]byte("B"), 7<<10))
		_, err := BuildEvidence(testJob("medium.bin"), ws, &id)
		if !errors.Is(err, ErrEvidenceTooLarge) {
			t.Fatalf("got err %v, want ErrEvidenceTooLarge", err)
		}
	})

	t.Run("reject oversize wire payload in VerifyEvidence", func(t *testing.T) {
		j := testJob()
		wire, err := BuildEvidence(j, "", &id)
		if err != nil {
			t.Fatalf("BuildEvidence: %v", err)
		}
		// Pad with trailing spaces past 12 KiB.
		padded := append(bytes.Clone(wire), bytes.Repeat([]byte(" "), MaxEvidenceBytes-len(wire)+1)...)
		if len(padded) != MaxEvidenceBytes+1 {
			t.Fatalf("unexpected padded len %d", len(padded))
		}
		_, err = VerifyEvidence(j, padded, pub)
		if !errors.Is(err, ErrEvidenceTooLarge) {
			t.Fatalf("got err %v, want ErrEvidenceTooLarge", err)
		}
	})
}

func TestPathConfinementNoSymlinksOrSpecialFiles(t *testing.T) {
	id, _ := testBuilderIdentity(t)

	badPaths := []string{
		"",
		".",
		"..",
		"../secret.txt",
		"sub/../../secret.txt",
		"sub/../ok.txt",
		"./ok.txt",
		"/etc/passwd",
		"a//b.txt",
		"dir/",
		`a\b.txt`,
		"bad\x00name.txt",
		"bad\nname.txt",
		" leading.txt",
		"trailing.txt ",
	}
	ws := t.TempDir()
	for _, p := range badPaths {
		t.Run("invalid_path_"+strings.ReplaceAll(p, "/", "_"), func(t *testing.T) {
			_, err := BuildEvidence(testJob(p), ws, &id)
			if !errors.Is(err, ErrUnsafeOutputPath) {
				t.Fatalf("path %q: got err %v, want ErrUnsafeOutputPath", p, err)
			}
		})
	}

	t.Run("duplicate output paths rejected", func(t *testing.T) {
		writeTestFile(t, ws, "dup.txt", []byte("x"))
		_, err := BuildEvidence(testJob("dup.txt", "dup.txt"), ws, &id)
		if !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("duplicate path: got err %v, want ErrUnsafeOutputPath", err)
		}
	})

	t.Run("leaf symlink escaping workspace rejected", func(t *testing.T) {
		outside := t.TempDir()
		secret := filepath.Join(outside, "secret.txt")
		if err := os.WriteFile(secret, []byte("secret"), 0o600); err != nil {
			t.Fatal(err)
		}
		subWS := t.TempDir()
		if err := os.Symlink(secret, filepath.Join(subWS, "escape.txt")); err != nil {
			t.Fatal(err)
		}
		_, err := BuildEvidence(testJob("escape.txt"), subWS, &id)
		if !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("got err %v, want ErrUnsafeOutputPath", err)
		}
	})

	t.Run("intra-workspace leaf symlink rejected", func(t *testing.T) {
		subWS := t.TempDir()
		writeTestFile(t, subWS, "real.txt", []byte("ok"))
		if err := os.Symlink(filepath.Join(subWS, "real.txt"), filepath.Join(subWS, "link.txt")); err != nil {
			t.Fatal(err)
		}
		_, err := BuildEvidence(testJob("link.txt"), subWS, &id)
		if !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("got err %v, want ErrUnsafeOutputPath", err)
		}
	})

	t.Run("intermediate directory symlink rejected", func(t *testing.T) {
		subWS := t.TempDir()
		writeTestFile(t, subWS, "realdir/out.txt", []byte("ok"))
		if err := os.Symlink(filepath.Join(subWS, "realdir"), filepath.Join(subWS, "linkdir")); err != nil {
			t.Fatal(err)
		}
		_, err := BuildEvidence(testJob("linkdir/out.txt"), subWS, &id)
		if !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("got err %v, want ErrUnsafeOutputPath", err)
		}
	})

	t.Run("workspace root symlink rejected including trailing slash and dot", func(t *testing.T) {
		realWS := t.TempDir()
		writeTestFile(t, realWS, "out.txt", []byte("ok"))
		parent := t.TempDir()
		wsLink := filepath.Join(parent, "ws-link")
		if err := os.Symlink(realWS, wsLink); err != nil {
			t.Fatal(err)
		}
		for _, candidate := range []string{wsLink, wsLink + "/", wsLink + "/."} {
			_, err := BuildEvidence(testJob("out.txt"), candidate, &id)
			if !errors.Is(err, ErrUnsafeOutputPath) {
				t.Fatalf("workspace %q: got err %v, want ErrUnsafeOutputPath", candidate, err)
			}
		}
	})

	t.Run("workspace ancestor symlink rejected", func(t *testing.T) {
		outside := t.TempDir()
		outsideJob := filepath.Join(outside, "job")
		writeTestFile(t, outsideJob, "out.txt", []byte("outside-secret"))

		trusted := t.TempDir()
		linkAncestor := filepath.Join(trusted, "link")
		if err := os.Symlink(outside, linkAncestor); err != nil {
			t.Fatal(err)
		}
		// Workspace is /trusted/link/job where "job" is a real directory under
		// a symlink ancestor "link" pointing outside the approved tree.
		sneakyWS := filepath.Join(linkAncestor, "job")
		if _, err := BuildEvidence(testJob("out.txt"), sneakyWS, &id); !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("ancestor symlink workspace %q: got err %v, want ErrUnsafeOutputPath", sneakyWS, err)
		}
		// Also reject ".." segments in workspace path before lexical Clean.
		realWS := filepath.Join(trusted, "real")
		writeTestFile(t, realWS, "out.txt", []byte("ok"))
		dotDotWS := linkAncestor + "/../real"
		if _, err := BuildEvidence(testJob("out.txt"), dotDotWS, &id); !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("dot-dot workspace %q: got err %v, want ErrUnsafeOutputPath", dotDotWS, err)
		}
	})

	t.Run("workspace regular file and FIFO rejected without blocking", func(t *testing.T) {
		parent := t.TempDir()
		reg := filepath.Join(parent, "not-a-dir")
		if err := os.WriteFile(reg, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := BuildEvidence(testJob("out.txt"), reg, &id); !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("regular workspace: got %v, want ErrUnsafeOutputPath", err)
		}
		fifo := filepath.Join(parent, "ws-fifo")
		if err := syscall.Mkfifo(fifo, 0o600); err == nil {
			if _, err := BuildEvidence(testJob("out.txt"), fifo, &id); !errors.Is(err, ErrUnsafeOutputPath) {
				t.Fatalf("fifo workspace: got %v, want ErrUnsafeOutputPath", err)
			}
		}
	})

	t.Run("deep nested intermediate symlink rejected", func(t *testing.T) {
		subWS := t.TempDir()
		writeTestFile(t, subWS, "a/real/out.txt", []byte("ok"))
		if err := os.Symlink(filepath.Join(subWS, "a/real"), filepath.Join(subWS, "a/link")); err != nil {
			t.Fatal(err)
		}
		if _, err := BuildEvidence(testJob("a/link/out.txt"), subWS, &id); !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("deep intermediate symlink: got %v, want ErrUnsafeOutputPath", err)
		}
	})

	t.Run("directory as output rejected", func(t *testing.T) {
		subWS := t.TempDir()
		if err := os.Mkdir(filepath.Join(subWS, "subdir"), 0o700); err != nil {
			t.Fatal(err)
		}
		_, err := BuildEvidence(testJob("subdir"), subWS, &id)
		if !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("got err %v, want ErrUnsafeOutputPath", err)
		}
	})

	t.Run("FIFO special file rejected without blocking", func(t *testing.T) {
		subWS := t.TempDir()
		fifoPath := filepath.Join(subWS, "pipe.out")
		if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
			t.Skipf("mkfifo unsupported: %v", err)
		}
		_, err := BuildEvidence(testJob("pipe.out"), subWS, &id)
		if !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("got err %v, want ErrUnsafeOutputPath", err)
		}
	})

	t.Run("unix socket special file rejected", func(t *testing.T) {
		// Use short temp dir to avoid sun_path length limits on macOS.
		sockDir, err := os.MkdirTemp("/tmp", "evsock-")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(sockDir)
		sockPath := filepath.Join(sockDir, "s.sock")
		ln, err := net.Listen("unix", sockPath)
		if err != nil {
			t.Skipf("unix socket unsupported: %v", err)
		}
		defer ln.Close()
		_, err = BuildEvidence(testJob("s.sock"), sockDir, &id)
		if !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("got err %v, want ErrUnsafeOutputPath", err)
		}
	})
}

func TestVerifyEvidenceRejectsUntrustedBuilderAndTampering(t *testing.T) {
	ws := t.TempDir()
	writeTestFile(t, ws, "a/out.txt", []byte("same-bytes"))
	writeTestFile(t, ws, "b/out.txt", []byte("same-bytes"))

	id, pub := testBuilderIdentity(t)
	_, otherPub := testBuilderIdentity(t)
	j := testJob("a/out.txt", "b/out.txt")

	wire, err := BuildEvidence(j, ws, &id)
	if err != nil {
		t.Fatalf("BuildEvidence: %v", err)
	}

	t.Run("nil builder in BuildEvidence", func(t *testing.T) {
		if _, err := BuildEvidence(j, ws, nil); !errors.Is(err, ErrUntrustedBuilder) {
			t.Fatalf("got %v, want ErrUntrustedBuilder", err)
		}
	})

	t.Run("wrong trusted builder public key", func(t *testing.T) {
		if _, err := VerifyEvidence(j, wire, otherPub); !errors.Is(err, ErrUntrustedBuilder) {
			t.Fatalf("got %v, want ErrUntrustedBuilder", err)
		}
	})

	t.Run("zero builder public key", func(t *testing.T) {
		if _, err := VerifyEvidence(j, wire, nex.Public{}); !errors.Is(err, ErrUntrustedBuilder) {
			t.Fatalf("got %v, want ErrUntrustedBuilder", err)
		}
	})

	t.Run("tampered file content", func(t *testing.T) {
		var ev Evidence
		if err := json.Unmarshal(wire, &ev); err != nil {
			t.Fatal(err)
		}
		ev.Files[0].Content = []byte("tampered!!")
		bad, _ := json.Marshal(ev)
		if _, err := VerifyEvidence(j, bad, pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("got %v, want ErrInvalidEvidence", err)
		}
	})

	t.Run("swapped file attestations across same-basename subdirs", func(t *testing.T) {
		var ev Evidence
		if err := json.Unmarshal(wire, &ev); err != nil {
			t.Fatal(err)
		}
		// Both files have identical basename "out.txt" and identical content "same-bytes",
		// but recipe_digest binds the exact relative path!
		ev.Files[0].Attestation, ev.Files[1].Attestation = ev.Files[1].Attestation, ev.Files[0].Attestation
		ev.Receipt.Files[0].PacketHash, ev.Receipt.Files[1].PacketHash = ev.Receipt.Files[1].PacketHash, ev.Receipt.Files[0].PacketHash
		bad, _ := json.Marshal(ev)
		if _, err := VerifyEvidence(j, bad, pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("got %v, want ErrInvalidEvidence", err)
		}
	})

	t.Run("tampered vestigium graph", func(t *testing.T) {
		var ev Evidence
		if err := json.Unmarshal(wire, &ev); err != nil {
			t.Fatal(err)
		}
		ev.Dependencies = bytes.Replace(ev.Dependencies, []byte(`"a/out.txt"`), []byte(`"x/out.txt"`), 1)
		bad, _ := json.Marshal(ev)
		if _, err := VerifyEvidence(j, bad, pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("got %v, want ErrInvalidEvidence", err)
		}
	})

	t.Run("mismatched job parameters", func(t *testing.T) {
		for name, mutate := range map[string]func(*Job){
			"task_id":        func(x *Job) { x.TaskID += "-other" },
			"generation":     func(x *Job) { x.Generation++ },
			"provider":       func(x *Job) { x.Provider = "mac" },
			"profile_digest": func(x *Job) { x.ProfileDigest = sha256Hex([]byte("other")) },
			"max_charge":     func(x *Job) { x.MaxCharge++ },
			"cpu_milli":      func(x *Job) { x.Request.CPUMilli++ },
			"outputs_order":  func(x *Job) { x.Outputs = []string{"b/out.txt", "a/out.txt"} },
			"outputs_extra":  func(x *Job) { x.Outputs = append(x.Outputs, "c/out.txt") },
		} {
			t.Run(name, func(t *testing.T) {
				other := j
				other.Outputs = append([]string(nil), j.Outputs...)
				mutate(&other)
				if _, err := VerifyEvidence(other, wire, pub); !errors.Is(err, ErrInvalidEvidence) {
					t.Fatalf("%s: got %v, want ErrInvalidEvidence", name, err)
				}
			})
		}
	})

	t.Run("out-of-range job timestamps rejected without panic", func(t *testing.T) {
		badDeadline := testJob()
		badDeadline.Deadline = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
		if _, err := BuildEvidence(badDeadline, "", &id); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("BuildEvidence bad deadline: got %v, want ErrInvalidEvidence", err)
		}
		if _, err := VerifyEvidence(badDeadline, wire, pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("VerifyEvidence bad deadline: got %v, want ErrInvalidEvidence", err)
		}
		badPaid := testJob()
		badPaid.Paid = &Allowance{Account: "a", Bucket: "b", Reset: time.Date(-1, 1, 1, 0, 0, 0, 0, time.UTC), Units: 1}
		if _, err := BuildEvidence(badPaid, "", &id); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("BuildEvidence bad paid reset: got %v, want ErrInvalidEvidence", err)
		}
		if _, err := VerifyEvidence(badPaid, wire, pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("VerifyEvidence bad paid reset: got %v, want ErrInvalidEvidence", err)
		}
	})

	t.Run("strict JSON rejects unknown fields, duplicate keys, trailing bytes", func(t *testing.T) {
		if _, err := VerifyEvidence(j, append(bytes.Clone(wire), []byte("{}")...), pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("trailing JSON: got %v, want ErrInvalidEvidence", err)
		}
		unknown := strings.Replace(string(wire), `"schema":"`, `"extra":1,"schema":"`, 1)
		if _, err := VerifyEvidence(j, []byte(unknown), pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("unknown field: got %v, want ErrInvalidEvidence", err)
		}
		dup := strings.Replace(string(wire), `"schema":"`, `"Schema":"dup","schema":"`, 1)
		if _, err := VerifyEvidence(j, []byte(dup), pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("duplicate key: got %v, want ErrInvalidEvidence", err)
		}
	})
}

func TestReceiptFilenameDoesNotCollideWithApprovedOutput(t *testing.T) {
	ws := t.TempDir()
	writeTestFile(t, ws, "receipt.json", []byte(`{"app":"ok"}`))
	id, pub := testBuilderIdentity(t)
	j := testJob("receipt.json")

	wire, err := BuildEvidence(j, ws, &id)
	if err != nil {
		t.Fatalf("BuildEvidence: %v", err)
	}
	if _, err := VerifyEvidence(j, wire, pub); err != nil {
		t.Fatalf("VerifyEvidence: %v", err)
	}

	// Swapping receipt attestation with the output file named "receipt.json" must fail.
	var ev Evidence
	if err := json.Unmarshal(wire, &ev); err != nil {
		t.Fatal(err)
	}
	ev.ReceiptAttestation, ev.Files[0].Attestation = ev.Files[0].Attestation, ev.ReceiptAttestation
	bad, _ := json.Marshal(ev)
	if _, err := VerifyEvidence(j, bad, pub); !errors.Is(err, ErrInvalidEvidence) {
		t.Fatalf("swapped receipt attestation: got %v, want ErrInvalidEvidence", err)
	}
}

func TestBuildEvidenceMissingOutputFileRejected(t *testing.T) {
	ws := t.TempDir()
	id, _ := testBuilderIdentity(t)
	_, err := BuildEvidence(testJob("does-not-exist.txt"), ws, &id)
	if !errors.Is(err, ErrUnsafeOutputPath) {
		t.Fatalf("missing output: got %v, want ErrUnsafeOutputPath", err)
	}
}

func TestVerifyEvidenceRejectsSignedBadVestigiumGraphAndNullFields(t *testing.T) {
	id, pub := testBuilderIdentity(t)
	j := testJob()
	wire, err := BuildEvidence(j, "", &id)
	if err != nil {
		t.Fatalf("BuildEvidence: %v", err)
	}

	t.Run("null files slice rejected", func(t *testing.T) {
		bad := bytes.Replace(wire, []byte(`"files":[]`), []byte(`"files":null`), 1)
		if _, err := VerifyEvidence(j, bad, pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("null files: got %v, want ErrInvalidEvidence", err)
		}
	})

	t.Run("null content rejected", func(t *testing.T) {
		ws := t.TempDir()
		writeTestFile(t, ws, "empty.txt", []byte{})
		je := testJob("empty.txt")
		w, err := BuildEvidence(je, ws, &id)
		if err != nil {
			t.Fatalf("BuildEvidence: %v", err)
		}
		bad := bytes.Replace(w, []byte(`"content":""`), []byte(`"content":null`), 1)
		if _, err := VerifyEvidence(je, bad, pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("null content: got %v, want ErrInvalidEvidence", err)
		}
	})

	t.Run("re-signed receipt over wrong vestigium lineage rejected", func(t *testing.T) {
		var ev Evidence
		if err := json.Unmarshal(wire, &ev); err != nil {
			t.Fatal(err)
		}
		// Construct a valid Vestigium graph that omits the delivery claim and re-sign the receipt with the trusted builder.
		now := time.Now().UTC()
		badGraph := vestigium.New()
		jobDigest := JobDigest(j)
		if _, err := badGraph.Add(vestigium.ClaimInput{
			ID:             jobClaimID,
			Statement:      "job",
			EvidenceSHA256: jobDigest,
			Author:         pub.ID(),
			Confidence:     1.0,
			Expiry:         now.Add(time.Hour),
		}, now); err != nil {
			t.Fatal(err)
		}
		rawBadGraph, err := vestigium.MarshalJSONGraph(badGraph)
		if err != nil {
			t.Fatal(err)
		}
		compactBadGraph, err := compactJSON(rawBadGraph)
		if err != nil {
			t.Fatal(err)
		}
		badDepsSHA := sha256Hex(compactBadGraph)
		ev.Dependencies = json.RawMessage(compactBadGraph)
		ev.Receipt.DependenciesSHA256 = badDepsSHA

		tmpDir := t.TempDir()
		receiptBytes, err := json.Marshal(ev.Receipt)
		if err != nil {
			t.Fatal(err)
		}
		receiptPath := filepath.Join(tmpDir, receiptFileName)
		if err := os.WriteFile(receiptPath, receiptBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		ev.ReceiptAttestation, err = speculum.AttestFile(speculum.AttestOptions{
			Identity:       id,
			ArtifactPath:   receiptPath,
			ArtifactName:   receiptFileName,
			SourceRevision: jobSourceRevision(jobDigest),
			RecipeDigest:   receiptRecipeDigest(jobDigest, badDepsSHA),
			BuilderLabel:   j.Provider,
			Now:            now,
		})
		if err != nil {
			t.Fatal(err)
		}
		reSignedWire, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyEvidence(j, reSignedWire, pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("signed bad vestigium graph: got %v, want ErrInvalidEvidence", err)
		}
	})
}

func TestLegatusReportStrictTopLevelSchema(t *testing.T) {
	ws := t.TempDir()
	writeTestFile(t, ws, "small.bin", bytes.Repeat([]byte("z"), 2048))
	id, pub := testBuilderIdentity(t)
	j := testJob("small.bin")

	wire, err := BuildEvidence(j, ws, &id)
	if err != nil {
		t.Fatalf("BuildEvidence: %v", err)
	}
	if len(wire) > MaxEvidenceBytes {
		t.Fatalf("wire size %d exceeds %d", len(wire), MaxEvidenceBytes)
	}
	// Ensure substantial cross-platform headroom (Mac + Linux) under the 12 KiB wire cap.
	if len(wire) > MaxEvidenceBytes-512 {
		t.Fatalf("wire size %d leaves too little headroom under %d", len(wire), MaxEvidenceBytes)
	}
	t.Logf("evidence wire size: %d / %d bytes", len(wire), MaxEvidenceBytes)
	reportBytes, err := VerifyEvidence(j, wire, pub)
	if err != nil {
		t.Fatalf("VerifyEvidence: %v", err)
	}
	if err := validateStrictJSONTokens(reportBytes, maxJSONDepth); err != nil {
		t.Fatalf("legatus report failed strict JSON token validation: %v", err)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(reportBytes, &top); err != nil {
		t.Fatalf("unmarshal top-level report: %v", err)
	}
	if len(top) != 5 {
		t.Fatalf("expected exactly 5 top-level agent-report/v1 keys, got %d: %v", len(top), top)
	}
	for _, k := range []string{"schema", "project", "status", "summary", "result"} {
		if _, ok := top[k]; !ok {
			t.Fatalf("missing required top-level key %q", k)
		}
	}
	decodeLegatus(t, reportBytes)
}
