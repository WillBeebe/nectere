package voicecli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/voicecli"
)

type stubDriver struct {
	validateFn func(cfg voicecli.AdapterConfig) error
	runWAVFn   func(ctx context.Context, cfg voicecli.AdapterConfig, wav []byte, cb voicecli.Callbacks) error
	runMicFn   func(ctx context.Context, cfg voicecli.AdapterConfig, errOut io.Writer, cb voicecli.Callbacks) error
	validateN  atomic.Int32
	wavN       atomic.Int32
	micN       atomic.Int32
}

func (d *stubDriver) Validate(cfg voicecli.AdapterConfig) error {
	d.validateN.Add(1)
	if d.validateFn != nil {
		return d.validateFn(cfg)
	}
	return nil
}

func (d *stubDriver) RunWAV(ctx context.Context, cfg voicecli.AdapterConfig, wav []byte, cb voicecli.Callbacks) error {
	d.wavN.Add(1)
	if d.runWAVFn != nil {
		return d.runWAVFn(ctx, cfg, wav, cb)
	}
	return nil
}

func (d *stubDriver) RunMic(ctx context.Context, cfg voicecli.AdapterConfig, errOut io.Writer, cb voicecli.Callbacks) error {
	d.micN.Add(1)
	if d.runMicFn != nil {
		return d.runMicFn(ctx, cfg, errOut, cb)
	}
	return nil
}

func TestImportBoundaryAndNoGlobalFlagsOrInternalExports(t *testing.T) {
	const (
		allowedTiming   = "github.com/WillBeebe/nectere/v2/internal/voicegraph/timingapi"
		allowedTurnwire = "github.com/WillBeebe/nectere/v2/internal/turnwire"
	)
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	checked := 0
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		checked++
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		timingAliases := map[string]bool{}
		flagAliases := map[string]bool{}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(p, "ada-conversation") ||
				strings.Contains(p, "/internal/server") ||
				strings.Contains(p, "/internal/swarm") {
				t.Errorf("%s imports forbidden package %q", name, p)
			}
			if strings.Contains(p, "/internal/voicegraph") && p != allowedTiming {
				t.Errorf("%s imports forbidden voicegraph package %q", name, p)
			}
			if strings.Contains(p, ".") && p != allowedTiming && p != allowedTurnwire {
				t.Errorf("%s imports non-stdlib package %q", name, p)
			}
			alias := filepath.Base(p)
			if imp.Name != nil && imp.Name.Name != "_" && imp.Name.Name != "." {
				alias = imp.Name.Name
			}
			if p == allowedTiming || p == allowedTurnwire {
				timingAliases[alias] = true
			}
			if p == "flag" {
				flagAliases[alias] = true
			}
		}

		ast.Inspect(f, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			ident, ok := sel.X.(*ast.Ident)
			if !ok || !flagAliases[ident.Name] {
				return true
			}
			switch sel.Sel.Name {
			case "CommandLine", "Parse", "Parsed", "String", "Bool", "Int", "Float64", "Var", "StringVar", "BoolVar", "IntVar", "Float64Var", "Usage":
				t.Errorf("%s references global flag.%s", name, sel.Sel.Name)
			}
			return true
		})

		// Ensure no exported declaration exposes timingapi (or any internal selector).
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if !d.Name.IsExported() {
					continue
				}
				if d.Recv != nil {
					checkNoTimingSelector(t, name, d.Name.Name, d.Recv, timingAliases)
				}
				checkNoTimingSelector(t, name, d.Name.Name, d.Type, timingAliases)
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if ok && ts.Name.IsExported() {
						checkNoTimingSelector(t, name, ts.Name.Name, ts.Type, timingAliases)
					}
					vs, ok := spec.(*ast.ValueSpec)
					if ok {
						for _, id := range vs.Names {
							if id.IsExported() && vs.Type != nil {
								checkNoTimingSelector(t, name, id.Name, vs.Type, timingAliases)
							}
						}
					}
				}
			}
		}
	}
	if checked == 0 {
		t.Fatal("expected at least one non-test Go file in voicecli")
	}
}

func checkNoTimingSelector(t *testing.T, file, sym string, node ast.Node, aliases map[string]bool) {
	t.Helper()
	ast.Inspect(node, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if id, ok := sel.X.(*ast.Ident); ok && aliases[id.Name] {
			t.Errorf("%s: exported symbol %s references internal package %s.%s", file, sym, id.Name, sel.Sel.Name)
		}
		return true
	})
}

func TestRunMissingDriverFailsBeforeSeedNetworkAndCapture(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	const (
		opTok   = "op-secret-canary-999"
		adaKey  = "ada-secret-canary-888"
		convTok = "conv-secret-canary-777"
		convURL = "http://127.0.0.1:19999"
	)

	cases := []struct {
		name string
		args []string
	}{
		{
			name: "seed_and_missing_wav",
			args: []string{"-nectere", srv.URL, "-seed", "-wav", "/nonexistent/voice.wav", "-adapter=ada-conversation", "-token", opTok, "-ada-key", adaKey, "-ada-conv-token", convTok, "-ada-conv-url", convURL},
		},
		{
			name: "mixed_case_adapter_whitespace",
			args: []string{"-nectere", srv.URL, "-seed", "-adapter", " ADA-CONVERSATION ", "-token", opTok},
		},
		{
			name: "stdin_mode",
			args: []string{"-nectere", srv.URL, "-swarm", "swm-1", "-stdin", "-adapter=ada-conversation"},
		},
		{
			name: "timing_mode",
			args: []string{"-nectere", srv.URL, "-swarm", "swm-1", "-timing", "-", "-hold-if-yes", "build", "-token", opTok, "-adapter=ada-conversation"},
		},
		{
			name: "mic_mode_without_ffmpeg",
			args: []string{"-nectere", srv.URL, "-swarm", "swm-1", "-adapter=ada-conversation"},
		},
	}

	t.Setenv("PATH", t.TempDir()) // ensure ffmpeg cannot be found
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hits.Store(0)
			var out, errOut bytes.Buffer
			code := voicecli.Run(t.Context(), tc.args, strings.NewReader("hold build\n"), &out, &errOut, nil)
			if code != voicecli.ExitUnavailable {
				t.Fatalf("code=%d, want ExitUnavailable (%d); stderr=%q", code, voicecli.ExitUnavailable, errOut.String())
			}
			if hits.Load() != 0 {
				t.Fatalf("expected 0 HTTP requests before missing-driver error, got %d", hits.Load())
			}
			if out.Len() != 0 {
				t.Fatalf("expected empty stdout, got %q", out.String())
			}
			combined := out.String() + errOut.String()
			for _, secret := range []string{opTok, adaKey, convTok, convURL} {
				if strings.Contains(combined, secret) {
					t.Fatalf("output leaked %q: %q", secret, combined)
				}
			}
			if !strings.Contains(errOut.String(), "ada-conversation") || !strings.Contains(errOut.String(), "-adapter-rollback") {
				t.Fatalf("expected actionable redacted error, got %q", errOut.String())
			}
		})
	}
}

func TestRunLegacyDefaultAndRollbackIgnoreNilDriverAndEnv(t *testing.T) {
	t.Setenv("NECTERE_VOICE_CONVERSATION_URL", "http://127.0.0.1:18090")
	t.Setenv("NECTERE_VOICE_CONVERSATION_TOKEN", "env-conv-secret")

	var frameHits, audioHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/swarms/swm-1/voice-frame":
			frameHits.Add(1)
			_, _ = w.Write([]byte(`{"swarm_id":"swm-1","applied":true,"transcript":"hold build","frame":{"kind":"say","seq":1}}`))
		case "/api/swarms/swm-1/voice-audio":
			audioHits.Add(1)
			_, _ = w.Write([]byte(`{"swarm_id":"swm-1","applied":true,"transcript":"hold build","frame":{"kind":"say","seq":2}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	wavPath := filepath.Join(t.TempDir(), "utt.wav")
	if err := os.WriteFile(wavPath, []byte("RIFFfakewav"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Default stdin stays legacy with nil driver even when env vars are set.
	var out, errOut bytes.Buffer
	code := voicecli.Run(t.Context(), []string{"-nectere", srv.URL, "-swarm", "swm-1", "-stdin"}, strings.NewReader("hold build\n"), &out, &errOut, nil)
	if code != voicecli.ExitOK || frameHits.Load() != 1 {
		t.Fatalf("default stdin: code=%d frames=%d stderr=%q", code, frameHits.Load(), errOut.String())
	}

	// Explicit rollback overrides -adapter=ada-conversation, invalid arm, invalid URL, and does not invoke driver.
	drv := &stubDriver{validateFn: func(voicecli.AdapterConfig) error { return errors.New("must not be called") }}
	out.Reset()
	errOut.Reset()
	code = voicecli.Run(t.Context(), []string{
		"-nectere", srv.URL, "-swarm", "swm-1", "-wav", wavPath,
		"-adapter=ada-conversation", "-adapter-rollback",
		"-ada-conv-arm=INVALID", "-ada-conv-url=http://example.invalid:9999",
	}, nil, &out, &errOut, drv)
	if code != voicecli.ExitOK || audioHits.Load() != 1 || drv.validateN.Load() != 0 || drv.wavN.Load() != 0 {
		t.Fatalf("rollback wav: code=%d audio=%d val=%d wav=%d stderr=%q", code, audioHits.Load(), drv.validateN.Load(), drv.wavN.Load(), errOut.String())
	}

	// Rollback also works with nil driver.
	code = voicecli.Run(t.Context(), []string{
		"-nectere", srv.URL, "-swarm", "swm-1", "-wav", wavPath,
		"-adapter=ada-conversation", "-adapter-rollback",
	}, nil, &out, &errOut, nil)
	if code != voicecli.ExitOK || audioHits.Load() != 2 {
		t.Fatalf("rollback nil driver: code=%d audio=%d stderr=%q", code, audioHits.Load(), errOut.String())
	}

	// "auto" and unknown adapter modes fail with ExitUsage before hitting server or driver.
	for _, bad := range []string{"auto", "unknown-mode"} {
		errOut.Reset()
		code = voicecli.Run(t.Context(), []string{"-nectere", srv.URL, "-seed", "-adapter", bad}, nil, &out, &errOut, drv)
		if code != voicecli.ExitUsage || drv.validateN.Load() != 0 {
			t.Fatalf("adapter=%q: code=%d val=%d stderr=%q", bad, code, drv.validateN.Load(), errOut.String())
		}
	}
}

func TestRunPerCallFlagSetAndConcurrentSafety(t *testing.T) {
	if flag.CommandLine.Lookup("nectere") != nil {
		t.Fatal("voicecli must not register flags on global flag.CommandLine")
	}
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var out, errOut bytes.Buffer
			if i%2 == 0 {
				if code := voicecli.Run(t.Context(), []string{"-help"}, nil, &out, &errOut, nil); code != voicecli.ExitOK {
					t.Errorf("help run %d: code=%d", i, code)
				}
			} else {
				if code := voicecli.Run(t.Context(), []string{"-no-such-flag"}, nil, &out, &errOut, nil); code != voicecli.ExitUsage {
					t.Errorf("bad flag run %d: code=%d", i, code)
				}
			}
		}(i)
	}
	wg.Wait()
	if flag.CommandLine.Lookup("nectere") != nil {
		t.Fatal("Run polluted global flag.CommandLine")
	}
}

func TestRunDriverValidationBeforeSeedAndSecretRedaction(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	const convSecret = "conv-tok-redact-me"
	drv := &stubDriver{
		validateFn: func(cfg voicecli.AdapterConfig) error {
			return fmt.Errorf("bad arm %q with token %s", cfg.Arm, convSecret)
		},
	}
	var errOut bytes.Buffer
	code := voicecli.Run(t.Context(), []string{
		"-nectere", srv.URL, "-seed",
		"-adapter=ada-conversation", "-ada-conv-arm=BAD", "-ada-conv-token", convSecret,
	}, nil, nil, &errOut, drv)
	if code != voicecli.ExitUsage || hits.Load() != 0 || drv.wavN.Load() != 0 || drv.micN.Load() != 0 {
		t.Fatalf("code=%d hits=%d wav=%d mic=%d stderr=%q", code, hits.Load(), drv.wavN.Load(), drv.micN.Load(), errOut.String())
	}
	if strings.Contains(errOut.String(), convSecret) || !strings.Contains(errOut.String(), "[REDACTED]") {
		t.Fatalf("expected redacted token in stderr, got %q", errOut.String())
	}
}

func TestRunDriverCallbacksContinuationFallbackAndAmbiguousFinal(t *testing.T) {
	type reqRec struct {
		path    string
		kind    string
		text    string
		gen     string
		draftID string
		auth    string
		adaKey  string
	}
	const (
		opTok  = "op-token-123"
		adaKey = "ada-key-456"
	)

	newMock := func(failFinal, failCancel *atomic.Bool) (*httptest.Server, *sync.Mutex, *[]reqRec) {
		var mu sync.Mutex
		var recs []reqRec
		draftSeq := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rec := reqRec{
				path:   r.URL.Path,
				auth:   r.Header.Get("Authorization"),
				adaKey: r.Header.Get("X-Ada-Api-Key"),
			}
			if r.URL.Path == "/api/swarms/swm-cb/voice-frame" {
				var body struct {
					voicecli.Draft
					Kind       string `json:"kind"`
					Transcript string `json:"transcript"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				rec.kind = body.Kind
				rec.text = body.Transcript
				rec.gen = body.StreamGeneration
				rec.draftID = body.DraftID
			} else if r.URL.Path == "/api/swarms/swm-cb/voice-audio" {
				rec.kind = r.FormValue("kind")
				rec.gen = r.FormValue("stream_generation")
				rec.draftID = r.FormValue("draft_id")
			} else {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			mu.Lock()
			recs = append(recs, rec)
			switch rec.kind {
			case "part":
				draftSeq++
				id := fmt.Sprintf("d%d", draftSeq)
				mu.Unlock()
				_, _ = fmt.Fprintf(w, `{"swarm_id":"swm-cb","frame":{"kind":"part","stream_generation":"g1","draft_id":%q}}`, id)
			case "cancel":
				mu.Unlock()
				if failCancel != nil && failCancel.Load() {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				_, _ = w.Write([]byte(`{"swarm_id":"swm-cb","frame":{"kind":"cancel"}}`))
			case "end", "say":
				mu.Unlock()
				if failFinal != nil && failFinal.Load() {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				_, _ = fmt.Fprintf(w, `{"swarm_id":"swm-cb","applied":true,"frame":{"kind":%q}}`, rec.kind)
			default:
				mu.Unlock()
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		t.Cleanup(srv.Close)
		return srv, &mu, &recs
	}

	wavPath := filepath.Join(t.TempDir(), "u.wav")
	if err := os.WriteFile(wavPath, []byte("RIFFdata"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("preview_revise_final_and_single_utterance_guard", func(t *testing.T) {
		srv, mu, recs := newMock(nil, nil)
		drv := &stubDriver{
			runWAVFn: func(ctx context.Context, cfg voicecli.AdapterConfig, wav []byte, cb voicecli.Callbacks) error {
				if !bytes.Equal(wav, []byte("RIFFdata")) {
					return errors.New("unexpected wav bytes")
				}
				if err := cb.Preview(ctx, "hold build"); err != nil {
					return err
				}
				if err := cb.Preview(ctx, "hold auth"); err != nil {
					return err
				}
				if err := cb.Final(ctx, "hold auth"); err != nil {
					return err
				}
				if err := cb.Final(ctx, "duplicate"); !errors.Is(err, voicecli.ErrAlreadyCommitted) {
					return fmt.Errorf("second final err=%v, want ErrAlreadyCommitted", err)
				}
				if err := cb.FallbackWAV(ctx, wav); !errors.Is(err, voicecli.ErrFallbackNotPermitted) {
					return fmt.Errorf("fallback without opt-in err=%v, want ErrFallbackNotPermitted", err)
				}
				return nil
			},
		}
		code := voicecli.Run(t.Context(), []string{
			"-nectere", srv.URL, "-swarm", "swm-cb", "-wav", wavPath,
			"-adapter=ada-conversation", "-token", opTok, "-ada-key", adaKey,
		}, nil, nil, nil, drv)
		if code != voicecli.ExitOK {
			t.Fatalf("code=%d, want 0", code)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(*recs) != 3 {
			t.Fatalf("got %d requests, want 3: %+v", len(*recs), *recs)
		}
		r := *recs
		if r[0].kind != "part" || r[0].draftID != "" || r[0].auth != "Bearer "+opTok || r[0].adaKey != adaKey {
			t.Fatalf("step 0 mismatch: %+v", r[0])
		}
		if r[1].kind != "part" || r[1].gen != "g1" || r[1].draftID != "d1" {
			t.Fatalf("step 1 mismatch: %+v", r[1])
		}
		if r[2].kind != "end" || r[2].gen != "g1" || r[2].draftID != "d2" || r[2].text != "hold auth" {
			t.Fatalf("step 2 mismatch: %+v", r[2])
		}
	})

	t.Run("fallback_opt_in_pre_commit_and_canceled_ctx", func(t *testing.T) {
		srv, mu, recs := newMock(nil, nil)
		drv := &stubDriver{
			runWAVFn: func(ctx context.Context, cfg voicecli.AdapterConfig, wav []byte, cb voicecli.Callbacks) error {
				cctx, cancel := context.WithCancel(ctx)
				cancel()
				if err := cb.FallbackWAV(cctx, wav); !errors.Is(err, context.Canceled) {
					return fmt.Errorf("canceled fallback err=%v, want context.Canceled", err)
				}
				if err := cb.Preview(ctx, "hold"); err != nil {
					return err
				}
				if err := cb.FallbackWAV(ctx, wav); err != nil {
					return err
				}
				if err := cb.FallbackWAV(ctx, wav); !errors.Is(err, voicecli.ErrAlreadyCommitted) {
					return fmt.Errorf("second fallback err=%v, want ErrAlreadyCommitted", err)
				}
				return nil
			},
		}
		code := voicecli.Run(t.Context(), []string{
			"-nectere", srv.URL, "-swarm", "swm-cb", "-wav", wavPath,
			"-adapter=ada-conversation", "-adapter-fallback",
		}, nil, nil, nil, drv)
		if code != voicecli.ExitOK {
			t.Fatalf("code=%d, want 0", code)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(*recs) != 2 || (*recs)[1].path != "/api/swarms/swm-cb/voice-audio" || (*recs)[1].kind != "end" || (*recs)[1].draftID != "d1" {
			t.Fatalf("unexpected fallback trace: %+v", *recs)
		}
	})

	t.Run("ambiguous_final_blocks_fallback_and_retry_until_cancel_in_mic", func(t *testing.T) {
		var failFinal, failCancel atomic.Bool
		failFinal.Store(true)
		failCancel.Store(true)
		srv, mu, recs := newMock(&failFinal, &failCancel)
		drv := &stubDriver{
			runMicFn: func(ctx context.Context, cfg voicecli.AdapterConfig, _ io.Writer, cb voicecli.Callbacks) error {
				if err := cb.Cancel(ctx); err != nil {
					return fmt.Errorf("noop mic cancel: %w", err)
				}
				if err := cb.Preview(ctx, "hold"); err != nil {
					return err
				}
				if err := cb.Final(ctx, "hold"); err == nil {
					return errors.New("expected 502 final error")
				}
				if err := cb.FallbackWAV(ctx, []byte("RIFF")); !errors.Is(err, voicecli.ErrFallbackNotPermitted) {
					return fmt.Errorf("post-ambiguous fallback err=%v", err)
				}
				if err := cb.Final(ctx, "hold"); !errors.Is(err, voicecli.ErrAmbiguousFinal) {
					return fmt.Errorf("post-ambiguous retry err=%v", err)
				}
				if err := cb.Preview(ctx, "next"); !errors.Is(err, voicecli.ErrAmbiguousFinal) {
					return fmt.Errorf("post-ambiguous preview err=%v", err)
				}
				// Cancel fails with HTTP 500, yet must clear local draft and ambiguous guard.
				if err := cb.Cancel(ctx); err == nil {
					return errors.New("expected 500 cancel error")
				}
				failFinal.Store(false)
				return cb.Final(ctx, "fresh turn")
			},
		}
		code := voicecli.Run(t.Context(), []string{
			"-nectere", srv.URL, "-swarm", "swm-cb",
			"-adapter=ada-conversation", "-adapter-fallback",
		}, nil, nil, nil, drv)
		if code != voicecli.ExitOK {
			t.Fatalf("code=%d, want 0", code)
		}
		mu.Lock()
		defer mu.Unlock()
		var kinds []string
		for _, r := range *recs {
			kinds = append(kinds, r.kind)
		}
		if !reflect.DeepEqual(kinds, []string{"part", "end", "cancel", "say"}) {
			t.Fatalf("got kinds=%v, want [part end cancel say]", kinds)
		}
		if (*recs)[3].draftID != "" {
			t.Fatalf("fresh turn after failed cancel leaked stale draft_id: %+v", (*recs)[3])
		}
	})

	t.Run("single_wav_final_502_then_cancel_blocks_fallback_and_final", func(t *testing.T) {
		var failFinal atomic.Bool
		failFinal.Store(true)
		srv, mu, recs := newMock(&failFinal, nil)
		drv := &stubDriver{
			runWAVFn: func(ctx context.Context, _ voicecli.AdapterConfig, wav []byte, cb voicecli.Callbacks) error {
				if err := cb.Final(ctx, "hold auth"); err == nil {
					return errors.New("expected 502 from Final")
				}
				if err := cb.Cancel(ctx); err != nil {
					return fmt.Errorf("cancel with no draft: %w", err)
				}
				if err := cb.FallbackWAV(ctx, wav); !errors.Is(err, voicecli.ErrFallbackNotPermitted) {
					return fmt.Errorf("post-cancel FallbackWAV err=%v, want ErrFallbackNotPermitted", err)
				}
				if err := cb.Final(ctx, "hold auth"); !errors.Is(err, voicecli.ErrAmbiguousFinal) {
					return fmt.Errorf("post-cancel Final err=%v, want ErrAmbiguousFinal", err)
				}
				if err := cb.Preview(ctx, "hold auth"); !errors.Is(err, voicecli.ErrAmbiguousFinal) {
					return fmt.Errorf("post-cancel Preview err=%v, want ErrAmbiguousFinal", err)
				}
				return nil
			},
		}
		var errOut bytes.Buffer
		code := voicecli.Run(t.Context(), []string{
			"-nectere", srv.URL, "-swarm", "swm-cb", "-wav", wavPath,
			"-adapter=ada-conversation", "-adapter-fallback",
		}, nil, nil, &errOut, drv)
		if code != voicecli.ExitOK {
			t.Fatalf("code=%d stderr=%q", code, errOut.String())
		}
		mu.Lock()
		defer mu.Unlock()
		if len(*recs) != 1 || (*recs)[0].kind != "say" {
			t.Fatalf("expected exactly 1 total POST (say), got %d: %+v", len(*recs), *recs)
		}
	})

	t.Run("single_wav_cancel_terminal_without_draft_and_on_cancel_failure", func(t *testing.T) {
		srv, mu, recs := newMock(nil, nil)
		drvNoDraft := &stubDriver{
			runWAVFn: func(ctx context.Context, _ voicecli.AdapterConfig, wav []byte, cb voicecli.Callbacks) error {
				if err := cb.Cancel(ctx); err != nil {
					return fmt.Errorf("first cancel: %w", err)
				}
				if err := cb.Cancel(ctx); err != nil {
					return fmt.Errorf("second cancel: %w", err)
				}
				if err := cb.Preview(ctx, "hold"); !errors.Is(err, voicecli.ErrUtteranceCanceled) {
					return fmt.Errorf("preview after cancel err=%v, want ErrUtteranceCanceled", err)
				}
				if err := cb.Final(ctx, "hold"); !errors.Is(err, voicecli.ErrUtteranceCanceled) {
					return fmt.Errorf("final after cancel err=%v, want ErrUtteranceCanceled", err)
				}
				if err := cb.FallbackWAV(ctx, wav); !errors.Is(err, voicecli.ErrUtteranceCanceled) {
					return fmt.Errorf("fallback after cancel err=%v, want ErrUtteranceCanceled", err)
				}
				return nil
			},
		}
		var errOut bytes.Buffer
		if code := voicecli.Run(t.Context(), []string{
			"-nectere", srv.URL, "-swarm", "swm-cb", "-wav", wavPath,
			"-adapter=ada-conversation", "-adapter-fallback",
		}, nil, nil, &errOut, drvNoDraft); code != voicecli.ExitOK {
			t.Fatalf("no-draft cancel code=%d stderr=%q", code, errOut.String())
		}
		mu.Lock()
		if len(*recs) != 0 {
			mu.Unlock()
			t.Fatalf("expected 0 POSTs after no-draft cancel, got %+v", *recs)
		}
		mu.Unlock()

		var failCancel atomic.Bool
		failCancel.Store(true)
		srvFail, muFail, recsFail := newMock(nil, &failCancel)
		drvFailCancel := &stubDriver{
			runWAVFn: func(ctx context.Context, _ voicecli.AdapterConfig, wav []byte, cb voicecli.Callbacks) error {
				if err := cb.Preview(ctx, "hold"); err != nil {
					return err
				}
				if err := cb.Cancel(ctx); err == nil {
					return errors.New("expected 500 cancel error")
				}
				if err := cb.Preview(ctx, "again"); !errors.Is(err, voicecli.ErrUtteranceCanceled) {
					return fmt.Errorf("preview after failed cancel err=%v", err)
				}
				if err := cb.Final(ctx, "hold"); !errors.Is(err, voicecli.ErrUtteranceCanceled) {
					return fmt.Errorf("final after failed cancel err=%v", err)
				}
				if err := cb.FallbackWAV(ctx, wav); !errors.Is(err, voicecli.ErrUtteranceCanceled) {
					return fmt.Errorf("fallback after failed cancel err=%v", err)
				}
				return nil
			},
		}
		errOut.Reset()
		if code := voicecli.Run(t.Context(), []string{
			"-nectere", srvFail.URL, "-swarm", "swm-cb", "-wav", wavPath,
			"-adapter=ada-conversation", "-adapter-fallback",
		}, nil, nil, &errOut, drvFailCancel); code != voicecli.ExitOK {
			t.Fatalf("failed-cancel code=%d stderr=%q", code, errOut.String())
		}
		muFail.Lock()
		defer muFail.Unlock()
		if len(*recsFail) != 2 || (*recsFail)[0].kind != "part" || (*recsFail)[1].kind != "cancel" {
			t.Fatalf("expected [part cancel] only, got %+v", *recsFail)
		}
	})

	t.Run("driver_error_redacts_conv_token", func(t *testing.T) {
		srv, _, _ := newMock(nil, nil)
		drv := &stubDriver{
			runWAVFn: func(context.Context, voicecli.AdapterConfig, []byte, voicecli.Callbacks) error {
				return errors.New("dial failed token=secret-conv-xyz")
			},
		}
		var errOut bytes.Buffer
		code := voicecli.Run(t.Context(), []string{
			"-nectere", srv.URL, "-swarm", "swm-cb", "-wav", wavPath,
			"-adapter=ada-conversation", "-ada-conv-token=secret-conv-xyz",
		}, nil, nil, &errOut, drv)
		if code != voicecli.ExitError {
			t.Fatalf("code=%d, want ExitError", code)
		}
		if strings.Contains(errOut.String(), "secret-conv-xyz") || !strings.Contains(errOut.String(), "[REDACTED]") {
			t.Fatalf("stderr leaked secret: %q", errOut.String())
		}
	})

	t.Run("concurrent_callbacks_are_serialized", func(t *testing.T) {
		srv, _, _ := newMock(nil, nil)
		drv := &stubDriver{
			runMicFn: func(ctx context.Context, _ voicecli.AdapterConfig, _ io.Writer, cb voicecli.Callbacks) error {
				var wg sync.WaitGroup
				for range 4 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						_ = cb.Preview(ctx, "hi")
						_ = cb.Cancel(ctx)
					}()
				}
				wg.Wait()
				return nil
			},
		}
		if code := voicecli.Run(t.Context(), []string{
			"-nectere", srv.URL, "-swarm", "swm-cb", "-adapter=ada-conversation",
		}, nil, nil, nil, drv); code != voicecli.ExitOK {
			t.Fatalf("code=%d, want 0", code)
		}
	})
}

func TestRunRedirectsRefused(t *testing.T) {
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer redir.Close()

	wavPath := filepath.Join(t.TempDir(), "u.wav")
	if err := os.WriteFile(wavPath, []byte("RIFF"), 0o600); err != nil {
		t.Fatal(err)
	}

	if code := voicecli.Run(t.Context(), []string{"-nectere", redir.URL, "-seed", "-token", "tok"}, nil, nil, nil, nil); code != voicecli.ExitError {
		t.Fatalf("seed redirect code=%d, want ExitError", code)
	}
	if code := voicecli.Run(t.Context(), []string{"-nectere", redir.URL, "-swarm", "s", "-wav", wavPath, "-token", "tok"}, nil, nil, nil, nil); code != voicecli.ExitError {
		t.Fatalf("wav redirect code=%d, want ExitError", code)
	}
	if code := voicecli.Run(t.Context(), []string{"-nectere", redir.URL, "-swarm", "s", "-timing", "-", "-hold-if-yes", "t", "-token", "tok"}, strings.NewReader("{\"kind\":\"finish\"}\n"), nil, nil, nil); code != voicecli.ExitError {
		t.Fatalf("timing redirect code=%d, want ExitError", code)
	}
	if targetHits.Load() != 0 {
		t.Fatalf("redirect target received %d hits, want 0", targetHits.Load())
	}
}

func TestRunTimingViaCLIAndValidation(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		var step struct {
			Kind         string `json:"kind"`
			Continuation string `json:"continuation"`
		}
		_ = json.NewDecoder(r.Body).Decode(&step)
		switch step.Kind {
		case "open":
			_, _ = w.Write([]byte(`{"status":"open","continuation":"c-secret-1"}`))
		case "caption":
			_, _ = w.Write([]byte(`{"status":"preview","verdict":"yes","receipt":7,"continuation":"c-secret-2"}`))
		case "finish":
			_, _ = w.Write([]byte(`{"status":"final","verdict":"yes","receipt":11,"applied":true,"checkpoint":true}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	drv := &stubDriver{}
	for _, bad := range [][]string{
		{"-nectere", srv.URL, "-timing", "-", "-hold-if-yes", "r", "-token", "t"},                                 // missing -swarm
		{"-nectere", srv.URL, "-swarm", "s", "-timing", "-", "-hold-if-yes", "r"},                                 // missing -token
		{"-nectere", srv.URL, "-swarm", "s", "-timing", "-", "-hold-if-yes", "r", "-token", "t", "-seed"},         // -seed
		{"-nectere", srv.URL, "-swarm", "s", "-timing", "-", "-hold-if-yes", "r", "-token", "t", "-stdin"},        // -stdin
		{"-nectere", srv.URL, "-swarm", "s", "-timing", "-", "-hold-if-yes", "r", "-token", "t", "-wav", "a.wav"}, // -wav
		{"-nectere", srv.URL, "-swarm", "s", "-timing", "-", "-hold-if-yes", "r", "-token", "t", "-adapter=ada-conversation"},
	} {
		t.Setenv("NECTERE_TOKEN", "")
		if code := voicecli.Run(t.Context(), bad, strings.NewReader("{\"kind\":\"finish\"}\n"), nil, nil, drv); code != voicecli.ExitUsage {
			t.Fatalf("args=%v code=%d, want ExitUsage", bad, code)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("invalid timing args hit server %d times", hits.Load())
	}

	var out, errOut bytes.Buffer
	in := "{\"kind\":\"caption\",\"revision\":1,\"text\":\"together\"}\n{\"kind\":\"finish\"}\n"
	code := voicecli.Run(t.Context(), []string{
		"-nectere", srv.URL, "-swarm", "swm-t", "-timing", "-", "-hold-if-yes", "review", "-token", "op-tok",
	}, strings.NewReader(in), &out, &errOut, nil)
	if code != voicecli.ExitOK {
		t.Fatalf("timing code=%d stderr=%q", code, errOut.String())
	}
	if strings.Contains(out.String(), "c-secret-") || strings.Contains(out.String(), "op-tok") || strings.Contains(out.String(), "together") {
		t.Fatalf("timing output leaked secret/continuation/caption: %q", out.String())
	}
}

func TestRunHelpAndParseErrorHideEnvCredentialsAndHonorExplicitEmptyFlag(t *testing.T) {
	const (
		envOpTok   = "env-op-secret-canary-111"
		envAdaKey  = "env-ada-secret-canary-222"
		envConvURL = "http://127.0.0.1:29999/secret-conv"
		envConvTok = "env-conv-secret-canary-333"
	)
	t.Setenv("NECTERE_TOKEN", envOpTok)
	t.Setenv("ADA_API_KEY", envAdaKey)
	t.Setenv("NECTERE_VOICE_CONVERSATION_URL", envConvURL)
	t.Setenv("NECTERE_VOICE_CONVERSATION_TOKEN", envConvTok)

	for _, tc := range []struct {
		name     string
		args     []string
		wantCode int
	}{
		{"help", []string{"-help"}, voicecli.ExitOK},
		{"invalid_flag", []string{"-no-such-flag"}, voicecli.ExitUsage},
		{"invalid_flag_with_cli_secret", []string{"-token=cli-secret-444", "-badflag=cli-secret-444"}, voicecli.ExitUsage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			code := voicecli.Run(t.Context(), tc.args, nil, &out, &errOut, nil)
			if code != tc.wantCode {
				t.Fatalf("code=%d, want %d; stderr=%q", code, tc.wantCode, errOut.String())
			}
			combined := out.String() + errOut.String()
			for _, secret := range []string{envOpTok, envAdaKey, envConvURL, envConvTok, "cli-secret-444"} {
				if strings.Contains(combined, secret) {
					t.Fatalf("%s leaked %q in output: %q", tc.name, secret, combined)
				}
			}
		})
	}

	var mu sync.Mutex
	var gotAuth []string
	var gotAdaKey []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = append(gotAuth, r.Header.Get("Authorization"))
		gotAdaKey = append(gotAdaKey, r.Header.Get("X-Ada-Api-Key"))
		mu.Unlock()
		_, _ = w.Write([]byte(`{"swarm_id":"swm-1","applied":true,"transcript":"hi","frame":{"kind":"say","seq":1}}`))
	}))
	defer srv.Close()

	// Unset flags fall back to environment variables.
	if code := voicecli.Run(t.Context(), []string{"-nectere", srv.URL, "-swarm", "swm-1", "-stdin"}, strings.NewReader("hi\n"), nil, nil, nil); code != voicecli.ExitOK {
		t.Fatalf("env fallback code=%d", code)
	}
	// Explicitly empty flags override environment variables without falling back.
	if code := voicecli.Run(t.Context(), []string{"-nectere", srv.URL, "-swarm", "swm-1", "-stdin", "-token=", "-ada-key="}, strings.NewReader("hi\n"), nil, nil, nil); code != voicecli.ExitOK {
		t.Fatalf("explicit empty override code=%d", code)
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(gotAuth, []string{"Bearer " + envOpTok, ""}) || !reflect.DeepEqual(gotAdaKey, []string{envAdaKey, ""}) {
		t.Fatalf("headers mismatch: auth=%v adaKey=%v", gotAuth, gotAdaKey)
	}
}
