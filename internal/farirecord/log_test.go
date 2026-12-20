package farirecord

import (
	"bytes"
	"encoding/hex"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestCompactFrameRoundTripAllModesAndSizes(t *testing.T) {
	buf := new(bytes.Buffer)
	jbuf := new(bytes.Buffer)
	zeroHex := strings.Repeat("0", 64)
	validHash := strings.Repeat("a1", 32)

	cases := []struct {
		name     string
		wantMode byte
		frame    Frame
	}{
		{
			name:     "nil_tokens",
			wantMode: tokModeNil,
			frame: Frame{
				Sequence: 1, Previous: zeroHex, Hash: validHash, At: 1700000000123,
				From: "host", To: "peer", Op: "say",
				Tokens: nil,
			},
		},
		{
			name:     "empty_slice_tokens",
			wantMode: tokModeEmpty,
			frame: Frame{
				Sequence: 2, Previous: validHash, Hash: validHash, At: 1700000000456,
				Kind: "cancel", Tokens: []uint16{},
			},
		},
		{
			name:     "fd_text_tokens",
			wantMode: tokModeTextFD,
			frame: func() Frame {
				msg := strings.Repeat("hello fari compact varint world! ", 16)
				toks := make([]uint16, len(msg))
				for i := range len(msg) {
					toks[i] = 0xfd00 | uint16(msg[i])
				}
				return Frame{
					Sequence: 3, Previous: zeroHex, Hash: validHash, At: 1700000001000,
					From: "ada", To: "gateway", Op: "ada_stream", Kind: "part",
					ID: "id-1", Root: "root-1", Task: "t1", Payload: `{"k":"v<>&"}`,
					Config: "cfg", Policy: "pol", Build: "1.2", State: "ok",
					Call: "c1", ReplyTo: "r0", AgentSwarm: "swm-1", Origin: "local",
					Tokens: toks,
				}
			}(),
		},
		{
			name:     "delta_monotonic_tokens",
			wantMode: tokModeDelta,
			frame: func() Frame {
				toks := make([]uint16, 256)
				for i := range toks {
					toks[i] = uint16(10000 + i*3 - (i%5)*2)
				}
				return Frame{
					Sequence: 4, Previous: validHash, Hash: validHash, At: 1700000002000,
					Op: "nex_fari", Tokens: toks,
				}
			}(),
		},
		{
			name:     "sparse_uvarint_tokens_with_uppercase_hex_fallback",
			wantMode: tokModeUvar,
			frame: Frame{
				Sequence: 5, Previous: strings.Repeat("AB", 32), Hash: "custom-hash", At: 1700000003000,
				Tokens: []uint16{0, 65535, 1, 65534, 127, 65000, 12, 40000},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if gotMode := chooseTokenMode(tc.frame.Tokens); gotMode != tc.wantMode {
				t.Fatalf("chooseTokenMode=%d want %d", gotMode, tc.wantMode)
			}
			compact, err := marshalCompactFrameInto(buf, tc.frame)
			if err != nil {
				t.Fatalf("marshalCompactFrameInto: %v", err)
			}
			if len(compact) == 0 || compact[0] != compactFrameVersion {
				t.Fatalf("unexpected header byte: %x", compact[:min(4, len(compact))])
			}
			jsonRaw, err := marshalFrameInto(jbuf, tc.frame)
			if err != nil {
				t.Fatalf("marshalFrameInto: %v", err)
			}
			if tc.wantMode == tokModeTextFD || tc.wantMode == tokModeDelta {
				if len(compact)*2 >= len(jsonRaw) {
					t.Fatalf("expected >=50%% size savings for %s: compact=%d json=%d", tc.name, len(compact), len(jsonRaw))
				}
			}

			var decoded Frame
			if err := unmarshalFrame(compact, &decoded, nil); err != nil {
				t.Fatalf("unmarshalFrame: %v", err)
			}
			if tc.frame.Tokens == nil && decoded.Tokens != nil {
				t.Fatalf("nil vs empty token slice not preserved: got %#v", decoded.Tokens)
			}
			if tc.frame.Tokens != nil && decoded.Tokens == nil {
				t.Fatalf("non-nil empty token slice became nil")
			}
			if !reflect.DeepEqual(decoded, tc.frame) {
				t.Fatalf("frame mismatch:\ngot:  %+v\nwant: %+v", decoded, tc.frame)
			}

			reused := make([]uint16, 600)
			for i := range reused {
				reused[i] = 0xbeef
			}
			var decodedReuse Frame
			if err := unmarshalFrame(compact, &decodedReuse, reused[:0]); err != nil {
				t.Fatalf("unmarshalFrame(reuse): %v", err)
			}
			if !slices.Equal(decodedReuse.Tokens, tc.frame.Tokens) {
				t.Fatalf("reused decode mismatch: got %v want %v", decodedReuse.Tokens, tc.frame.Tokens)
			}
		})
	}
}

func TestLegacyJSONAndCompactFramesMixedLogCompatibility(t *testing.T) {
	r, key, salt := recording(t)
	const id = "swm-mixed-compat"

	must(t, r.Start(id, key, salt))
	r.Stop(id)

	// Append frame 1 using legacy JSON payload ('{' prefix) to simulate an
	// existing pre-compaction .nfr transcript on disk.
	a, err := keyCipher(key)
	must(t, err)
	lf, err := r.open(id, a, true)
	must(t, err)

	f1 := Frame{
		Sequence: 1,
		Previous: strings.Repeat("0", 64),
		At:       1001,
		Op:       "nex_fari",
		Kind:     "say",
		From:     "legacy-sender",
		Tokens:   []uint16{64872, 64873, 42},
	}
	tip1 := lf.digest(f1)
	f1.Hash = hex.EncodeToString(tip1[:])

	jbuf := new(bytes.Buffer)
	legacyRaw, err := marshalFrameInto(jbuf, f1)
	must(t, err)
	if len(legacyRaw) == 0 || legacyRaw[0] != '{' {
		t.Fatalf("expected legacy JSON starting with '{'")
	}
	var aad [32 + headerBytes]byte
	body1 := a.Seal(nil, nil, legacyRaw, lf.appendAAD(aad[:0], 1))
	must(t, lf.appendNoSave(record{body: body1, tip: tip1}))
	must(t, lf.save(a))
	must(t, lf.f.Close())

	// Resuming calls verify(a) across legacy JSON frame 1, then Capture appends
	// compact-varint frame 2 onto the exact same hash chain.
	must(t, r.Start(id, key, salt))
	f2 := Frame{
		At:     1002,
		Op:     "task_create",
		Kind:   "say",
		From:   "compact-sender",
		Tokens: []uint16{0xfd41, 0xfd42, 0xfd43},
	}
	if !r.TryCapture(id, f2) {
		t.Fatal("TryCapture(f2) rejected")
	}
	r.Stop(id)

	all, more, err := r.Read(id, key, 0)
	must(t, err)
	if more || len(all) != 2 {
		t.Fatalf("mixed Read(0): len=%d more=%v", len(all), more)
	}
	if !slices.Equal(all[0].Tokens, f1.Tokens) || all[0].From != "legacy-sender" {
		t.Fatalf("legacy frame 1 mismatch: %+v", all[0])
	}
	if !slices.Equal(all[1].Tokens, f2.Tokens) || all[1].From != "compact-sender" {
		t.Fatalf("compact frame 2 mismatch: %+v", all[1])
	}
	if all[1].Previous != all[0].Hash {
		t.Fatalf("hash chain broken between legacy JSON and compact frame: prev=%q want %q", all[1].Previous, all[0].Hash)
	}

	// Verify log directly end-to-end across mixed JSON + compact records.
	lfCheck, err := r.open(id, a, false)
	must(t, err)
	defer lfCheck.f.Close()
	must(t, lfCheck.verify(a))
}

func TestUnmarshalCompactFrameRejectsCorruptInputs(t *testing.T) {
	badPayloads := [][]byte{
		{},
		{compactFrameVersion},
		{compactFrameVersion, 0x01, 0x01, 0x00, tokModeTextFD, 0xff, 0xff, 0xff, 0xff, 0x0f},
		{compactFrameVersion, 0x01, 0x01, 0x00, tokModeDelta, 0x02, 0x01, 0x05},
		{compactFrameVersion, 0x01, 0x01, 0x00, tokModeUvar, 0x01, 0x80, 0x80, 0x08},
		{compactFrameVersion, 0x01, 0x01, 0x00, tokModeEmpty, 0xaa},
		{compactFrameVersion, 0x01, 0x01, 0x00, 99},
	}
	for i, raw := range badPayloads {
		var f Frame
		if err := unmarshalCompactFrame(raw, &f, nil); err == nil {
			t.Fatalf("case %d: expected error on malformed compact frame %x, got %+v", i, raw, f)
		}
	}
}
