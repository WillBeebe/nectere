package schedtext

import (
	"fmt"
	"maps"
	"os"
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	src, err := os.ReadFile("../../node_sched_desc.fari")
	if err != nil {
		t.Fatal(err)
	}
	got, err := Parse(string(src))
	if err != nil || len(got) != 3 {
		t.Fatalf("scheduling source returned %d descriptions, %v", len(got), err)
	}

	const sample = `fari 1
x = a <part> "one"
y = a <part> " two" @x
z = a <end> " three" @y
serve /nodeSelectorDesc $z
p = a <part> "four"
q = a <end> " five" @p
serve /preferredNodeSelectorDesc $q
r = a <part> "six"
s = a <end> " seven" @r
serve /tolerationsDesc $s`
	want := map[string]string{"nodeSelectorDesc": "one two three", "preferredNodeSelectorDesc": "four five", "tolerationsDesc": "six seven"}
	if got, err := Parse(sample); err != nil || !maps.Equal(got, want) {
		t.Fatalf("assembled %q, %v, want %q", got, err, want)
	}

	for _, edit := range [][2]string{
		{"fari 1", "fari 3"}, {"fari 1", "fari 2 extra"}, {"<part>", "<which>"}, {"<part>", "<end>"},
		{"one", strings.Repeat("x", 129)}, {"one", "café"},
		{" @x", ""}, {"@x", "@unknown"}, {"@y", "@x"}, {"p =", "x ="},
		{"$z", "$y"}, {"$z", "$unknown"}, {"$z", "$q"},
		{"/tolerationsDesc", "/other"}, {"/tolerationsDesc", "/nodeSelectorDesc"},
		{"serve /tolerationsDesc $s", ""}, {"serve /tolerationsDesc $s", "serve /tolerationsDesc $s\nserve /tolerationsDesc $s"},
	} {
		if _, err := Parse(strings.Replace(sample, edit[0], edit[1], 1)); err == nil {
			t.Errorf("accepted replacement of %q with %q", edit[0], edit[1])
		}
	}

	if got, err := Parse(strings.Replace(sample, "fari 1", "fari 2", 1)); err != nil || !maps.Equal(got, want) {
		t.Fatalf("fari 2 sample failed: %q, %v", got, err)
	}
}

func buildSchedSource(header string, partCount, partLen int) string {
	var b strings.Builder
	b.WriteString(header)
	b.WriteByte('\n')
	chunk := strings.Repeat("a", partLen)
	var prev string
	for i := range partCount {
		name := fmt.Sprintf("p%d", i)
		kind := "part"
		if i == partCount-1 {
			kind = "end"
		}
		if prev == "" {
			fmt.Fprintf(&b, "%s = a <%s> %q\n", name, kind, chunk)
		} else {
			fmt.Fprintf(&b, "%s = a <%s> %q @%s\n", name, kind, chunk, prev)
		}
		prev = name
	}
	fmt.Fprintf(&b, "serve /nodeSelectorDesc $%s\n", prev)
	b.WriteString("q0 = a <part> \"b\"\nq1 = a <end> \"c\" @q0\nserve /preferredNodeSelectorDesc $q1\n")
	b.WriteString("r0 = a <part> \"d\"\nr1 = a <end> \"e\" @r0\nserve /tolerationsDesc $r1\n")
	return b.String()
}

func TestParseVersionLimits(t *testing.T) {
	// Fixed overhead: 1 header + 1 serve + 3 lines (preferred) + 3 lines (tolerations) = 8 instructions.
	const overhead = 8

	for _, tc := range []struct {
		header          string
		maxInstructions int
		maxLiteral      int
		maxStream       int
		maxSource       int
	}{
		{"fari 1", maxInstructionsV0, maxLiteralBytesV0, maxStreamBytesV0, maxSourceBytesV0},
		{"fari 2", MaxInstructions, MaxLiteralBytes, MaxStreamBytes, MaxSourceBytes},
	} {
		t.Run(tc.header, func(t *testing.T) {
			// Instruction cap boundary (counting header).
			if _, err := Parse(buildSchedSource(tc.header, tc.maxInstructions-overhead, 1)); err != nil {
				t.Fatalf("at max instructions (%d): %v", tc.maxInstructions, err)
			}
			if _, err := Parse(buildSchedSource(tc.header, tc.maxInstructions-overhead+1, 1)); err == nil {
				t.Fatalf("accepted %d instructions", tc.maxInstructions+1)
			}

			// Literal length boundary.
			if _, err := Parse(buildSchedSource(tc.header, 2, tc.maxLiteral)); err != nil {
				t.Fatalf("at max literal (%d): %v", tc.maxLiteral, err)
			}
			if _, err := Parse(buildSchedSource(tc.header, 2, tc.maxLiteral+1)); err == nil {
				t.Fatalf("accepted %d-byte literal", tc.maxLiteral+1)
			}

			// Stream byte boundary (2 symbols per ASCII byte).
			parts := tc.maxStream / tc.maxLiteral
			atStream := buildSchedSource(tc.header, parts, tc.maxLiteral)
			got, err := Parse(atStream)
			if err != nil || len(got["nodeSelectorDesc"]) != tc.maxStream {
				t.Fatalf("at max stream (%d bytes): len=%d err=%v", tc.maxStream, len(got["nodeSelectorDesc"]), err)
			}
			overStream := strings.Replace(atStream, "\nserve /nodeSelectorDesc", fmt.Sprintf("\nextra = a <end> \"z\" @p%d\nserve /nodeSelectorDesc", parts-1), 1)
			overStream = strings.Replace(overStream, fmt.Sprintf("p%d = a <end>", parts-1), fmt.Sprintf("p%d = a <part>", parts-1), 1)
			overStream = strings.Replace(overStream, fmt.Sprintf("serve /nodeSelectorDesc $p%d", parts-1), "serve /nodeSelectorDesc $extra", 1)
			if _, err := Parse(overStream); err == nil {
				t.Fatalf("accepted %d-byte stream (%d symbols)", tc.maxStream+1, (tc.maxStream+1)*2)
			}

			// Source byte boundary (comment padding).
			base := buildSchedSource(tc.header, 2, 1)
			pad := tc.maxSource - len(base) - 2 // "# " + spaces
			if _, err := Parse(base + "# " + strings.Repeat(" ", pad)); err != nil {
				t.Fatalf("at max source (%d bytes): %v", tc.maxSource, err)
			}
			if _, err := Parse(base + "# " + strings.Repeat(" ", pad+1)); err == nil {
				t.Fatalf("accepted %d-byte source", tc.maxSource+1)
			}
		})
	}
}
