package schedtext

import (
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
		{"fari 1", "fari 2"}, {"<part>", "<which>"}, {"<part>", "<end>"},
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
}
