package forgetting

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/forgetting/internal/rules"
)

type reference struct {
	Learned, Adaptive, Four string
	Tapes                   [8]string
}

func readReference(t *testing.T) reference {
	t.Helper()
	b, err := os.ReadFile("testdata/reference.json")
	if err != nil {
		t.Fatal(err)
	}
	var r reference
	if err = json.Unmarshal(b, &r); err != nil {
		t.Fatal(err)
	}
	return r
}

// Compare the pinned reference implementation with all 131,071 possible
// binary histories of lengths zero through sixteen, including the Fari gate.
func TestHistoricalFilter(t *testing.T) {
	r := readReference(t)
	h := sha256.New()
	for n := 0; n <= Window; n++ {
		tape := make([]bool, n)
		for mask := 0; mask < 1<<n; mask++ {
			for i := range tape {
				tape[i] = mask&(1<<i) != 0
			}
			f := Predict(tape)
			if f.Checks != n || f.Check != (f.RiskPPM > 500000) || f.RiskBPS != (f.RiskPPM+50)/100 {
				t.Fatalf("decision mismatch on %v: %+v", tape, f)
			}
			h.Write(binary.LittleEndian.AppendUint32(nil, uint32(f.RiskPPM)))
		}
	}
	if fmt.Sprintf("%x", h.Sum(nil)) != r.Learned {
		t.Fatal("frozen model forecasts drifted")
	}
}

// Forecast all eight sources, then reveal exactly two observed grades.
// This covers all 512 decisions from each earlier control on the same tape.
func TestHistoricalControls(t *testing.T) {
	r := readReference(t)
	a, b := sha256.New(), sha256.New()
	var prefix [8][]bool
	for round := range 64 {
		for j, tape := range prefix {
			p := millionths(adaptive(tape))
			recent := tape[max(0, len(tape)-4):]
			misses := 0
			for _, bit := range recent {
				if bit {
					misses++
				}
			}
			q := millionths(mean(misses, len(recent)))
			f := Predict(tape)
			if f.AdaptiveBPS != bps(p) || f.FourBPS != bps(q) {
				t.Fatal("control mismatch", round, j)
			}
			a.Write(binary.LittleEndian.AppendUint32(nil, uint32(p)))
			b.Write(binary.LittleEndian.AppendUint32(nil, uint32(q)))
		}
		for k := range 2 {
			j := (2*round + k) % 8
			if len(r.Tapes[j]) != Window {
				t.Fatal("invalid observations")
			}
			prefix[j] = append(prefix[j], r.Tapes[j][round/4] == '1')
		}
	}
	if fmt.Sprintf("%x", a.Sum(nil)) != r.Adaptive || fmt.Sprintf("%x", b.Sum(nil)) != r.Four {
		t.Fatal("control forecasts drifted")
	}
}

func TestBoundaries(t *testing.T) {
	b, err := os.ReadFile("policy.fari")
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(b)) != rules.SourceSHA256 {
		t.Fatal("regenerate rules")
	}
	for _, test := range []struct {
		seen bool
		p    uint64
		want bool
	}{
		{false, 750000, false}, {true, 500000, false}, {true, 500001, true}, {true, 1000000, true},
	} {
		if v, err := rules.Check(test.seen, test.p); err != nil || v != test.want {
			t.Fatal(test, v, err)
		}
	}
	if v, err := rules.Check(true, 1000001); err == nil || v {
		t.Fatal("out-of-range input")
	}
	var tape []bool
	if Predict(nil).Check || !Predict([]bool{true}).Check || Predict([]bool{false}).Check {
		t.Fatal("cold or first check")
	}
	for range 8 {
		tape = append(tape, false)
	}
	for range 8 {
		tape = append(tape, true)
	}
	orig := slices.Clone(tape)
	late := Predict(tape)
	if !late.Check || !slices.Equal(tape, orig) {
		t.Fatal("change ignored or tape modified")
	}
	if got := Predict(append([]bool{true, true, false}, tape...)); got != late {
		t.Fatal("old evidence changed result")
	}
	slices.Reverse(tape)
	if Predict(tape).Check {
		t.Fatal("ignored recovery")
	}
}
