//go:build ignore

// Run from the original Cogitamus checkout at 27a62ed. This reference
// executable imports the historical study alone, without the new policy.
package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"os"

	"github.com/WillBeebe/cogitamus/lab/forgetting"
)

func read(file, digest string, dst any) {
	b, err := os.ReadFile(file)
	if err != nil {
		panic(err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(b)) != digest {
		panic("unrecognized source " + file)
	}
	if err = json.Unmarshal(b, dst); err != nil {
		panic(err)
	}
}

func main() {
	var study struct {
		Models struct{ Learned forgetting.Dynamics }
	}
	var trace struct {
		Sessions map[string]struct {
			Decisions []struct {
				Picks       [2]int
				Disagree    [2]bool
				Probability [8]int
			}
		}
	}
	read("lab/talk/forgetting-dynamics.json", "3efbdcd536ca6a02351509d7a71bbd01c8241f1f3dd8d9abad187e81f5fa8867", &study)
	read("lab/talk/forgetting-evidence/trace.json", "dde51d783695f6b59c9743861c2273f7262624418215be59406ab3cd65aaddaa", &trace)
	var out struct {
		Learned, Adaptive, Four string
		Tapes                   [8]string
	}
	hash := sha256.New()
	// Prefix length, then increasing mask with the oldest bit at LSB.
	for n := 0; n <= 16; n++ {
		tape := make([]bool, n)
		for mask := 0; mask < 1<<n; mask++ {
			for i := range tape {
				tape[i] = mask&(1<<i) != 0
			}
			p := int(math.Floor(study.Models.Learned.Forecast(tape)*1e6 + 0.5))
			hash.Write(binary.LittleEndian.AppendUint32(nil, uint32(p)))
		}
	}
	out.Learned = fmt.Sprintf("%x", hash.Sum(nil))
	for _, mode := range []string{"adaptive", "four"} {
		hash.Reset()
		var tapes [8]string
		rows := trace.Sessions[mode].Decisions
		if len(rows) != 64 {
			panic("missing decisions")
		}
		for i, row := range rows {
			for _, p := range row.Probability {
				hash.Write(binary.LittleEndian.AppendUint32(nil, uint32(p)))
			}
			for k, j := range row.Picks {
				if j != (2*i+k)%8 {
					panic("purchase order")
				}
				if row.Disagree[k] {
					tapes[j] += "1"
				} else {
					tapes[j] += "0"
				}
			}
		}
		if mode == "adaptive" {
			out.Adaptive = fmt.Sprintf("%x", hash.Sum(nil))
			out.Tapes = tapes
		} else {
			if tapes != out.Tapes {
				panic("different purchases")
			}
			out.Four = fmt.Sprintf("%x", hash.Sum(nil))
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		panic(err)
	}
}
