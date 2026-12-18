//go:build ignore

package main

import (
	_ "embed"
	"encoding/json"
)

//go:embed pointer.json
var trained []byte

var reader struct {
	Weights [17]int `json:"weights"`
}

func init() {
	if err := json.Unmarshal(trained, &reader); err != nil {
		panic(err)
	}
	// Signed bit products depend only on the XOR. Check every combination
	// before admitting a conversation, including unseen multi-bit changes.
	for i := 0; i < 65536; i++ {
		if (match(0, uint16(i)) > 0) != (i == 0) {
			panic("invalid memory reader")
		}
	}
}

func match(query, key uint16) int {
	score := reader.Weights[16]
	for j, weight := range reader.Weights[:16] {
		a := int((query>>j)&1)*2 - 1
		b := int((key>>j)&1)*2 - 1
		score += a * b * weight
	}
	return score
}

// nextPlace retrieves one value or abstains. The caller controls traversal.
func nextPlace(edges map[uint16]uint16, item uint16) (uint16, bool) {
	for key, place := range edges {
		if match(item, key) > 0 {
			if key != item {
				panic("unverified memory address")
			}
			return place, true
		}
	}
	return 0, false
}
