package rework

import (
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
)

// The training command reads the previous campaign's anonymized data.
//
//go:embed weights.json
var weights []byte

var frozen = func() Model {
	var model Model
	if err := json.Unmarshal(weights, &model); err != nil {
		panic(err)
	}
	return model
}()

var version = fmt.Sprintf("%x", sha256.Sum256(weights))

func Version() string                    { return version }
func Predict(purpose string) (int, bool) { return frozen.Score(purpose) }
