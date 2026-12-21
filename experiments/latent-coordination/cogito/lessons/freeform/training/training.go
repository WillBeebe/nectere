// Package training embeds only the development teachers. A daemon linked to
// this package cannot retrieve the benchmark or the evaluation room.
package training

import (
	"bytes"
	_ "embed"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/freeform"
)

//go:embed school.json
var school []byte

//go:embed corrections.json
var corrections []byte

func Examples(corrected bool) ([]freeform.Lesson, error) {
	rows, err := freeform.Decode(bytes.NewReader(school))
	if err != nil || !corrected {
		return rows, err
	}
	extra, err := freeform.Decode(bytes.NewReader(corrections))
	if err != nil {
		return nil, err
	}
	return append(rows, extra...), nil
}

func Full() (*freeform.Model, error) {
	rows, err := Examples(true)
	if err != nil {
		return nil, err
	}
	return freeform.Train(rows)
}
