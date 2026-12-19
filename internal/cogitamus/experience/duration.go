// Package experience classifies observed task outcomes for shared memory.
package experience

import (
	"errors"
	"time"
)

// Regenerate from this directory with faric on PATH:
// faric go -package experience -func ClassifySeconds -route /bucket time.fari > time_gen.go

// DurationClass returns the Fari duration bucket for a completed observation.
func DurationClass(elapsed time.Duration) (int, error) {
	if elapsed < 0 {
		return 0, errors.New("experience: negative duration")
	}
	label, err := ClassifySeconds(ClassifySecondsInput{Seconds: uint64(elapsed / time.Second)})
	if err != nil {
		return 0, err
	}
	if len(label) != 1 || label[0] < '0' || label[0] > '2' {
		return 0, errors.New("experience: invalid duration class")
	}
	return int(label[0] - '0'), nil
}
