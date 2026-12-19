package experience

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

const RepairWave = 10

// RepairGrades isolates the selected risk band. Only earlier complete
// waves contribute in registration order. Each baseline contributes one
// resolved first attempt, never its resubmissions or the assisted grade.
func (s *Store) RepairGrades(root, lane string) ([]bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lane != "guarded" && lane != "ordinary" {
		return nil, errors.New("unknown repair lane")
	}
	var seed map[string][]bool
	b, err := os.ReadFile(filepath.Join(s.dir, "repair-seed.json"))
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if err == nil {
		if err = json.Unmarshal(b, &seed); err != nil {
			return nil, err
		}
		if len(seed) != 2 || seed["guarded"] == nil || seed["ordinary"] == nil {
			return nil, errors.New("invalid seed")
		}
	}
	grades := seed[lane]
	rows, err := s.trialRows()
	if err != nil {
		return nil, err
	}
	key := digest([]byte(root))
	for i, r := range rows {
		if r.Key != key {
			continue
		}
		for _, earlier := range rows[:i/RepairWave*RepairWave] {
			o, ok := earlier.Members[earlier.Key]
			if !ok {
				return nil, errors.New("earlier repair wave still open")
			}
			if earlier.Arm != ForecastArm || o.RepairLane != lane || o.Tasks != 1 || o.InfraRetries != 0 || o.MissingBoard != 0 {
				continue
			}
			if o.Reworks > 0 || o.FirstPass == 1 && o.Completed {
				grades = append(grades, o.Reworks > 0)
			}
		}
		return grades, nil
	}
	return nil, errors.New("repair root not enrolled")
}
