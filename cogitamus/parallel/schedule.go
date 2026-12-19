// Package parallel coordinates query decisions and bounded graph reads.
// No policies grant permissions or perform writes.
package parallel

// Sample summarizes calibration data obtained on the same questions for
// every width. Rounds include attempts that never find an answer.
type Sample struct {
	Width    int `json:"width"`
	Solvable int `json:"solvable"`
	Verified int `json:"verified"`
	Reads    int `json:"reads"`
	Rounds   int `json:"rounds"`
}

// Calibrate chooses the fewest rounds within one percentage point of the
// best verification rate. Break ties by reads, then width. The caller must
// calibrate on a disjoint stream representative of the intended workload.
func Calibrate(samples []Sample) int {
	if len(samples) == 0 || samples[0].Solvable <= 0 {
		return 0
	}
	n := samples[0].Solvable
	best := 0
	for _, s := range samples {
		if s.Width < 1 || s.Width > 24 || s.Solvable != n || s.Verified < 0 || s.Verified > n || s.Rounds < s.Verified || s.Reads < s.Rounds {
			return 0
		}
		best = max(best, s.Verified)
	}
	var choice Sample
	for _, s := range samples {
		if best-s.Verified > n/100 {
			continue
		}
		if choice.Width == 0 || s.Rounds < choice.Rounds || s.Rounds == choice.Rounds && (s.Reads < choice.Reads || s.Reads == choice.Reads && s.Width < choice.Width) {
			choice = s
		}
	}
	return choice.Width
}
