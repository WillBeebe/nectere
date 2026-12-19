package memoria

import "errors"

// Matched checks that two different action rooms have the same contributor
// registry and the same amount of evidence for every context. Publishers must
// derive IDs from matched trials and keep their meaning consistent across arms.
// Counts alone cannot establish that the trials actually match.
func (r *Reader) Matched(other *Reader) error {
	if r == nil || other == nil || r.bank.Writers == 0 || r.bank.Group == other.bank.Group ||
		r.bank.Registry != other.bank.Registry || r.bank.Writers != other.bank.Writers {
		return errors.New("memoria: expected distinct rooms from the same contributors")
	}
	for i := 0; i < 27; i += 3 {
		a, b := r.bank.Counts[i:], other.bank.Counts[i:]
		if a[0]+a[1]+a[2] != b[0]+b[1]+b[2] {
			return errors.New("memoria: unequal evidence by context")
		}
	}
	return nil
}
