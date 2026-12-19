package reconsider

import "github.com/WillBeebe/nectere/cogitamus/reconsider/internal/policy"

// Consult asks whether a third independent reading is warranted. Agreement
// includes two abstentions. Authorization must come from the caller.
func Consult(allowed, agreed bool) (bool, error) {
	return policy.Consult(allowed, agreed)
}
