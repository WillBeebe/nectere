package reconsider

import "github.com/WillBeebe/nectere/v2/cogitamus/reconsider/internal/policy"

// Consult asks whether a third independent reading is warranted. Agreement
// includes two abstentions. Authorization must come from the caller.
func Consult(allowed, agreed bool) (bool, error) {
	return policy.Consult(allowed, agreed)
}
