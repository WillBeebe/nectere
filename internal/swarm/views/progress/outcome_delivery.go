package progress

import (
	"fmt"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// Declarations preserve planning order. Observations are newest attempt
// first. A newer attempt with changed input must not fall back to an older
// successful attempt, even if the older one matched the requested payload.
func (o *Outcome) projectDeliveries(targets []model.DeliveryTarget, recent []OutcomeDelivery) {
	if len(targets) == 0 {
		o.Deliveries = append(o.Deliveries, recent[:min(len(recent), maxOutcomeRows)]...)
		return
	}
	required, observed := 0, 0
	for _, plan := range targets[:min(len(targets), maxOutcomeRows)] {
		row := OutcomeDelivery{State: "unknown"}
		for _, attempt := range recent {
			if attempt.Namespace != plan.Namespace || attempt.TargetRef != plan.TargetSHA256 || !model.IsHex64(plan.TargetSHA256) {
				continue
			}
			if plan.ExpectedInputSHA256 != "" && plan.ExpectedInputSHA256 != attempt.InputRef {
				// Never attach the other payload's receipt, timestamp or attempt.
				if attempt.InputRef != "" {
					row.State = "stale"
				}
				break
			}
			row = attempt
			if row.State == "observed" && !model.IsHex64(row.Ref) {
				row.State, row.Ref = "unknown", ""
			}
			break
		}
		row.Target = fmt.Sprintf("%s · %.10s", plan.Namespace, plan.TargetSHA256)
		row.Namespace, row.TargetRef = plan.Namespace, plan.TargetSHA256
		row.Required = &plan.Required
		row.ExpectedInputRef = plan.ExpectedInputSHA256
		o.Deliveries = append(o.Deliveries, row)
		if plan.Required {
			required++
			if row.State == "observed" {
				observed++
			}
		}
	}
	switch {
	case required == 0:
		o.Delivery = "optional"
	case observed == required && len(targets) <= maxOutcomeRows:
		o.Delivery = "observed"
	case observed > 0:
		o.Delivery = "partial"
	default:
		o.Delivery = "unknown"
	}
}
