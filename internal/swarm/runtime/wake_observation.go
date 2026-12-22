package runtime

import "time"

type WakeObservationKind uint8

const (
	WakeDelivered WakeObservationKind = iota + 1
	WakeDeferred
	WakeRateLimited
)

type WakeObservation struct {
	Enrollment                                     time.Time
	Kind                                           WakeObservationKind
	SwarmID, MemberName, ConversationID, ModelEnum string
	Seq                                            uint64
	Reason                                         string
	DeliveryKey                                    string
}

func (t *wakeTarget) observation(kind WakeObservationKind, reason string) WakeObservation {
	return WakeObservation{Kind: kind, SwarmID: t.swarmID, MemberName: t.memberName, ConversationID: t.convID, ModelEnum: t.modelEnum, Seq: t.latestSeq, Reason: reason, DeliveryKey: t.deliveryKey}
}
