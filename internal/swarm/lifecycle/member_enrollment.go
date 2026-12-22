package lifecycle

import (
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// EnrollmentReservations fences a name until external member cleanup returns.
// All access takes place under the enclosing aggregate lock.
type EnrollmentReservations map[string]*EnrollmentLease

type EnrollmentLease struct {
	name, conversation, publicID string
	createdAt                    time.Time
}

func (a *Aggregate) ReserveEnrollment(name string, member *model.MemberRecord) (*EnrollmentLease, error) {
	if a.EnrollmentReserved(name) {
		return nil, fmt.Errorf("member @%s teardown already in progress", name)
	}
	if member == nil {
		return nil, fmt.Errorf("member @%s not found", name)
	}
	if a.enrollments == nil {
		a.enrollments = make(EnrollmentReservations)
	}
	lease := &EnrollmentLease{name: name, conversation: member.ConversationID, publicID: member.PublicID, createdAt: member.CreatedAt}
	a.enrollments[name] = lease
	return lease, nil
}

func (a *Aggregate) EnrollmentReserved(name string) bool { return a.enrollments[name] != nil }
func (a *Aggregate) EnrollmentReservations() int         { return len(a.enrollments) }

func (a *Aggregate) MatchesEnrollment(lease *EnrollmentLease, member *model.MemberRecord) bool {
	return lease != nil && a.enrollments[lease.name] == lease && member != nil &&
		member.ConversationID == lease.conversation && member.PublicID == lease.publicID && member.CreatedAt.Equal(lease.createdAt)
}

func (a *Aggregate) ReleaseEnrollment(lease *EnrollmentLease) {
	if lease != nil && a.enrollments[lease.name] == lease {
		delete(a.enrollments, lease.name)
	}
}
