package lifecycle

// AccordOperationLease pins the aggregate projection while the separate Accord
// protocol owner serializes an operation. The enclosing swarm lock guards it.
type AccordOperationLease struct{ token uint64 }

func (a *Aggregate) ReserveAccordOperation() *AccordOperationLease {
	a.nextAccordOperation++
	lease := &AccordOperationLease{token: a.nextAccordOperation}
	if a.accordOperations == nil {
		a.accordOperations = make(map[*AccordOperationLease]struct{})
	}
	a.accordOperations[lease] = struct{}{}
	return lease
}
func (a *Aggregate) ReleaseAccordOperation(lease *AccordOperationLease) {
	delete(a.accordOperations, lease)
}
func (a *Aggregate) AccordOperationCount() int { return len(a.accordOperations) }
