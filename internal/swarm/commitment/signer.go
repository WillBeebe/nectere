// Package commitment owns Nexum I/O and scoped signing. Requests are values;
// adapters have no access to the Manager or mutable swarm aggregate.
package commitment

// Signer is bound by the facade to one identity for one operation. A request
// cannot select another key or extract private key material.
type Signer interface {
	SignDomain(domain string, payload any) ([]byte, error)
}
