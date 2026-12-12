package swarm

// memberSigner binds a commitment adapter to one vault identity. The adapter
// cannot read private keys, select other members, or reach the live aggregate.
type memberSigner struct {
	vault  *KeyVault
	member string
}

func (s memberSigner) SignDomain(domain string, payload any) ([]byte, error) {
	return s.vault.SignDomain(s.member, domain, payload)
}
