package swarm

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/identity"
	"github.com/WillBeebe/nexum/v3/nex"
)

type VaultSealedRationale = identity.VaultSealedRationale

type KeyVault = identity.KeyVault

func OpenKeyVault(path, swarmID string, key []byte) (*KeyVault, error) {
	return identity.OpenKeyVault(path, swarmID, key)
}

type VaultClaimInput = identity.VaultClaimInput

func cloneIdentity(id nex.Identity) nex.Identity { return identity.CloneIdentity(id) }
