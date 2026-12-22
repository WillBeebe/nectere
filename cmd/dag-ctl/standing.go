package main

import (
	"errors"
	"net/url"

	"github.com/WillBeebe/nectere/v2/fides"
	"github.com/WillBeebe/nectere/v2/internal/fidesjson"
)

// acceptSwarmBinding only sends public proposal data to the local Nectere
// operator. The offline CLI verifies the returned worker signature.
func acceptSwarmBinding(swarmID, member, principalID string, proposal fides.IdentityBinding) (fides.IdentityBinding, error) {
	if swarmID == "" || swarmID == "." || swarmID == ".." || url.PathEscape(swarmID) != swarmID {
		return fides.IdentityBinding{}, errors.New("invalid swarm ID")
	}
	data, err := apiRequest("POST", "/api/swarms/"+swarmID+"/fides/bind", map[string]any{
		"member": member, "principal_id": principalID, "proposal": proposal,
	})
	if err != nil {
		return fides.IdentityBinding{}, err
	}
	var b fides.IdentityBinding
	if err := fidesjson.Decode(data, &b); err != nil {
		return fides.IdentityBinding{}, errors.New("invalid binding response")
	}
	return b, nil
}
