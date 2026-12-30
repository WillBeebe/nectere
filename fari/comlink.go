//go:build !google3

package fari

import (
	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/nectere/v2/internal/faricore/comlink"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Endpoint binds a stream to an accepted Comlink call.
type Endpoint = comlink.Endpoint

// Bind pins the separate handset and decision keys for the other party.
func (s *Stream) Bind(phone *endpoint.Phone, peerPhone, peerAuthor nex.Public) (*Endpoint, error) {
	return comlink.Bind(s.Stream, phone, peerPhone, peerAuthor)
}
