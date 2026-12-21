// Package fari exposes Nectere's pinned Fari runtime. Public Go projects
// can use github.com/WillBeebe/fari/wire/stream directly.
package fari

import (
	"github.com/WillBeebe/nectere/v2/internal/faricore/stream"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	Protocol          = stream.Protocol
	ProtocolV0        = stream.ProtocolV0
	ProtocolV1        = stream.ProtocolV1
	Prefix            = stream.Prefix
	PrefixV0          = stream.PrefixV0
	PrefixV1          = stream.PrefixV1
	MaxTokens         = stream.MaxTokens
	MaxTokensV1       = stream.MaxTokensV1
	MaxStreamTokens   = stream.MaxStreamTokens
	MaxStreamTokensV1 = stream.MaxStreamTokensV1
)

// Frame is one verified turn of a conversation.
type Frame = stream.Frame

// Stream adds Nectere's Bind method to the transport-independent replica.
type Stream struct{ *stream.Stream }

// New selects the original v0 profile.
func New(callID, bundle string, a, b nex.Public) (*Stream, error) {
	return NewWithProtocol(ProtocolV0, callID, bundle, a, b)
}

// NewV1 selects the Fari 2 profile.
func NewV1(callID, bundle string, a, b nex.Public) (*Stream, error) {
	return NewWithProtocol(ProtocolV1, callID, bundle, a, b)
}

// NewWithProtocol pins the call, vocabulary digest and ordered authors.
func NewWithProtocol(protocol, callID, bundle string, a, b nex.Public) (*Stream, error) {
	s, err := stream.NewWithProtocol(protocol, callID, bundle, a, b)
	if err != nil {
		return nil, err
	}
	return &Stream{s}, nil
}
