//go:build google3

// Package link disables in-process Comlink in builds without the handset.
package link

import (
	"context"
	"errors"
)

const Available = false

var errUnavailable = errors.New("in-process Comlink handset is unavailable in google3 builds")

// Mesh fails closed. Never replace encrypted delivery with a plaintext copy.
type Mesh struct{}

func New() (*Mesh, error)                   { return nil, errUnavailable }
func NewWithCount(int) (*Mesh, error)       { return nil, errUnavailable }
func NewPair(string) (*Mesh, string, error) { return nil, "", errUnavailable }
func (*Mesh) Close() error                  { return nil }
func (*Mesh) Send(context.Context, int, int, []byte) ([]byte, error) {
	return nil, errUnavailable
}
