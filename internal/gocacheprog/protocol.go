// Package gocacheprog implements a pure-stdlib Go 1.24+ GOCACHEPROG distributed
// build artifact cache with a local L1 disk cache and an optional shared HTTP L2
// cache server (bounded RAM LRU + NVMe disk backing store).
package gocacheprog

import (
	"encoding/hex"
	"strings"
	"time"
)

// Cmd matches Go's cmd/go/internal/cacheprog.Cmd wire values.
type Cmd string

const (
	CmdGet   Cmd = "get"
	CmdPut   Cmd = "put"
	CmdClose Cmd = "close"

	headerOutputID   = "X-Output-ID"
	headerOutputTime = "X-Output-Time"

	defaultMaxObjectBytes int64 = 256 << 20 // 256 MiB safety cap per object
)

// Request matches Go's GOCACHEPROG stdin JSON-lines wire schema.
type Request struct {
	ID       int64  `json:"ID"`
	Command  Cmd    `json:"Command"`
	ActionID []byte `json:"ActionID,omitempty"`
	OutputID []byte `json:"OutputID,omitempty"`
	BodySize int64  `json:"BodySize,omitempty"`
}

// Response matches Go's GOCACHEPROG stdout JSON-lines wire schema.
type Response struct {
	ID            int64      `json:"ID"`
	Err           string     `json:"Err,omitempty"`
	KnownCommands []Cmd      `json:"KnownCommands,omitempty"`
	Miss          bool       `json:"Miss,omitempty"`
	OutputID      []byte     `json:"OutputID,omitempty"`
	Size          int64      `json:"Size,omitempty"`
	Time          *time.Time `json:"Time,omitempty"`
	DiskPath      string     `json:"DiskPath,omitempty"`
}

// validHexID validates lowercase/uppercase hex cache IDs (16..128 hex chars, even length).
func validHexID(raw string) (string, bool) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if len(s) < 16 || len(s) > 128 || len(s)%2 != 0 {
		return "", false
	}
	if _, err := hex.DecodeString(s); err != nil {
		return "", false
	}
	return s, true
}
