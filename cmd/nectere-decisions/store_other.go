//go:build !darwin && !linux

package main

import (
	"errors"

	"github.com/WillBeebe/nexum/v3/decision"
)

var errUnsupported = errors.New("replica mode requires macOS or Linux")

func lock(string) (func(), error)        { return nil, errUnsupported }
func save(string, []decision.Node) error { return errUnsupported }
