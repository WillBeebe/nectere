//go:build !darwin && !linux

package obligations

import "errors"

func lock(string) (func(), error) {
	return nil, errors.New("obligation frontier locking unavailable on this platform")
}
