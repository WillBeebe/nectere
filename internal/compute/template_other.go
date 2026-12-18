//go:build !linux

package compute

import "errors"

func openScopedEntry(int, string, int) (int, error) {
	return -1, errors.New("scoped template copies require Linux openat2")
}
