//go:build !google3

package farigateway

// Register pure-Go modernc.org/sqlite EXCLUSIVELY in tests here (never in
// production packages) so CLI binaries remain free of modernc.org/sqlite while
// swarm-backed farigateway tests have a registered SQL driver.
import _ "modernc.org/sqlite"
