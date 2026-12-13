package execagents

// Register pure-Go modernc.org/sqlite EXCLUSIVELY in test files here (and in
// cmd/nectere-exec/sqlite_driver.go and cmd/dag-runner/sqlite_driver.go) so
// library package internal/execagents stays free of modernc.org/sqlite.
import _ "modernc.org/sqlite"
