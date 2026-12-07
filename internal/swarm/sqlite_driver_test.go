package swarm

// Register pure-Go modernc.org/sqlite EXCLUSIVELY in test files here (and in
// cmd/dag-runner/sqlite_driver.go in t8) so cmd/nectere-hook, cmd/nectere-mcp,
// and cmd/dag-ctl stay at 0 B of SQLite.
import _ "modernc.org/sqlite"
