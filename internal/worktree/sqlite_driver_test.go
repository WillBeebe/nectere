package worktree

// Register pure-Go modernc.org/sqlite EXCLUSIVELY in test files here (and in
// cmd/dag-runner/sqlite_driver.go) so cmd/nectere-mcp stays at 0 B of SQLite.
import _ "modernc.org/sqlite"
