package decisions

// Register pure-Go modernc.org/sqlite EXCLUSIVELY in test files here (and in
// cmd/dag-runner/sqlite_driver.go) so production packages stay free of modernc.org/sqlite.
import _ "modernc.org/sqlite"
