package main

// Register pure-Go modernc.org/sqlite EXCLUSIVELY in this production file (and in
// internal/swarm/sqlite_driver_test.go for tests) so cmd/nectere-hook,
// cmd/nectere-mcp, and cmd/dag-ctl remain at 0 B of SQLite.
import _ "modernc.org/sqlite"
