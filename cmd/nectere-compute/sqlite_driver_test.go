package main

// Register pure-Go modernc.org/sqlite for cmd/nectere-compute tests only;
// the production nectere-compute binary talks only to the local compute socket
// and does not open SQLite directly, while daemon registration lives in
// cmd/dag-runner/sqlite_driver.go.
import _ "modernc.org/sqlite"
