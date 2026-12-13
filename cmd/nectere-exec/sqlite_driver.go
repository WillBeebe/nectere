package main

// Register pure-Go modernc.org/sqlite for nectere-exec/nectere-custody-gate
// while keeping library package internal/execagents free of modernc.org/sqlite
// so cmd/dag-ctl, cmd/nectere-hook, and cmd/nectere-mcp remain SQLite-free.
import _ "modernc.org/sqlite"
