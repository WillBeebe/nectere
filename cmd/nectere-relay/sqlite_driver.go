package main

import (
	// Register the pure-Go SQLite driver strictly inside the CLI entrypoint.
	_ "modernc.org/sqlite"
)
