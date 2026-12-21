package exchange

// Register pure-Go modernc.org/sqlite for internal/exchange tests only;
// production registration stays exclusively in daemon binaries (such as
// cmd/dag-runner/sqlite_driver.go) so lightweight CLI/MCP binaries stay free
// of modernc.org/sqlite.
import _ "modernc.org/sqlite"
