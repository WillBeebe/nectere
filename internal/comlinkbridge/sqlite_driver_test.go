package comlinkbridge

// Register pure-Go modernc.org/sqlite for internal/comlinkbridge tests only;
// production registration stays exclusively in cmd/dag-runner/sqlite_driver.go.
import _ "modernc.org/sqlite"
