package relay

// Register pure-Go modernc.org/sqlite EXCLUSIVELY in this test file inside
// internal/relay so non-test packages can compile without linking SQLite unless
// explicitly imported by the relay binary.
import _ "modernc.org/sqlite"
