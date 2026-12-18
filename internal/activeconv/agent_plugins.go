package activeconv

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// DiscoverAgentPluginsRuntime only accepts the runtime for this plugin's
// data directory. Other installed hosts may have live runtimes as well.
func DiscoverAgentPluginsRuntime() (*RuntimeInfo, string, error) {
	dir := strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR"))
	if dir == "" {
		dir = strings.TrimSpace(os.Getenv("PLUGIN_DATA"))
	}
	if dir == "" {
		return nil, "", fmt.Errorf("agent plugins data directory is unavailable")
	}
	path := filepath.Join(dir, "runtime.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, path, err
	}
	var rt RuntimeInfo
	if err := json.Unmarshal(raw, &rt); err != nil {
		return nil, path, err
	}
	if rt.Port <= 0 || rt.Host != "agent-plugins" {
		return nil, path, fmt.Errorf("invalid agent plugins runtime")
	}
	return &rt, path, nil
}
