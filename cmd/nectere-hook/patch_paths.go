package main

import "path/filepath"

// The workspace hook records one edit. Include up to 19 more files for local
// cleanup advice, keeping the work per tool call bounded even for large patches.
func additionalPatchPaths(candidates []string, firstPath, cwd string) []string {
	const maxFiles = 20
	firstPath = filepath.Clean(firstPath)
	var paths []string
	for _, path := range candidates {
		if path == "" {
			continue
		}
		if !filepath.IsAbs(path) {
			if !filepath.IsAbs(cwd) {
				continue
			}
			path = filepath.Join(cwd, path)
		}
		path = filepath.Clean(path)
		if path != firstPath {
			paths = appendUniquePath(paths, path)
			if len(paths) == maxFiles-1 {
				break
			}
		}
	}
	return paths
}
