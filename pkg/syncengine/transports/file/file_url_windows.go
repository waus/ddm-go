package file

import (
	"path/filepath"
	"strings"
)

func fileURLPathToOSPath(path string) string {
	if len(path) >= 3 && path[0] == '/' && path[2] == ':' {
		path = path[1:]
	}
	return filepath.FromSlash(path)
}

func fileURLPathFromOSPath(path string) string {
	path = filepath.ToSlash(path)
	if filepath.VolumeName(path) == "" || strings.HasPrefix(path, "/") {
		return path
	}
	return "/" + path
}
