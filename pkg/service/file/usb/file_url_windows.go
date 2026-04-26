package usb

import "path/filepath"

func fileURLPath(path string) string {
	if filepath.VolumeName(path) == "" {
		return filepath.ToSlash(path)
	}
	return "/" + filepath.ToSlash(path)
}
