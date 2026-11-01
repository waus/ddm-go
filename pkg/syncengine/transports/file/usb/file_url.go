package usb

import (
	"net/url"
	"path/filepath"
)

func pathToFileURL(path string) string {
	cleanPath := filepath.Clean(path)
	return (&url.URL{Scheme: "file", Path: fileURLPath(cleanPath)}).String()
}
