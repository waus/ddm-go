//go:build !windows

package file

func fileURLPathToOSPath(path string) string {
	return path
}

func fileURLPathFromOSPath(path string) string {
	return path
}
