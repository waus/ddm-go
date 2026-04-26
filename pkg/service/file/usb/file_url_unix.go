//go:build !windows

package usb

func fileURLPath(path string) string {
	return path
}
