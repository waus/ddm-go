package usb

import (
	"context"
	"path/filepath"

	"golang.org/x/sys/windows"
)

func FindExternalStorageFiles(ctx context.Context) []string {
	return findRegularFiles(ctx, windowsDriveSyncFiles())
}

func windowsDriveSyncFiles() []string {
	files := make([]string, 0, 26)
	for drive := 'A'; drive <= 'Z'; drive++ {
		root := string(drive) + ":\\"
		rootPath, err := windows.UTF16PtrFromString(root)
		if err != nil {
			continue
		}
		if windows.GetDriveType(rootPath) != windows.DRIVE_REMOVABLE {
			continue
		}
		files = append(files, filepath.Join(root, syncDatabaseFileName))
	}
	return files
}
