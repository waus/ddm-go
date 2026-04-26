package usb

import "context"

func FindExternalStorageFiles(ctx context.Context) []string {
	return findSyncFilesInChildDirs(ctx, []string{"/Volumes"})
}
