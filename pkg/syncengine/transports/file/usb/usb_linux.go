package usb

import "context"

func FindExternalStorageFiles(ctx context.Context) []string {
	return findSyncFilesInGrandchildDirs(ctx, []string{"/media", "/run/media"})
}
