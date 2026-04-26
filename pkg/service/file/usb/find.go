package usb

import (
	"context"
	"os"
	"path/filepath"
)

func findRegularFiles(ctx context.Context, candidates []string) []string {
	var files []string

	for _, candidate := range candidates {
		if ctx.Err() != nil {
			return files
		}

		info, err := os.Lstat(candidate)
		if err != nil {
			continue
		}
		if info.Mode().IsRegular() {
			files = append(files, pathToFileURL(candidate))
		}
	}

	return files
}

func findSyncFilesInChildDirs(ctx context.Context, roots []string) []string {
	var candidates []string

	for _, root := range roots {
		if ctx.Err() != nil {
			return findRegularFiles(ctx, candidates)
		}

		entries, err := os.ReadDir(root)
		if err != nil {
			continue
		}

		for _, entry := range entries {
			if ctx.Err() != nil {
				return findRegularFiles(ctx, candidates)
			}
			if !entry.IsDir() {
				continue
			}

			candidates = append(candidates, filepath.Join(root, entry.Name(), syncDatabaseFileName))
		}
	}

	return findRegularFiles(ctx, candidates)
}
