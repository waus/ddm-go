package db

import (
	"errors"
	"fmt"
	"os"
)

func ensurePrivateDBFiles(dbPath string) error {
	for _, path := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		if err := chmodIfExists(path, 0o600); err != nil {
			return err
		}
	}
	return nil
}

func chmodIfExists(path string, mode os.FileMode) error {
	if err := os.Chmod(path, mode); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("set permissions on %s: %w", path, err)
	}
	return nil
}
