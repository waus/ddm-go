package syncengine

import (
	"fmt"
	"time"
)

func toUnixSeconds(value time.Time) (uint32, error) {
	unix := value.UTC().Unix()
	if unix < 0 || unix > int64(^uint32(0)) {
		return 0, fmt.Errorf("time %s is outside uint32 unix seconds range", value.UTC().Format(time.RFC3339Nano))
	}
	return uint32(unix), nil
}

func nowUnixSeconds() (uint32, error) {
	return toUnixSeconds(time.Now().UTC())
}
