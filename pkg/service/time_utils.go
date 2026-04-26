package service

import (
	"fmt"
	"math"
	"time"
)

func toUnixSeconds(value time.Time) (uint32, error) {
	seconds := value.UTC().Unix()
	if seconds < 0 || seconds > int64(math.MaxUint32) {
		return 0, fmt.Errorf("unix timestamp out of uint32 range: %d", seconds)
	}
	return uint32(seconds), nil
}

func nowUnixSeconds() (uint32, error) {
	return toUnixSeconds(time.Now().UTC())
}
