package pow

import (
	"time"
)

func CalculateRawScore(base uint64, ttl time.Duration, payloadBytes int) uint64 {
	ttlSeconds := uint64(0)
	if ttl > 0 {
		ttlSeconds = uint64(ttl / time.Second)
	}
	if ttlSeconds < minTTLSeconds {
		ttlSeconds = minTTLSeconds
	}
	if payloadBytes < 0 {
		payloadBytes = 0
	}

	effectiveLength := uint64(payloadBytes) + perObjectOverheadByte
	difficulty := mulClamp(base, ttlSeconds, maxDifficulty)
	return mulClamp(difficulty, effectiveLength, maxDifficulty)
}

func ScaleDifficulty(rawScore uint64, divisor uint64) uint64 {
	if rawScore == 0 {
		return 0
	}
	if divisor <= 1 {
		return rawScore
	}
	scaled := rawScore / divisor
	if scaled == 0 {
		return 1
	}
	return scaled
}

func CalculateDifficulty(base uint64, scaleDivisor uint64, ttl time.Duration, payloadBytes int) uint64 {
	return ScaleDifficulty(CalculateRawScore(base, ttl, payloadBytes), scaleDivisor)
}

func mulClamp(x uint64, y uint64, max uint64) uint64 {
	if x == 0 || y == 0 {
		return 0
	}
	if x > max/y {
		return max
	}
	return x * y
}
