package service

import (
	"crypto/rand"
	"math/big"
	"time"
)

func deriveJitteredTTLs(base time.Duration) (time.Duration, time.Duration) {
	return deriveJitteredTTLsWith(base, randomDurationUpToInclusive, randomDurationUpToInclusive)
}

func deriveAckJitteredTTL(
	createdAt time.Time,
	baseTTLSeconds int64,
	baseExpiresAt time.Time,
) (int64, time.Time) {
	return deriveAckJitteredTTLWith(
		createdAt,
		baseTTLSeconds,
		baseExpiresAt,
		randomDurationUpToInclusive,
		randomDurationUpToInclusive,
	)
}

func deriveAckJitteredTTLWith(
	createdAt time.Time,
	baseTTLSeconds int64,
	baseExpiresAt time.Time,
	ttlDraw func(max time.Duration) (time.Duration, error),
	expiresDraw func(max time.Duration) (time.Duration, error),
) (int64, time.Time) {
	baseTTL := time.Duration(baseTTLSeconds) * time.Second
	if baseTTL <= 0 {
		baseTTL = time.Second
	}
	ttlJitter := randomDurationJitterWith(baseTTL, ttlJitterDivisor, ttlDraw)
	ackTTL := addDurationClamp(baseTTL, ttlJitter)
	if ackTTL <= 0 {
		ackTTL = time.Second
	}

	baseExpiresTTL := baseExpiresAt.Sub(createdAt)
	if baseExpiresTTL <= 0 {
		baseExpiresTTL = time.Second
	}
	maxExpiresJitter := ackTTL - baseExpiresTTL
	if maxExpiresJitter > ttlJitter {
		maxExpiresJitter = ttlJitter
	}
	ackExpiresTTL := addDurationClamp(baseExpiresTTL, randomDurationJitterUpTo(maxExpiresJitter, expiresDraw))
	ackTTLSeconds := int64(ackTTL / time.Second)
	if ackTTLSeconds <= 0 {
		ackTTLSeconds = 1
	}
	return ackTTLSeconds, createdAt.Add(ackExpiresTTL)
}

func deriveJitteredTTLsWith(
	base time.Duration,
	ttlDraw func(max time.Duration) (time.Duration, error),
	expiresDraw func(max time.Duration) (time.Duration, error),
) (time.Duration, time.Duration) {
	ttlJitter := randomDurationJitterWith(base, ttlJitterDivisor, ttlDraw)
	powTTL := addDurationClamp(base, ttlJitter)
	expiresTTL := addDurationClamp(base, randomDurationJitterUpTo(ttlJitter, expiresDraw))
	return powTTL, expiresTTL
}

func addRandomTTLJitterWith(
	base time.Duration,
	draw func(max time.Duration) (time.Duration, error),
) time.Duration {
	return addDurationClamp(base, randomDurationJitterWith(base, ttlJitterDivisor, draw))
}

func randomDurationJitterWith(
	base time.Duration,
	divisor time.Duration,
	draw func(max time.Duration) (time.Duration, error),
) time.Duration {
	if base <= 0 {
		return 0
	}
	if divisor <= 0 {
		return 0
	}
	maxJitter := base / divisor
	return randomDurationJitterUpTo(maxJitter, draw)
}

func randomDurationJitterUpTo(
	maxJitter time.Duration,
	draw func(max time.Duration) (time.Duration, error),
) time.Duration {
	if maxJitter <= 0 {
		return 0
	}
	jitter, err := draw(maxJitter)
	if err != nil {
		return 0
	}
	if jitter < 0 {
		jitter = 0
	}
	if jitter > maxJitter {
		jitter = maxJitter
	}
	return jitter
}

func addDurationClamp(base time.Duration, jitter time.Duration) time.Duration {
	if base <= 0 {
		return base
	}
	if base > maxTimeDuration-jitter {
		return maxTimeDuration
	}
	return base + jitter
}

func randomDurationUpToInclusive(max time.Duration) (time.Duration, error) {
	if max <= 0 {
		return 0, nil
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(max)+1))
	if err != nil {
		return 0, err
	}
	return time.Duration(n.Int64()), nil
}
