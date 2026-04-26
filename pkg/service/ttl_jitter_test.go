package service

import (
	"errors"
	"testing"
	"time"
)

func TestAddRandomTTLJitterWithUpperBound(t *testing.T) {
	t.Parallel()

	base := 100 * time.Second
	got := addRandomTTLJitterWith(base, func(max time.Duration) (time.Duration, error) {
		if max != 10*time.Second {
			t.Fatalf("unexpected max jitter: %s", max)
		}
		return max, nil
	})
	want := 110 * time.Second
	if got != want {
		t.Fatalf("expected %s, got %s", want, got)
	}
}

func TestAddRandomExpiresJitterUsesFivePercentUpperBound(t *testing.T) {
	t.Parallel()

	base := 200 * time.Second
	got := addRandomDurationJitterWith(base, expiresJitterDivisor, func(max time.Duration) (time.Duration, error) {
		if max != 10*time.Second {
			t.Fatalf("unexpected max jitter: %s", max)
		}
		return max, nil
	})
	want := 210 * time.Second
	if got != want {
		t.Fatalf("expected %s, got %s", want, got)
	}
}

func TestAddRandomTTLJitterWithDrawError(t *testing.T) {
	t.Parallel()

	base := 48 * time.Hour
	got := addRandomTTLJitterWith(base, func(max time.Duration) (time.Duration, error) {
		return 0, errors.New("entropy unavailable")
	})
	if got != base {
		t.Fatalf("expected unchanged ttl %s, got %s", base, got)
	}
}

func TestAddRandomTTLJitterWithBoundsDrawValue(t *testing.T) {
	t.Parallel()

	base := 50 * time.Second
	got := addRandomTTLJitterWith(base, func(max time.Duration) (time.Duration, error) {
		return max + time.Second, nil
	})
	want := 55 * time.Second
	if got != want {
		t.Fatalf("expected %s, got %s", want, got)
	}
}

func TestAddRandomTTLJitterWithNonPositiveTTL(t *testing.T) {
	t.Parallel()

	if got := addRandomTTLJitterWith(0, func(max time.Duration) (time.Duration, error) {
		t.Fatalf("draw should not be called for zero ttl")
		return 0, nil
	}); got != 0 {
		t.Fatalf("expected 0, got %s", got)
	}
}

func TestAddRandomTTLJitterWithClampsOverflow(t *testing.T) {
	t.Parallel()

	base := maxTimeDuration - time.Second
	got := addRandomTTLJitterWith(base, func(max time.Duration) (time.Duration, error) {
		return 5 * time.Second, nil
	})
	if got != maxTimeDuration {
		t.Fatalf("expected %s, got %s", maxTimeDuration, got)
	}
}

func TestDeriveJitteredTTLsWithClampsExpiresToPowTTL(t *testing.T) {
	t.Parallel()

	powTTL, expiresTTL := deriveJitteredTTLsWith(
		100*time.Second,
		func(max time.Duration) (time.Duration, error) {
			if max != 10*time.Second {
				t.Fatalf("unexpected ttl max jitter: %s", max)
			}
			return 0, nil
		},
		func(max time.Duration) (time.Duration, error) {
			if max != 5*time.Second {
				t.Fatalf("unexpected expires max jitter: %s", max)
			}
			return max, nil
		},
	)
	if powTTL != 100*time.Second {
		t.Fatalf("pow ttl = %s, want %s", powTTL, 100*time.Second)
	}
	if expiresTTL != powTTL {
		t.Fatalf("expires ttl = %s, want clamp to pow ttl %s", expiresTTL, powTTL)
	}
}

func TestDeriveJitteredTTLsWithKeepsExpiresWhenWithinBound(t *testing.T) {
	t.Parallel()

	powTTL, expiresTTL := deriveJitteredTTLsWith(
		100*time.Second,
		func(max time.Duration) (time.Duration, error) {
			if max != 10*time.Second {
				t.Fatalf("unexpected ttl max jitter: %s", max)
			}
			return max, nil
		},
		func(max time.Duration) (time.Duration, error) {
			if max != 5*time.Second {
				t.Fatalf("unexpected expires max jitter: %s", max)
			}
			return max / 2, nil
		},
	)
	if powTTL != 110*time.Second {
		t.Fatalf("pow ttl = %s, want %s", powTTL, 110*time.Second)
	}
	if expiresTTL != 102500*time.Millisecond {
		t.Fatalf("expires ttl = %s, want %s", expiresTTL, 102500*time.Millisecond)
	}
}

func TestDeriveAckJitteredTTLWithAddsJitterOnStoredMessageTiming(t *testing.T) {
	t.Parallel()

	createdAt := time.Date(2026, time.April, 19, 10, 0, 0, 0, time.UTC)
	ttlSeconds, expiresAt := deriveAckJitteredTTLWith(
		createdAt,
		100,
		createdAt.Add(80*time.Second),
		func(max time.Duration) (time.Duration, error) {
			if max != 10*time.Second {
				t.Fatalf("unexpected ttl max jitter: %s", max)
			}
			return max, nil
		},
		func(max time.Duration) (time.Duration, error) {
			if max != 4*time.Second {
				t.Fatalf("unexpected expires max jitter: %s", max)
			}
			return max, nil
		},
	)
	if ttlSeconds != 110 {
		t.Fatalf("ttl seconds = %d, want %d", ttlSeconds, 110)
	}
	if want := createdAt.Add(84 * time.Second); !expiresAt.Equal(want) {
		t.Fatalf("expires at = %s, want %s", expiresAt, want)
	}
}

func TestDeriveAckJitteredTTLWithClampsExpiresToAckTTL(t *testing.T) {
	t.Parallel()

	createdAt := time.Date(2026, time.April, 19, 10, 0, 0, 0, time.UTC)
	ttlSeconds, expiresAt := deriveAckJitteredTTLWith(
		createdAt,
		100,
		createdAt.Add(100*time.Second),
		func(max time.Duration) (time.Duration, error) {
			return 0, nil
		},
		func(max time.Duration) (time.Duration, error) {
			return max, nil
		},
	)
	if ttlSeconds != 100 {
		t.Fatalf("ttl seconds = %d, want %d", ttlSeconds, 100)
	}
	if want := createdAt.Add(100 * time.Second); !expiresAt.Equal(want) {
		t.Fatalf("expires at = %s, want %s", expiresAt, want)
	}
}
