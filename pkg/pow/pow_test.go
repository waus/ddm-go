package pow

import (
	"math"
	"testing"
	"time"
)

const (
	testDefaultBaseTarget   uint64 = 1000
	testDefaultScaleDivisor uint64 = 7_373
)

func TestCalculateRawScoreClampsTTLToOneHour(t *testing.T) {
	t.Parallel()

	got := CalculateRawScore(2, 10*time.Minute, 100)
	want := uint64(2 * 3600 * (100 + 1024))
	if got != want {
		t.Fatalf("expected %d, got %d", want, got)
	}
}

func TestCalculateRawScorePenalizesFragmentation(t *testing.T) {
	t.Parallel()

	base := uint64(3)
	ttl := 2 * time.Hour

	merged := CalculateRawScore(base, ttl, 200)
	split := CalculateRawScore(base, ttl, 100) + CalculateRawScore(base, ttl, 100)
	if split <= merged {
		t.Fatalf("expected split cost to be higher than merged cost, got split=%d merged=%d", split, merged)
	}
}

func TestCalculateRawScoreMonotonicity(t *testing.T) {
	t.Parallel()

	base := uint64(5)
	length := 512

	oneHour := CalculateRawScore(base, time.Hour, length)
	twoHours := CalculateRawScore(base, 2*time.Hour, length)
	if twoHours <= oneHour {
		t.Fatalf("expected longer ttl to increase difficulty, got oneHour=%d twoHours=%d", oneHour, twoHours)
	}

	shorter := CalculateRawScore(base, 2*time.Hour, length)
	longer := CalculateRawScore(base, 2*time.Hour, length+1)
	if longer <= shorter {
		t.Fatalf("expected larger payload to increase difficulty, got shorter=%d longer=%d", shorter, longer)
	}
}

func TestCalculateRawScoreClampsOnOverflow(t *testing.T) {
	t.Parallel()

	got := CalculateRawScore(math.MaxUint64, time.Hour, 1)
	if got != uint64(math.MaxInt64) {
		t.Fatalf("expected clamp to %d, got %d", uint64(math.MaxInt64), got)
	}
}

func TestScaleDifficultyKeepsMinimumOne(t *testing.T) {
	t.Parallel()

	got := ScaleDifficulty(10, 1000)
	if got != 1 {
		t.Fatalf("expected minimum scaled difficulty 1, got %d", got)
	}
}

func TestScaleDifficultyKeepsMinimumOneForZeroRawScore(t *testing.T) {
	t.Parallel()

	for _, divisor := range []uint64{0, 1, 1000} {
		got := ScaleDifficulty(0, divisor)
		if got != 1 {
			t.Fatalf("ScaleDifficulty(0, %d) = %d, want 1", divisor, got)
		}
	}
}

func TestCalculateDifficultyAppliesScaleDivisor(t *testing.T) {
	t.Parallel()

	raw := CalculateRawScore(1000, time.Hour, 37_888-1024)
	if raw != 136_396_800_000 {
		t.Fatalf("unexpected raw score %d", raw)
	}
	got := CalculateDifficulty(1000, testDefaultScaleDivisor, time.Hour, 37_888-1024)
	if got != raw/testDefaultScaleDivisor {
		t.Fatalf("expected scaled difficulty %d, got %d", raw/testDefaultScaleDivisor, got)
	}
}

func TestCalculateDifficultyTargetsAboutOneMillionForOneHourAndOneKiB(t *testing.T) {
	t.Parallel()

	got := CalculateDifficulty(testDefaultBaseTarget, testDefaultScaleDivisor, time.Hour, 1024)
	if got < 900_000 || got > 1_100_000 {
		t.Fatalf("difficulty = %d, want around 1_000_000", got)
	}
}
