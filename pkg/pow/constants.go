package pow

import "math"

const (
	minTTLSeconds         uint64 = 3600
	perObjectOverheadByte uint64 = 1024
	maxDifficulty                = uint64(math.MaxInt64)

	ProofComponentSize      = 128
	vdfSecurityParameterBit = 128
)
