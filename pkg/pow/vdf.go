package pow

import (
	"errors"
	"fmt"
	"math/big"
	"time"

	govdf "github.com/waus/vdf"
)

type SolveProgress struct {
	// Completion is an estimated fraction in [0,1] reported by the VDF backend.
	Completion float32
	Elapsed    time.Duration
}

type SolveOptions struct {
	ProgressInterval time.Duration
	Progress         func(SolveProgress)
}

type SolveResult struct {
	Y       [ProofComponentSize]byte
	Pi      [ProofComponentSize]byte
	Elapsed time.Duration
}

func SolveWithOptions(
	modulus [ProofComponentSize]byte,
	difficulty uint64,
	payload []byte,
	options SolveOptions,
) (SolveResult, error) {
	if difficulty > uint64(maxInt()) {
		return SolveResult{}, fmt.Errorf("vdf difficulty %d exceeds int range", difficulty)
	}
	engine, err := newWesolowski(modulus)
	if err != nil {
		return SolveResult{}, err
	}

	startedAt := time.Now()
	status := engine.ProveAsync(payload, int(difficulty))

	var (
		ticker   *time.Ticker
		tickC    <-chan time.Time
		proof    govdf.Proof
		gotProof bool
	)
	if options.Progress != nil {
		interval := options.ProgressInterval
		if interval <= 0 {
			interval = time.Second
		}
		ticker = time.NewTicker(interval)
		defer ticker.Stop()
		tickC = ticker.C
		reportSolveProgress(options.Progress, startedAt, status.Progress)
	}

	resultCh := status.Result
	errCh := status.Err
	for !gotProof || errCh != nil {
		select {
		case maybeProof, ok := <-resultCh:
			if !ok {
				resultCh = nil
				continue
			}
			proof = maybeProof
			gotProof = true
			resultCh = nil
		case proveErr, ok := <-errCh:
			if !ok {
				errCh = nil
				continue
			}
			if proveErr != nil {
				return SolveResult{}, fmt.Errorf("prove vdf: %w", proveErr)
			}
		case <-tickC:
			reportSolveProgress(options.Progress, startedAt, status.Progress)
		}
	}
	if !gotProof {
		return SolveResult{}, errors.New("prove vdf: async prove completed without proof")
	}
	y, err := normalizeProofComponent(proof.Y)
	if err != nil {
		return SolveResult{}, fmt.Errorf("normalize proof Y: %w", err)
	}
	pi, err := normalizeProofComponent(proof.Pi)
	if err != nil {
		return SolveResult{}, fmt.Errorf("normalize proof Pi: %w", err)
	}
	elapsed := time.Since(startedAt)
	result := SolveResult{
		Y:       y,
		Pi:      pi,
		Elapsed: elapsed,
	}

	if options.Progress != nil {
		reportSolveProgress(options.Progress, startedAt, 1)
	}
	return result, nil
}

func Verify(
	modulus [ProofComponentSize]byte,
	payload []byte,
	difficulty uint64,
	y [ProofComponentSize]byte,
	pi [ProofComponentSize]byte,
) (bool, error) {
	if difficulty > uint64(maxInt()) {
		return false, fmt.Errorf("vdf difficulty %d exceeds int range", difficulty)
	}
	engine, err := newWesolowski(modulus)
	if err != nil {
		return false, err
	}
	ok, err := engine.Verify(payload, int(difficulty), &govdf.Proof{
		Y:  trimLeadingZeros(y[:]),
		Pi: trimLeadingZeros(pi[:]),
	})
	if err != nil {
		return false, fmt.Errorf("verify vdf: %w", err)
	}
	return ok, nil
}

func newWesolowski(modulus [ProofComponentSize]byte) (*govdf.Wesolowski, error) {
	value := new(big.Int).SetBytes(modulus[:])
	engine, err := govdf.NewWithModulus(value, vdfSecurityParameterBit)
	if err != nil {
		return nil, fmt.Errorf("create vdf from modulus: %w", err)
	}
	return engine, nil
}

func normalizeProofComponent(raw []byte) ([ProofComponentSize]byte, error) {
	var out [ProofComponentSize]byte
	if len(raw) == 0 {
		return out, fmt.Errorf("proof value must not be empty")
	}
	if len(raw) > ProofComponentSize {
		return out, fmt.Errorf("proof value exceeds %d bytes: %d", ProofComponentSize, len(raw))
	}
	copy(out[ProofComponentSize-len(raw):], raw)
	return out, nil
}

func trimLeadingZeros(raw []byte) []byte {
	firstNonZero := 0
	for firstNonZero < len(raw) && raw[firstNonZero] == 0 {
		firstNonZero++
	}
	if firstNonZero == len(raw) {
		return []byte{0}
	}
	return append([]byte(nil), raw[firstNonZero:]...)
}

func reportSolveProgress(progressFn func(SolveProgress), startedAt time.Time, completion float32) {
	if progressFn == nil {
		return
	}
	progressFn(SolveProgress{
		Completion: normalizeCompletion(completion),
		Elapsed:    time.Since(startedAt),
	})
}

func normalizeCompletion(completion float32) float32 {
	if completion <= 0 {
		return 0
	}
	if completion >= 1 {
		return 1
	}
	return completion
}

func maxInt() int {
	return int(^uint(0) >> 1)
}
