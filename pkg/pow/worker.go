package pow

import (
	"log/slog"
	"sync"
	"time"
)

type RuntimeActivity string

const (
	RuntimeActivityIdle    RuntimeActivity = ""
	RuntimeActivitySending RuntimeActivity = "sending"
)

type Status struct {
	Activity RuntimeActivity
	Progress float32
}

type PowWorker struct {
	powStatusMu sync.RWMutex
	powStatus   Status
}

func NewPowWorker() *PowWorker {
	return &PowWorker{}
}

func (w *PowWorker) Status() Status {
	w.powStatusMu.RLock()
	defer w.powStatusMu.RUnlock()
	return w.powStatus
}

func (w *PowWorker) SolveProof(
	powInputHash []byte,
	modulus [ProofComponentSize]byte,
	difficulty uint64,
) (SolveResult, error) {
	w.setPowStatus(Status{
		Activity: RuntimeActivitySending,
		Progress: 0,
	})
	defer w.setPowStatus(Status{
		Activity: RuntimeActivityIdle,
	})

	return SolveWithOptions(modulus, difficulty, powInputHash, SolveOptions{
		ProgressInterval: time.Millisecond * 200,
		Progress: func(progress SolveProgress) {
			w.updateRuntimeStatus(progress)
			slog.Info(
				"pow search progress",
				"pow_progress_percent", progressPercent(progress.Completion),
				"pow_elapsed_ms", progress.Elapsed.Milliseconds(),
			)
		},
	})
}

func (w *PowWorker) setPowStatus(status Status) {
	w.powStatusMu.Lock()
	defer w.powStatusMu.Unlock()
	w.powStatus = status
}

func (w *PowWorker) updateRuntimeStatus(progress SolveProgress) {
	w.powStatusMu.Lock()
	defer w.powStatusMu.Unlock()
	if w.powStatus.Activity != RuntimeActivitySending {
		w.powStatus = Status{
			Activity: RuntimeActivitySending,
			Progress: normalizeProgress(progress.Completion),
		}
	}
	w.powStatus.Progress = normalizeProgress(progress.Completion)
}

func normalizeProgress(completion float32) float32 {
	if completion <= 0 {
		return 0
	}
	if completion >= 1 {
		return 1
	}
	return completion
}

func progressPercent(completion float32) float64 {
	return float64(normalizeProgress(completion)) * 100
}
