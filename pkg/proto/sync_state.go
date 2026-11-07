package proto

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

type StreamPrefix string

func ParseStreamPrefix(s string) (StreamPrefix, error) {
	if len(s) > 8 {
		return "", fmt.Errorf("stream prefix exceeds 8 nibbles")
	}
	for _, c := range s {
		if !strings.ContainsRune("0123456789abcdef", c) {
			return "", fmt.Errorf("invalid stream prefix %q", s)
		}
	}
	return StreamPrefix(s), nil
}
func (p StreamPrefix) Contains(other StreamPrefix) bool {
	return strings.HasPrefix(string(other), string(p))
}
func (p StreamPrefix) Matches(id StreamID) bool { return strings.HasPrefix(id.Hex(), string(p)) }
func NormalizeCoverage(prefixes []StreamPrefix) []StreamPrefix {
	sorted := append([]StreamPrefix(nil), prefixes...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	out := make([]StreamPrefix, 0, len(sorted))
	for _, p := range sorted {
		if len(out) == 0 || !out[len(out)-1].Contains(p) {
			out = append(out, p)
		}
	}
	return out
}
func IntersectCoverage(a, b []StreamPrefix) []StreamPrefix {
	var out []StreamPrefix
	for _, x := range a {
		for _, y := range b {
			if x.Contains(y) {
				out = append(out, y)
			} else if y.Contains(x) {
				out = append(out, x)
			}
		}
	}
	return NormalizeCoverage(out)
}

// SyncState binds a coverage advertisement to a root snapshot.
type SyncState struct {
	Root     *MessageIndexNode
	Coverage []StreamPrefix
}

func (s SyncState) Validate() error {
	if s.Root != nil {
		if err := s.Root.Validate(); err != nil {
			return err
		}
	}
	if len(s.Coverage) > MaxSyncCoveragePrefixes {
		return fmt.Errorf("too many coverage prefixes")
	}
	for _, p := range s.Coverage {
		if _, err := ParseStreamPrefix(string(p)); err != nil {
			return err
		}
	}
	return nil
}

type StateSource interface {
	GetSyncState(context.Context) (SyncState, error)
}

func ReadSyncState(ctx context.Context, s Source) (SyncState, error) {
	var state SyncState
	var err error
	if source, ok := s.(StateSource); ok {
		state, err = source.GetSyncState(ctx)
	} else {
		state.Root, err = s.GetMessageIndexRoot(ctx)
		state.Coverage = []StreamPrefix{""}
	}
	if err != nil {
		return state, err
	}
	if err = state.Validate(); err != nil {
		return state, fmt.Errorf("%w: %v", ErrSyncSourceInvalidResponse, err)
	}
	state.Coverage = NormalizeCoverage(state.Coverage)
	return state, nil
}
