package syncengine

import (
	"math/rand"
	"time"
)

type sourceSnapshot struct {
	source       *source
	rating       float64
	lastOnlineAt time.Time
}

func selectActiveSources(sources []*source, now time.Time, count int) []*source {
	if count <= 0 || len(sources) == 0 {
		return nil
	}
	if count > len(sources) {
		count = len(sources)
	}

	recentSince := now.Add(-sourceOnlineWindow)
	snapshots := make([]sourceSnapshot, 0, len(sources))
	for _, s := range sources {
		snapshots = append(snapshots, s.snapshot())
	}

	var bad, old, healthyRecent, healthyOld []sourceSnapshot
	for _, item := range snapshots {
		recent := !item.lastOnlineAt.IsZero() && !item.lastOnlineAt.Before(recentSince)
		if item.rating < ratingDefault {
			bad = append(bad, item)
		}
		if !recent {
			old = append(old, item)
		}
		if item.rating >= ratingDefault && recent {
			healthyRecent = append(healthyRecent, item)
		}
		if item.rating >= ratingDefault && !recent {
			healthyOld = append(healthyOld, item)
		}
	}

	selected := make([]*source, 0, count)
	seen := make(map[*source]struct{}, count)
	pickRandom(&selected, seen, bad, count/10, count)
	pickRandom(&selected, seen, old, count/10, count)
	pickRandom(&selected, seen, healthyRecent, count-len(selected), count)
	pickRandom(&selected, seen, healthyOld, count-len(selected), count)
	pickRandom(&selected, seen, snapshots, count-len(selected), count)
	return selected
}

func pickRandom(out *[]*source, seen map[*source]struct{}, candidates []sourceSnapshot, quota int, limit int) {
	if quota <= 0 || len(*out) >= limit {
		return
	}

	indexes := rand.Perm(len(candidates))
	picked := 0
	for _, idx := range indexes {
		item := candidates[idx].source
		if _, ok := seen[item]; ok {
			continue
		}
		*out = append(*out, item)
		seen[item] = struct{}{}
		picked++
		if len(*out) >= limit || picked >= quota {
			return
		}
	}
}
