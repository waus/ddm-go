package syncengine

// RemoveSource disconnects a configured peer. In-flight operations are canceled
// by the source's Stop implementation.
func (w *Worker) RemoveSource(id string) {
	w.sources.mutex.Lock()
	s := w.sources.sources[id]
	delete(w.sources.sources, id)
	syncSourceCountMetric.Set(float64(len(w.sources.sources)))
	w.sources.mutex.Unlock()
	if s != nil {
		s.Stop()
	}
}
