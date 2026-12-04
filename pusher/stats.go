package pusher

// QueueStats describes outbound frames still queued for an app and
// their high-water marks since server start. It excludes in-flight
// transport writes and kernel buffers.
type QueueStats struct {
	QueuedFrames int `json:"queuedFrames"`
	QueuedBytes  int `json:"queuedBytes"`
	PeakFrames   int `json:"peakFrames"`
	PeakBytes    int `json:"peakBytes"`
}

// QueueStats returns the isolated counters for the selected application.
func (s *Server) QueueStats(appID string) (QueueStats, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	app := s.byID[appID]
	if app == nil {
		return QueueStats{}, false
	}
	return app.queue, true
}

func (q *QueueStats) added(bytes int) {
	q.QueuedFrames++
	q.QueuedBytes += bytes
	q.PeakFrames = max(q.PeakFrames, q.QueuedFrames)
	q.PeakBytes = max(q.PeakBytes, q.QueuedBytes)
}

func (q *QueueStats) removed(frames, bytes int) {
	q.QueuedFrames -= frames
	q.QueuedBytes -= bytes
}
