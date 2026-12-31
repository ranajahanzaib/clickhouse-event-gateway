package gateway

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"
)

type storageSnapshot struct{ Parts, HotBytes, ColdBytes, OldestUnix uint64 }
type telemetry struct {
	storage                                      atomic.Pointer[storageSnapshot]
	storageErrors, received, queries, queryNanos atomic.Int64
}

// PollStorage samples system.parts without adding database work to the metrics handler.
func (s *Server) PollStorage(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		sample, cancel := context.WithTimeout(ctx, 5*time.Second)
		var v storageSnapshot
		err := s.DB.Conn.QueryRow(sample, `SELECT count(), sumIf(bytes_on_disk, disk_name != 'r2'), sumIf(bytes_on_disk, disk_name = 'r2'), if(count()=0, toUInt64(0), toUInt64(toUnixTimestamp(min(min_date)))) FROM system.parts WHERE active AND database=currentDatabase() AND table IN ('events','counts_hourly')`).Scan(&v.Parts, &v.HotBytes, &v.ColdBytes, &v.OldestUnix)
		cancel()
		if err != nil {
			s.telemetry.storageErrors.Add(1)
		} else {
			s.telemetry.storage.Store(&v)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

type responseStatus struct {
	httpResponseWriter
	status int
}

// Keep the standard response writer available to http.ResponseController.
type httpResponseWriter interface {
	Header() http.Header
	Write([]byte) (int, error)
	WriteHeader(int)
}

func (w *responseStatus) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
		w.httpResponseWriter.WriteHeader(code)
	}
}
func (w *responseStatus) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(200)
	}
	return w.httpResponseWriter.Write(b)
}
func (w *responseStatus) Unwrap() http.ResponseWriter { return w.httpResponseWriter }
