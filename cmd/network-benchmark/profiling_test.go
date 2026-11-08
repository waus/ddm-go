package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestProfilingEndpoints(t *testing.T) {
	m := newManager(1, time.Millisecond)
	defer m.close()
	h := handler(m)
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/goroutine?debug=1", "/debug/pprof/heap", "/debug/pprof/mutex", "/debug/pprof/block"} {
		t.Run(path, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9080"+path, nil)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != http.StatusOK || w.Body.Len() == 0 {
				t.Fatalf("profile response: status=%d body=%s", w.Code, w.Body.String())
			}
			if strings.HasPrefix(path, "/debug/pprof/goroutine") && !strings.Contains(w.Body.String(), "goroutine profile:") {
				t.Fatal("expected goroutine profile")
			}
		})
	}
	r := httptest.NewRequest(http.MethodGet, "http://example.com/debug/pprof/heap", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("non-loopback profile: %d", w.Code)
	}
}
