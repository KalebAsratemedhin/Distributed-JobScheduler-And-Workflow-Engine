package api

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// httpMetrics are the API's RED metrics (rate, errors, duration).
//
// The route label is the mux pattern that matched ("GET /runs/{id}"), never
// the raw path: a path carries run IDs, and one label value per run would
// grow without bound (design-plan §4.17).
type httpMetrics struct {
	requests *prometheus.CounterVec   // http_requests_total{route,code}
	duration *prometheus.HistogramVec // http_request_duration_seconds{route}
}

// newHTTPMetrics creates the metrics and registers them with reg (nil:
// unregistered).
func newHTTPMetrics(reg prometheus.Registerer) *httpMetrics {
	m := &httpMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total", Help: "API requests by route pattern and status code.",
		}, []string{"route", "code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "http_request_duration_seconds", Help: "API request latency by route pattern.",
			Buckets: prometheus.DefBuckets,
		}, []string{"route"}),
	}
	if reg != nil {
		reg.MustRegister(m.requests, m.duration)
	}
	return m
}

// wrap instruments mux. It must wrap the ServeMux itself: the mux sets
// r.Pattern on the request it routes, which is what we read afterwards.
func (m *httpMetrics) wrap(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		mux.ServeHTTP(rec, r)
		route := r.Pattern
		if route == "" || route == "/" {
			route = "unmatched"
		}
		m.requests.WithLabelValues(route, strconv.Itoa(rec.status)).Inc()
		m.duration.WithLabelValues(route).Observe(time.Since(start).Seconds())
	})
}
