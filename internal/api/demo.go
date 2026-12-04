package api

import (
	"net/http"
	"net/http/httputil"
	"net/url"
)

// demoProxy forwards /demo/ to the demo control service (cmd/demo), so the
// dashboard's demo mode stays same-origin. The API itself never talks to
// Docker: the demo service holds the Docker socket, and runs only when
// started with `make demo`.
//
// Without Options.DemoURL, or when the service isn't running, the dashboard
// gets a JSON error it can explain instead of a bare 404 or 502.
func (s *Server) demoProxy() http.Handler {
	if s.opts.DemoURL == "" {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeError(w, http.StatusNotFound, "demo_disabled", "demo mode is not configured on this API (DEMO_URL is unset)", nil)
		})
	}
	target, err := url.Parse(s.opts.DemoURL)
	if err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeError(w, http.StatusInternalServerError, "demo_misconfigured", "DEMO_URL is not a valid URL", nil)
		})
	}
	return &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			r.SetXForwarded()
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			s.log.Debug("demo service unreachable", "path", r.URL.Path, "error", err)
			writeError(w, http.StatusServiceUnavailable, "demo_unavailable",
				"the demo control service is not running: start the cluster with `make demo`", nil)
		},
	}
}
