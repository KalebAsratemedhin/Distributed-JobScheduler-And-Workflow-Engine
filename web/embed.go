// Package web holds the dashboard UI: static HTML, CSS and JavaScript,
// embedded in the api binary and served under /ui/. No build step: the
// page polls the JSON API (GET /runs, /runs/{id}, /cluster) and draws the
// DAG as SVG itself.
package web

import (
	"embed"
	"io/fs"
)

//go:embed static
var files embed.FS

// FS returns the dashboard's files, rooted at static/ (index.html at the
// top).
func FS() fs.FS {
	sub, err := fs.Sub(files, "static")
	if err != nil {
		panic(err) // "static" is embedded above; can't happen
	}
	return sub
}
