// Package migrations embeds the SQL migrations so Go code can apply them
// without depending on the working directory: integration tests create a
// fresh database and migrate it, and binaries could migrate on startup.
//
// The goose CLI (make migrate-*) reads the same .sql files from disk.
package migrations

import "embed"

// FS holds every migration file, at the root of the filesystem.
//
//go:embed *.sql
var FS embed.FS
