// Package ui bundles the single-page demo Review UI into the Go binary
// via go:embed. Ship the binary, get the UI for free.
//
// Kept in its own package (instead of inlining the embed directive in
// cmd/server/main.go) so other binaries can reuse the same UI without
// copying or pathing tricks.
package ui

import (
	"embed"
	"io/fs"
)

//go:embed index.html style.css app.js
var files embed.FS

// FS returns an fs.FS rooted at the UI directory, ready to hand to
// httpapi.WithUI.
func FS() fs.FS { return files }
