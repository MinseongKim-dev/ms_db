//go:build !studioui

package studio

import (
	"io/fs"
	"testing/fstest"
)

// uiFS serves a placeholder when the binary is built without the web UI, so
// `go build ./...` and `go test ./...` never need Node.
func uiFS() fs.FS {
	return fstest.MapFS{"index.html": {Data: []byte(`<!doctype html><meta charset="utf-8">
<title>MS_DB Studio</title>
<body style="background:#0b0e14;color:#c9d1d9;font:14px system-ui;padding:40px">
<h1>MS_DB Studio</h1>
<p>The web UI is not built into this binary. Run <code>make studio</code>.</p>
<p>The API is live: <a style="color:#22d3ee" href="/api/snapshot">/api/snapshot</a>, <code>/api/events</code>.</p>`)}}
}
