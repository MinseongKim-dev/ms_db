//go:build studioui

package studio

import (
	"embed"
	"io/fs"
)

//go:embed all:dist
var dist embed.FS

// uiFS returns the built web UI (web/ is built into studio/dist).
func uiFS() fs.FS {
	sub, err := fs.Sub(dist, "dist")
	if err != nil {
		panic(err)
	}
	return sub
}
