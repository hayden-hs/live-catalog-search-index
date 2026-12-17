// Package webui serves the embedded catalog client.
package webui

import (
	"embed"
	"net/http"
)

//go:embed *.html *.css *.js
var files embed.FS

func Register(mux *http.ServeMux) {
	for path, file := range map[string]string{"/{$}": "catalog.html", "/demo.css": "demo.css", "/demo.js": "catalog.js"} {
		raw, err := files.ReadFile(file)
		if err != nil {
			panic(err)
		}
		typ := map[string]string{"/{$}": "text/html", "/demo.css": "text/css", "/demo.js": "text/javascript"}[path]
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", typ+"; charset=utf-8")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.Header().Set("Content-Security-Policy", "default-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'")
			w.Header().Set("Cache-Control", "no-store")
			w.Write(raw)
		})
	}
}
