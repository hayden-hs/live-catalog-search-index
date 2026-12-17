package webui

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPagesAndRoutes(t *testing.T) {
	mux := http.NewServeMux()
	Register(mux)
	for url, typ := range map[string]string{"/": "text/html", "/demo.js": "text/javascript", "/demo.css": "text/css"} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", url, nil))
		content := w.Body.String()
		if w.Code != 200 || !strings.HasPrefix(w.Header().Get("Content-Type"), typ) || len(content) < 250 || strings.Contains(content, "{{LOTS}}") {
			t.Fatal(url, w.Code)
		}
		if url == "/" && !strings.Contains(content, "Catalog search") {
			t.Fatal("missing catalog search page")
		}
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/other", nil))
	if w.Code != 404 {
		t.Fatal(w.Code)
	}
}
