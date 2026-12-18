//go:build sqlite_fts5

package main

import (
	"crypto/subtle"
	"encoding/json"
	"io"
	"mime"
	"net/http"
)

// mcpHandler exposes only the existing JSON-RPC surface. The private Unix
// socket has a separate handler for hooks and administrative operations.
func mcpHandler(dir, host, token string) http.Handler {
	bearer := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Host != host || len(r.Header.Values("Origin")) != 0 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		auth := r.Header.Values("Authorization")
		if token == "" || len(auth) != 1 || subtle.ConstantTimeCompare([]byte(auth[0]), bearer) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.RequestURI() != "/mcp" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		typ, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || typ != "application/json" {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		if r.Context().Err() != nil {
			return
		}
		reply := respond(dir, body)
		if reply == nil {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(reply)
	})
}
