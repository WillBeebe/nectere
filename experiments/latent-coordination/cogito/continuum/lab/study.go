package main

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"net/http"
)

//go:embed paraphrase/index.html
var studyPage []byte

// Serve the same standalone artifact on the private lab. Allow only the
// embedded chart script. This document needs no network or device access.
func serveStudy(w http.ResponseWriter, _ *http.Request) {
	_, after, ok := bytes.Cut(studyPage, []byte("<script>"))
	code, _, closed := bytes.Cut(after, []byte("</script>"))
	if !ok || !closed {
		http.Error(w, "Report unavailable", 500)
		return
	}
	sum := sha256.Sum256(code)
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; script-src 'sha256-"+base64.StdEncoding.EncodeToString(sum[:])+"'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
	w.Header().Set("Permissions-Policy", "microphone=(), camera=()")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(studyPage)
}
