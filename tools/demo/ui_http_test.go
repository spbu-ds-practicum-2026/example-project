package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestConsoleOnlyAcceptsLocalCommands(t *testing.T) {
	const host = "127.0.0.1:18100"
	h := consoleHandler(newPresenter(settings{}, nil, nil), host)
	for _, tc := range []struct {
		host, origin, method, path, body string
		want                             int
	}{
		{host, "", "GET", "/api/state", "", 200},
		{host, "", "GET", "/", "", 200},
		{"other.test:18100", "", "GET", "/api/state", "", 403},
		{host, "https://other.test", "POST", "/api/start", `{"mode":"T4"}`, 403},
		{host, "", "POST", "/api/start", `{"mode":"T4"}`, 403},
		{host, "http://" + host, "POST", "/api/start", `{"mode":"shell"}`, 400},
		{host, "http://" + host, "POST", "/api/start", `{"mode":"T4","command":"oops"}`, 400},
		{host, "http://" + host, "POST", "/api/step", `{"action":"stop-broker"}`, 409},
	} {
		req := httptest.NewRequest(tc.method, "http://"+tc.host+tc.path, strings.NewReader(tc.body))
		req.Header.Set("Content-Type", "application/json")
		if tc.origin != "" {
			req.Header.Set("Origin", tc.origin)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.want {
			t.Errorf("%s %s host %s origin %s = %d, want %d", tc.method, tc.path, tc.host, tc.origin, w.Code, tc.want)
		}
		if tc.path == "/" && !strings.Contains(w.Header().Get("Content-Type"), "text/html") {
			t.Fatal("missing embedded page")
		}
	}
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "http://"+host+"/api/start", strings.NewReader("{}"))
	req.Header.Set("Origin", "http://"+host)
	h.ServeHTTP(w, req)
	if w.Code != 415 {
		t.Fatalf("simple cross-origin form content returned %d", w.Code)
	}
}
