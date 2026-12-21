package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	defaultMetricsHistoryWindow = 24 * time.Hour
	maxMetricsHistoryWindow     = 30 * 24 * time.Hour
	maxMetricsHistoryDays       = 30
)

type metricsHistoryHolder struct {
	query func(context.Context, time.Duration) (any, error)
}

// SetMetricsHistory wires or replaces the local committed metrics history query
// callback served by GET /api/memoria/metrics. Passing nil disables the query
// surface fail-closed (503).
func (s *Server) SetMetricsHistory(fn func(context.Context, time.Duration) (any, error)) {
	if s == nil {
		return
	}
	if fn == nil {
		s.metricsHistory.Store(nil)
		return
	}
	s.metricsHistory.Store(&metricsHistoryHolder{query: fn})
}

func (s *Server) getMetricsHistory() func(context.Context, time.Duration) (any, error) {
	if s == nil {
		return nil
	}
	h := s.metricsHistory.Load()
	if h == nil {
		return nil
	}
	return h.query
}

func (s *Server) localMetricsOperator(r *http.Request) (int, string) {
	if len(r.Header.Values("X-Sidecar-Token")) != 1 || !s.isSidecarHeaderAuth(r) {
		return http.StatusUnauthorized, "sidecar header required"
	}
	for _, hdr := range []string{
		"X-Nectere-Member",
		"X-Nectere-Member-Sig",
		"X-Nectere-Swarm-ID",
		HeaderConvID,
		HeaderConvSig,
	} {
		if len(r.Header.Values(hdr)) > 0 {
			return http.StatusForbidden, "local operator required"
		}
	}
	peer, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil || !peer.Addr().IsLoopback() {
		return http.StatusForbidden, "local operator required"
	}
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")), "cross-site") {
		return http.StatusForbidden, "local operator required"
	}
	if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" {
		scheme := "http://"
		if r.TLS != nil {
			scheme = "https://"
		}
		if !isLoopbackOrigin(origin) || origin != scheme+r.Host {
			return http.StatusForbidden, "local operator required"
		}
	}
	return 0, ""
}

func parseMetricsHistoryQuery(r *http.Request) (time.Duration, error) {
	if r == nil || r.URL == nil || r.URL.RawQuery == "" {
		return defaultMetricsHistoryWindow, nil
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return 0, errors.New("invalid query string")
	}
	if len(q) == 0 {
		return defaultMetricsHistoryWindow, nil
	}
	for k := range q {
		if k != "since" {
			return 0, errors.New("unsupported query parameter")
		}
	}
	vals := q["since"]
	if len(vals) != 1 {
		return 0, errors.New("since must be specified once")
	}
	return parseMetricsSince(vals[0])
}

func parseMetricsSince(raw string) (time.Duration, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return 0, errors.New("invalid since duration")
	}
	if strings.HasPrefix(raw, "+") || strings.HasPrefix(raw, "-") {
		return 0, errors.New("since must be positive")
	}
	if strings.HasSuffix(raw, "d") {
		num := raw[:len(raw)-1]
		if num == "" {
			return 0, errors.New("invalid since duration")
		}
		for i := 0; i < len(num); i++ {
			if num[i] < '0' || num[i] > '9' {
				return 0, errors.New("invalid since duration")
			}
		}
		days, err := strconv.Atoi(num)
		if err != nil || days <= 0 || days > maxMetricsHistoryDays {
			return 0, errors.New("since must be between 1ns and 30d")
		}
		return time.Duration(days) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, errors.New("invalid since duration")
	}
	if d <= 0 || d > maxMetricsHistoryWindow {
		return 0, errors.New("since must be between 1ns and 30d")
	}
	return d, nil
}

// handleMemoriaMetrics serves GET /api/memoria/metrics strictly over the local
// authorized operator control channel. It never reads or mutates live counters
// and never exposes raw storage paths or internal errors.
func (s *Server) handleMemoriaMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if status, msg := s.localMetricsOperator(r); status != 0 {
		writeErr(w, status, msg)
		return
	}
	since, err := parseMetricsHistoryQuery(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	fn := s.getMetricsHistory()
	if fn == nil {
		writeErr(w, http.StatusServiceUnavailable, "metrics history unavailable")
		return
	}
	res, err := fn(r.Context(), since)
	if err != nil {
		msg := "metrics history unavailable"
		if err.Error() == "metrics history read failed" {
			msg = "metrics history read failed"
		}
		writeErr(w, http.StatusServiceUnavailable, msg)
		return
	}
	if res == nil {
		writeErr(w, http.StatusServiceUnavailable, "metrics history unavailable")
		return
	}
	raw, err := json.Marshal(res)
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, "metrics history unavailable")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(append(raw, '\n'))
	}
}
