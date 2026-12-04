package api

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/wgpsec/context1337/internal/calllog"
)

// handleHistory serves GET /api/history. It requires a write key, matching
// /api/usage: the log names which key ran which query, so it is operator data.
func handleHistory(rec *calllog.Recorder) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !requireWrite(w, r) {
			return
		}
		serveHistory(w, r, rec)
	})
}

// handleHistoryData is the shared body, used by the admin console where the
// session cookie already established an admin principal.
func handleHistoryData(rec *calllog.Recorder) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		serveHistory(w, r, rec)
	}
}

func serveHistory(w http.ResponseWriter, r *http.Request, rec *calllog.Recorder) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if rec == nil {
		http.NotFound(w, r)
		return
	}

	query := r.URL.Query()
	filter := calllog.Filter{
		Tool:      query.Get("tool"),
		Principal: query.Get("principal"),
		Since:     query.Get("since"),
		Until:     query.Get("until"),
	}
	switch query.Get("ok") {
	case "true", "1":
		ok := true
		filter.OK = &ok
	case "false", "0":
		ok := false
		filter.OK = &ok
	}
	if v := query.Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			filter.Limit = n
		}
	}
	if v := query.Get("offset"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			filter.Offset = n
		}
	}

	items, total, err := rec.Query(filter)
	if err != nil {
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}
	if items == nil {
		items = []calllog.Record{}
	}
	json.NewEncoder(w).Encode(map[string]interface{}{
		"items":   items,
		"total":   total,
		"offset":  offset,
		"limit":   limit,
		"dropped": rec.Dropped(),
	})
}

// handleHistoryUsage serves GET /api/history/usage (write key).
func handleHistoryUsage(rec *calllog.Recorder) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !requireWrite(w, r) {
			return
		}
		serveHistoryUsage(w, r, rec)
	})
}

// handleHistoryUsageData is the admin-console variant (session already checked).
func handleHistoryUsageData(rec *calllog.Recorder) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		serveHistoryUsage(w, r, rec)
	}
}

func serveHistoryUsage(w http.ResponseWriter, r *http.Request, rec *calllog.Recorder) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if rec == nil {
		http.NotFound(w, r)
		return
	}
	limit := 0
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			limit = n
		}
	}
	items, err := rec.ListUsage(limit)
	if err != nil {
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}
	if items == nil {
		items = []calllog.UsageSnapshot{}
	}
	json.NewEncoder(w).Encode(map[string]interface{}{"items": items})
}
