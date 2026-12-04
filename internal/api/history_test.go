package api

import (
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/wgpsec/context1337/internal/calllog"
)

func waitHistoryRows(t *testing.T, rec *calllog.Recorder, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var total int
	var err error
	for {
		_, total, err = rec.Query(calllog.Filter{Limit: 1})
		if err == nil && total >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting history: want>=%d got=%d err=%v", want, total, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestHistoryEndpointFilters(t *testing.T) {
	rec, err := calllog.Open(filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer rec.Close()
	rec.Record(calllog.Record{Tool: "search_security", OK: true, PrincipalID: "k1",
		SessionID: "s1", ResponseItems: 2, DurationMs: 7, ArgJSON: `{"query":"xss"}`})
	rec.Record(calllog.Record{Tool: "read_security_file", OK: false, Error: "not found", PrincipalID: "k2"})
	waitHistoryRows(t, rec, 2)

	params := url.Values{}
	params.Set("tool", "search_security")
	req := httptest.NewRequest("GET", "/api/history?"+params.Encode(), nil)
	rr := httptest.NewRecorder()
	handleHistoryData(rec).ServeHTTP(rr, req)

	if rr.Code != 200 {
		t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
	}
	var resp struct {
		Items   []calllog.Record `json:"items"`
		Total   int              `json:"total"`
		Offset  int              `json:"offset"`
		Limit   int              `json:"limit"`
		Dropped uint64           `json:"dropped"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v body=%s", err, rr.Body.String())
	}
	if resp.Total != 1 || len(resp.Items) != 1 {
		t.Fatalf("want 1 row, got total=%d len=%d", resp.Total, len(resp.Items))
	}
	item := resp.Items[0]
	if item.Tool != "search_security" || !item.OK || item.SessionID != "s1" || item.PrincipalID != "k1" {
		t.Fatalf("unexpected item: %+v", item)
	}

	// ok=false must select the failed call only.
	params.Set("ok", "false")
	params.Del("tool")
	req = httptest.NewRequest("GET", "/api/history?"+params.Encode(), nil)
	rr = httptest.NewRecorder()
	handleHistoryData(rec).ServeHTTP(rr, req)
	resp.Items = nil
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode2: %v", err)
	}
	if resp.Total != 1 || len(resp.Items) != 1 || resp.Items[0].OK {
		t.Fatalf("ok=false filter wrong: total=%d items=%+v", resp.Total, resp.Items)
	}
}

func TestHistoryNilRecorder(t *testing.T) {
	rr := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/api/history", nil)
	handleHistoryData(nil).ServeHTTP(rr, req)
	if rr.Code != 404 {
		t.Fatalf("nil recorder should 404, got %d", rr.Code)
	}
}
