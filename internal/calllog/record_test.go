package calllog

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func waitRows(t *testing.T, r *Recorder, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var total int
	var err error
	for {
		_, total, err = r.Query(Filter{Limit: 1})
		if err == nil && total >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting rows: want>=%d got=%d err=%v", want, total, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestOpenCreatesDatabase(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "history.db")
	r, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer r.Close()
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("expected db file to be auto-created: %v", err)
	}
	items, total, err := r.Query(Filter{})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if total != 0 || len(items) != 0 {
		t.Fatalf("expected empty history, got total=%d items=%d", total, len(items))
	}
}

func TestRecordPersistsAndQuery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history.db")
	r, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	r.Record(Record{
		Tool: "search_security", OK: true, DurationMs: 12, ResponseBytes: 100,
		ResponseItems: 3, ArgJSON: `{"query":"xss"}`, PrincipalID: "k1",
		SessionID: "s1", ClientFamily: "claude", RemoteAddr: "1.2.3.4", ToolMode: "lite",
	})
	r.Record(Record{Tool: "get_security_detail", OK: false, Error: "not found", PrincipalID: "k2"})
	waitRows(t, r, 2)
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen: records must survive a restart of the recorder.
	r2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer r2.Close()

	items, total, err := r2.Query(Filter{})
	if err != nil || total != 2 {
		t.Fatalf("expected 2 rows, got %d err=%v", total, err)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 items, got %d", len(items))
	}

	got, n, err := r2.Query(Filter{Tool: "search_security"})
	if err != nil || n != 1 || len(got) != 1 {
		t.Fatalf("tool filter: n=%d len=%d err=%v", n, len(got), err)
	}
	if !got[0].OK || got[0].SessionID != "s1" || got[0].PrincipalID != "k1" ||
		got[0].ArgJSON != `{"query":"xss"}` || got[0].ResponseItems != 3 {
		t.Fatalf("unexpected row: %+v", got[0])
	}

	notOK := false
	failed, n, err := r2.Query(Filter{OK: &notOK})
	if err != nil || n != 1 || len(failed) != 1 {
		t.Fatalf("ok=false filter: n=%d len=%d err=%v", n, len(failed), err)
	}
	if failed[0].Error != "not found" || failed[0].PrincipalID != "k2" {
		t.Fatalf("unexpected failed row: %+v", failed[0])
	}

	byKey, n, err := r2.Query(Filter{Principal: "k1"})
	if err != nil || n != 1 || len(byKey) != 1 {
		t.Fatalf("principal filter: n=%d len=%d err=%v", n, len(byKey), err)
	}
}

func TestArgJSONTruncated(t *testing.T) {
	r, err := Open(filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer r.Close()
	r.Record(Record{Tool: "t", OK: true, ArgJSON: strings.Repeat("a", maxArgBytes*2)})
	waitRows(t, r, 1)
	items, _, err := r.Query(Filter{})
	if err != nil || len(items) != 1 {
		t.Fatalf("query: len=%d err=%v", len(items), err)
	}
	if len(items[0].ArgJSON) > maxArgBytes+3 {
		t.Fatalf("arg not truncated: %d bytes", len(items[0].ArgJSON))
	}
}

func TestQueryTimeRange(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history.db")
	r, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer r.Close()
	r.Record(Record{Tool: "a", OK: true, Ts: "2026-12-01T00:00:00.000000000Z"})
	r.Record(Record{Tool: "b", OK: true, Ts: "2026-12-03T00:00:00.000000000Z"})
	waitRows(t, r, 2)

	mid := "2026-12-02T00:00:00.000000000Z"
	since, n, err := r.Query(Filter{Since: mid})
	if err != nil || n != 1 || len(since) != 1 || since[0].Tool != "b" {
		t.Fatalf("since filter: n=%d items=%+v err=%v", n, since, err)
	}
	until, n, err := r.Query(Filter{Until: mid})
	if err != nil || n != 1 || len(until) != 1 || until[0].Tool != "a" {
		t.Fatalf("until filter: n=%d items=%+v err=%v", n, until, err)
	}
}

func TestRecordAndListUsage(t *testing.T) {
	r, err := Open(filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer r.Close()
	if err := r.RecordUsage("2026-12-02T00:00:00.000000000Z", []byte(`{"a":1}`)); err != nil {
		t.Fatalf("RecordUsage: %v", err)
	}
	if err := r.RecordUsage("2026-12-02T00:01:00.000000000Z", []byte(`{"a":2}`)); err != nil {
		t.Fatalf("RecordUsage: %v", err)
	}
	items, err := r.ListUsage(10)
	if err != nil {
		t.Fatalf("ListUsage: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("want only the latest snapshot, got %d", len(items))
	}
	if items[0].Data != `{"a":2}` {
		t.Fatalf("expected latest data, got %+v", items[0])
	}
}

func TestNilRecorderSafe(t *testing.T) {
	var r *Recorder
	r.Record(Record{Tool: "x"})
	if _, _, err := r.Query(Filter{}); err != nil {
		t.Fatalf("nil Query: %v", err)
	}
	if r.Dropped() != 0 {
		t.Fatalf("nil Dropped != 0")
	}
	if err := r.Close(); err != nil {
		t.Fatalf("nil Close: %v", err)
	}
}
