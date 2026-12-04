package calllog

import (
	"database/sql"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

// Hard-coded limits (this feature intentionally has no configuration): the
// argument snapshot is truncated, and only the newest maxRows rows are kept.
const (
	maxArgBytes = 4096
	maxErrorLen = 1024
	maxRows     = 200000
	batchSize   = 200
	flushPeriod = 200 * time.Millisecond
	queueSize   = 8192
)

// tsLayout is a fixed-width UTC timestamp. Fixed width (9-digit fraction + Z)
// keeps lexicographic comparison in SQL correct for the since/until filters.
// The frontend sends filter bounds padded to the same width.
const tsLayout = "2006-01-02T15:04:05.000000000Z"

const ddl = `
CREATE TABLE IF NOT EXISTS call_history (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    ts             TEXT    NOT NULL,
    tool           TEXT    NOT NULL,
    ok             INTEGER NOT NULL,
    error          TEXT,
    duration_ms    INTEGER,
    response_bytes INTEGER,
    response_items INTEGER,
    arg_json       TEXT,
    principal_id   TEXT,
    client_family  TEXT,
    remote_addr    TEXT,
    tool_mode      TEXT,
    session_id     TEXT,
    req_id         TEXT
);
CREATE INDEX IF NOT EXISTS idx_ch_ts    ON call_history(ts);
CREATE INDEX IF NOT EXISTS idx_ch_tool  ON call_history(tool);
CREATE INDEX IF NOT EXISTS idx_ch_ok    ON call_history(ok);
CREATE INDEX IF NOT EXISTS idx_ch_key   ON call_history(principal_id);

CREATE TABLE IF NOT EXISTS usage_snapshot (
    ts   TEXT PRIMARY KEY,
    data TEXT NOT NULL
);
`

// Record is one tool invocation.
type Record struct {
	ID            int64  `json:"id"`
	Ts            string `json:"ts"`
	Tool          string `json:"tool"`
	OK            bool   `json:"ok"`
	Error         string `json:"error,omitempty"`
	DurationMs    int64  `json:"duration_ms"`
	ResponseBytes int    `json:"response_bytes"`
	ResponseItems int    `json:"response_items"`
	ArgJSON       string `json:"arg_json,omitempty"`
	PrincipalID   string `json:"principal_id,omitempty"`
	ClientFamily  string `json:"client_family,omitempty"`
	RemoteAddr    string `json:"remote_addr,omitempty"`
	ToolMode      string `json:"tool_mode,omitempty"`
	SessionID     string `json:"session_id,omitempty"`
	ReqID         string `json:"req_id,omitempty"`
}

// Recorder appends call records to a dedicated SQLite database. A nil
// *Recorder is safe to use (Record is a no-op).
type Recorder struct {
	db      *sql.DB
	ch      chan Record
	done    chan struct{}
	wg      sync.WaitGroup
	closed  atomic.Bool
	dropped uint64
}

// Open opens or creates the call-history database at path. When the file does
// not exist it is created together with its schema, so a fresh deployment
// needs no extra step. The feature has no configuration knobs on purpose.
func Open(path string) (*Recorder, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir history dir: %w", err)
	}
	_, statErr := os.Stat(path)
	created := os.IsNotExist(statErr)

	query := url.Values{}
	query.Set("_busy_timeout", "5000")
	query.Set("_journal_mode", "WAL")
	db, err := sql.Open("sqlite3", fmt.Sprintf("file:%s?%s", path, query.Encode()))
	if err != nil {
		return nil, fmt.Errorf("open history db: %w", err)
	}
	// One writer goroutine does all inserts; a couple of read connections are
	// enough for the /api/history endpoint.
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)

	if _, err := db.Exec(ddl); err != nil {
		db.Close()
		return nil, fmt.Errorf("init history schema: %w", err)
	}

	r := &Recorder{db: db, ch: make(chan Record, queueSize), done: make(chan struct{})}
	r.wg.Add(1)
	go r.loop()
	go r.pruneLoop()
	r.prune()
	if created {
		log.Printf("call history: %s (auto-created)", path)
	} else {
		log.Printf("call history: %s", path)
	}
	return r, nil
}

// Record enqueues one invocation. It never blocks: when the queue is full the
// record is dropped and counted, so a slow disk cannot stall tool responses.
func (r *Recorder) Record(rec Record) {
	if r == nil || r.closed.Load() {
		return
	}
	if rec.Ts == "" {
		rec.Ts = time.Now().UTC().Format(tsLayout)
	}
	if len(rec.ArgJSON) > maxArgBytes {
		rec.ArgJSON = truncate(rec.ArgJSON, maxArgBytes) + "…"
	}
	if len(rec.Error) > maxErrorLen {
		rec.Error = truncate(rec.Error, maxErrorLen)
	}
	select {
	case r.ch <- rec:
	default:
		atomic.AddUint64(&r.dropped, 1)
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	// Avoid splitting a UTF-8 sequence.
	cut := n
	for cut > 0 && (s[cut]&0xC0) == 0x80 {
		cut--
	}
	return s[:cut]
}

func (r *Recorder) loop() {
	defer r.wg.Done()
	ticker := time.NewTicker(flushPeriod)
	defer ticker.Stop()
	batch := make([]Record, 0, batchSize)

	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := r.insert(batch); err != nil {
			log.Printf("call history: insert %d rows: %v", len(batch), err)
		}
		batch = batch[:0]
	}

	for {
		select {
		case rec := <-r.ch:
			batch = append(batch, rec)
			if len(batch) >= batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-r.done:
			for {
				select {
				case rec := <-r.ch:
					batch = append(batch, rec)
				default:
					flush()
					return
				}
			}
		}
	}
}

func (r *Recorder) insert(batch []Record) error {
	tx, err := r.db.Begin()
	if err != nil {
		return err
	}
	stmt, err := tx.Prepare(`INSERT INTO call_history
        (ts, tool, ok, error, duration_ms, response_bytes, response_items,
         arg_json, principal_id, client_family, remote_addr, tool_mode,
         session_id, req_id)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
	if err != nil {
		tx.Rollback()
		return err
	}
	defer stmt.Close()
	for _, x := range batch {
		ok := 0
		if x.OK {
			ok = 1
		}
		if _, err := stmt.Exec(
			x.Ts, x.Tool, ok, x.Error, x.DurationMs, x.ResponseBytes,
			x.ResponseItems, x.ArgJSON, x.PrincipalID, x.ClientFamily,
			x.RemoteAddr, x.ToolMode, x.SessionID, x.ReqID,
		); err != nil {
			tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

// Filter selects rows for Query. Zero values mean "no restriction".
type Filter struct {
	Tool      string
	OK        *bool
	Principal string
	Since     string
	Until     string
	Limit     int
	Offset    int
}

// Query returns matching rows (newest first) and the total count.
func (r *Recorder) Query(f Filter) ([]Record, int, error) {
	if r == nil {
		return nil, 0, nil
	}
	var where []string
	var args []interface{}
	add := func(clause string, v interface{}) {
		where = append(where, clause)
		args = append(args, v)
	}
	if strings.TrimSpace(f.Tool) != "" {
		add("tool = ?", strings.TrimSpace(f.Tool))
	}
	if f.OK != nil {
		if *f.OK {
			where = append(where, "ok = 1")
		} else {
			where = append(where, "ok = 0")
		}
	}
	if strings.TrimSpace(f.Principal) != "" {
		add("principal_id = ?", strings.TrimSpace(f.Principal))
	}
	if strings.TrimSpace(f.Since) != "" {
		add("ts >= ?", strings.TrimSpace(f.Since))
	}
	if strings.TrimSpace(f.Until) != "" {
		add("ts <= ?", strings.TrimSpace(f.Until))
	}
	whereClause := ""
	if len(where) > 0 {
		whereClause = " WHERE " + strings.Join(where, " AND ")
	}

	var total int
	if err := r.db.QueryRow("SELECT count(*) FROM call_history"+whereClause, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	offset := f.Offset
	if offset < 0 {
		offset = 0
	}

	rows, err := r.db.Query(
		`SELECT id, ts, tool, ok, error, duration_ms, response_bytes,
                response_items, arg_json, principal_id, client_family,
                remote_addr, tool_mode, session_id, req_id
         FROM call_history`+whereClause+
			` ORDER BY id DESC LIMIT ? OFFSET ?`,
		append(args, limit, offset)...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	items := make([]Record, 0, limit)
	for rows.Next() {
		var x Record
		var ok int
		var errStr, arg, principal, family, addr, mode, sid, rid sql.NullString
		var dur, rbytes, ritems sql.NullInt64
		if err := rows.Scan(&x.ID, &x.Ts, &x.Tool, &ok, &errStr, &dur, &rbytes,
			&ritems, &arg, &principal, &family, &addr, &mode, &sid, &rid); err != nil {
			return nil, 0, err
		}
		x.OK = ok == 1
		x.Error = errStr.String
		x.DurationMs = dur.Int64
		x.ResponseBytes = int(rbytes.Int64)
		x.ResponseItems = int(ritems.Int64)
		x.ArgJSON = arg.String
		x.PrincipalID = principal.String
		x.ClientFamily = family.String
		x.RemoteAddr = addr.String
		x.ToolMode = mode.String
		x.SessionID = sid.String
		x.ReqID = rid.String
		items = append(items, x)
	}
	return items, total, rows.Err()
}

// Dropped returns how many records were discarded because the queue was full.
func (r *Recorder) Dropped() uint64 {
	if r == nil {
		return 0
	}
	return atomic.LoadUint64(&r.dropped)
}

func (r *Recorder) pruneLoop() {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			r.prune()
		case <-r.done:
			return
		}
	}
}

// prune keeps only the newest maxRows rows.
func (r *Recorder) prune() {
	_, err := r.db.Exec(
		`DELETE FROM call_history
         WHERE id <= (SELECT id FROM call_history ORDER BY id DESC LIMIT 1 OFFSET ?)`,
		maxRows)
	if err != nil {
		log.Printf("call history: prune: %v", err)
	}
}

// UsageSnapshot is one persisted snapshot of the usage metrics, stored as the
// raw JSON produced by usage.Collector.Snapshot().
type UsageSnapshot struct {
	Ts   string `json:"ts"`
	Data string `json:"data"`
}

// RecordUsage keeps only the latest snapshot: it clears the table and writes
// one row, so the history page always shows a single up-to-date usage summary.
func (r *Recorder) RecordUsage(ts string, data []byte) error {
	if r == nil {
		return nil
	}
	if ts == "" {
		ts = time.Now().UTC().Format(tsLayout)
	}
	if _, err := r.db.Exec("DELETE FROM usage_snapshot"); err != nil {
		return err
	}
	_, err := r.db.Exec("INSERT OR REPLACE INTO usage_snapshot(ts, data) VALUES(?, ?)", ts, string(data))
	return err
}

// ListUsage returns the newest usage snapshots (newest first).
func (r *Recorder) ListUsage(limit int) ([]UsageSnapshot, error) {
	if r == nil {
		return nil, nil
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	rows, err := r.db.Query("SELECT ts, data FROM usage_snapshot ORDER BY ts DESC LIMIT ?", limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]UsageSnapshot, 0, limit)
	for rows.Next() {
		var s UsageSnapshot
		if err := rows.Scan(&s.Ts, &s.Data); err != nil {
			return nil, err
		}
		items = append(items, s)
	}
	return items, rows.Err()
}

// Close flushes pending records and closes the database.
func (r *Recorder) Close() error {
	if r == nil {
		return nil
	}
	if r.closed.Swap(true) {
		return nil
	}
	close(r.done)
	r.wg.Wait()
	return r.db.Close()
}
