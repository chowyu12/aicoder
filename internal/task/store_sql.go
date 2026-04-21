package task

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SQLStore is a database/sql-backed Store. It's written against the SQL
// subset both MySQL 5.7+/8.x and SQLite (modernc driver) understand:
//   - `?` positional placeholders
//   - generic DATETIME/TEXT for timestamps (read back via time.Time)
//   - AUTO_INCREMENT vs AUTOINCREMENT hidden behind the CREATE TABLE DDL
//
// Invariants worth flagging:
//   - Transition runs in a transaction, issues a CAS UPDATE keyed on
//     state_version, and reads the freshly-updated row back before COMMIT
//     so the caller sees monotonic StateVersion.
//   - The event log is append-only; task_events.id is allocated by the DB
//     and surfaced back via LastInsertId (both drivers support it).
//   - All writes use UTC time. Mixing timezones across rows in a single
//     table is a recipe for subtle bugs, and task ordering is naturally
//     UTC anyway.
//
// Concurrency:
//   - A single *sql.DB is safe for many goroutines; we don't keep any
//     store-wide state beyond that handle.
//   - Heartbeat intentionally does NOT run inside a transaction — it's
//     best-effort, and the Janitor tolerates stale reads by retrying.
type SQLStore struct {
	db *sql.DB
	// Now is swappable for deterministic tests.
	Now func() time.Time
}

// NewSQLStore wraps an *sql.DB. The schema must already exist; call
// EnsureSchema explicitly (or use a migration tool) before handing the DB
// to the store. Keeping schema creation outside the constructor lets
// production deployments own migrations without fighting this code.
func NewSQLStore(db *sql.DB) *SQLStore {
	return &SQLStore{db: db, Now: func() time.Time { return time.Now().UTC() }}
}

// EnsureSchema runs the supplied DDL as a single batch. Use SchemaMySQL or
// SchemaSQLite. Split on `;` so we can accept drivers that don't allow
// multi-statement execution (SQLite via modernc is one of them).
func EnsureSchema(ctx context.Context, db *sql.DB, schema string) error {
	for _, stmt := range splitStatements(schema) {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("task: ensure schema: %w (stmt=%.64q)", err, stmt)
		}
	}
	return nil
}

// splitStatements splits a DDL blob on top-level `;`. It's intentionally
// naive: the DDL we ship doesn't contain strings with semicolons, so no
// state machine is needed. If you ever add triggers or stored procedures
// here, switch to a real parser.
func splitStatements(ddl string) []string {
	var out []string
	for _, raw := range strings.Split(ddl, ";") {
		stmt := strings.TrimSpace(raw)
		if stmt != "" {
			out = append(out, stmt)
		}
	}
	return out
}

// --- Create -----------------------------------------------------------------

func (s *SQLStore) Create(ctx context.Context, t *Task) (*Task, error) {
	if t == nil || t.ID == "" {
		return nil, ErrTaskNotFound
	}
	now := s.now()
	stored := cloneTask(t)
	stored.State = StateCreated
	stored.StateVersion = 1
	stored.CreatedAt = now
	stored.UpdatedAt = now
	stored.HeartbeatAt = nil

	metaJSON, err := encodeMetadata(stored.Metadata)
	if err != nil {
		return nil, err
	}

	const q = `INSERT INTO tasks
	(id, repo, base_ref, kind, title, prompt, state, state_version, revision,
	 plan_json, plan_session_id, apply_result_json, fail_reason, metadata_json,
	 created_at, updated_at, heartbeat_at)
	VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`

	if _, err := s.db.ExecContext(ctx, q,
		stored.ID, stored.Repo, stored.BaseRef, stored.Kind, stored.Title,
		stored.Prompt, string(stored.State), stored.StateVersion, stored.Revision,
		nullableBytes(stored.PlanJSON), stored.PlanSessionID,
		nullableBytes(stored.ApplyResultJSON),
		nullableString(stored.FailReason), nullableString(metaJSON),
		stored.CreatedAt, stored.UpdatedAt, nil,
	); err != nil {
		if isUniqueViolation(err) {
			return nil, ErrDuplicateTask
		}
		return nil, fmt.Errorf("task: create: %w", err)
	}
	return cloneTask(stored), nil
}

// --- Get --------------------------------------------------------------------

func (s *SQLStore) Get(ctx context.Context, id string) (*Task, error) {
	return s.getOne(ctx, s.db, id)
}

// getOne is used by Get and by Transition; accepts any Querier so the latter
// can run inside a transaction.
func (s *SQLStore) getOne(ctx context.Context, q querier, id string) (*Task, error) {
	const sqlStr = `SELECT id, repo, base_ref, kind, title, prompt, state, state_version, revision,
		plan_json, plan_session_id, apply_result_json, fail_reason, metadata_json,
		created_at, updated_at, heartbeat_at
		FROM tasks WHERE id = ?`
	row := q.QueryRowContext(ctx, sqlStr, id)
	t, err := scanTask(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrTaskNotFound
	}
	return t, err
}

// --- Transition -------------------------------------------------------------

// Transition does the full CAS-and-append atomically.
//
// Flow inside one tx:
//  1. SELECT current row (by id). Missing → ErrTaskNotFound.
//  2. If current.StateVersion != expectVersion → ErrStateVersionMismatch.
//  3. Apply mutate() on a cloned Task, bump StateVersion and UpdatedAt.
//  4. UPDATE tasks ... WHERE id=? AND state_version=expected. RowsAffected==0
//     means we lost a race between SELECT and UPDATE → ErrStateVersionMismatch.
//  5. INSERT INTO task_events. LastInsertId fills TaskEvent.ID.
//  6. COMMIT.
//
// Defensive: we do NOT rely on the in-row SELECT alone — the CAS happens in
// the UPDATE, because two callers with the same snapshot could both reach
// step 4, and only one WHERE state_version = ? will match.
func (s *SQLStore) Transition(ctx context.Context, id string, expectVersion int64, to TaskState,
	evt Event, actor string, payload []byte, mutate func(*Task)) (*Task, *TaskEvent, error) {

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("task: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := s.getOne(ctx, tx, id)
	if err != nil {
		return nil, nil, err
	}
	if cur.StateVersion != expectVersion {
		return nil, nil, ErrStateVersionMismatch
	}

	next := cloneTask(cur)
	if mutate != nil {
		mutate(next)
	}
	from := cur.State
	next.State = to
	next.StateVersion = cur.StateVersion + 1
	next.UpdatedAt = s.now()

	metaJSON, err := encodeMetadata(next.Metadata)
	if err != nil {
		return nil, nil, err
	}

	const updateQ = `UPDATE tasks SET
		repo=?, base_ref=?, kind=?, title=?, prompt=?,
		state=?, state_version=?, revision=?,
		plan_json=?, plan_session_id=?, apply_result_json=?,
		fail_reason=?, metadata_json=?, updated_at=?, heartbeat_at=?
		WHERE id=? AND state_version=?`

	res, err := tx.ExecContext(ctx, updateQ,
		next.Repo, next.BaseRef, next.Kind, next.Title, next.Prompt,
		string(next.State), next.StateVersion, next.Revision,
		nullableBytes(next.PlanJSON), next.PlanSessionID, nullableBytes(next.ApplyResultJSON),
		nullableString(next.FailReason), nullableString(metaJSON),
		next.UpdatedAt, nullableTime(next.HeartbeatAt),
		id, expectVersion,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("task: update: %w", err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return nil, nil, fmt.Errorf("task: rows affected: %w", err)
	}
	if rows == 0 {
		return nil, nil, ErrStateVersionMismatch
	}

	var payloadCopy []byte
	if len(payload) > 0 {
		payloadCopy = append([]byte(nil), payload...)
	}
	eventAt := s.now()

	const insertQ = `INSERT INTO task_events
		(task_id, from_state, to_state, event, actor, at, payload_json)
		VALUES (?,?,?,?,?,?,?)`
	evRes, err := tx.ExecContext(ctx, insertQ,
		id, string(from), string(to), string(evt), actor, eventAt, nullableBytes(payloadCopy),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("task: insert event: %w", err)
	}
	evID, _ := evRes.LastInsertId()

	if err := tx.Commit(); err != nil {
		return nil, nil, fmt.Errorf("task: commit: %w", err)
	}

	event := &TaskEvent{
		ID:      evID,
		TaskID:  id,
		From:    from,
		To:      to,
		Event:   evt,
		Actor:   actor,
		At:      eventAt,
		Payload: payloadCopy,
	}
	return cloneTask(next), cloneEvent(event), nil
}

// --- Heartbeat --------------------------------------------------------------

func (s *SQLStore) Heartbeat(ctx context.Context, id string, now time.Time) error {
	res, err := s.db.ExecContext(ctx, `UPDATE tasks SET heartbeat_at=? WHERE id=?`, now.UTC(), id)
	if err != nil {
		return fmt.Errorf("task: heartbeat: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrTaskNotFound
	}
	return nil
}

// --- ListByState ------------------------------------------------------------

func (s *SQLStore) ListByState(ctx context.Context, states []TaskState, limit int) ([]*Task, error) {
	if len(states) == 0 {
		return nil, nil
	}
	placeholders := make([]string, len(states))
	args := make([]any, 0, len(states)+1)
	for i, st := range states {
		placeholders[i] = "?"
		args = append(args, string(st))
	}
	q := `SELECT id, repo, base_ref, kind, title, prompt, state, state_version, revision,
		plan_json, plan_session_id, apply_result_json, fail_reason, metadata_json,
		created_at, updated_at, heartbeat_at
		FROM tasks WHERE state IN (` + strings.Join(placeholders, ",") + `)
		ORDER BY created_at ASC, id ASC`
	if limit > 0 {
		q += " LIMIT ?"
		args = append(args, limit)
	}

	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("task: list by state: %w", err)
	}
	defer rows.Close()

	var out []*Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// --- ListEvents -------------------------------------------------------------

func (s *SQLStore) ListEvents(ctx context.Context, taskID string) ([]*TaskEvent, error) {
	// Existence check so callers can tell "no events yet" apart from "no task".
	if _, err := s.Get(ctx, taskID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, task_id, from_state, to_state, event, actor, at, payload_json
		 FROM task_events WHERE task_id=? ORDER BY id ASC`, taskID)
	if err != nil {
		return nil, fmt.Errorf("task: list events: %w", err)
	}
	defer rows.Close()

	var out []*TaskEvent
	for rows.Next() {
		var (
			ev      TaskEvent
			from    string
			to      string
			evtName string
			at      timeCell
			payload []byte
		)
		if err := rows.Scan(&ev.ID, &ev.TaskID, &from, &to, &evtName, &ev.Actor, &at, &payload); err != nil {
			return nil, err
		}
		ev.From = TaskState(from)
		ev.To = TaskState(to)
		ev.Event = Event(evtName)
		ev.At = at.t
		if len(payload) > 0 {
			ev.Payload = append([]byte(nil), payload...)
		}
		out = append(out, &ev)
	}
	return out, rows.Err()
}

// --- helpers ----------------------------------------------------------------

func (s *SQLStore) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now().UTC()
}

// querier lets getOne share between *sql.DB and *sql.Tx without generics.
type querier interface {
	QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row
}

// scanner is the minimal surface both *sql.Row and *sql.Rows expose.
type scanner interface {
	Scan(dest ...any) error
}

// scanTask reads a full task row. Null columns are translated back to
// zero values / nil pointers so higher layers don't need to care.
//
// We scan timestamps through timeCell / nullTimeCell because modernc/sqlite
// emits DATETIME columns as RFC3339 strings; the MySQL driver, with
// parseTime=true in the DSN, delivers them as time.Time. Both land cleanly
// in the custom Scan implementations below.
func scanTask(sc scanner) (*Task, error) {
	var (
		t           Task
		stateStr    string
		planJSON    []byte
		applyJSON   []byte
		failReason  sql.NullString
		metaJSON    sql.NullString
		createdAt   timeCell
		updatedAt   timeCell
		heartbeatAt nullTimeCell
	)
	if err := sc.Scan(
		&t.ID, &t.Repo, &t.BaseRef, &t.Kind, &t.Title, &t.Prompt,
		&stateStr, &t.StateVersion, &t.Revision,
		&planJSON, &t.PlanSessionID, &applyJSON,
		&failReason, &metaJSON,
		&createdAt, &updatedAt, &heartbeatAt,
	); err != nil {
		return nil, err
	}
	t.State = TaskState(stateStr)
	t.CreatedAt = createdAt.t
	t.UpdatedAt = updatedAt.t
	if heartbeatAt.valid {
		hb := heartbeatAt.t
		t.HeartbeatAt = &hb
	}
	if len(planJSON) > 0 {
		t.PlanJSON = append([]byte(nil), planJSON...)
	}
	if len(applyJSON) > 0 {
		t.ApplyResultJSON = append([]byte(nil), applyJSON...)
	}
	if failReason.Valid {
		t.FailReason = failReason.String
	}
	if metaJSON.Valid && metaJSON.String != "" {
		meta := map[string]string{}
		if err := json.Unmarshal([]byte(metaJSON.String), &meta); err == nil {
			t.Metadata = meta
		}
	}
	return &t, nil
}

// timeCell / nullTimeCell are sql.Scanner adapters that accept both
// time.Time (MySQL driver with parseTime=true) and RFC3339(Nano) / ISO8601
// strings (modernc/sqlite). Centralizing the tolerance here keeps the row
// scans readable.
type timeCell struct{ t time.Time }

func (c *timeCell) Scan(v any) error {
	switch x := v.(type) {
	case nil:
		c.t = time.Time{}
	case time.Time:
		c.t = x
	case []byte:
		return c.Scan(string(x))
	case string:
		parsed, err := parseSQLTime(x)
		if err != nil {
			return err
		}
		c.t = parsed
	default:
		return fmt.Errorf("task: timeCell: unsupported scan type %T", v)
	}
	return nil
}

type nullTimeCell struct {
	t     time.Time
	valid bool
}

func (c *nullTimeCell) Scan(v any) error {
	if v == nil {
		c.valid = false
		return nil
	}
	var inner timeCell
	if err := inner.Scan(v); err != nil {
		return err
	}
	if inner.t.IsZero() {
		c.valid = false
		return nil
	}
	c.t, c.valid = inner.t, true
	return nil
}

// parseSQLTime accepts the several formats timestamp columns come back in:
//   - RFC3339 / RFC3339Nano (modernc/sqlite via datetime())
//   - "2006-01-02 15:04:05(.999999999)(Z07:00)" (modernc/sqlite raw TEXT)
//   - empty string treated as zero
func parseSQLTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	formats := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999 -0700 MST",
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	}
	var lastErr error
	for _, f := range formats {
		if t, err := time.Parse(f, s); err == nil {
			return t, nil
		} else {
			lastErr = err
		}
	}
	return time.Time{}, fmt.Errorf("task: parse time %q: %w", s, lastErr)
}

func encodeMetadata(m map[string]string) (string, error) {
	if len(m) == 0 {
		return "", nil
	}
	b, err := json.Marshal(m)
	if err != nil {
		return "", fmt.Errorf("task: marshal metadata: %w", err)
	}
	return string(b), nil
}

// nullable* turn empty values into the SQL NULL sentinel so we distinguish
// "unset" from "empty string"/"zero time"/"empty blob" in the database.
func nullableBytes(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return b
}

func nullableString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullableTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC()
}

// isUniqueViolation sniffs driver-specific "duplicate key" / "unique
// constraint" errors without importing driver packages. We check error
// messages by substring because each driver surfaces a different struct.
// If this ever gets ambiguous, add a proper errors.As case per driver.
func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "UNIQUE constraint failed") || // SQLite / modernc
		strings.Contains(msg, "Duplicate entry") || // MySQL 1062
		strings.Contains(msg, "duplicate key")
}
