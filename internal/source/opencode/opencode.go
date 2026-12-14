package opencode

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/rodneyosodo/clacks/internal/record"
	_ "modernc.org/sqlite"
)

// schema describes the opencode table layout of one major version. v2 renamed
// `session` to `session_v2` and dropped `todo`. Early 2.x folded `part` rows
// into `session_message.data`, but since 2.4.0 assistant parts are their own
// rows in `session_part` and the message `data.content` is empty, so the
// synced table set differs per version even though the record stream is
// identical.
type schema struct {
	major       int
	tables      []string // synced tables, parents before children
	session     string
	message     string
	part        string
	sessionPart string // v2 part rows; empty when the database has no such table
	todo        string
}

var (
	schemaV1 = &schema{
		major:   1,
		tables:  []string{"project", "session", "message", "part", "todo"},
		session: "session",
		message: "message",
		part:    "part",
		todo:    "todo",
	}
	schemaV2 = &schema{
		major:       2,
		tables:      []string{"project", "session_v2", "session_message", "session_part"},
		session:     "session_v2",
		message:     "session_message",
		sessionPart: "session_part",
	}
)

// Source adapts opencode's SQLite storage to the sync record stream.
type Source struct {
	DBPath           string
	Since            int64 // only emit rows with time_updated > Since on first upload
	PropagateDeletes bool
	PathMap          [][2]string // from -> to prefix rules
	Version          string      // opencode version stamped on changes
	LocalHome        string
	Store            *record.Store // optional, for echo suppression on standalone Apply
	Warns            []string
	deferred         []record.Change // session_part changes skipped for lack of the table in the most recent Apply
}

// Tag implements source.Source.
func (s *Source) Tag() string { return "opencode" }

// Warnings returns the warnings recorded by the most recent Apply. The sync
// layer logs them; standalone callers (tests) read them directly.
func (s *Source) Warnings() []string { return s.Warns }

// DeferredSkips returns the changes skipped by the most recent Apply only
// because this database (opencode 2.x without the session_part table) cannot
// hold them yet. The sync layer must not advance its applied cursor past
// records containing these, so they replay once the database gains the
// table (e.g. after upgrading opencode).
func (s *Source) DeferredSkips() []record.Change { return s.deferred }

func openRO(ctx context.Context, path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	db.SetMaxOpenConns(1)
	_, _ = db.ExecContext(ctx, "PRAGMA busy_timeout=5000;")
	if err := db.PingContext(ctx); err != nil {
		db.Close()

		return nil, fmt.Errorf("open %s: %w", path, err)
	}

	return db, nil
}

func openRW(ctx context.Context, path string) (*sql.DB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	db, err := sql.Open("sqlite", path+"?cache=shared")
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, "PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON;"); err != nil {
		db.Close()

		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	if err := db.PingContext(ctx); err != nil {
		db.Close()

		return nil, fmt.Errorf("open %s: %w", path, err)
	}

	return db, nil
}

// siblingDBs lists other opencode*.db files next to path. opencode uses
// per-channel filenames (opencode-<channel>.db for non-latest/beta installs,
// see `opencode debug paths db`), so the live database is often a sibling of
// the default path.
func siblingDBs(path string) []string {
	dir := filepath.Dir(path)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	base := filepath.Base(path)
	var out []string
	for _, e := range entries {
		n := e.Name()
		if n != base && strings.HasPrefix(n, "opencode") && strings.HasSuffix(n, ".db") {
			out = append(out, filepath.Join(dir, n))
		}
	}
	sort.Strings(out)

	return out
}

func siblingHint(path string) string {
	sibs := siblingDBs(path)
	if len(sibs) == 0 {
		return ""
	}

	return fmt.Sprintf("; other opencode databases here: %s (set [sources.opencode] path to the one opencode uses — see `opencode debug paths db`)", strings.Join(sibs, ", "))
}

// rowToChange converts a scanned row map into a Change. The map is adopted
// as the change's Columns (callers build a fresh map per row), not copied.
func rowToChange(table string, row map[string]any, version string) (record.Change, bool) {
	tu := toInt64(row["time_updated"])
	pk := pkOf(table, row)
	if pk == "" {
		return record.Change{}, false
	}

	return record.Change{Table: table, PK: pk, TimeUpdated: tu, Columns: row, Version: version}, true
}

func pkOf(table string, row map[string]any) string {
	switch table {
	case "todo":
		sid, _ := row["session_id"].(string)
		if sid == "" {
			return ""
		}

		return sid + ":" + strconv.FormatInt(toInt64(row["position"]), 10)
	case "session_part":
		mid, _ := row["message_id"].(string)
		if mid == "" {
			return ""
		}

		return mid + ":" + strconv.FormatInt(toInt64(row["ordinal"]), 10)
	default:
		id, _ := row["id"].(string)

		return id
	}
}

// toInt64 coerces the driver values SQLite hands back (int64, []byte, string)
// into an integer. Unparseable values become 0. The string/[]byte path is a
// hand parser: fmt.Sscan (reflection over a fresh string copy) was the slow
// path for text-typed integer columns.
func toInt64(v any) int64 {
	switch t := v.(type) {
	case int64:
		return t
	case int:
		return int64(t)
	case float64:
		return int64(t)
	case []byte:
		return parseLeadingInt(string(t))
	case string:
		return parseLeadingInt(t)
	default:
		return 0
	}
}

// parseLeadingInt parses an optional sign and leading digits, like the
// leading-number behaviour of fmt.Sscan on a plain decimal. Leading
// whitespace is skipped, as Sscan does: SQLite may hand back text-typed
// integers like " 42", and returning 0 would corrupt compound PKs.
func parseLeadingInt(s string) int64 {
	i := 0
	for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r' || s[i] == '\v' || s[i] == '\f') {
		i++
	}
	neg := false
	if i < len(s) && (s[i] == '-' || s[i] == '+') {
		neg = s[i] == '-'
		i++
	}
	// Accumulate the magnitude as uint64 with an overflow check against
	// the int64 range; out-of-range values return 0 (the previous
	// fmt.Sscan behaviour on overflow) rather than wrapping to a wrong
	// row's compound key.
	limit := uint64(maxInt64)
	if neg {
		limit++
	}
	var n uint64
	digits := 0
	for ; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			break
		}
		d := uint64(c - '0')
		if n > (limit-d)/10 {
			return 0
		}
		n = n*10 + d
		digits++
	}
	if digits == 0 {
		return 0
	}
	if neg {
		if n == uint64(maxInt64)+1 {
			return minInt64
		}

		return -int64(n)
	}

	return int64(n)
}

const (
	maxInt64 = int64(^uint64(0) >> 1)
	minInt64 = -maxInt64 - 1
)

// querier is the read surface shared by *sql.DB and *sql.Tx, so Scan can
// run every read inside one read transaction (a single WAL snapshot)
// while Apply and ListSessions keep using the DB handle.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// resolveSchema identifies the opencode major version from its table names and
// verifies every table clacks needs is present. We deliberately do NOT create
// the tables ourselves: opencode owns its schema via drizzle migrations, and
// pre-creating a subset would collide with them.
func resolveSchema(ctx context.Context, db querier, path string) (*schema, error) {
	rows, err := db.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type='table'`)
	if err != nil {
		return nil, fmt.Errorf("opencode database at %s: %w", path, err)
	}
	defer rows.Close()
	have := map[string]bool{}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, fmt.Errorf("opencode database at %s: %w", path, err)
		}
		have[n] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("opencode database at %s: %w", path, err)
	}

	// Checked in this order because a v1 database already carries
	// `session_message`, so its presence means nothing on its own.
	sc := schemaV1
	if have["session_v2"] {
		sc = schemaV2
		if !have["session_part"] {
			// Older 2.x databases predate the session_part table. Sync
			// without it rather than failing: part rows arriving later
			// are skipped with a warning on such a machine.
			clone := *schemaV2
			clone.tables = slices.DeleteFunc(slices.Clone(schemaV2.tables), func(t string) bool { return t == "session_part" })
			clone.sessionPart = ""
			sc = &clone
		}
	}
	for _, t := range sc.tables {
		if !have[t] {
			return nil, fmt.Errorf("opencode database at %s is not initialised (missing table %q, opencode %d schema)%s: launch opencode once so it creates its tables, then run clacks sync again", path, t, sc.major, siblingHint(path))
		}
	}
	if !have["session"] && !have["session_v2"] {
		return nil, fmt.Errorf("opencode database at %s is not initialised (no session table, expected %s or session_v2)%s: launch opencode once so it creates its tables, then run clacks sync again", path, sc.session, siblingHint(path))
	}

	return sc, nil
}

// queryRows runs q and returns rows as column maps.
func queryRows(ctx context.Context, db querier, q string, args ...any) ([]map[string]any, error) {
	var out []map[string]any
	err := forEachRow(ctx, db, q, func(cols []string, vals []any) error {
		m := make(map[string]any, len(cols))
		for i, c := range cols {
			m[c] = vals[i]
		}
		out = append(out, m)

		return nil
	}, args...)
	if err != nil {
		return nil, err
	}

	return out, nil
}

// forEachRow streams q's rows into visit, reusing one scan buffer across
// rows instead of allocating a value slice per row. visit must not retain
// vals itself; it may retain the values it copies into its own structures.
func forEachRow(ctx context.Context, db querier, q string, visit func(cols []string, vals []any) error, args ...any) error {
	rows, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		if err := visit(cols, vals); err != nil {
			return err
		}
	}

	return rows.Err()
}

// colIndex returns the index of name in cols, or -1.
func colIndex(cols []string, name string) int {
	for i, c := range cols {
		if c == name {
			return i
		}
	}

	return -1
}

// childPK computes a child row's PK from its column values by kind:
// 0 = id, 1 = todo (session_id:position), 2 = session_part
// (message_id:ordinal). Empty when the PK parts are missing.
func childPK(kind int, vals []any, idIdx, sidIdx, posIdx, midIdx, ordIdx int) string {
	switch kind {
	case 1:
		if sidIdx >= 0 && posIdx >= 0 {
			if sid, _ := vals[sidIdx].(string); sid != "" {
				return sid + ":" + strconv.FormatInt(toInt64(vals[posIdx]), 10)
			}
		}
	case 2:
		if midIdx >= 0 && ordIdx >= 0 {
			if mid, _ := vals[midIdx].(string); mid != "" {
				return mid + ":" + strconv.FormatInt(toInt64(vals[ordIdx]), 10)
			}
		}
	default:
		if idIdx >= 0 {
			pk, _ := vals[idIdx].(string)

			return pk
		}
	}

	return ""
}

// scanChildrenBulk emits the rows of every child table this schema
// version has for the given sessions that pass the same filters the
// session path applies (time_updated after since and after the row's
// recorded version). v2 has no todo; its part rows live in session_part
// (when the database has that table), so the empty table names are
// skipped. Rows are streamed in chunked IN queries and filtered before
// any column map is built, so an unchanged child costs no map allocation.
// The previous per-session queries (one SELECT per table per session,
// ordered per session) are replaced by bulk queries: the final output
// order is restored by sortChanges, so no ORDER BY is needed here.
func scanChildrenBulk(ctx context.Context, db querier, sc *schema, sids []string, since int64, versions map[string]int64, version string, emit func(record.Change)) error {
	children := []struct{ table string }{
		{sc.message},
		{sc.part},
		{sc.sessionPart},
		{sc.todo},
	}
	chunks := chunkStrings(sids)
	for _, c := range children {
		if c.table == "" {
			continue
		}
		if !isSafeIdent(c.table) {
			return fmt.Errorf("unsafe table identifier %q", c.table)
		}
		// PK kind resolved once per table: 0 = id, 1 = todo, 2 = session_part.
		kind := 0
		switch c.table {
		case "todo":
			kind = 1
		case "session_part":
			kind = 2
		}
		// Column indices are resolved once per table, on the first row.
		init := false
		var tuIdx, idIdx, sidIdx, posIdx, midIdx, ordIdx int
		for _, chunk := range chunks {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			placeholders, args := inPlaceholders(chunk)
			if err := forEachRow(ctx, db, `SELECT * FROM `+c.table+` WHERE session_id IN (`+placeholders+`)`, func(cols []string, vals []any) error {
				if !init {
					tuIdx = colIndex(cols, "time_updated")
					idIdx = colIndex(cols, "id")
					sidIdx = colIndex(cols, "session_id")
					posIdx = colIndex(cols, "position")
					midIdx = colIndex(cols, "message_id")
					ordIdx = colIndex(cols, "ordinal")
					init = true
				}
				var tu int64
				if tuIdx >= 0 {
					tu = toInt64(vals[tuIdx])
				}
				if tu <= since {
					return nil
				}
				pk := childPK(kind, vals, idIdx, sidIdx, posIdx, midIdx, ordIdx)
				if pk == "" {
					return nil
				}
				if known, ok := versions[record.VersionKey(c.table, pk)]; ok && tu <= known {
					return nil
				}
				row := make(map[string]any, len(cols))
				for i, name := range cols {
					row[name] = vals[i]
				}
				emit(record.Change{Table: c.table, PK: pk, TimeUpdated: tu, Columns: row, Version: version})

				return nil
			}, args...); err != nil {
				return err
			}
		}
	}

	return nil
}

// chunkStrings splits ids into consecutive chunks of at most 500,
// sharing the backing array. 500 keeps IN lists well under SQLite's
// bound-parameter limit at every call site.
func chunkStrings(ids []string) [][]string {
	const size = 500

	var chunks [][]string
	for i := 0; i < len(ids); i += size {
		chunks = append(chunks, ids[i:min(i+size, len(ids))])
	}

	return chunks
}

// childIndex answers "did this unchanged session's children change?" for
// the candidate sessions of one Scan. Work stays proportional to the
// candidate set: small sets use per-session scoped lookups (an index probe
// per table), large sets use grouped queries restricted to the candidate
// IDs (chunked IN lists). Scanning a whole child history to answer for one
// session selected by `since` was the disproportionate case this replaces.
type childIndex struct {
	maxTU         map[string]map[string]int64 // table -> session id -> max time_updated (bulk mode)
	unemittedPart map[string]bool             // session ids with an unemitted session_part row (bulk mode)

	// Scoped mode (small candidate sets): answer per session with queries.
	scoped   bool
	db       querier
	sc       *schema
	versions map[string]int64
}

// scopedChildLimit is the candidate count at or below which per-session
// scoped lookups beat grouped scans.
const scopedChildLimit = 32

func buildChildIndex(ctx context.Context, db querier, sc *schema, versions map[string]int64, candidates []string) (*childIndex, error) {
	idx := &childIndex{
		maxTU:         map[string]map[string]int64{},
		unemittedPart: map[string]bool{},
		db:            db,
		sc:            sc,
		versions:      versions,
	}
	if len(candidates) <= scopedChildLimit {
		idx.scoped = true

		return idx, nil
	}
	sorted := append([]string(nil), candidates...)
	sort.Strings(sorted)
	chunks := chunkStrings(sorted)
	for _, table := range []string{sc.message, sc.part, sc.todo} {
		if table == "" {
			continue
		}
		if !isSafeIdent(table) {
			return nil, fmt.Errorf("unsafe table identifier %q", table)
		}
		m := map[string]int64{}
		for _, chunk := range chunks {
			placeholders, args := inPlaceholders(chunk)
			q := `SELECT session_id, MAX(time_updated) FROM ` + table + ` WHERE session_id IN (` + placeholders + `) GROUP BY session_id`
			if err := forEachRow(ctx, db, q, func(_ []string, vals []any) error {
				if sid, _ := vals[0].(string); sid != "" {
					m[sid] = toInt64(vals[1])
				}

				return nil
			}, args...); err != nil {
				return nil, err
			}
		}
		idx.maxTU[table] = m
	}
	if sc.sessionPart != "" {
		if err := idx.buildSessionPart(ctx, db, sc, versions, chunks); err != nil {
			return nil, err
		}
	}

	return idx, nil
}

// inPlaceholders renders "?,?,?" and the []any args for a chunk of IDs.
func inPlaceholders(chunk []string) (string, []any) {
	args := make([]any, len(chunk))
	for i, id := range chunk {
		args[i] = id
	}
	if len(chunk) == 0 {
		return "", args
	}
	var b strings.Builder
	b.Grow(len(chunk)*2 - 1)
	for i := range chunk {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('?')
	}

	return b.String(), args
}

// buildSessionPart fills maxTU and unemittedPart from streaming passes over
// session_part restricted to the candidate chunks.
func (idx *childIndex) buildSessionPart(ctx context.Context, db querier, sc *schema, versions map[string]int64, chunks [][]string) error {
	if !isSafeIdent(sc.sessionPart) {
		return fmt.Errorf("unsafe table identifier %q", sc.sessionPart)
	}
	m := map[string]int64{}
	for _, chunk := range chunks {
		placeholders, args := inPlaceholders(chunk)
		q := `SELECT session_id, message_id, ordinal, time_updated FROM ` + sc.sessionPart + ` WHERE session_id IN (` + placeholders + `)`
		if err := forEachRow(ctx, db, q, func(_ []string, vals []any) error {
			sid, _ := vals[0].(string)
			if sid == "" {
				return nil
			}
			if tu := toInt64(vals[3]); tu > m[sid] {
				m[sid] = tu
			}
			mid, _ := vals[1].(string)
			pk := mid + ":" + strconv.FormatInt(toInt64(vals[2]), 10)
			if _, ok := versions[record.VersionKey(sc.sessionPart, pk)]; !ok {
				idx.unemittedPart[sid] = true
			}

			return nil
		}, args...); err != nil {
			return err
		}
	}
	idx.maxTU[sc.sessionPart] = m

	return nil
}

// errStopIteration aborts a forEachRow scan early (scoped unemitted-part
// probe found its answer).
var errStopIteration = errors.New("stop iteration")

// changed reports whether the session's children need scanning even though
// the session row itself is unchanged since the last sync: either a child
// row's time_updated is newer than the synced session version (child-only
// update), or a session_part row exists that was never emitted (a session
// synced before clacks synced session_part, whose parts must still be
// picked up after upgrading clacks).
func (idx *childIndex) changed(ctx context.Context, sid string, after int64) (bool, error) {
	if !idx.scoped {
		for _, table := range []string{idx.sc.message, idx.sc.part, idx.sc.sessionPart, idx.sc.todo} {
			if table != "" && idx.maxTU[table][sid] > after {
				return true, nil
			}
		}

		return idx.unemittedPart[sid], nil
	}
	// Scoped mode: one indexed MAX probe per child table for this session.
	for _, table := range []string{idx.sc.message, idx.sc.part, idx.sc.sessionPart, idx.sc.todo} {
		if table == "" {
			continue
		}
		if !isSafeIdent(table) {
			return false, fmt.Errorf("unsafe table identifier %q", table)
		}
		var maxTU sql.NullInt64
		err := idx.db.QueryRowContext(ctx, `SELECT MAX(time_updated) FROM `+table+` WHERE session_id=?`, sid).Scan(&maxTU)
		if err != nil {
			return false, err
		}
		if maxTU.Valid && maxTU.Int64 > after {
			return true, nil
		}
	}
	if idx.sc.sessionPart == "" {
		return false, nil
	}
	if !isSafeIdent(idx.sc.sessionPart) {
		return false, fmt.Errorf("unsafe table identifier %q", idx.sc.sessionPart)
	}
	found := false
	err := forEachRow(ctx, idx.db, `SELECT message_id, ordinal FROM `+idx.sc.sessionPart+` WHERE session_id=?`, func(_ []string, vals []any) error {
		mid, _ := vals[0].(string)
		pk := mid + ":" + strconv.FormatInt(toInt64(vals[1]), 10)
		if _, ok := idx.versions[record.VersionKey(idx.sc.sessionPart, pk)]; !ok {
			found = true

			return errStopIteration
		}

		return nil
	}, sid)
	if err != nil && !errors.Is(err, errStopIteration) {
		return false, err
	}

	return found, nil
}

// rowExists reports whether a row with the table's primary key still exists.
func rowExists(ctx context.Context, db querier, table, pk string) (bool, error) {
	if !isSafeIdent(table) {
		return false, fmt.Errorf("unsafe table identifier %q", table)
	}
	pkCols, pkVals, err := pkColumns(table, pk, map[string]any{})
	if err != nil {
		return false, err
	}
	set := make([]string, len(pkCols))
	for i, c := range pkCols {
		set[i] = c + "=?"
	}
	var n int
	err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+table+` WHERE `+strings.Join(set, " AND "), pkVals...).Scan(&n)

	return n > 0, err
}

// emitRowsByID fetches SELECT * rows whose id is in ids (chunked IN
// queries) and hands each row, as a column map, to emit.
func emitRowsByID(ctx context.Context, db querier, table string, ids []string, emit func(row map[string]any)) error {
	for _, chunk := range chunkStrings(ids) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		placeholders, args := inPlaceholders(chunk)
		if err := forEachRow(ctx, db, `SELECT * FROM `+table+` WHERE id IN (`+placeholders+`)`, func(cols []string, vals []any) error {
			row := make(map[string]any, len(cols))
			for i, name := range cols {
				row[name] = vals[i]
			}
			emit(row)

			return nil
		}, args...); err != nil {
			return err
		}
	}

	return nil
}

// sessHeader is one dirty-session header row: just enough to classify
// the session without materialising a column map per session.
type sessHeader struct {
	id     string
	projID string
	tu     int64
}

// Scan implements source.Source: local opencode.db -> changes.
func (s *Source) Scan(ctx context.Context, versions map[string]int64) ([]record.Change, error) {
	if err := s.checkDB(); err != nil {
		return nil, err
	}
	gdb, err := openRO(ctx, s.DBPath)
	if err != nil {
		return nil, err
	}
	defer gdb.Close()
	// One read transaction for the whole scan: every read below sees the
	// same WAL snapshot, so a session update or child commit landing
	// mid-scan cannot split a session row from its children (or hide a
	// session-only update) within this scan. It is picked up reliably by
	// the next scan regardless, since `since` is a fixed filter and row
	// versions advance per row.
	tx, err := gdb.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	db := tx
	sc, err := resolveSchema(ctx, db, s.DBPath)
	if err != nil {
		return nil, err
	}

	since := s.Since
	var out []record.Change

	// Dirty session headers drive the scan (uses existing time_updated
	// ordering; no new indexes on opencode's schema). Streamed into a
	// small struct slice instead of one column map per session.
	var headers []sessHeader
	if err := forEachRow(ctx, db, `SELECT id, project_id, time_updated FROM `+sc.session+` WHERE time_updated > ? ORDER BY time_updated ASC`, func(_ []string, vals []any) error {
		sid, _ := vals[0].(string)
		if sid == "" {
			return nil
		}
		projID, _ := vals[1].(string)
		headers = append(headers, sessHeader{id: sid, projID: projID, tu: toInt64(vals[2])})

		return nil
	}, since); err != nil {
		return nil, err
	}
	// Session id set for delete detection. Only built when deletes
	// propagate (off by default).
	liveSessions := map[string]bool{}
	if s.PropagateDeletes {
		liveSessions, err = liveSessionIDs(ctx, db, sc)
		if err != nil {
			return nil, err
		}
	}

	emitIfNew := func(table string, row map[string]any) {
		ch, ok := rowToChange(table, row, s.Version)
		if !ok {
			return
		}
		if ch.TimeUpdated <= since {
			return
		}
		if known, ok := versions[record.VersionKey(table, ch.PK)]; ok && ch.TimeUpdated <= known {
			return
		}
		out = append(out, ch)
	}

	// Classify: changed sessions emit their full row plus children;
	// unchanged sessions only need the child-change pre-check below.
	// Project rows are emitted for projects clacks has never recorded
	// (the header's project is the full row's project in this snapshot,
	// so one set covers both).
	var changedSessions []string
	var unchangedIDs []string
	var unchangedKnown []int64
	neededProjects := map[string]bool{}
	seenProjects := map[string]bool{}
	for _, h := range headers {
		// One VersionKey lookup per distinct project, not per session:
		// steady scans classify every session in a handful of projects.
		if h.projID != "" && !seenProjects[h.projID] {
			seenProjects[h.projID] = true
			if _, ok := versions[record.VersionKey("project", h.projID)]; !ok {
				neededProjects[h.projID] = true
			}
		}
		if known, ok := versions[record.VersionKey(sc.session, h.id)]; ok && h.tu <= known {
			unchangedIDs = append(unchangedIDs, h.id)
			unchangedKnown = append(unchangedKnown, known)
		} else {
			changedSessions = append(changedSessions, h.id)
		}
	}

	// Project rows for never-recorded projects, and full rows for
	// changed sessions, fetched in chunks instead of one SELECT per row.
	if len(neededProjects) > 0 {
		projIDs := make([]string, 0, len(neededProjects))
		for id := range neededProjects {
			projIDs = append(projIDs, id)
		}
		sort.Strings(projIDs)
		if err := emitRowsByID(ctx, db, "project", projIDs, func(row map[string]any) { emitIfNew("project", row) }); err != nil {
			return nil, err
		}
	}
	if err := emitRowsByID(ctx, db, sc.session, changedSessions, func(row map[string]any) { emitIfNew(sc.session, row) }); err != nil {
		return nil, err
	}

	// Children: always for changed sessions; for unchanged sessions only
	// when the pre-check says a child moved (or a session_part row was
	// never emitted). The session row itself would be skipped by
	// emitIfNew in that case, so it is not re-emitted here.
	childSessions := changedSessions
	if len(unchangedIDs) > 0 {
		ci, err := buildChildIndex(ctx, db, sc, versions, unchangedIDs)
		if err != nil {
			return nil, err
		}
		for i, sid := range unchangedIDs {
			changed, err := ci.changed(ctx, sid, unchangedKnown[i])
			if err != nil {
				return nil, err
			}
			if changed {
				childSessions = append(childSessions, sid)
			}
		}
	}
	if len(childSessions) > 0 {
		if err := scanChildrenBulk(ctx, db, sc, childSessions, since, versions, s.Version, func(ch record.Change) { out = append(out, ch) }); err != nil {
			return nil, err
		}
	}

	// Deletes: tracked rows that are gone locally.
	if s.PropagateDeletes {
		dels, err := s.deleteChanges(ctx, db, sc, versions, liveSessions)
		if err != nil {
			return nil, err
		}
		out = append(out, dels...)
	}

	sortChanges(out, sc)

	return out, nil
}

// liveSessionIDs streams every session ID in the snapshot into a set.
func liveSessionIDs(ctx context.Context, db querier, sc *schema) (map[string]bool, error) {
	live := map[string]bool{}
	err := forEachRow(ctx, db, `SELECT id FROM `+sc.session, func(_ []string, vals []any) error {
		if id, _ := vals[0].(string); id != "" {
			live[id] = true
		}

		return nil
	})

	return live, err
}

// sortChanges orders changes parents-first (schema table order), then by
// time_updated, then PK.
func sortChanges(out []record.Change, sc *schema) {
	rank := make(map[string]int, len(sc.tables))
	for i, t := range sc.tables {
		rank[t] = i
	}
	slices.SortFunc(out, func(a, b record.Change) int {
		oi, ok := rank[a.Table]
		if !ok {
			oi = len(sc.tables)
		}
		oj, ok := rank[b.Table]
		if !ok {
			oj = len(sc.tables)
		}
		if oi != oj {
			return cmp.Compare(oi, oj)
		}
		if a.TimeUpdated != b.TimeUpdated {
			return cmp.Compare(a.TimeUpdated, b.TimeUpdated)
		}

		return cmp.Compare(a.PK, b.PK)
	})
}

// columnInfo describes one local table column.
type columnInfo struct {
	name       string
	notNull    bool
	hasDefault bool
	pk         bool
}

func tableInfo(ctx context.Context, db querier, table string) (map[string]columnInfo, error) {
	rows, err := db.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	info := map[string]columnInfo{}
	for rows.Next() {
		var cid int
		var name, typ string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			return nil, err
		}
		info[name] = columnInfo{name: name, notNull: notnull == 1, hasDefault: dflt.Valid, pk: pk > 0}
	}

	return info, rows.Err()
}

// RewritePath applies path_map rules, defaulting remote $HOME -> local $HOME.
func (s *Source) RewritePath(p string) string {
	for _, rule := range s.PathMap {
		if rule[0] != "" && strings.HasPrefix(p, rule[0]) {
			return rule[1] + strings.TrimPrefix(p, rule[0])
		}
	}

	return rewriteHome(p, s.home())
}

// rewriteHome maps a leading /home/<user> or /Users/<user> onto localHome.
func rewriteHome(p, localHome string) string {
	if localHome == "" || p == "" || p[0] != '/' {
		return p
	}
	rest := strings.TrimPrefix(p, "/")
	parts := strings.SplitN(rest, "/", 3)
	if len(parts) < 2 {
		return p
	}
	if parts[0] != "home" && parts[0] != "Users" {
		return p
	}
	if len(parts) == 2 {
		return localHome
	}

	return localHome + "/" + parts[2]
}

// Apply implements source.Source: changes -> local opencode.db.
func (s *Source) Apply(ctx context.Context, changes []record.Change) error {
	// Warnings and deferred skips describe this Apply only; the sync layer
	// drains them after each call.
	s.Warns = nil
	s.deferred = nil
	if len(changes) == 0 {
		return nil
	}
	if err := s.checkDB(); err != nil {
		return err
	}
	db, err := openRW(ctx, s.DBPath)
	if err != nil {
		return err
	}
	defer db.Close()
	sc, err := resolveSchema(ctx, db, s.DBPath)
	if err != nil {
		return err
	}

	infos, required, nullDefaults, err := tableInfos(ctx, db, sc)
	if err != nil {
		return err
	}

	ordered := orderChanges(changes, sc)

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	// Prepared multi-row upsert statements for this Apply's transaction:
	// one Exec per batch of same-shape rows instead of a SELECT + INSERT
	// per row through database/sql. (modernc.org/sqlite parses the SQL on
	// every Exec, so statements are prepared once per shape.)
	upsertCache := newUpsertCache()
	defer upsertCache.close()
	// Rows accumulate here until the table/shape changes, a project row
	// needs its worktree lookup (which must see earlier inserts in this
	// transaction — see localWorktree), a tombstone arrives, the batch
	// fills, or Apply ends.
	batch := &upsertBatch{}
	flush := func() error {
		if batch.rows == 0 {
			return nil
		}
		stmt, err := upsertCache.multiStmt(ctx, tx, batch) //nolint:sqlclosecheck // closed by upsertCache.close, deferred in Apply
		if err != nil {
			return fmt.Errorf("upsert %s %s: %w", batch.table, batch.firstPK, err)
		}
		if _, err := stmt.ExecContext(ctx, batch.vals...); err != nil {
			return fmt.Errorf("upsert %s %s: %w", batch.table, batch.firstPK, err)
		}
		batch.rows, batch.firstPK = 0, ""
		batch.vals = batch.vals[:0]

		return nil
	}
	// Row versions to echo-suppress, flushed in one transaction on the
	// clacks store after this transaction commits — previously one
	// autocommit on that store per applied change.
	// Existing local worktree per project id ("" = none found), so a
	// batch touching many sessions of one project queries once.

	skipped := map[string]bool{}
	// applied collects row versions to echo-suppress, flushed in one
	// transaction on the clacks store after this transaction commits.
	// projectWorktree caches existing local worktrees per project id
	// (only found values), so a batch touching many sessions of one
	// project queries once.
	st := &applyState{
		sc:              sc,
		cache:           upsertCache,
		batch:           batch,
		flush:           flush,
		applied:         make([]record.RowVersionEntry, 0, len(changes)),
		projectWorktree: map[string]string{},
	}
	st.warnSkip = func(table string) {
		if !skipped[table] {
			skipped[table] = true
			s.Warns = append(s.Warns, fmt.Sprintf("skipped table %q: not present in the local opencode %d database (this machine's opencode differs from whoever uploaded it)", table, sc.major))
		}
	}
	warnSkip := st.warnSkip

	for _, ch := range ordered {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if ch.Tombstone {
			if err := flush(); err != nil {
				return err
			}
			if !slices.Contains(sc.tables, ch.Table) {
				// Same warning path as skipped rows below, instead of
				// silently discarding deletes for absent tables.
				warnSkip(ch.Table)
				s.deferSessionPart(sc, ch)

				continue
			}
			if err := s.applyTombstone(ctx, tx, sc, ch); err != nil {
				return err
			}
			st.applied = append(st.applied, record.RowVersionEntry{Table: ch.Table, PK: ch.PK, TimeUpdated: ch.TimeUpdated})

			continue
		}
		if err := s.applyOne(ctx, tx, st, ch, infos, required, nullDefaults); err != nil {
			return err
		}
	}
	if err := flush(); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	// Echo suppression after the rows are durable: if this flush fails the
	// caller sees an error and the next sync re-applies idempotently,
	// whereas marking before commit could suppress rows that never landed.
	if s.Store != nil {
		if err := s.Store.SetRowVersions(ctx, st.applied); err != nil {
			return err
		}
	}

	return nil
}

// orderChanges orders changes parents first, tombstones (session
// deletes) last, unknown tables just before tombstones. A counting sort
// by table rank: stable (input order kept within a table), one map
// lookup per change instead of two per comparison.
func orderChanges(changes []record.Change, sc *schema) []record.Change {
	rank := make(map[string]int, len(sc.tables))
	for i, tbl := range sc.tables {
		rank[tbl] = i
	}
	buckets := make([][]record.Change, len(sc.tables)+2)
	for _, ch := range changes {
		r := len(sc.tables)
		if ch.Tombstone {
			r = len(sc.tables) + 1
		} else if v, ok := rank[ch.Table]; ok {
			r = v
		}
		buckets[r] = append(buckets[r], ch)
	}
	ordered := make([]record.Change, 0, len(changes))
	for _, b := range buckets {
		ordered = append(ordered, b...)
	}

	return ordered
}

// missingRequired returns the first required (NOT NULL, no default)
// column that is absent or NULL in cols, or "" when all are present.
func missingRequired(cols map[string]any, required []string) string {
	for _, name := range required {
		if v, ok := cols[name]; !ok || v == nil {
			return name
		}
	}

	return ""
}

// nullDefaultValue reports whether cols supplies an explicit NULL for
// any NOT NULL DEFAULT column in nullDefaults.
func nullDefaultValue(cols map[string]any, nullDefaults []string) bool {
	for _, name := range nullDefaults {
		if v, ok := cols[name]; ok && v == nil {
			return true
		}
	}

	return false
}

// changeColumnNames returns the sorted INSERT column set for ch in dst
// (reused as scratch): payload columns the local table has, plus PK /
// time_updated / project-worktree columns the payload lacks.
func changeColumnNames(dst []string, ch record.Change, info map[string]columnInfo, pkCols []string, cond, projOverride bool) []string {
	dst = dst[:0]
	for k := range ch.Columns {
		if _, ok := info[k]; ok {
			dst = append(dst, k)
		}
	}
	for _, pc := range pkCols {
		if _, present := ch.Columns[pc]; !present && !slices.Contains(dst, pc) {
			dst = append(dst, pc)
		}
	}
	if cond && !slices.Contains(dst, "time_updated") {
		dst = append(dst, "time_updated")
	}
	if projOverride && !slices.Contains(dst, "worktree") {
		dst = append(dst, "worktree")
	}
	sort.Strings(dst)

	return dst
}

// tableInfos resolves column info plus, per synced table, the NOT
// NULL-without-default columns (missingRequired) and the NOT NULL
// DEFAULT columns (nullDefaults: an explicit NULL there is only
// producible by a schema that allows it, and needs the stale check in
// Apply). time_updated is excluded from nullDefaults: Apply stamps it.
func tableInfos(ctx context.Context, db querier, sc *schema) (map[string]map[string]columnInfo, map[string][]string, map[string][]string, error) {
	infos := map[string]map[string]columnInfo{}
	required := map[string][]string{}
	nullDefaults := map[string][]string{}
	for _, tbl := range sc.tables {
		info, err := tableInfo(ctx, db, tbl)
		if err != nil {
			return nil, nil, nil, err
		}
		if len(info) == 0 {
			return nil, nil, nil, fmt.Errorf("opencode table %q missing locally", tbl)
		}
		infos[tbl] = info
		for name, ci := range info {
			if !ci.notNull || ci.pk {
				continue
			}
			if !ci.hasDefault {
				required[tbl] = append(required[tbl], name)
			} else if name != "time_updated" {
				nullDefaults[tbl] = append(nullDefaults[tbl], name)
			}
		}
	}

	return infos, required, nullDefaults, nil
}

// maxUpsertBatchRows caps rows per multi-row INSERT. At ~10 columns that
// is ~1000 bound parameters per statement, well under SQLite's limit.
const maxUpsertBatchRows = 100

// upsertBatch accumulates same-shape rows for one multi-row INSERT.
type upsertBatch struct {
	table   string
	cond    bool
	names   []string // sorted column set, retained across flushes
	vals    []any    // flattened row values, retained across flushes
	rows    int
	firstPK string // for error context
}

// upsertCache holds prepared multi-row INSERT statements for one Apply
// transaction, keyed by (table, sorted column set, conditionality, row
// count). Rows arrive grouped by table with almost always identical
// column sets, so few shapes are ever prepared. The newer-wins check is
// folded into the INSERT ... ON CONFLICT ... WHERE clause (see
// multiStmt), so the only SELECT is the rare stale-NULL check.
type upsertCache struct {
	byKey      map[string]*sql.Stmt
	selByTable map[string]*sql.Stmt
}

func newUpsertCache() *upsertCache {
	return &upsertCache{byKey: map[string]*sql.Stmt{}, selByTable: map[string]*sql.Stmt{}}
}

func (c *upsertCache) close() {
	for _, s := range c.byKey {
		_ = s.Close()
	}
	for _, s := range c.selByTable {
		_ = s.Close()
	}
}

// staleByLocalTU reports whether the stored row for pk is at least as new
// as tu (so the batched INSERT's conflict WHERE would skip it). Used only
// for rows carrying NULL in a NOT NULL DEFAULT column, whose INSERT fails
// the constraint before that WHERE can skip them (see Apply). A missing
// row or an unreadable/NULL stored timestamp reports false, so the
// batched INSERT surfaces the constraint error for new/newer rows exactly
// as the pre-batching SELECT-based check did.
func (c *upsertCache) staleByLocalTU(ctx context.Context, tx *sql.Tx, table, pk string, tu int64) (bool, error) {
	pkCols, pkVals, err := pkColumns(table, pk, map[string]any{})
	if err != nil {
		return false, err
	}
	stmt, ok := c.selByTable[table]
	if !ok {
		set := make([]string, len(pkCols))
		for i, col := range pkCols {
			set[i] = col + "=?"
		}
		stmt, err = tx.PrepareContext(ctx, fmt.Sprintf(`SELECT time_updated FROM %s WHERE %s`, table, strings.Join(set, " AND ")))
		if err != nil {
			return false, err
		}
		c.selByTable[table] = stmt
	}
	var existingTU sql.NullInt64
	if err := stmt.QueryRowContext(ctx, pkVals...).Scan(&existingTU); err == nil && existingTU.Valid && existingTU.Int64 >= tu {
		return true, nil
	}

	return false, nil
}

// multiStmt returns the prepared INSERT for b's shape and row count,
// building it on first use. When cond holds (the table has a
// time_updated column constantly stamped by the caller), the newer-wins
// check is the upsert's WHERE clause: a conflicting row is updated only
// when the incoming time_updated is strictly newer (or the stored value
// is NULL, matching the old SELECT-based check). CASTs mirror the integer
// coercion the SELECT + NullInt64 scan applied; brand-new rows always
// insert. When cond is false the upsert is unconditional, exactly as the
// SELECT-based check behaved (it could never cause a skip). One exception
// is handled before batching (see Apply): a stale row carrying NULL in a
// NOT NULL DEFAULT column fails the constraint before the WHERE can skip
// it, so Apply pre-checks those rows with staleByLocalTU.
func (c *upsertCache) multiStmt(ctx context.Context, tx *sql.Tx, b *upsertBatch) (*sql.Stmt, error) {
	shape := b.table + "\x00" + strings.Join(b.names, ",")
	if b.cond {
		shape += "\x00c"
	}
	key := shape + "\x00" + strconv.Itoa(b.rows)
	if stmt, ok := c.byKey[key]; ok {
		return stmt, nil
	}
	// Identifiers can't be bound as parameters, so they are interpolated.
	// They come from the local schema (PRAGMA table_info) and our fixed
	// table list, but validate anyway so a malformed or hostile record
	// can't inject SQL through a column name. Validation runs only when
	// a statement is built; a cache hit reuses validated names.
	if !isSafeIdent(b.table) {
		return nil, fmt.Errorf("unsafe table identifier %q", b.table)
	}
	for _, n := range b.names {
		if !isSafeIdent(n) {
			return nil, fmt.Errorf("unsafe column identifier %q", n)
		}
	}
	pkCols := pkColsFor(b.table)
	oneRow := "(" + strings.TrimSuffix(strings.Repeat("?,", len(b.names)), ",") + ")"
	values := strings.TrimSuffix(strings.Repeat(oneRow+",", b.rows), ",")
	conflict := "(" + strings.Join(pkCols, ", ") + ")"
	updates := make([]string, 0, len(b.names))
	for _, n := range b.names {
		if !slices.Contains(pkCols, n) {
			updates = append(updates, fmt.Sprintf("%s=excluded.%s", n, n))
		}
	}
	var q string
	switch {
	case len(updates) == 0:
		q = fmt.Sprintf("INSERT OR IGNORE INTO %s(%s) VALUES%s", b.table, strings.Join(b.names, ", "), values)
	case b.cond:
		q = fmt.Sprintf("INSERT INTO %s(%s) VALUES%s ON CONFLICT%s DO UPDATE SET %s WHERE CAST(excluded.time_updated AS INTEGER) > CAST(%s.time_updated AS INTEGER) OR %s.time_updated IS NULL",
			b.table, strings.Join(b.names, ", "), values, conflict, strings.Join(updates, ", "), b.table, b.table)
	default:
		q = fmt.Sprintf("INSERT INTO %s(%s) VALUES%s ON CONFLICT%s DO UPDATE SET %s",
			b.table, strings.Join(b.names, ", "), values, conflict, strings.Join(updates, ", "))
	}
	stmt, err := tx.PrepareContext(ctx, q)
	if err != nil {
		return nil, err
	}
	c.byKey[key] = stmt

	return stmt, nil
}

// isSafeIdent reports whether s is a plain unquoted SQL identifier: letters,
// digits and underscores only, not starting with a digit. Values are always
// bound as parameters; only identifiers take this path.
func isSafeIdent(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r == '_':
		case r >= '0' && r <= '9':
			if i == 0 {
				return false
			}
		default:
			return false
		}
	}

	return true
}

var (
	pkColsID         = []string{"id"}
	pkColsTodo       = []string{"session_id", "position"}
	pkColsSessionPrt = []string{"message_id", "ordinal"}
)

// pkColsFor returns the shared (never mutated) primary-key column list for
// a table.
func pkColsFor(table string) []string {
	switch table {
	case "todo":
		return pkColsTodo
	case "session_part":
		return pkColsSessionPrt
	default:
		return pkColsID
	}
}

type pkAssign struct {
	k string
	v any
}

// pkAssignments parses pk into its column assignments.
func pkAssignments(table, pk string) ([2]pkAssign, int, error) {
	switch table {
	case "todo":
		sid, pos, ok := strings.Cut(pk, ":")
		if !ok {
			return [2]pkAssign{}, 0, fmt.Errorf("bad todo pk %q", pk)
		}
		n, err := strconv.Atoi(pos)
		if err != nil {
			return [2]pkAssign{}, 0, fmt.Errorf("bad todo pk %q", pk)
		}

		return [2]pkAssign{{k: "session_id", v: sid}, {k: "position", v: n}}, 2, nil
	case "session_part":
		mid, ord, ok := strings.Cut(pk, ":")
		if !ok {
			return [2]pkAssign{}, 0, fmt.Errorf("bad session_part pk %q", pk)
		}
		n, err := strconv.Atoi(ord)
		if err != nil {
			return [2]pkAssign{}, 0, fmt.Errorf("bad session_part pk %q", pk)
		}

		return [2]pkAssign{{k: "message_id", v: mid}, {k: "ordinal", v: n}}, 2, nil
	default:
		return [2]pkAssign{{k: "id", v: pk}}, 1, nil
	}
}

func pkColumns(table, pk string, cols map[string]any) ([]string, []any, error) {
	assigns, n, err := pkAssignments(table, pk)
	if err != nil {
		return nil, nil, err
	}
	for _, a := range assigns[:n] {
		cols[a.k] = a.v
	}
	pkCols := pkColsFor(table)
	vals := make([]any, len(pkCols))
	for i, c := range pkCols {
		vals[i] = cols[c]
	}

	return pkCols, vals, nil
}

func normalize(v any) any {
	switch t := v.(type) {
	case []byte:
		return string(t)
	case json.Number:
		return string(t)
	default:
		return v
	}
}

// SessionInfo describes one local session plus its sync state.
type SessionInfo struct {
	ID          string `json:"id"`
	ProjectID   string `json:"project_id"`
	Title       string `json:"title"`
	TimeUpdated int64  `json:"time_updated"`
	Synced      bool   `json:"synced"`
}

// ListSessions lists sessions with sync state derived from row versions.
func (s *Source) ListSessions(ctx context.Context, versions map[string]int64) ([]SessionInfo, error) {
	db, err := openRO(ctx, s.DBPath)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	sc, err := resolveSchema(ctx, db, s.DBPath)
	if err != nil {
		return nil, err
	}
	rows, err := queryRows(ctx, db, `SELECT id, project_id, title, time_updated FROM `+sc.session+` ORDER BY time_updated DESC`)
	if err != nil {
		return nil, err
	}
	var out []SessionInfo
	for _, r := range rows {
		id, _ := r["id"].(string)
		tu := toInt64(r["time_updated"])
		synced := false
		if known, ok := versions[record.VersionKey(sc.session, id)]; ok && tu <= known {
			synced = true
		}
		title, _ := r["title"].(string)
		proj, _ := r["project_id"].(string)
		out = append(out, SessionInfo{ID: id, ProjectID: proj, Title: title, TimeUpdated: tu, Synced: synced})
	}

	return out, nil
}

// skipStaleNullDefault reports whether ch carries NULL in a NOT NULL
// DEFAULT column and the stored row is at least as new, so Apply must
// skip it instead of letting the batched INSERT fail the constraint.
// The pending batch is flushed first so the local-timestamp check sees
// rows buffered so far in this transaction.
func (s *Source) skipStaleNullDefault(ctx context.Context, tx *sql.Tx, cache *upsertCache, flush func() error, ch record.Change, nullDefaults []string) (bool, error) {
	if !nullDefaultValue(ch.Columns, nullDefaults) {
		return false, nil
	}
	if err := flush(); err != nil {
		return false, err
	}

	return cache.staleByLocalTU(ctx, tx, ch.Table, ch.PK, ch.TimeUpdated)
}

// projectRowWorktree returns the already-local worktree for a project
// row, if one exists. The lookup runs inside this transaction and must
// see inserts buffered so far, so the batch is flushed first; a found
// worktree overrides the payload's. Non-project rows are a no-op.
func (s *Source) projectRowWorktree(ctx context.Context, tx *sql.Tx, flush func() error, ch record.Change, cache map[string]string) (string, bool, error) {
	if ch.Table != "project" {
		return "", false, nil
	}
	if err := flush(); err != nil {
		return "", false, err
	}
	id, _ := ch.Columns["id"].(string)
	if id == "" {
		return "", false, nil
	}
	existing := s.localWorktree(ctx, tx, id, cache)

	return existing, existing != "", nil
}

// applyState carries the mutable per-Apply state shared with applyOne.
type applyState struct {
	sc              *schema
	cache           *upsertCache
	batch           *upsertBatch
	flush           func() error
	namesBuf        []string
	applied         []record.RowVersionEntry
	projectWorktree map[string]string
	warnSkip        func(table string)
}

// applyOne validates and buffers one non-tombstone change into the
// pending multi-row batch (see Apply for the batching invariants).
func (s *Source) applyOne(ctx context.Context, tx *sql.Tx, st *applyState, ch record.Change, infos map[string]map[string]columnInfo, required, nullDefaults map[string][]string) error {
	sc := st.sc
	info, ok := infos[ch.Table]
	if !ok {
		// Expected when machines run different opencode majors: records for
		// a table this database does not have are reported once, not per row.
		st.warnSkip(ch.Table)
		s.deferSessionPart(sc, ch)

		return nil
	}
	// NOT NULL without default must be present. Checked on the payload:
	// required columns are local columns, so payload presence matches
	// what the old filtered copy would have held. The payload map is
	// never mutated (values are resolved into the batch below), so one
	// Changes slice can be Applied to several targets in turn.
	if name := missingRequired(ch.Columns, required[ch.Table]); name != "" {
		s.Warns = append(s.Warns, fmt.Sprintf("skip %s %s: missing NOT NULL %s", ch.Table, ch.PK, name))

		return nil
	}
	projWorktree, projOverride, err := s.projectRowWorktree(ctx, tx, st.flush, ch, st.projectWorktree)
	if err != nil {
		return err
	}
	_, hasTU := info["time_updated"]
	cond := ch.TimeUpdated != 0 && hasTU
	pkCols := pkColsFor(ch.Table)
	// A stale row carrying NULL in a NOT NULL DEFAULT column (only
	// producible by a schema that allows that NULL) must skip here:
	// SQLite checks the constraint on the proposed row before the
	// conflict WHERE can skip it, which would roll back the whole
	// batch. Flush first so the check sees rows buffered so far.
	// Newer/new rows fall through and keep the constraint error.
	if cond {
		stale, err := s.skipStaleNullDefault(ctx, tx, st.cache, st.flush, ch, nullDefaults[ch.Table])
		if err != nil {
			return err
		}
		if stale {
			st.applied = append(st.applied, record.RowVersionEntry{Table: ch.Table, PK: ch.PK, TimeUpdated: ch.TimeUpdated})

			return nil
		}
	}
	st.namesBuf = changeColumnNames(st.namesBuf, ch, info, pkCols, cond, projOverride)
	if st.batch.rows > 0 && (st.batch.table != ch.Table || st.batch.cond != cond || !slices.Equal(st.batch.names, st.namesBuf)) {
		if err := st.flush(); err != nil {
			return err
		}
	}
	if st.batch.rows == 0 {
		st.batch.table, st.batch.cond, st.batch.firstPK = ch.Table, cond, ch.PK
		st.batch.names = append(st.batch.names[:0], st.namesBuf...)
	}
	vals, err := s.appendRowValues(st.batch.vals, ch, st.namesBuf, cond, pkCols, sc, projOverride, projWorktree)
	if err != nil {
		return err
	}
	st.batch.vals = vals
	st.batch.rows++
	st.applied = append(st.applied, record.RowVersionEntry{Table: ch.Table, PK: ch.PK, TimeUpdated: ch.TimeUpdated})
	if st.batch.rows >= maxUpsertBatchRows {
		if err := st.flush(); err != nil {
			return err
		}
	}

	return nil
}

// pkValueExact reports whether v already carries the PK component
// assigned exactly — same dynamic type and value. Cross-type numeric
// equality (float64 vs int) deliberately does not count: a float64 from
// JSON may have rounded a large integer PK component.
func pkValueExact(v, assigned any) bool {
	switch a := assigned.(type) {
	case string:
		s, ok := v.(string)

		return ok && s == a
	case int:
		n, ok := v.(int)

		return ok && n == a
	}

	return false
}

// appendRowValues appends one change's values (in names order) to dst:
// payload values with the PK/time_updated stamps and path rewrites the
// per-row code used to apply to its filtered copy. The payload map is
// only read.
func (s *Source) appendRowValues(dst []any, ch record.Change, names []string, cond bool, pkCols []string, sc *schema, projOverride bool, projWorktree string) ([]any, error) {
	var assigns [2]pkAssign
	nAssign := 0
	assignsDone := false
	for _, name := range names {
		v := ch.Columns[name]
		switch {
		case cond && name == "time_updated":
			v = ch.TimeUpdated
		case ch.Table == sc.session && name == "directory":
			if d, ok := v.(string); ok && d != "" {
				v = s.RewritePath(d)
			}
		case ch.Table == "project" && name == "worktree":
			if projOverride {
				v = projWorktree
			} else if w, ok := v.(string); ok && w != "" {
				v = s.RewritePath(w)
			}
		case len(pkCols) == 1 && name == pkCols[0]:
			if !pkValueExact(v, ch.PK) {
				v = ch.PK
			}
		case len(pkCols) == 2 && (name == pkCols[0] || name == pkCols[1]):
			if !assignsDone {
				a, n, err := pkAssignments(ch.Table, ch.PK)
				if err != nil {
					return nil, fmt.Errorf("upsert %s %s: %w", ch.Table, ch.PK, err)
				}
				assigns, nAssign, assignsDone = a, n, true
			}
			// Bind the parsed PK components unless the payload already
			// carries them exactly (same type and value): payload
			// numbers arrive as float64 via JSON and can round (e.g.
			// ordinal 9007199254740993 -> ...992), which would write
			// the row under a different key than sync records.
			for _, a := range assigns[:nAssign] {
				if a.k == name && !pkValueExact(v, a.v) {
					v = a.v
				}
			}
		}
		dst = append(dst, normalize(v))
	}

	return dst, nil
}

func (s *Source) deferSessionPart(sc *schema, ch record.Change) {
	if sc.major == 2 && ch.Table == "session_part" {
		s.deferred = append(s.deferred, ch)
	}
}

// deleteChanges returns tombstones for tracked rows that no longer exist
// locally: deleted sessions, and children deleted while their parent
// remains (without a tombstone peers would keep the deleted row forever;
// deleting a session cascades, but a lone part/message delete does not).
func (s *Source) deleteChanges(ctx context.Context, db querier, sc *schema, versions map[string]int64, liveSessions map[string]bool) ([]record.Change, error) {
	var out []record.Change
	for key := range versions {
		parts := strings.SplitN(key, "\x00", 2)
		if len(parts) != 2 || parts[0] != sc.session {
			continue
		}
		if !liveSessions[parts[1]] {
			out = append(out, record.Change{Table: sc.session, PK: parts[1], Tombstone: true, Version: s.Version})
		}
	}
	for key := range versions {
		parts := strings.SplitN(key, "\x00", 2)
		if len(parts) != 2 {
			continue
		}
		table, pk := parts[0], parts[1]
		if table == "project" || table == sc.session || !slices.Contains(sc.tables, table) {
			continue
		}
		exists, err := rowExists(ctx, db, table, pk)
		if err != nil {
			return nil, err
		}
		if !exists {
			out = append(out, record.Change{Table: table, PK: pk, Tombstone: true, Version: s.Version})
		}
	}

	return out, nil
}

func (s *Source) home() string {
	if s.LocalHome != "" {
		return s.LocalHome
	}
	h, _ := os.UserHomeDir()

	return h
}

// checkDB fails fast with an actionable message when the opencode database
// isn't where we expect it (fresh machine, wrong path, unmounted volume).
func (s *Source) checkDB() error {
	if _, err := os.Stat(s.DBPath); err != nil {
		return fmt.Errorf("opencode database not found at %s%s: run opencode once to initialise it, or point [sources.opencode] path (or $OPENCODE_DB) at the real opencode.db", s.DBPath, siblingHint(s.DBPath))
	}

	return nil
}

func (s *Source) applyTombstone(ctx context.Context, tx *sql.Tx, sc *schema, ch record.Change) error {
	del := func(q string, args ...any) error {
		_, err := tx.ExecContext(ctx, q, args...)

		return err
	}
	// The v2 session_part table has a composite key (message_id, ordinal).
	if sc.sessionPart != "" && ch.Table == sc.sessionPart {
		mid, ord, ok := strings.Cut(ch.PK, ":")
		if !ok {
			return nil
		}

		return del(`DELETE FROM `+sc.sessionPart+` WHERE message_id=? AND ordinal=?`, mid, ord)
	}
	// The v1 todo table is the one with a composite key.
	if ch.Table == sc.todo {
		sid, pos, ok := strings.Cut(ch.PK, ":")
		if !ok {
			return nil
		}

		return del(`DELETE FROM `+sc.todo+` WHERE session_id=? AND position=?`, sid, pos)
	}
	// Tables this database does not have are a cross-version record, not an error.
	if !slices.Contains(sc.tables, ch.Table) {
		return nil
	}

	return del(`DELETE FROM `+ch.Table+` WHERE id=?`, ch.PK)
}

// localWorktree returns the already-local worktree for a project, or "".
// Only a found worktree is cached: caching "" for a project this Apply is
// about to insert would let a later change for the same project reuse the
// stale empty value and overwrite the just-inserted local worktree with
// the remote path. An uncached miss re-queries inside the transaction and
// sees the earlier insert.
func (s *Source) localWorktree(ctx context.Context, tx *sql.Tx, id string, cache map[string]string) string {
	if existing, ok := cache[id]; ok {
		return existing
	}
	var existing string
	if err := tx.QueryRowContext(ctx, `SELECT worktree FROM project WHERE id=?`, id).Scan(&existing); err != nil {
		return ""
	}
	if existing != "" {
		cache[id] = existing
	}

	return existing
}
