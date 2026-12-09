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

// scanChildren emits the rows of every child table this schema version has for
// one session that pass the same filters emitIfNew applies (time_updated
// after since and after the row's recorded version). v2 has no todo; its part
// rows live in session_part (when the database has that table), so the empty
// table names are skipped. Rows are streamed and filtered before any column
// map is built, so an unchanged child costs no map allocation — previously
// every child row of every scanned session was materialised as a map (and
// held in a slice) only to be discarded by emitIfNew.
func scanChildren(ctx context.Context, db querier, sc *schema, sid string, since int64, versions map[string]int64, version string, emit func(record.Change)) error {
	children := []struct{ table, order string }{
		{sc.message, "time_created ASC, id ASC"},
		{sc.part, "time_created ASC, id ASC"},
		{sc.sessionPart, "time_created ASC, message_id ASC, ordinal ASC"},
		{sc.todo, "position ASC"},
	}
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
		err := forEachRow(ctx, db, `SELECT * FROM `+c.table+` WHERE session_id=? ORDER BY `+c.order, func(cols []string, vals []any) error {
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
			var pk string
			switch kind {
			case 1:
				if sidIdx >= 0 && posIdx >= 0 {
					if sid, _ := vals[sidIdx].(string); sid != "" {
						pk = sid + ":" + strconv.FormatInt(toInt64(vals[posIdx]), 10)
					}
				}
			case 2:
				if midIdx >= 0 && ordIdx >= 0 {
					if mid, _ := vals[midIdx].(string); mid != "" {
						pk = mid + ":" + strconv.FormatInt(toInt64(vals[ordIdx]), 10)
					}
				}
			default:
				if idIdx >= 0 {
					pk, _ = vals[idIdx].(string)
				}
			}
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
		}, sid)
		if err != nil {
			return err
		}
	}

	return nil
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

func buildChildIndex(ctx context.Context, db querier, sc *schema, versions map[string]int64, candidates map[string]bool) (*childIndex, error) {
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
	chunks := sessionChunks(candidates, 500)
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

// unchangedCandidates returns the sessions selected by a scan whose row is
// already synced at their header time_updated — the only sessions needing
// the child-change pre-check.
func unchangedCandidates(sessRows []map[string]any, sc *schema, versions map[string]int64) map[string]bool {
	candidates := map[string]bool{}
	for _, sr := range sessRows {
		sid, _ := sr["id"].(string)
		if sid == "" {
			continue
		}
		if known, ok := versions[record.VersionKey(sc.session, sid)]; ok && toInt64(sr["time_updated"]) <= known {
			candidates[sid] = true
		}
	}

	return candidates
}

// sessionChunks sorts candidate IDs and splits them into chunks of size.
func sessionChunks(candidates map[string]bool, size int) [][]string {
	ids := make([]string, 0, len(candidates))
	for id := range candidates {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var chunks [][]string
	for i := 0; i < len(ids); i += size {
		end := min(i+size, len(ids))
		chunks = append(chunks, ids[i:end])
	}

	return chunks
}

// inPlaceholders renders "?,?,?" and the []any args for a chunk of IDs.
func inPlaceholders(chunk []string) (string, []any) {
	args := make([]any, len(chunk))
	for i, id := range chunk {
		args[i] = id
	}

	return strings.Repeat("?,", len(chunk)-1) + "?", args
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

	// Dirty sessions drive the scan (uses existing time_updated ordering;
	// no new indexes on opencode's schema).
	sessRows, err := queryRows(ctx, db, `SELECT id, project_id, time_updated FROM `+sc.session+` WHERE time_updated > ? ORDER BY time_updated ASC`, since)
	if err != nil {
		return nil, err
	}
	// Session id set for delete detection. Only built when deletes
	// propagate (off by default): previously every scan materialised
	// every session id as a row map even though nothing read it.
	liveSessions := map[string]bool{}
	if s.PropagateDeletes {
		liveSessions, err = liveSessionIDs(ctx, db, sc)
		if err != nil {
			return nil, err
		}
	}
	seenProjects := map[string]bool{}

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
	emitChild := func(ch record.Change) { out = append(out, ch) }

	// Include the project row the first time a session in that project is seen.
	emitProject := func(projID string) error {
		if projID == "" || seenProjects[projID] {
			return nil
		}
		seenProjects[projID] = true
		if _, ok := versions[record.VersionKey("project", projID)]; ok {
			return nil
		}
		prows, err := queryRows(ctx, db, `SELECT * FROM project WHERE id=?`, projID)
		if err != nil {
			return err
		}
		for _, pr := range prows {
			emitIfNew("project", pr)
		}

		return nil
	}

	// Built lazily on the first unchanged session that needs the
	// child-change pre-check; a cold scan never pays for it.
	var childIdx *childIndex
	getChildIdx := func() (*childIndex, error) {
		if childIdx == nil {
			var err error
			childIdx, err = buildChildIndex(ctx, db, sc, versions, unchangedCandidates(sessRows, sc, versions))
			if err != nil {
				return nil, err
			}
		}

		return childIdx, nil
	}

	for _, sr := range sessRows {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		sid, _ := sr["id"].(string)
		if sid == "" {
			continue
		}
		knownSess, sessKnown := versions[record.VersionKey(sc.session, sid)]
		sessTU := toInt64(sr["time_updated"])
		projID, _ := sr["project_id"].(string)
		if err := emitProject(projID); err != nil {
			return nil, err
		}
		if sessKnown && sessTU <= knownSess {
			// The session row is unchanged, but a child row (e.g. a
			// session_part) may have been updated without the session's
			// time_updated advancing, or parts synced before clacks
			// handled session_part were never emitted. Only scan the
			// children when either applies. The session row itself
			// would be skipped by emitIfNew, so its full row is not
			// fetched (previously one SELECT * per unchanged session).
			ci, err := getChildIdx()
			if err != nil {
				return nil, err
			}
			changed, err := ci.changed(ctx, sid, knownSess)
			if err != nil {
				return nil, err
			}
			if !changed {
				continue
			}
			if err := scanChildren(ctx, db, sc, sid, since, versions, s.Version, emitChild); err != nil {
				return nil, err
			}

			continue
		}
		full, err := queryRows(ctx, db, `SELECT * FROM `+sc.session+` WHERE id=?`, sid)
		if err != nil || len(full) == 0 {
			continue
		}
		// Emit the project of the row actually being emitted (the header
		// emit above covers unchanged sessions; this covers a project
		// move visible in the full row).
		if fullProjID, _ := full[0]["project_id"].(string); fullProjID != "" {
			if err := emitProject(fullProjID); err != nil {
				return nil, err
			}
		}
		emitIfNew(sc.session, full[0])
		if err := scanChildren(ctx, db, sc, sid, since, versions, s.Version, emitChild); err != nil {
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

	infos := map[string]map[string]columnInfo{}
	// NOT NULL columns without a default, per table, resolved once instead
	// of ranging the whole column-info map for every change.
	required := map[string][]string{}
	for _, t := range sc.tables {
		info, err := tableInfo(ctx, db, t)
		if err != nil {
			return err
		}
		if len(info) == 0 {
			return fmt.Errorf("opencode table %q missing locally", t)
		}
		infos[t] = info
		for name, ci := range info {
			if ci.notNull && !ci.hasDefault && !ci.pk {
				required[t] = append(required[t], name)
			}
		}
	}

	// Order: parents first; tombstones (session deletes) last.
	rank := make(map[string]int, len(sc.tables))
	for i, t := range sc.tables {
		rank[t] = i
	}
	rankOf := func(ch record.Change) int {
		if ch.Tombstone {
			return len(sc.tables) + 1
		}
		if r, ok := rank[ch.Table]; ok {
			return r
		}

		return len(sc.tables)
	}
	ordered := append([]record.Change{}, changes...)
	slices.SortStableFunc(ordered, func(a, b record.Change) int {
		return cmp.Compare(rankOf(a), rankOf(b))
	})

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	// Prepared-statement caches for this Apply's transaction: upsert's
	// newer-wins SELECT and INSERT are re-prepared per row otherwise.
	// (modernc.org/sqlite parses the SQL on every Exec.)
	upsertCache := newUpsertCache()
	defer upsertCache.close()
	// Row versions to echo-suppress, flushed in one transaction on the
	// clacks store after this transaction commits — previously one
	// autocommit on that store per applied change.
	applied := make([]record.RowVersionEntry, 0, len(changes))
	// Existing local worktree per project id ("" = none found), so a
	// batch touching many sessions of one project queries once.
	projectWorktree := map[string]string{}

	skipped := map[string]bool{}
	warnSkip := func(table string) {
		if !skipped[table] {
			skipped[table] = true
			s.Warns = append(s.Warns, fmt.Sprintf("skipped table %q: not present in the local opencode %d database (this machine's opencode differs from whoever uploaded it)", table, sc.major))
		}
	}

	for _, ch := range ordered {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if ch.Tombstone {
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
			applied = append(applied, record.RowVersionEntry{Table: ch.Table, PK: ch.PK, TimeUpdated: ch.TimeUpdated})

			continue
		}
		info, ok := infos[ch.Table]
		if !ok {
			// Expected when machines run different opencode majors: records for
			// a table this database does not have are reported once, not per row.
			warnSkip(ch.Table)
			s.deferSessionPart(sc, ch)

			continue
		}
		cols := map[string]any{}
		for k, v := range ch.Columns {
			if _, ok := info[k]; ok {
				cols[k] = v
			}
		}
		// NOT NULL without default must be present.
		skip := false
		for _, name := range required[ch.Table] {
			if v, ok := cols[name]; !ok || v == nil {
				s.Warns = append(s.Warns, fmt.Sprintf("skip %s %s: missing NOT NULL %s", ch.Table, ch.PK, name))
				skip = true

				break
			}
		}
		if skip {
			continue
		}
		s.rewriteRowPaths(ctx, tx, sc, ch.Table, cols, projectWorktree)
		if err := upsert(ctx, tx, ch.Table, ch.PK, ch.TimeUpdated, cols, info, upsertCache); err != nil {
			return fmt.Errorf("upsert %s %s: %w", ch.Table, ch.PK, err)
		}
		applied = append(applied, record.RowVersionEntry{Table: ch.Table, PK: ch.PK, TimeUpdated: ch.TimeUpdated})
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	// Echo suppression after the rows are durable: if this flush fails the
	// caller sees an error and the next sync re-applies idempotently,
	// whereas marking before commit could suppress rows that never landed.
	if s.Store != nil {
		if err := s.Store.SetRowVersions(ctx, applied); err != nil {
			return err
		}
	}

	return nil
}

// upsertCache holds prepared statements for one Apply transaction. The
// newer-wins SELECT depends only on the table; the INSERT depends on the
// table and sorted column set, which is almost always identical per table.
type upsertCache struct {
	selByTable map[string]*sql.Stmt
	insByShape map[string]*sql.Stmt
}

func newUpsertCache() *upsertCache {
	return &upsertCache{selByTable: map[string]*sql.Stmt{}, insByShape: map[string]*sql.Stmt{}}
}

func (c *upsertCache) close() {
	for _, s := range c.selByTable {
		_ = s.Close()
	}
	for _, s := range c.insByShape {
		_ = s.Close()
	}
}

// newerRowExists reports whether the stored row is at least as new as tu
// (so upsert should skip), stamping cols' time_updated when proceeding.
// Skipped entirely when tu == 0 or the table has no time_updated column:
// in both cases the old code's SELECT could not cause a skip either, so it
// was pure overhead for those changes.
func newerRowExists(ctx context.Context, tx *sql.Tx, table string, pkCols []string, pkVals []any, tu int64, cols map[string]any, info map[string]columnInfo, cache *upsertCache) (bool, error) {
	if tu == 0 {
		return false, nil
	}
	if _, ok := info["time_updated"]; !ok {
		return false, nil
	}
	stmt, ok := cache.selByTable[table]
	if !ok {
		set := make([]string, len(pkCols))
		for i, c := range pkCols {
			set[i] = c + "=?"
		}
		var err error
		stmt, err = tx.PrepareContext(ctx, fmt.Sprintf(`SELECT time_updated FROM %s WHERE %s`, table, strings.Join(set, " AND ")))
		if err != nil {
			return false, err
		}
		cache.selByTable[table] = stmt
	}
	var existingTU sql.NullInt64
	if err := stmt.QueryRowContext(ctx, pkVals...).Scan(&existingTU); err == nil && existingTU.Valid && existingTU.Int64 >= tu {
		return true, nil
	}
	cols["time_updated"] = tu

	return false, nil
}

// upsert writes a row; the newer time_updated wins.
func upsert(ctx context.Context, tx *sql.Tx, table, pk string, tu int64, cols map[string]any, info map[string]columnInfo, cache *upsertCache) error {
	pkCols, pkVals, err := pkColumns(table, pk, cols)
	if err != nil {
		return err
	}
	skip, err := newerRowExists(ctx, tx, table, pkCols, pkVals, tu, cols, info, cache)
	if err != nil {
		return err
	}
	if skip {
		return nil
	}
	names := make([]string, 0, len(cols))
	for k := range cols {
		names = append(names, k)
	}
	sort.Strings(names)
	// Identifiers can't be bound as parameters, so they are interpolated.
	// They come from the local schema (PRAGMA table_info) and our fixed table
	// list, but validate anyway so a malformed or hostile record can't inject
	// SQL through a column name.
	for _, n := range names {
		if !isSafeIdent(n) {
			return fmt.Errorf("unsafe column identifier %q", n)
		}
	}
	if !isSafeIdent(table) {
		return fmt.Errorf("unsafe table identifier %q", table)
	}
	vals := make([]any, len(names))
	for i, n := range names {
		vals[i] = normalize(cols[n])
	}
	shape := table + "\x00" + strings.Join(names, ",")
	stmt, ok := cache.insByShape[shape]
	if !ok {
		placeholders := make([]string, len(names))
		for i := range names {
			placeholders[i] = "?"
		}
		conflict := "(" + strings.Join(pkCols, ", ") + ")"
		updates := make([]string, 0, len(names))
		for _, n := range names {
			if !slices.Contains(pkCols, n) {
				updates = append(updates, fmt.Sprintf("%s=excluded.%s", n, n))
			}
		}
		var q string
		if len(updates) == 0 {
			q = fmt.Sprintf("INSERT OR IGNORE INTO %s(%s) VALUES(%s)", table, strings.Join(names, ", "), strings.Join(placeholders, ", "))
		} else {
			q = fmt.Sprintf("INSERT INTO %s(%s) VALUES(%s) ON CONFLICT%s DO UPDATE SET %s",
				table, strings.Join(names, ", "), strings.Join(placeholders, ", "), conflict, strings.Join(updates, ", "))
		}
		stmt, err = tx.PrepareContext(ctx, q)
		if err != nil {
			return err
		}
		cache.insByShape[shape] = stmt
	}
	_, err = stmt.ExecContext(ctx, vals...)

	return err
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

func pkColumns(table, pk string, cols map[string]any) ([]string, []any, error) {
	switch table {
	case "todo":
		sid, pos, ok := strings.Cut(pk, ":")
		if !ok {
			return nil, nil, fmt.Errorf("bad todo pk %q", pk)
		}
		cols["session_id"] = sid
		n, err := strconv.Atoi(pos)
		if err != nil {
			return nil, nil, fmt.Errorf("bad todo pk %q", pk)
		}
		cols["position"] = n

		return []string{"session_id", "position"}, []any{sid, n}, nil
	case "session_part":
		mid, ord, ok := strings.Cut(pk, ":")
		if !ok {
			return nil, nil, fmt.Errorf("bad session_part pk %q", pk)
		}
		cols["message_id"] = mid
		n, err := strconv.Atoi(ord)
		if err != nil {
			return nil, nil, fmt.Errorf("bad session_part pk %q", pk)
		}
		cols["ordinal"] = n

		return []string{"message_id", "ordinal"}, []any{mid, n}, nil
	default:
		cols["id"] = pk

		return []string{"id"}, []any{pk}, nil
	}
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

// rewriteRowPaths maps session.directory / project.worktree to local paths.
// A project that already exists locally keeps its local worktree.
func (s *Source) rewriteRowPaths(ctx context.Context, tx *sql.Tx, sc *schema, table string, cols map[string]any, projectWorktree map[string]string) {
	switch table {
	case sc.session:
		if d, ok := cols["directory"].(string); ok && d != "" {
			cols["directory"] = s.RewritePath(d)
		}
	case "project":
		id, _ := cols["id"].(string)
		if id != "" {
			if existing := s.localWorktree(ctx, tx, id, projectWorktree); existing != "" {
				cols["worktree"] = existing

				return
			}
		}
		if w, ok := cols["worktree"].(string); ok && w != "" {
			cols["worktree"] = s.RewritePath(w)
		}
	}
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
