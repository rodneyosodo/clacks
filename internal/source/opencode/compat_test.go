//go:build compat

package opencode

// Compatibility tests against real opencode binaries: for each version in
// the CI matrix (.github/workflows/compat.yml), initialise a database with
// that binary, seed rows into its real schema, and verify clacks' Scan ->
// Apply round-trip (plus ListSessions) against it — in both directions of
// the schema the version uses.
//
// Run with: OPENCODE_BIN=/path/to/opencode go test -tags compat -run TestCompatOpencodeVersion ./internal/source/opencode/
// OPENCODE_COMPAT_VERSION (e.g. v1.19.6) asserts the binary is the expected release.

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rodneyosodo/clacks/internal/record"
	_ "modernc.org/sqlite"
)

var compatVersionRe = regexp.MustCompile(`(\d+)\.(\d+)\.(\d+)`)

// compatEnv builds the isolated environment for one machine home.
// Inherited HOME/XDG_* entries are dropped first: appending replacements
// would leave duplicate keys in the child's environment, and runtimes
// that read the first match (rather than the last) would then leak into
// the real user directories.
func compatEnv(home, xdgData, xdgCache, xdgConfig, xdgState string) []string {
	overrides := map[string]string{
		"HOME":                home,
		"XDG_DATA_HOME":       xdgData,
		"XDG_CACHE_HOME":      xdgCache,
		"XDG_CONFIG_HOME":     xdgConfig,
		"XDG_STATE_HOME":      xdgState,
		"OPENCODE_DB":         "",
		"OPENCODE_CONFIG":     "",
		"OPENCODE_CONFIG_DIR": "",
		"OPENCODE_LOG_LEVEL":  "",
	}
	env := []string{}
	for _, kv := range os.Environ() {
		key, _, _ := strings.Cut(kv, "=")
		if _, replaced := overrides[key]; replaced {
			continue
		}
		env = append(env, kv)
	}
	for key, val := range overrides {
		if val != "" {
			env = append(env, key+"="+val)
		}
	}

	return env
}

// runOpencode runs the binary with a timeout and fails the test on error.
func runOpencode(t *testing.T, ctx context.Context, bin, dir string, env []string, args ...string) string {
	t.Helper()
	runCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(runCtx, bin, args...) //nolint:gosec // G702: test-only, bin comes from OPENCODE_BIN set by CI to the downloaded release binary
	cmd.Dir = dir
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", filepath.Base(bin), strings.Join(args, " "), err, out)
	}

	return string(out)
}

func binaryVersion(t *testing.T, ctx context.Context, bin string) (string, int) {
	t.Helper()
	out := runOpencode(t, ctx, bin, t.TempDir(), os.Environ(), "--version")
	m := compatVersionRe.FindStringSubmatch(out)
	if m == nil {
		t.Fatalf("cannot parse version from %q", out)
	}
	major, err := strconv.Atoi(m[1])
	if err != nil {
		t.Fatalf("cannot parse major version from %q: %v", out, err)
	}

	return m[1] + "." + m[2] + "." + m[3], major
}

// initCompatDB creates a fresh machine home, initialises an opencode
// database there with the real binary, and returns the db path. The binary
// is expected to put the database at $XDG_DATA_HOME/opencode/opencode.db —
// the path clacks assumes — so a move there fails here.
func initCompatDB(t *testing.T, ctx context.Context, bin string, major int) string {
	t.Helper()
	root := t.TempDir()
	dirs := map[string]string{}
	for _, sub := range []string{"home", "data", "cache", "config", "state", "work"} {
		p := filepath.Join(root, sub)
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
		dirs[sub] = p
	}
	env := compatEnv(dirs["home"], dirs["data"], dirs["cache"], dirs["config"], dirs["state"])
	args := []string{"session", "list"}
	if major >= 2 {
		args = append(args, "--standalone")
	}
	runOpencode(t, ctx, bin, dirs["work"], env, args...)
	dbPath := filepath.Join(dirs["data"], "opencode", "opencode.db")
	if _, err := os.Stat(dbPath); err != nil {
		t.Fatalf("opencode %s did not create the expected database at %s: %v", bin, dbPath, err)
	}

	return dbPath
}

func compatTables(t *testing.T, db *sql.DB) map[string]bool {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), `SELECT name FROM sqlite_master WHERE type='table'`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	have := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		have[name] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	return have
}

// insertCompatRow inserts one row into a real opencode table, filling any
// NOT NULL column without a default that the caller did not specify with a
// type/name-appropriate placeholder. This keeps the test working across
// schema additions (new NOT NULL columns in later versions).
func insertCompatRow(t *testing.T, db *sql.DB, table string, vals map[string]any) {
	t.Helper()
	cols, err := db.QueryContext(t.Context(), fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cols.Close() }()
	type colInfo struct {
		name       string
		typ        string
		notNull    bool
		hasDefault bool
	}
	var list []colInfo
	for cols.Next() {
		var cid, notNull, pk int
		var name, typ string
		var dflt sql.NullString
		if err := cols.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
			t.Fatal(err)
		}
		list = append(list, colInfo{name, typ, notNull == 1, dflt.Valid})
	}
	if err := cols.Err(); err != nil {
		t.Fatal(err)
	}
	if len(list) == 0 {
		t.Fatalf("table %q has no columns (missing from this opencode schema?)", table)
	}

	names := []string{}
	args := []any{}
	ph := []string{}
	for _, c := range list {
		v, ok := vals[c.name]
		if !ok {
			if !c.notNull || c.hasDefault {
				continue
			}
			v = compatFiller(c.name, c.typ)
		}
		names = append(names, c.name)
		args = append(args, v)
		ph = append(ph, "?")
	}
	if !isSafeIdent(table) {
		t.Fatalf("unsafe table identifier %q", table)
	}
	for _, n := range names {
		if !isSafeIdent(n) {
			t.Fatalf("unsafe column identifier %q", n)
		}
	}
	q := fmt.Sprintf("INSERT INTO %s(%s) VALUES(%s)", table, strings.Join(names, ", "), strings.Join(ph, ", ")) //nolint:gosec // G201: identifiers validated above (schema constants from PRAGMA); all values are bound parameters
	if _, err := db.ExecContext(t.Context(), q, args...); err != nil {
		t.Fatalf("insert into %s: %v\n%s (args %v)", table, err, q, args)
	}
}

func compatFiller(name, typ string) any {
	switch {
	case strings.Contains(name, "directory") || strings.Contains(name, "worktree"):
		return "/home/compat/work"
	case name == "sandboxes":
		return "[]"
	case name == "slug":
		return "compat-session"
	case name == "title":
		return "Compat Session"
	case name == "content":
		return "compat todo"
	case name == "status":
		return "pending"
	case name == "priority":
		return "high"
	case strings.Contains(strings.ToUpper(typ), "INT"):
		return int64(0)
	case strings.Contains(strings.ToUpper(typ), "REAL"):
		return float64(0)
	case strings.Contains(strings.ToUpper(typ), "BLOB"):
		return []byte{}
	default:
		return "compat"
	}
}

// compatCheck is one seeded-row expectation on the destination database,
// matched by IDs rather than total table counts (a freshly initialised
// opencode database already holds a project row for its working directory).
type compatCheck struct {
	table string
	where string
	want  int
}

func seedCompatDB(t *testing.T, dbPath, version string) []compatCheck {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath+"?cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	have := compatTables(t, db)

	proj := map[string]any{"id": "proj_compat", "worktree": "/home/compat/work", "time_created": int64(1000), "time_updated": int64(2000)}
	insertCompatRow(t, db, "project", proj)
	checks := []compatCheck{{"project", "id='proj_compat'", 1}}

	common := map[string]any{
		"id": "ses_compat1", "project_id": "proj_compat", "directory": "/home/compat/work",
		"title": "Compat Session", "version": version,
		"time_created": int64(1000), "time_updated": int64(2000),
	}
	switch {
	case have["session_v2"]:
		insertCompatRow(t, db, "session_v2", common)
		checks = append(checks, compatCheck{"session_v2", "id='ses_compat1'", 1})
		folded := map[string]any{
			"id": "msg_compat1", "session_id": "ses_compat1", "type": "user", "seq": int64(0),
			"time_created": int64(1000), "time_updated": int64(2000),
			"data": `{"content":[{"type":"text","text":"compat folded"}]}`,
		}
		insertCompatRow(t, db, "session_message", folded)
		assistant := map[string]any{
			"id": "msg_compat2", "session_id": "ses_compat1", "type": "assistant", "seq": int64(1),
			"time_created": int64(1000), "time_updated": int64(2000),
			"data": `{"content":[]}`,
		}
		insertCompatRow(t, db, "session_message", assistant)
		checks = append(checks, compatCheck{"session_message", "session_id='ses_compat1'", 2})
		if !have["session_part"] {
			// Every v2 release in the matrix (2.2.7+) ships this table;
			// if a future version drops it, fail here rather than
			// silently losing the part-row coverage.
			t.Fatalf("opencode %s: expected session_part table in v2 schema", version)
		}
		for _, p := range []map[string]any{
			{"message_id": "msg_compat2", "session_id": "ses_compat1", "ordinal": int64(0), "type": "text", "time_created": int64(1000), "time_updated": int64(2000), "data": `{"type":"text","text":"compat part"}`},
			{"message_id": "msg_compat2", "session_id": "ses_compat1", "ordinal": int64(1), "type": "tool", "time_created": int64(1000), "time_updated": int64(2000), "data": `{"type":"tool","name":"write"}`},
		} {
			insertCompatRow(t, db, "session_part", p)
		}
		checks = append(checks, compatCheck{"session_part", "message_id='msg_compat2'", 2})
	case have["session"]:
		insertCompatRow(t, db, "session", common)
		checks = append(checks, compatCheck{"session", "id='ses_compat1'", 1})
		insertCompatRow(t, db, "message", map[string]any{
			"id": "msg_compat1", "session_id": "ses_compat1",
			"time_created": int64(1000), "time_updated": int64(2000),
			"data": `{"role":"user"}`,
		})
		checks = append(checks, compatCheck{"message", "id='msg_compat1'", 1})
		insertCompatRow(t, db, "part", map[string]any{
			"id": "prt_compat1", "message_id": "msg_compat1", "session_id": "ses_compat1",
			"time_created": int64(1000), "time_updated": int64(2000),
			"data": `{"type":"text","text":"compat part"}`,
		})
		checks = append(checks, compatCheck{"part", "id='prt_compat1'", 1})
		if have["todo"] {
			insertCompatRow(t, db, "todo", map[string]any{
				"session_id": "ses_compat1", "position": int64(0),
				"time_created": int64(1000), "time_updated": int64(2000),
			})
			checks = append(checks, compatCheck{"todo", "session_id='ses_compat1'", 1})
		}
	default:
		t.Fatalf("database has neither session_v2 nor session table; tables: %v", have)
	}

	return checks
}

func compatCount(t *testing.T, dbPath, table, where string) int {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var n int
	q := "SELECT COUNT(*) FROM " + table
	if where != "" {
		q += " WHERE " + where
	}
	if err := db.QueryRowContext(t.Context(), q).Scan(&n); err != nil {
		t.Fatal(err)
	}

	return n
}

func compatQuery(t *testing.T, dbPath, q string) string {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var s string
	if err := db.QueryRowContext(t.Context(), q).Scan(&s); err != nil {
		t.Fatal(err)
	}

	return s
}

func TestCompatOpencodeVersion(t *testing.T) {
	bin := os.Getenv("OPENCODE_BIN")
	if bin == "" {
		t.Skip("OPENCODE_BIN not set; compat tests run in CI (.github/workflows/compat.yml)")
	}
	ctx := t.Context()
	version, major := binaryVersion(t, ctx, bin)
	if want := os.Getenv("OPENCODE_COMPAT_VERSION"); want != "" && version != strings.TrimPrefix(want, "v") {
		t.Fatalf("binary is opencode %s, want %s", version, want)
	}
	t.Logf("opencode %s (major %d) at %s", version, major, bin)

	srcPath := initCompatDB(t, ctx, bin, major)
	dstPath := initCompatDB(t, ctx, bin, major)
	checks := seedCompatDB(t, srcPath, version)
	hasPartRows := false
	for _, c := range checks {
		if c.table == "session_part" {
			hasPartRows = true
		}
	}

	src := &Source{DBPath: srcPath, LocalHome: "/home/compat"}
	changes, err := src.Scan(ctx, map[string]int64{})
	if err != nil {
		t.Fatalf("clacks Scan against opencode %s database: %v", version, err)
	}
	for _, want := range checks {
		found := false
		for _, ch := range changes {
			if ch.Table == want.table {
				found = true

				break
			}
		}
		if !found {
			t.Errorf("opencode %s: Scan emitted no %s changes (changes: %+v)", version, want.table, changes)
		}
	}

	dst := &Source{DBPath: dstPath, LocalHome: "/home/compat"}
	if err := dst.Apply(ctx, changes); err != nil {
		t.Fatalf("clacks Apply against opencode %s database: %v", version, err)
	}
	for _, want := range checks {
		if got := compatCount(t, dstPath, want.table, want.where); got != want.want {
			t.Errorf("opencode %s: %s rows matching %q on B = %d, want %d", version, want.table, want.where, got, want.want)
		}
	}

	versions := map[string]int64{}
	for _, ch := range changes {
		versions[record.VersionKey(ch.Table, ch.PK)] = ch.TimeUpdated
	}
	sessions, err := dst.ListSessions(ctx, versions)
	if err != nil {
		t.Fatalf("ListSessions against opencode %s database: %v", version, err)
	}
	foundSession := false
	for _, s := range sessions {
		if s.ID == "ses_compat1" {
			foundSession = true
			if !s.Synced {
				t.Errorf("opencode %s: applied session not marked synced", version)
			}
		}
	}
	if !foundSession {
		t.Errorf("opencode %s: ses_compat1 missing from B ListSessions: %+v", version, sessions)
	}

	assertCompatPayloads(t, dstPath, version, major, hasPartRows)
}

// assertCompatPayloads checks the seeded text payloads survived the
// round-trip into B, in whichever storage shape this version uses.
func assertCompatPayloads(t *testing.T, dstPath, version string, major int, hasPartRows bool) {
	t.Helper()
	if major < 2 {
		data := compatQuery(t, dstPath, `SELECT data FROM part WHERE id='prt_compat1'`)
		if want := `{"type":"text","text":"compat part"}`; data != want {
			t.Errorf("opencode %s: part data on B = %q, want %q", version, data, want)
		}

		return
	}
	data := compatQuery(t, dstPath, `SELECT data FROM session_message WHERE id='msg_compat1'`)
	if want := `{"content":[{"type":"text","text":"compat folded"}]}`; data != want {
		t.Errorf("opencode %s: folded message data on B = %q, want %q", version, data, want)
	}
	if hasPartRows {
		// Both seeded parts, exact payloads: a round-trip that keeps a
		// row but corrupts or swaps its payload must fail here.
		for ord, want := range map[int]string{
			0: `{"type":"text","text":"compat part"}`,
			1: `{"type":"tool","name":"write"}`,
		} {
			data = compatQuery(t, dstPath, fmt.Sprintf(`SELECT data FROM session_part WHERE message_id='msg_compat2' AND ordinal=%d`, ord))
			if data != want {
				t.Errorf("opencode %s: session_part ordinal %d data on B = %q, want %q", version, ord, data, want)
			}
		}
	}
}
