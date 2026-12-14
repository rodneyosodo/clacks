package opencode

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rodneyosodo/clacks/internal/record"
	_ "modernc.org/sqlite"
)

// benchDB builds a v1 fixture DB with nSessions sessions, each with
// msgsPer messages and partsPer parts, all at time_updated=100.
func benchDB(b *testing.B, nSessions, msgsPer, partsPer int) string {
	b.Helper()
	p := filepath.Join(b.TempDir(), "opencode.db")
	db, err := sql.Open("sqlite", p+"?cache=shared")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;"); err != nil {
		b.Fatal(err)
	}
	if err := CreateSchema(ctx, db); err != nil {
		b.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO project(id, worktree, time_created, time_updated) VALUES('proj1','/home/alice/work',1,1)`); err != nil {
		b.Fatal(err)
	}
	data := `{"type":"text","text":"` + strings.Repeat("hello world ", 50) + `"}`
	for si := range nSessions {
		sid := fmt.Sprintf("ses_%d", si)
		if _, err := tx.ExecContext(ctx, `INSERT INTO session(id, project_id, directory, title, version, time_created, time_updated) VALUES(?, 'proj1','/home/alice/work','t','v',1,100)`, sid); err != nil {
			b.Fatal(err)
		}
		for mi := range msgsPer {
			mid := fmt.Sprintf("%s_msg_%d", sid, mi)
			if _, err := tx.ExecContext(ctx, `INSERT INTO message(id, session_id, time_created, time_updated, data) VALUES(?,?,1,100,?)`, mid, sid, data); err != nil {
				b.Fatal(err)
			}
			for pi := range partsPer {
				if _, err := tx.ExecContext(ctx, `INSERT INTO part(id, message_id, session_id, time_created, time_updated, data) VALUES(?,?,?,1,100,?)`,
					fmt.Sprintf("%s_prt_%d", mid, pi), mid, sid, data); err != nil {
					b.Fatal(err)
				}
			}
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}

	return p
}

func BenchmarkScanCold(b *testing.B) {
	p := benchDB(b, 100, 10, 2)
	src := &Source{DBPath: p}
	b.ReportAllocs()
	for b.Loop() {
		out, err := src.Scan(context.Background(), map[string]int64{})
		if err != nil {
			b.Fatal(err)
		}
		if len(out) == 0 {
			b.Fatal("no changes scanned")
		}
	}
}

func BenchmarkScanSteadyState(b *testing.B) {
	// Idle-scan benchmark (not a touched-session scan): every session has
	// time_updated=100 in both the database and versions, Scan emits zero
	// changes, and this measures only the unchanged-session pre-check path
	// that a daemon pays when nothing has changed since the last sync.
	p := benchDB(b, 100, 10, 2)
	src := &Source{DBPath: p}
	versions := map[string]int64{"project\x00proj1": 1}
	for si := range 100 {
		sid := fmt.Sprintf("ses_%d", si)
		versions[record.VersionKey("session", sid)] = 100
		for mi := range 10 {
			mid := fmt.Sprintf("%s_msg_%d", sid, mi)
			versions[record.VersionKey("message", mid)] = 100
			for pi := range 2 {
				versions[record.VersionKey("part", fmt.Sprintf("%s_prt_%d", mid, pi))] = 100
			}
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		out, err := src.Scan(context.Background(), versions)
		if err != nil {
			b.Fatal(err)
		}
		if len(out) != 0 {
			b.Fatalf("expected no changes, got %d", len(out))
		}
	}
}

func BenchmarkApply(b *testing.B) {
	p := benchDB(b, 50, 10, 2)
	dst := filepath.Join(b.TempDir(), "dst.db")
	// Build the change set once from a cold scan of the source DB.
	src := &Source{DBPath: p}
	changes, err := src.Scan(context.Background(), map[string]int64{})
	if err != nil {
		b.Fatal(err)
	}
	// Destination needs the schema; Apply requires tables to exist.
	db, err := sql.Open("sqlite", dst+"?cache=shared")
	if err != nil {
		b.Fatal(err)
	}
	if err := CreateSchema(context.Background(), db); err != nil {
		b.Fatal(err)
	}
	db.Close()
	target := &Source{DBPath: dst}
	b.ReportAllocs()
	// Advance every change's time_updated per iteration so the newer-wins
	// check writes instead of skipping against the previous iteration's
	// identical timestamps (which would measure a no-op Apply). Columns
	// carry the same value, as real scan/decoded changes do — keeping them
	// in sync is also what lets Apply's copy-on-write skip its map clone.
	for b.Loop() {
		for i := range changes {
			changes[i].TimeUpdated += 100
			if changes[i].Columns != nil {
				changes[i].Columns["time_updated"] = changes[i].TimeUpdated
			}
		}
		if err := target.Apply(context.Background(), changes); err != nil {
			b.Fatal(err)
		}
	}
}
