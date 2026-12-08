package e2e

import (
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/rodneyosodo/clacks/internal/client"
	"github.com/rodneyosodo/clacks/internal/crypto"
	"github.com/rodneyosodo/clacks/internal/server"
	"github.com/rodneyosodo/clacks/internal/source/opencode"
)

// TestThreeMachinesV2 runs three opencode 2.x machines through one server, so
// the v2 table set is exercised over the real scan/upload/download/apply path
// rather than only in adapter unit tests.
func TestThreeMachinesV2(t *testing.T) {
	ctx := t.Context()

	st, err := server.Open(ctx, filepath.Join(t.TempDir(), "srv.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ts := httptest.NewServer(server.New(st).Handler())
	defer ts.Close()

	c := client.New(ts.URL, "", false)
	tok, err := c.Register(ctx, "alice", "secret123")
	if err != nil {
		t.Fatal(err)
	}
	key, err := crypto.NewKey()
	if err != nil {
		t.Fatal(err)
	}

	a := newMachineSchema(t, ts.URL, tok, key, "a", opencode.CreateSchemaV2)
	b := newMachineSchema(t, ts.URL, tok, key, "b", opencode.CreateSchemaV2)
	cc := newMachineSchema(t, ts.URL, tok, key, "c", opencode.CreateSchemaV2)

	for _, m := range []*machine{a, b, cc} {
		p := "proj_" + m.host
		execOp(t, m.opDB, `INSERT INTO project(id, worktree, time_created, time_updated) VALUES(?,'/home/x/work',1,1)`, p)
		execOp(t, m.opDB, `INSERT INTO session_v2(id, project_id, directory, title, version, time_created, time_updated) VALUES(? ,?,'/home/x/work','from-'||?,'v',1,100)`,
			"ses_"+m.host, p, m.host)
	}

	// Two passes: the first publishes each series, the second lets them meet.
	for range 2 {
		for _, m := range []*machine{a, b, cc} {
			if err := m.session.Sync(ctx); err != nil {
				t.Fatalf("sync %s: %v", m.host, err)
			}
		}
	}

	for _, m := range []*machine{a, b, cc} {
		if got := countOp(t, m.opDB, `SELECT COUNT(*) FROM session_v2`); got != 3 {
			t.Errorf("%s: session_v2 rows = %d, want 3", m.host, got)
		}
		// v1-only tables must never be created.
		for _, table := range []string{"session", "message", "part", "todo"} {
			if got := countOp(t, m.opDB, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?`, table); got != 0 {
				t.Errorf("%s: v1 table %q was created on a v2 machine", m.host, table)
			}
		}
	}

	// A message authored on C reaches everyone, with parts folded into data.
	execOp(t, cc.opDB, `INSERT INTO session_message(id, session_id, type, seq, time_created, time_updated, data) VALUES('m1',?,'assistant',0,1,200,'{"parts":[]}')`, "ses_"+cc.host)
	// A 2.4-style message: data.content is empty and the assistant parts are
	// session_part rows keyed by (message_id, ordinal).
	execOp(t, cc.opDB, `INSERT INTO session_message(id, session_id, type, seq, time_created, time_updated, data) VALUES('m2',?,'assistant',1,1,200,'{"content":[]}')`, "ses_"+cc.host)
	execOp(t, cc.opDB, `INSERT INTO session_part(message_id, session_id, ordinal, type, time_created, time_updated, data) VALUES('m2',?,0,'tool',1,200,'{"type":"tool","name":"write"}')`, "ses_"+cc.host)
	execOp(t, cc.opDB, `INSERT INTO session_part(message_id, session_id, ordinal, type, time_created, time_updated, data) VALUES('m2',?,1,'text',1,200,'{"type":"text","text":"done"}')`, "ses_"+cc.host)
	execOp(t, cc.opDB, `UPDATE session_v2 SET time_updated=200 WHERE id=?`, "ses_"+cc.host)
	for _, m := range []*machine{cc, a, b} {
		if err := m.session.Sync(ctx); err != nil {
			t.Fatalf("sync %s: %v", m.host, err)
		}
	}
	for _, m := range []*machine{a, b, cc} {
		if got := countOp(t, m.opDB, `SELECT COUNT(*) FROM session_message WHERE id='m1'`); got != 1 {
			t.Errorf("%s: session_message m1 = %d, want 1", m.host, got)
		}
		if got := countOp(t, m.opDB, `SELECT COUNT(*) FROM session_part WHERE message_id='m2'`); got != 2 {
			t.Errorf("%s: session_part rows for m2 = %d, want 2", m.host, got)
		}
	}
}

// TestV2PartReplayAfterUpgrade: a machine whose database predates the
// session_part table receives the message shell but must hold its applied
// cursor at the deferred part record, so the parts replay once its
// database gains the table (opencode upgrade) instead of being lost.
func TestV2PartReplayAfterUpgrade(t *testing.T) {
	ctx := t.Context()

	st, err := server.Open(ctx, filepath.Join(t.TempDir(), "srv.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ts := httptest.NewServer(server.New(st).Handler())
	defer ts.Close()

	c := client.New(ts.URL, "", false)
	tok, err := c.Register(ctx, "alice", "secret123")
	if err != nil {
		t.Fatal(err)
	}
	key, err := crypto.NewKey()
	if err != nil {
		t.Fatal(err)
	}

	a := newMachineSchema(t, ts.URL, tok, key, "a", opencode.CreateSchemaV2)
	b := newMachineSchema(t, ts.URL, tok, key, "b", opencode.CreateSchemaV2)
	// B is an older 2.x database: no session_part table yet.
	execOp(t, b.opDB, `DROP TABLE session_part`)

	execOp(t, a.opDB, `INSERT INTO project(id, worktree, time_created, time_updated) VALUES('proj_a','/home/a/work',1,1)`)
	execOp(t, a.opDB, `INSERT INTO session_v2(id, project_id, directory, title, version, time_created, time_updated) VALUES('ses_a','proj_a','/home/a/work','hello','v',1,100)`)
	execOp(t, a.opDB, `INSERT INTO session_message(id, session_id, type, seq, time_created, time_updated, data) VALUES('m1','ses_a','assistant',0,1,100,'{"content":[]}')`)
	execOp(t, a.opDB, `INSERT INTO session_part(message_id, session_id, ordinal, type, time_created, time_updated, data) VALUES('m1','ses_a',0,'text',1,100,'{"type":"text","text":"done"}')`)

	if err := a.session.Sync(ctx); err != nil {
		t.Fatalf("sync A: %v", err)
	}
	if err := b.session.Sync(ctx); err != nil {
		t.Fatalf("sync B (pre-upgrade): %v", err)
	}
	// B got the session and message shell; the part was deferred, not lost.
	if got := countOp(t, b.opDB, `SELECT COUNT(*) FROM session_message WHERE id='m1'`); got != 1 {
		t.Fatalf("B session_message m1 = %d, want 1", got)
	}
	if got := countOp(t, b.opDB, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='session_part'`); got != 0 {
		t.Fatalf("B unexpectedly has session_part before upgrade")
	}
	// Simulate the opencode upgrade giving B the table, then sync again:
	// the held cursor must replay the deferred record.
	execOp(t, b.opDB, opencode.SchemaV2)
	if err := b.session.Sync(ctx); err != nil {
		t.Fatalf("sync B (post-upgrade): %v", err)
	}
	if got := countOp(t, b.opDB, `SELECT COUNT(*) FROM session_part WHERE message_id='m1' AND ordinal=0`); got != 1 {
		t.Fatalf("B session_part after replay = %d, want 1", got)
	}
	// And it stays exactly once after further syncs (cursor now advances).
	for range 2 {
		if err := a.session.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := b.session.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got := countOp(t, b.opDB, `SELECT COUNT(*) FROM session_part WHERE message_id='m1'`); got != 1 {
		t.Fatalf("B session_part after resyncs = %d, want 1", got)
	}
}
