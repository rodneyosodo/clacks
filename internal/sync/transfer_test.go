package sync

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/rodneyosodo/clacks/internal/client"
	"github.com/rodneyosodo/clacks/internal/crypto"
	"github.com/rodneyosodo/clacks/internal/record"
	"github.com/rodneyosodo/clacks/internal/server"
	"github.com/rodneyosodo/clacks/internal/source"
)

// newTransferServer starts one in-process sync server and registers a user.
func newTransferServer(t *testing.T) (string, string) {
	t.Helper()
	st, err := server.Open(t.Context(), filepath.Join(t.TempDir(), "srv.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	ts := httptest.NewServer(server.New(st).Handler())
	t.Cleanup(ts.Close)

	tok, err := client.New(ts.URL, "", false).Register(t.Context(), "u", "password1")
	if err != nil {
		t.Fatal(err)
	}

	return ts.URL, tok
}

// newSession builds a client-side session against an existing server.
func newSession(t *testing.T, url, token, hostID string) *Session {
	t.Helper()
	store, err := record.Open(t.Context(), filepath.Join(t.TempDir(), "clacks.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	key, err := crypto.NewKey()
	if err != nil {
		t.Fatal(err)
	}

	return &Session{
		HostID: hostID, Key: key, Store: store,
		Client: client.New(url, token, false),
	}
}

// seedRecords writes n single-change records straight into the local store.
func seedRecords(t *testing.T, s *Session, n int) {
	t.Helper()
	ctx := t.Context()
	for i := range n {
		idx, err := s.Store.NextIdx(ctx, s.HostID, "opencode")
		if err != nil {
			t.Fatal(err)
		}
		changes := []record.Change{{
			Table: "session", PK: fmt.Sprintf("ses_%d", i), TimeUpdated: int64(i),
			Columns: map[string]any{"id": fmt.Sprintf("ses_%d", i), "title": fmt.Sprintf("t%d", i)},
		}}
		id := record.NewRecordID()
		aad := aadFor(id, s.HostID, "opencode", idx)
		nonce, data, err := record.EncodePayload(s.Key, aad, changes)
		if err != nil {
			t.Fatal(err)
		}
		rec := &record.Record{
			ID: id, Host: s.HostID, Tag: "opencode", Idx: idx,
			Timestamp: record.NowMicros(), Nonce: nonce, Data: data,
		}
		if err := s.Store.Append(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
}

// seedBigRecords writes n records whose opaque Data blobs are dataSize bytes
// each. The blobs bypass the zstd path so they stay large (incompressible),
// which is what forces upload byte-paging instead of record-count paging.
func seedBigRecords(t *testing.T, s *Session, n, dataSize int) {
	t.Helper()
	ctx := t.Context()
	buf := make([]byte, dataSize)
	for i := range n {
		for j := range buf {
			buf[j] = byte((i*31 + j) % 256)
		}
		idx, err := s.Store.NextIdx(ctx, s.HostID, "opencode")
		if err != nil {
			t.Fatal(err)
		}
		rec := &record.Record{
			ID: record.NewRecordID(), Host: s.HostID, Tag: "opencode", Idx: idx,
			Timestamp: record.NowMicros(), Nonce: []byte{byte(i)}, Data: append([]byte(nil), buf...),
		}
		if err := s.Store.Append(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
}

// TestUploadBytePaged pushes records whose combined size far exceeds
// uploadMaxBytes, so the byte-bounded claim path (including the cursor rewind
// when a record would straddle a page) is exercised. Any record dropped or
// duplicated by that logic shows up as a gap or a short count here.
func TestUploadBytePaged(t *testing.T) {
	const (
		n        = 12
		dataSize = 2 << 20 // 2 MiB each => ~24 MiB total, 3+ requests at 8 MiB
	)
	url, tok := newTransferServer(t)
	a := newSession(t, url, tok, "host-a")
	seedBigRecords(t, a, n, dataSize)

	ctx := t.Context()
	remote, err := a.Client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.upload(ctx, a.HostID, "opencode", remote); err != nil {
		t.Fatal("upload:", err)
	}

	remote, err = a.Client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := remote.MaxIdx(a.HostID, "opencode"); got != n-1 {
		t.Fatalf("remote max idx = %d, want %d", got, n-1)
	}
	for start := 0; start < n; start += pageSize {
		got, err := a.Client.Download(ctx, a.HostID, "opencode", uint64(start), pageSize)
		if err != nil {
			t.Fatal(err)
		}
		for i, r := range got {
			if want := uint64(start + i); r.Idx != want {
				t.Fatalf("gap at %d: got idx %d, want %d", i, r.Idx, want)
			}
			if len(r.Data) != dataSize {
				t.Fatalf("idx %d: data len %d, want %d", r.Idx, len(r.Data), dataSize)
			}
		}
	}
}

// TestUploadDownloadMultiPage pushes more records than fit in one page, so the
// paging and concurrent-worker paths are actually exercised in both
// directions. Anything dropped or duplicated shows up here.
func TestUploadDownloadMultiPage(t *testing.T) {
	const n = 2500 // 3 pages at pageSize=1000
	url, tok := newTransferServer(t)
	a := newSession(t, url, tok, "host-a")
	seedRecords(t, a, n)

	ctx := t.Context()
	local, err := a.Store.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := local.MaxIdx(a.HostID, "opencode"); got != n-1 {
		t.Fatalf("seed max idx = %d, want %d", got, n-1)
	}

	remote, err := a.Client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.upload(ctx, a.HostID, "opencode", remote); err != nil {
		t.Fatal("upload:", err)
	}

	// The server must hold every record, with no gaps.
	remote, err = a.Client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := remote.MaxIdx(a.HostID, "opencode"); got != n-1 {
		t.Fatalf("remote max idx = %d, want %d", got, n-1)
	}
	for page := range n/pageSize + 1 {
		start := uint64(page * pageSize)
		got, err := a.Client.Download(ctx, a.HostID, "opencode", start, pageSize)
		if err != nil {
			t.Fatal(err)
		}
		for i, r := range got {
			if r.Idx != start+uint64(i) {
				t.Fatalf("page %d: gap at %d: got idx %d", page, i, r.Idx)
			}
		}
	}

	// Now a second machine pulls it all down.
	b := newSession(t, url, tok, "host-b")
	remoteMax := uint64(n - 1)
	if err := b.download(ctx, a.HostID, "opencode", remoteMax); err != nil {
		t.Fatal("download:", err)
	}
	blocal, err := b.Store.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := blocal.MaxIdx(a.HostID, "opencode"); got != remoteMax {
		t.Fatalf("B max idx = %d, want %d", got, remoteMax)
	}
	cnt, err := b.Store.Count(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cnt != n {
		t.Fatalf("B stored %d records, want %d", cnt, n)
	}
}

// TestDownloadEmptyRange checks the no-op path when the local side is already
// up to date.
func TestDownloadEmptyRange(t *testing.T) {
	url, tok := newTransferServer(t)
	a := newSession(t, url, tok, "host-a")
	seedRecords(t, a, 3)
	ctx := t.Context()
	remote, err := a.Client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.upload(ctx, a.HostID, "opencode", remote); err != nil {
		t.Fatal(err)
	}
	b := newSession(t, url, tok, "host-b")
	// Download a range beyond what the server holds: must be a clean no-op.
	if err := b.download(ctx, a.HostID, "opencode", 9999); err != nil {
		t.Fatal(err)
	}
	cnt, err := b.Store.Count(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cnt != 3 {
		t.Fatalf("got %d records, want 3", cnt)
	}
}

// TestSyncFillsGapWhenMaximaEqual: a missing middle record (as left by a
// failed lower download page beside a committed higher one) must be
// re-fetched even though local and remote maxima agree, where Diff alone
// would report Noop.
func TestSyncFillsGapWhenMaximaEqual(t *testing.T) {
	url, tok := newTransferServer(t)
	a := newSession(t, url, tok, "host-a")
	seedRecords(t, a, 5)
	ctx := t.Context()
	if err := a.Sync(ctx); err != nil {
		t.Fatal("a sync:", err)
	}

	b := newSession(t, url, tok, "host-b")
	if err := b.Sync(ctx); err != nil {
		t.Fatal("b first sync:", err)
	}
	if got, err := b.Store.ContiguousStart(ctx, "host-a", "opencode"); err != nil || got != 5 {
		t.Fatalf("after first sync contiguous start = %d, %v; want 5", got, err)
	}
	// Punch a hole: maxima still agree (4 == 4), indices 0,1,3,4 remain.
	if _, err := b.Store.DB().ExecContext(ctx, `DELETE FROM records WHERE host='host-a' AND idx=2`); err != nil {
		t.Fatal(err)
	}
	if err := b.Sync(ctx); err != nil {
		t.Fatal("b second sync:", err)
	}
	if got, err := b.Store.ContiguousStart(ctx, "host-a", "opencode"); err != nil || got != 5 {
		t.Fatalf("gap not filled: contiguous start = %d, %v; want 5", got, err)
	}
}

// recordingSource is a fake source.Source that records applied change PKs.
type recordingSource struct{ applied []string }

func (r *recordingSource) Tag() string { return "opencode" }

func (r *recordingSource) Scan(context.Context, map[string]int64) ([]record.Change, error) {
	return nil, nil
}

func (r *recordingSource) Apply(_ context.Context, changes []record.Change) error {
	for _, ch := range changes {
		r.applied = append(r.applied, ch.PK)
	}

	return nil
}

func containsPK(list []string, pk string) bool { return slices.Contains(list, pk) }

// TestApplyCursorStopsAtGapAndReplaysLegacyHole covers two cursor rules:
// the applied cursor must stop at the first missing index even though
// later records in the same call still apply, and a record downloaded
// into a hole below an old (legacy) cursor must still be applied via the
// replay marker download leaves behind.
func TestApplyCursorStopsAtGapAndReplaysLegacyHole(t *testing.T) {
	url, tok := newTransferServer(t)
	a := newSession(t, url, tok, "host-a")
	seedRecords(t, a, 5)
	ctx := t.Context()
	if err := a.Sync(ctx); err != nil {
		t.Fatal("a sync:", err)
	}
	b := newSession(t, url, tok, "host-b")
	b.Key = a.Key // same sync key, so b can decrypt a's records in apply
	if err := b.Sync(ctx); err != nil {
		t.Fatal("b download sync:", err)
	}
	// Punch a hole at idx 2 (records 0,1,3,4 remain, no cursor yet).
	if _, err := b.Store.DB().ExecContext(ctx, `DELETE FROM records WHERE host='host-a' AND idx=2`); err != nil {
		t.Fatal(err)
	}
	src := &recordingSource{}
	if _, _, _, err := b.applySource(ctx, src); err != nil {
		t.Fatal("apply with gap:", err)
	}
	if !containsPK(src.applied, "ses_3") {
		t.Fatalf("records after the gap should still apply, got %v", src.applied)
	}
	cursor, err := b.Store.AppliedCursor(ctx, "host-a", "opencode")
	if err != nil || cursor != 1 {
		t.Fatalf("cursor after gap = %d, %v; want 1 (stopped at the gap)", cursor, err)
	}
	// Simulate a legacy cursor that jumped the hole (4), then sync: the
	// hole fills via fillGap and the marker must replay ses_2.
	if err := b.Store.SetAppliedCursor(ctx, "host-a", "opencode", 4); err != nil {
		t.Fatal(err)
	}
	src.applied = nil
	b.Sources = []source.Source{src}
	if err := b.Sync(ctx); err != nil {
		t.Fatal("b legacy-hole sync:", err)
	}
	if !containsPK(src.applied, "ses_2") {
		t.Fatalf("downloaded hole record was not applied, got %v", src.applied)
	}
	cursor, err = b.Store.AppliedCursor(ctx, "host-a", "opencode")
	if err != nil || cursor != 4 {
		t.Fatalf("cursor after replay = %d, %v; want 4", cursor, err)
	}
}

// TestSyncQuarantinesUndecryptableHost: a host that synced with a different
// key (its records cannot be decrypted here) must not brick sync. The good
// host still applies and advances its cursor, the rogue series stays
// unapplied behind cursor -1 for a later retry once its key is fixed, and
// Sync itself succeeds because this machine's key demonstrably works for
// the account.
func TestSyncQuarantinesUndecryptableHost(t *testing.T) {
	url, tok := newTransferServer(t)
	ctx := t.Context()

	good := newSession(t, url, tok, "host-good")
	seedRecords(t, good, 3)
	if err := good.Sync(ctx); err != nil {
		t.Fatal("good sync:", err)
	}

	// A different key (newSession generates one): its records are
	// undecryptable to anyone holding `good`'s key. The host name sorts
	// before "host-good", so the rogue series is visited first: if a bad
	// series ever aborted the loop again, the good host would not apply.
	rogue := newSession(t, url, tok, "host-0-rogue")
	seedRecords(t, rogue, 2)
	if err := rogue.Sync(ctx); err != nil {
		t.Fatal("rogue sync:", err)
	}

	b := newSession(t, url, tok, "host-b")
	b.Key = good.Key
	src := &recordingSource{}
	b.Sources = []source.Source{src}
	if err := b.Sync(ctx); err != nil {
		t.Fatal("b sync with rogue host present:", err)
	}
	// ses_2 exists only on the good host (rogue seeded 2 records).
	if !containsPK(src.applied, "ses_2") {
		t.Fatalf("good host's records should still apply, got %v", src.applied)
	}
	if cursor, err := b.Store.AppliedCursor(ctx, "host-good", "opencode"); err != nil || cursor != 2 {
		t.Fatalf("good cursor = %d, %v; want 2", cursor, err)
	}
	if cursor, err := b.Store.AppliedCursor(ctx, "host-0-rogue", "opencode"); err != nil || cursor != -1 {
		t.Fatalf("rogue cursor = %d, %v; want -1 (held, retried next sync)", cursor, err)
	}

	// A second sync is a clean no-op for the good host and still succeeds.
	src.applied = nil
	if err := b.Sync(ctx); err != nil {
		t.Fatal("b second sync:", err)
	}
}

// TestSyncWrongKeyIsFatal: when no foreign record decrypts at all, the
// local key is the wrong one and sync must fail with the wrong-key hint
// rather than silently quarantining the whole account.
func TestSyncWrongKeyIsFatal(t *testing.T) {
	url, tok := newTransferServer(t)
	ctx := t.Context()

	a := newSession(t, url, tok, "host-a")
	seedRecords(t, a, 3)
	if err := a.Sync(ctx); err != nil {
		t.Fatal("a sync:", err)
	}

	b := newSession(t, url, tok, "host-b") // fresh random key: wrong key
	src := &recordingSource{}
	b.Sources = []source.Source{src}
	err := b.Sync(ctx)
	if err == nil || !strings.Contains(err.Error(), "wrong key") {
		t.Fatalf("sync with wrong key err = %v, want a wrong-key failure", err)
	}
	if len(src.applied) != 0 {
		t.Fatalf("nothing should apply under a wrong key, got %v", src.applied)
	}
}

// seedEncryptedRecord appends one record for host, encrypted under an
// explicit key, to s's store and uploads it to the server.
func seedEncryptedRecord(t *testing.T, s *Session, host string, key [32]byte, pk string) {
	t.Helper()
	ctx := t.Context()
	idx, err := s.Store.NextIdx(ctx, host, "opencode")
	if err != nil {
		t.Fatal(err)
	}
	id := record.NewRecordID()
	changes := []record.Change{{
		Table: "session", PK: pk, TimeUpdated: int64(idx), //nolint:gosec // G115: test record indices are tiny
		Columns: map[string]any{"id": pk},
	}}
	nonce, data, err := record.EncodePayload(key, aadFor(id, host, "opencode", idx), changes)
	if err != nil {
		t.Fatal(err)
	}
	rec := &record.Record{
		ID: id, Host: host, Tag: "opencode", Idx: idx,
		Timestamp: record.NowMicros(), Nonce: nonce, Data: data,
	}
	if err := s.Store.Append(ctx, rec); err != nil {
		t.Fatal(err)
	}
	if err := s.Client.Upload(ctx, []*record.Record{rec}); err != nil {
		t.Fatal(err)
	}
}

// TestSyncStopsSeriesAtUndecryptableRecord: records after an undecryptable
// one in the same series must not be applied this run — they may depend on
// the missing parent (a child change whose parent session is in the bad
// record would fail the source's foreign keys) and a later tombstone must
// not be applied only to be replayed against a newer local row while the
// cursor is held. Other hosts still apply.
func TestSyncStopsSeriesAtUndecryptableRecord(t *testing.T) {
	url, tok := newTransferServer(t)
	ctx := t.Context()

	good := newSession(t, url, tok, "host-good")
	seedRecords(t, good, 3)
	if err := good.Sync(ctx); err != nil {
		t.Fatal("good sync:", err)
	}

	// Rogue host (sorts first): idx 0 under its own key, idx 1 under the
	// good key — decryptable, but behind the bad record.
	rogue := newSession(t, url, tok, "host-0-rogue")
	seedRecords(t, rogue, 1)
	if err := rogue.Sync(ctx); err != nil {
		t.Fatal("rogue sync:", err)
	}
	seedEncryptedRecord(t, rogue, "host-0-rogue", good.Key, "ses_child_of_bad")

	b := newSession(t, url, tok, "host-b")
	b.Key = good.Key
	src := &recordingSource{}
	b.Sources = []source.Source{src}
	if err := b.Sync(ctx); err != nil {
		t.Fatal("b sync:", err)
	}
	if containsPK(src.applied, "ses_child_of_bad") {
		t.Fatalf("record after the undecryptable one must not apply, got %v", src.applied)
	}
	if !containsPK(src.applied, "ses_2") {
		t.Fatalf("good host should still apply, got %v", src.applied)
	}
	if cursor, err := b.Store.AppliedCursor(ctx, "host-0-rogue", "opencode"); err != nil || cursor != -1 {
		t.Fatalf("rogue cursor = %d, %v; want -1", cursor, err)
	}
}

// TestSyncHistoricalCursorProvesCurrentKey: a series that applied record 0
// under the current key and then gains an undecryptable record 1 must be
// quarantined, not reported as a wrong local key, on the next sync — even
// though nothing new decrypts in that run. The applied cursor record
// itself is the proof, re-decrypted under the current key.
func TestSyncHistoricalCursorProvesCurrentKey(t *testing.T) {
	url, tok := newTransferServer(t)
	ctx := t.Context()

	a := newSession(t, url, tok, "host-a")
	seedRecords(t, a, 1)
	if err := a.Sync(ctx); err != nil {
		t.Fatal("a sync:", err)
	}

	b := newSession(t, url, tok, "host-b")
	b.Key = a.Key
	src := &recordingSource{}
	b.Sources = []source.Source{src}
	if err := b.Sync(ctx); err != nil {
		t.Fatal("b first sync:", err)
	}
	if cursor, err := b.Store.AppliedCursor(ctx, "host-a", "opencode"); err != nil || cursor != 0 {
		t.Fatalf("cursor = %d, %v; want 0", cursor, err)
	}

	otherKey, err := crypto.NewKey()
	if err != nil {
		t.Fatal(err)
	}
	seedEncryptedRecord(t, a, "host-a", otherKey, "ses_bad")
	src.applied = nil
	if err := b.Sync(ctx); err != nil {
		t.Fatal("b sync with corrupt record 1:", err)
	}
	if len(src.applied) != 0 {
		t.Fatalf("nothing new should apply, got %v", src.applied)
	}
	if cursor, err := b.Store.AppliedCursor(ctx, "host-a", "opencode"); err != nil || cursor != 0 {
		t.Fatalf("cursor = %d, %v; want 0 (held at the bad record)", cursor, err)
	}
}

// TestSyncHistoricalCursorUnderOldKeyDoesNotProve: a cursor written under
// a previous key must not bless a changed local key. After switching to a
// wrong key, a new undecryptable record is a wrong-key failure, not a
// quarantined rogue host.
func TestSyncHistoricalCursorUnderOldKeyDoesNotProve(t *testing.T) {
	url, tok := newTransferServer(t)
	ctx := t.Context()

	a := newSession(t, url, tok, "host-a")
	seedRecords(t, a, 2)
	if err := a.Sync(ctx); err != nil {
		t.Fatal("a sync:", err)
	}

	b := newSession(t, url, tok, "host-b")
	b.Key = a.Key
	src := &recordingSource{}
	b.Sources = []source.Source{src}
	if err := b.Sync(ctx); err != nil {
		t.Fatal("b first sync:", err)
	}

	badKey, err := crypto.NewKey()
	if err != nil {
		t.Fatal(err)
	}
	seedEncryptedRecord(t, a, "host-a", badKey, "ses_bad")
	otherKey, err := crypto.NewKey()
	if err != nil {
		t.Fatal(err)
	}
	b.Key = otherKey // local key changed; the cursor above was under a.Key
	err = b.Sync(ctx)
	if err == nil || !strings.Contains(err.Error(), "wrong key") {
		t.Fatalf("sync after key change err = %v, want a wrong-key failure", err)
	}
}

// failFirstSource fails its first Apply call, then records normally.
type failFirstSource struct {
	recordingSource

	calls int
}

func (f *failFirstSource) Apply(ctx context.Context, changes []record.Change) error {
	f.calls++
	if f.calls == 1 {
		return errors.New("boom: change applied without its parent")
	}

	return f.recordingSource.Apply(ctx, changes)
}

// TestSyncIsolatesApplyFailurePerHost: a series the source rejects must
// not stop later healthy hosts from applying. Sync returns an aggregated
// error at the end (the failure is not swallowed), with the failed
// series' cursor held for retry.
func TestSyncIsolatesApplyFailurePerHost(t *testing.T) {
	url, tok := newTransferServer(t)
	ctx := t.Context()

	good := newSession(t, url, tok, "host-good")
	seedRecords(t, good, 3)
	if err := good.Sync(ctx); err != nil {
		t.Fatal("good sync:", err)
	}

	// Decryptable by b (same key), but its host sorts first and the
	// source rejects its first batch.
	bad := newSession(t, url, tok, "host-0-badapply")
	bad.Key = good.Key
	seedRecords(t, bad, 2)
	if err := bad.Sync(ctx); err != nil {
		t.Fatal("bad-apply host sync:", err)
	}

	b := newSession(t, url, tok, "host-b")
	b.Key = good.Key
	src := &failFirstSource{}
	b.Sources = []source.Source{src}
	err := b.Sync(ctx)
	if err == nil || !strings.Contains(err.Error(), "apply failed") {
		t.Fatalf("sync err = %v, want an aggregated apply failure", err)
	}
	if !containsPK(src.applied, "ses_2") {
		t.Fatalf("good host should still apply after the failed series, got %v", src.applied)
	}
	if cursor, err := b.Store.AppliedCursor(ctx, "host-0-badapply", "opencode"); err != nil || cursor != -1 {
		t.Fatalf("failed series cursor = %d, %v; want -1 (held for retry)", cursor, err)
	}
	if cursor, err := b.Store.AppliedCursor(ctx, "host-good", "opencode"); err != nil || cursor != 2 {
		t.Fatalf("good cursor = %d, %v; want 2", cursor, err)
	}
}
