package sync

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
	"github.com/rodneyosodo/clacks/internal/client"
	"github.com/rodneyosodo/clacks/internal/crypto"
	"github.com/rodneyosodo/clacks/internal/record"
	"github.com/rodneyosodo/clacks/internal/source"
)

// Session drives one `clacks sync`: scan, diff, upload/download, apply.
type Session struct {
	HostID  string
	Key     [32]byte
	Version string // opencode version stamped on new records
	Store   *record.Store
	Client  *client.Client
	Sources []source.Source
	// Force re-emits all local rows, ignoring row_versions cursors.
	Force bool
}

// Sync runs the full loop.
func (s *Session) Sync(ctx context.Context) error {
	// 1. Scan: local changes -> new records under this host.
	for _, src := range s.Sources {
		if err := s.scanSource(ctx, src); err != nil {
			return fmt.Errorf("scan %s: %w", src.Tag(), err)
		}
	}

	// 2. Diff.
	local, err := s.Store.Status(ctx)
	if err != nil {
		return err
	}
	remote, err := s.Client.Status(ctx)
	if err != nil {
		return fmt.Errorf("remote status: %w", err)
	}
	decisions := Diff(local, remote)
	for _, d := range decisions {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		switch d.Op {
		case Upload:
			// Fill any gap below the remote maximum first: Diff compares
			// only maxima, so a local hole beside a remote copy would
			// otherwise never be downloaded.
			if d.Remote != nil {
				if err := s.fillGap(ctx, d.Host, d.Tag, *d.Remote); err != nil {
					return err
				}
			}
			slog.Info("uploading", slog.String("host", d.Host), slog.String("tag", d.Tag))
			if err := s.upload(ctx, d.Host, d.Tag, remote); err != nil {
				return err
			}
		case Download:
			slog.Info("downloading", slog.String("host", d.Host), slog.String("tag", d.Tag))
			if d.Remote == nil {
				continue
			}
			if err := s.download(ctx, d.Host, d.Tag, *d.Remote); err != nil {
				return err
			}
		case Noop:
			// Equal maxima can still hide a gap (a failed page beside a
			// committed later page). Check contiguity before declaring
			// the series up to date.
			if d.Remote != nil {
				if err := s.fillGap(ctx, d.Host, d.Tag, *d.Remote); err != nil {
					return err
				}
			} else {
				slog.Debug("up to date", slog.String("host", d.Host), slog.String("tag", d.Tag))
			}
		}
	}

	// 3. Apply records from other hosts past the applied cursor.
	for _, src := range s.Sources {
		if err := s.applySource(ctx, src); err != nil {
			return fmt.Errorf("apply %s: %w", src.Tag(), err)
		}
	}

	return nil
}

func (s *Session) scanSource(ctx context.Context, src source.Source) error {
	versions, err := s.Store.RowVersions(ctx)
	if err != nil {
		return err
	}
	if s.Force {
		versions = map[string]int64{}
	}
	changes, err := src.Scan(ctx, versions)
	if err != nil {
		return err
	}
	if len(changes) == 0 {
		return nil
	}
	slog.Debug("scanned local changes", slog.String("tag", src.Tag()), slog.Int("changes", len(changes)))
	batches, err := record.BatchChanges(changes)
	if err != nil {
		return err
	}
	// One MAX(idx) lookup for the whole scan, incremented locally per
	// batch, instead of one query per record.
	next, err := s.Store.NextIdx(ctx, s.HostID, src.Tag())
	if err != nil {
		return err
	}
	for _, batch := range batches {
		// Echo suppression entries, committed atomically with the record
		// below: scanned rows are "already synced" only once both land.
		entries := make([]record.RowVersionEntry, len(batch.Changes))
		for i, ch := range batch.Changes {
			entries[i] = record.RowVersionEntry{Table: ch.Table, PK: ch.PK, TimeUpdated: ch.TimeUpdated}
		}
		// Insert with conflict detection: a concurrent scan (another
		// process on the same store, or a second Sync in this process)
		// may have taken `next` after our NextIdx lookup. INSERT OR
		// IGNORE would silently drop this batch, and marking its rows
		// synced would lose them forever — so on conflict, re-read the
		// next index and re-encrypt under it (new id/AAD, same JSON).
		inserted := false
		for range 16 {
			id := uuid.Must(uuid.NewV7()).String()
			aad := crypto.AAD(id, s.HostID, src.Tag(), next)
			// batch.JSON was marshalled once by BatchChanges; don't redo it.
			nonce, data, err := record.EncodeJSON(s.Key, aad, batch.JSON)
			if err != nil {
				return err
			}
			rec := &record.Record{
				ID: id, Host: s.HostID, Tag: src.Tag(), Idx: next,
				Version: s.Version, Timestamp: record.NowMicros(),
				Nonce: nonce, Data: data,
			}
			err = s.Store.AppendWithRowVersions(ctx, rec, entries)
			if err == nil {
				inserted = true

				break
			}
			if !errors.Is(err, record.ErrRecordConflict) {
				return err
			}
			next, err = s.Store.NextIdx(ctx, s.HostID, src.Tag())
			if err != nil {
				return err
			}
		}
		if !inserted {
			return fmt.Errorf("scan %s: could not allocate a record index after repeated conflicts", src.Tag())
		}
		next++
	}

	return nil
}

func aadFor(id, host, tag string, idx uint64) []byte {
	return crypto.AAD(id, host, tag, idx)
}

// replayKey is the meta key remembering "replay apply from this idx" for a
// series whose applied cursor once jumped over a missing record (set by
// download when it fills a hole at or below the cursor).
func replayKey(host, tag string) string { return "apply_replay\x00" + host + "\x00" + tag }

// pageSize is how many records a store query fetches at once. 1000 is the
// maximum the server accepts for a download page, and it keeps a 3000-record
// first sync to a few queries. It is NOT the upload page size: uploads are
// bounded by bytes (see uploadMaxBytes), since a single record can be ~1 MiB.
const pageSize = 1000

// uploadMaxBytes caps the body of a single upload request. Paging by record
// count alone is unsafe: records vary from a few hundred bytes to ~1 MiB
// (incompressible payloads sit at the MaxBatchBytes ceiling), so a 1000-record
// page can run to hundreds of megabytes — past Cloudflare's ~100 MiB request
// limit, which is the 413 a large first sync dies with. 8 MiB keeps every
// request comfortably inside that limit (and any sane reverse proxy's) after
// base64 inflation, while staying big enough that normal syncs are still a
// handful of requests.
const uploadMaxBytes = 8 << 20

// uploadConcurrency is how many upload pages may be in flight at once. Uploads
// are bandwidth-bound: overlapping large bodies on one link does not raise
// throughput, it just splits the pipe and — on a slow uplink — pushes each
// request past the reverse proxy's timeout, which is the connection-reset a
// large first sync dies with. Upload sequentially.
const uploadConcurrency = 1

// downloadConcurrency is how many download pages may be in flight at once.
// Downloads are small requests dominated by round-trip latency, so overlapping
// them hides that latency.
const downloadConcurrency = 4

// nextPage fetches and moves one page. It reports the last idx it handled and
// whether any pages remain.
type nextPage func(ctx context.Context) (last uint64, more bool, err error)

// runPages drives nextPage across concurrency workers. The next start idx is
// shared, so each worker claims a distinct range. It returns the first error,
// cancelling the rest.
func runPages(ctx context.Context, concurrency int, fn nextPage) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		ferr error
	)
	fail := func(err error) {
		mu.Lock()
		if ferr == nil {
			ferr = err
		}
		mu.Unlock()
		cancel()
	}

	for range concurrency {
		wg.Go(func() {
			for {
				if ctx.Err() != nil {
					return
				}
				_, more, err := fn(ctx)
				if err != nil {
					fail(err)

					return
				}
				if !more {
					return
				}
			}
		})
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()

	return ferr
}

func (s *Session) upload(ctx context.Context, host, tag string, remote record.Status) error {
	start := uint64(0)
	if r, ok := remote.MaxIdx(host, tag); ok {
		start = r + 1
	}

	var (
		mu   sync.Mutex
		next = start
	)

	// claim atomically fetches the next byte-bounded batch of records,
	// advancing the cursor only as far as the records it hands back. The
	// mutex makes the claim atomic, so concurrent workers fetch disjoint
	// ranges instead of racing each other's Load/Store on a shared cursor.
	claim := func() ([]*record.Record, bool, error) {
		mu.Lock()
		defer mu.Unlock()

		var (
			group []*record.Record
			bytes int
		)
		for {
			recs, err := s.Store.List(ctx, host, tag, next, pageSize)
			if err != nil {
				return nil, false, err
			}
			if len(recs) == 0 {
				return group, false, nil
			}
			for _, r := range recs {
				// Base64 inflates []byte by ~4/3 on the wire.
				size := (len(r.Data) + len(r.Nonce)) * 4 / 3
				if len(group) > 0 && bytes+size > uploadMaxBytes {
					// Rewind to the first unclaimed record; the next claim
					// starts here so nothing is dropped.
					next = r.Idx

					return group, true, nil
				}
				group = append(group, r)
				bytes += size
			}
			next = recs[len(recs)-1].Idx + 1
			if bytes >= uploadMaxBytes {
				return group, true, nil
			}
		}
	}

	return runPages(ctx, uploadConcurrency, func(ctx context.Context) (uint64, bool, error) {
		group, more, err := claim()
		if err != nil || len(group) == 0 {
			return 0, false, err
		}
		// Pages are disjoint ranges and the server upserts on
		// (owner, host, tag, idx), so out-of-order arrival is harmless.
		if err := s.Client.Upload(ctx, group); err != nil {
			return 0, false, err
		}

		return group[len(group)-1].Idx, more, nil
	})
}

// fillGap downloads any missing records below remoteMax, when the local
// series has a hole. Diff sees only maxima, so without this an equal (or
// locally ahead) maximum would mask a gap forever.
func (s *Session) fillGap(ctx context.Context, host, tag string, remoteMax uint64) error {
	start, err := s.Store.ContiguousStart(ctx, host, tag)
	if err != nil {
		return err
	}
	if start > remoteMax {
		return nil
	}
	slog.Info("downloading missing records", slog.String("host", host), slog.String("tag", tag), slog.Uint64("from", start))

	return s.download(ctx, host, tag, remoteMax)
}

// download pulls every record up to remoteMax. Knowing the remote high-water
// mark up front means we can size the work exactly instead of probing until a
// short page comes back.
func (s *Session) download(ctx context.Context, host, tag string, remoteMax uint64) error {
	// Resume from the first missing index, not max+1: page workers commit
	// out of order, so a failed lower page beside a committed higher page
	// would otherwise be skipped forever (and apply's cursor would jump
	// over it).
	start, err := s.Store.ContiguousStart(ctx, host, tag)
	if err != nil {
		return err
	}
	if start > remoteMax {
		return nil
	}
	// Legacy-hole marker: if the applied cursor already sits beyond the
	// first missing index, an older sync must have advanced it past a
	// record that was missing at apply time. Remember where to replay
	// from so applySource revisits the (now downloading) record instead
	// of starting above the cursor forever.
	if cursor, err := s.Store.AppliedCursor(ctx, host, tag); err == nil && cursor >= 0 && start <= uint64(cursor) {
		if err := s.Store.MetaSet(ctx, replayKey(host, tag), strconv.FormatUint(start, 10)); err != nil {
			return err
		}
	}
	var next atomic.Uint64
	next.Store(start)

	return runPages(ctx, downloadConcurrency, func(ctx context.Context) (uint64, bool, error) {
		// Claim a distinct page-sized range with a CAS. The previous
		// Load-then-Store let every worker fetch the same first page
		// (and regress the cursor), duplicating bandwidth and inserts.
		var from uint64
		for {
			from = next.Load()
			if from > remoteMax {
				return 0, false, nil
			}
			if next.CompareAndSwap(from, from+pageSize) {
				break
			}
		}
		// Bound the query to this worker's claimed interval: with sparse
		// remote indices an unbounded LIMIT page would spill into the
		// next worker's range and download the same records twice.
		end := min(from+pageSize, remoteMax+1)
		recs, err := s.Client.DownloadRange(ctx, host, tag, from, end, pageSize)
		if err != nil {
			return 0, false, err
		}
		if len(recs) == 0 {
			// Empty range (sparse series): jump to the next populated
			// remote index instead of probing every page.
			more, err := s.jumpPastEmpty(ctx, host, tag, from, remoteMax, &next)
			if err != nil {
				return 0, false, err
			}

			return 0, more, nil
		}
		if err := s.Store.AppendBatch(ctx, recs); err != nil {
			return 0, false, err
		}
		last := recs[len(recs)-1].Idx

		return last, from+pageSize <= remoteMax, nil
	})
}

func (s *Session) applySource(ctx context.Context, src source.Source) error {
	status, err := s.Store.Status(ctx)
	if err != nil {
		return err
	}
	tags, ok := statusKeys(status, src.Tag())
	if !ok {
		return nil
	}
	for _, host := range tags {
		if host == s.HostID {
			continue
		}
		cursor, err := s.Store.AppliedCursor(ctx, host, src.Tag())
		if err != nil {
			return err
		}
		start := uint64(0)
		if cursor >= 0 {
			start = uint64(cursor) + 1
		}
		// Replay marker (see download): an earlier sync advanced the
		// cursor past a since-filled hole; start below the cursor so the
		// filled record is applied this time.
		markerKey := replayKey(host, src.Tag())
		hasReplay := false
		if marker, err := s.Store.MetaGet(ctx, markerKey); err != nil {
			return err
		} else if marker != "" {
			if from, err := strconv.ParseUint(marker, 10, 64); err == nil && from < start {
				start = from
				hasReplay = true
			}
		}
		maxIdx, _ := status.MaxIdx(host, src.Tag())
		batchStart := start
		// blocked latches at the first gap/deferred record across ALL
		// batches of this call: later records still apply (idempotent
		// replay), but the cursor must never move past the earliest
		// unapplied index or that record would be skipped forever.
		blocked := false
		haveAdvance := false
		var lastAdvanceTo uint64
		for batchStart <= maxIdx {
			recs, err := s.Store.List(ctx, host, src.Tag(), batchStart, 100)
			if err != nil {
				return err
			}
			if len(recs) == 0 {
				break
			}
			recChanges, deferred, err := s.applyRecords(ctx, src, host, recs)
			if err != nil {
				return err
			}
			// Advance the cursor only over records the source fully
			// applied. A record containing a deferred change (e.g.
			// session_part rows this database cannot hold yet) stops the
			// watermark: later records still applied above, and
			// re-applying them next sync is idempotent, but the deferred
			// records replay once the source can hold them. Only the
			// final watermark matters, so write it once per batch
			// instead of once per record.
			wasBlocked := blocked
			var advanceTo uint64
			advance := false
			// Stop at the first index gap too: advancing past a missing
			// record would skip it forever once it downloads. Records
			// beyond the gap still applied above and replay idempotently.
			expected := batchStart
			for i, r := range recs {
				if r.Idx != expected || hasAnyKey(recChanges[i], deferred) {
					blocked = true

					break
				}
				advanceTo, advance = r.Idx, true
				expected++
			}
			if advance && !wasBlocked {
				if err := s.Store.SetAppliedCursor(ctx, host, src.Tag(), advanceTo); err != nil {
					return err
				}
				lastAdvanceTo, haveAdvance = advanceTo, true
			}
			batchStart = recs[len(recs)-1].Idx + 1
		}
		// Replay complete once the cursor has re-advanced contiguously
		// to (or past) its previous watermark without hitting a block.
		if hasReplay && !blocked && haveAdvance && (cursor < 0 || lastAdvanceTo >= uint64(cursor)) {
			if err := s.Store.MetaSet(ctx, markerKey, ""); err != nil {
				return err
			}
		}
		_ = ctx
	}

	return nil
}

// applyRecords decodes one batch, applies it to the source, and records
// echo-suppression row versions. It returns the per-record changes and the
// deferred-skip keys so the caller can advance the applied cursor only
// over fully-applied contiguous records.
func (s *Session) applyRecords(ctx context.Context, src source.Source, host string, recs []*record.Record) ([][]record.Change, map[string]bool, error) {
	// Decode per record so the applied cursor can stop at the first
	// record the source deferred (see applySource).
	recChanges := make([][]record.Change, len(recs))
	var changes []record.Change
	for i, r := range recs {
		aad := aadFor(r.ID, r.Host, r.Tag, r.Idx)
		ch, err := record.DecodePayload(s.Key, aad, r.Nonce, r.Data)
		if err != nil {
			return nil, nil, fmt.Errorf("decrypt %s/%d: %w (wrong key? run `clacks key` on the other machine)", host, r.Idx, err)
		}
		recChanges[i] = ch
		changes = append(changes, ch...)
	}
	if len(changes) > 0 {
		slog.Info("applying remote changes", slog.String("tag", src.Tag()), slog.Int("changes", len(changes)))
		if err := src.Apply(ctx, changes); err != nil {
			return nil, nil, err
		}
		logSourceWarnings(src)
	}
	deferred := deferredSkipKeys(src)
	// Echo suppression for applied rows; deferred rows keep no row
	// version so they are not mistaken for synced. One transaction for
	// the whole batch instead of one autocommit per change.
	entries := make([]record.RowVersionEntry, 0, len(changes))
	for _, ch := range changes {
		if deferred[record.VersionKey(ch.Table, ch.PK)] {
			continue
		}
		entries = append(entries, record.RowVersionEntry{Table: ch.Table, PK: ch.PK, TimeUpdated: ch.TimeUpdated})
	}
	if err := s.Store.SetRowVersions(ctx, entries); err != nil {
		return nil, nil, err
	}

	return recChanges, deferred, nil
}

// jumpPastEmpty handles an empty download range in a sparse series: it
// advances the shared claim counter to the next populated remote index
// (when the server reports one) and reports whether more ranges remain.
func (s *Session) jumpPastEmpty(ctx context.Context, host, tag string, from, remoteMax uint64, next *atomic.Uint64) (bool, error) {
	nidx, ok, err := s.Client.NextIndex(ctx, host, tag, from)
	if err != nil {
		return false, err
	}
	if ok && nidx > from {
		if nidx > remoteMax {
			for {
				cur := next.Load()
				if cur > remoteMax || next.CompareAndSwap(cur, remoteMax+1) {
					break
				}
			}

			return false, nil
		}
		for {
			cur := next.Load()
			if cur >= nidx || next.CompareAndSwap(cur, nidx) {
				break
			}
		}

		return true, nil
	}
	// No jump available (older server, or answer raced): fall back to
	// claiming the next page-sized range.
	if next.Load() > remoteMax && from+pageSize > remoteMax {
		return false, nil
	}

	return from+pageSize <= remoteMax, nil
}

// sourceWarnings is implemented by sources that collect operator-visible
// warnings during Apply.
type sourceWarnings interface {
	Warnings() []string
}

// sourceDeferred is implemented by sources that skip changes only because
// the local store cannot hold them yet and could replay them later.
type sourceDeferred interface {
	DeferredSkips() []record.Change
}

func logSourceWarnings(src source.Source) {
	w, ok := src.(sourceWarnings)
	if !ok {
		return
	}
	for _, msg := range w.Warnings() {
		slog.Warn(msg, slog.String("tag", src.Tag()))
	}
}

func deferredSkipKeys(src source.Source) map[string]bool {
	keys := map[string]bool{}
	d, ok := src.(sourceDeferred)
	if !ok {
		return keys
	}
	for _, ch := range d.DeferredSkips() {
		keys[record.VersionKey(ch.Table, ch.PK)] = true
	}

	return keys
}

func hasAnyKey(changes []record.Change, keys map[string]bool) bool {
	if len(keys) == 0 {
		return false
	}
	for _, ch := range changes {
		if keys[record.VersionKey(ch.Table, ch.PK)] {
			return true
		}
	}

	return false
}

func statusKeys(status record.Status, tag string) ([]string, bool) {
	var hosts []string
	for h, tags := range status {
		if _, ok := tags[tag]; ok {
			hosts = append(hosts, h)
		}
	}
	if len(hosts) == 0 {
		return nil, false
	}

	return hosts, true
}
