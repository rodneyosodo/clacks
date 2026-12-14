package record

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func benchChanges(n int) []Change {
	out := make([]Change, n)
	for i := range out {
		out[i] = Change{
			Table: "part", PK: fmt.Sprintf("prt_%d", i), TimeUpdated: int64(1000 + i),
			Columns: map[string]any{
				"id": fmt.Sprintf("prt_%d", i), "message_id": "msg_1", "session_id": "ses_1",
				"data": `{"type":"text","text":"` + strings.Repeat("hello world ", 20) + `"}`,
			},
		}
	}

	return out
}

func BenchmarkEncodeDecodePayload(b *testing.B) {
	k := testKey()
	changes := benchChanges(500)
	aad := []byte("id|host|opencode|0")
	nonce, data, err := EncodePayload(k, aad, changes)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("encode", func(b *testing.B) {
		for b.Loop() {
			if _, _, err := EncodePayload(k, aad, changes); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("decode", func(b *testing.B) {
		for b.Loop() {
			if _, err := DecodePayload(k, aad, nonce, data); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkBatchChanges(b *testing.B) {
	changes := benchChanges(500)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := BatchChanges(changes); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBatchChangesLargeRows(b *testing.B) {
	// Rows big enough that a 500-row batch exceeds MaxBatchBytes many times
	// over: exercises the halving refinement in BatchChanges.
	changes := make([]Change, 200)
	for i := range changes {
		changes[i] = Change{Table: "part", PK: fmt.Sprintf("prt_%d", i), TimeUpdated: 1,
			Columns: map[string]any{"id": fmt.Sprintf("prt_%d", i), "data": strings.Repeat("x", 32<<10)}}
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := BatchChanges(changes); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreSetRowVersionPerRow(b *testing.B) {
	ctx := context.Background()
	s, err := Open(ctx, b.TempDir()+"/c.db")
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	b.ReportAllocs()
	// One autocommit Exec per call: 500 rows per iteration.
	for b.Loop() {
		for i := range 500 {
			if err := s.SetRowVersion(ctx, "part", fmt.Sprintf("prt_%d", i), int64(i)); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkStoreSetRowVersionsBatch(b *testing.B) {
	ctx := context.Background()
	s, err := Open(ctx, b.TempDir()+"/c.db")
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	// 10000 entries matches a sync apply batch (100 records × ~100-500
	// changes); at this size the one-time statement prepare amortises
	// the way it does in production.
	entries := make([]RowVersionEntry, 10000)
	for i := range entries {
		entries[i] = RowVersionEntry{Table: "part", PK: fmt.Sprintf("prt_%d", i), TimeUpdated: int64(i)}
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := s.SetRowVersions(ctx, entries); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreAppendBatch(b *testing.B) {
	ctx := context.Background()
	s, err := Open(ctx, b.TempDir()+"/c.db")
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	// 1000 records matches a download page (sync.pageSize).
	recs := make([]*Record, 1000)
	for i := range recs {
		recs[i] = &Record{ID: fmt.Sprintf("r-%d", i), Host: "h1", Tag: "opencode", Idx: uint64(i), Timestamp: 1,
			Nonce: make([]byte, 24), Data: make([]byte, 4096)}
	}
	b.ReportAllocs()
	// Vary ids/indices per iteration so INSERTs actually happen (reusing
	// the same ids would measure the INSERT OR IGNORE no-op path).
	iter := 0
	for b.Loop() {
		for i, r := range recs {
			r.ID = fmt.Sprintf("r-%d-%d", iter, i)
			r.Idx = uint64(iter*1000 + i)
		}
		iter++
		if err := s.AppendBatch(ctx, recs); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreAppendPerRecord(b *testing.B) {
	ctx := context.Background()
	s, err := Open(ctx, b.TempDir()+"/c.db")
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		rec := &Record{ID: fmt.Sprintf("r-%d", i), Host: "h1", Tag: "opencode", Idx: uint64(i), Timestamp: 1,
			Nonce: make([]byte, 24), Data: make([]byte, 4096)}
		if err := s.Append(ctx, rec); err != nil {
			b.Fatal(err)
		}
		i++
	}
}
