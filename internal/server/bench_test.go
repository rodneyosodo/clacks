package server

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"

	"github.com/rodneyosodo/clacks/internal/client"
	"github.com/rodneyosodo/clacks/internal/record"
)

// benchRecords builds n records with ~4KiB bodies (a typical compressed
// batch payload is a few KiB; 1MiB records exist but are the tail).
func benchRecords(n int, firstIdx uint64) []*record.Record {
	recs := make([]*record.Record, n)
	for i := range recs {
		recs[i] = &record.Record{
			ID: fmt.Sprintf("r-%d", firstIdx+uint64(i)), Host: "h1", Tag: "opencode",
			Idx: firstIdx + uint64(i), Version: "v", Timestamp: 1,
			Nonce: make([]byte, 24), Data: make([]byte, 4096),
		}
	}

	return recs
}

func benchClient(b *testing.B) (*client.Client, func()) {
	b.Helper()
	st, err := Open(context.Background(), b.TempDir()+"/srv.db")
	if err != nil {
		b.Fatal(err)
	}
	ts := httptest.NewServer(New(st).Handler())
	c := client.New(ts.URL, "", false)
	tok, err := c.Register(context.Background(), "u", "password1")
	if err != nil {
		b.Fatal(err)
	}
	c2 := client.New(ts.URL, tok, false)

	return c2, func() { ts.Close(); st.Close() }
}

func BenchmarkUpload(b *testing.B) {
	c, cleanup := benchClient(b)
	defer cleanup()
	ctx := context.Background()
	var next uint64
	b.ReportAllocs()
	for b.Loop() {
		recs := benchRecords(100, next)
		next += 100
		if err := c.Upload(ctx, recs); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDownload(b *testing.B) {
	c, cleanup := benchClient(b)
	defer cleanup()
	ctx := context.Background()
	if err := c.Upload(ctx, benchRecords(100, 0)); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		recs, err := c.DownloadRange(ctx, "h1", "opencode", 0, 100, 100)
		if err != nil {
			b.Fatal(err)
		}
		if len(recs) != 100 {
			b.Fatalf("got %d records", len(recs))
		}
	}
}
