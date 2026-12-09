package client

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rodneyosodo/clacks/internal/record"
)

// shrinkBackoff speeds the retry tests up; the default backoff is half a
// second and would add seconds to the suite.
func shrinkBackoff(t *testing.T) {
	t.Helper()
	old := retryBackoffBase
	retryBackoffBase = time.Millisecond
	t.Cleanup(func() { retryBackoffBase = old })
}

func TestUploadRetriesTransient5xx(t *testing.T) {
	shrinkBackoff(t)
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= 2 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"db error"}`))

			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer ts.Close()

	c := New(ts.URL, "", false)
	recs := []*record.Record{{ID: "r1", Host: "h", Tag: "opencode", Idx: 0, Timestamp: 1, Nonce: []byte("n"), Data: []byte("d")}}
	if err := c.Upload(t.Context(), recs); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("handler called %d times, want 3", got)
	}
}

func TestUploadNoRetryOnClientError(t *testing.T) {
	shrinkBackoff(t)
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"bad records"}`))
	}))
	defer ts.Close()

	c := New(ts.URL, "", false)
	err := c.Upload(t.Context(), []*record.Record{{ID: "r1", Host: "h", Tag: "opencode", Idx: 0, Timestamp: 1, Nonce: []byte("n"), Data: []byte("d")}})
	if err == nil {
		t.Fatal("want error")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler called %d times, want 1 (no retry on 400)", got)
	}
}

func TestRetryable(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"500", &httpError{code: http.StatusInternalServerError}, true},
		{"503", &httpError{code: http.StatusServiceUnavailable}, true},
		{"429", &httpError{code: http.StatusTooManyRequests}, true},
		{"400", &httpError{code: http.StatusBadRequest}, false},
		{"401", &httpError{code: http.StatusUnauthorized}, false},
		{"404", &httpError{code: http.StatusNotFound}, false},
		{"unexpected EOF", io.ErrUnexpectedEOF, true},
	}
	for _, tc := range cases {
		if got := retryable(tc.err); got != tc.want {
			t.Errorf("retryable(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestStatusTrailingGarbageFails(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"h1":{"opencode":1}} garbage`))
	}))
	defer ts.Close()
	if _, err := New(ts.URL, "", false).Status(t.Context()); err == nil {
		t.Fatal("trailing garbage after a valid JSON value must fail")
	}
}

func TestStatusRetryDropsPartialEntries(t *testing.T) {
	shrinkBackoff(t)
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if calls.Add(1) == 1 {
			// Truncated body: declare more than we write so the client
			// sees an unexpected EOF mid-decode, after h1 was read.
			w.Header().Set("Content-Length", "100")
			_, _ = w.Write([]byte(`{"h1":{"opencode":3},"h2":`))

			return
		}
		_, _ = w.Write([]byte(`{"h2":{"opencode":1}}`))
	}))
	defer ts.Close()
	st, err := New(ts.URL, "", false).Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(st) != 1 {
		t.Fatalf("stale partial entries survived retry: %+v", st)
	}
	if _, ok := st["h1"]; ok {
		t.Fatalf("h1 from the truncated attempt leaked into the retry result: %+v", st)
	}
}

func TestUploadRetriesTruncatedBody(t *testing.T) {
	shrinkBackoff(t)
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Length", "100")
			_, _ = w.Write([]byte(`{}`))

			return
		}
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer ts.Close()
	c := New(ts.URL, "", false)
	recs := []*record.Record{{ID: "r1", Host: "h", Tag: "opencode", Idx: 0, Timestamp: 1, Nonce: []byte("n"), Data: []byte("d")}}
	if err := c.Upload(t.Context(), recs); err != nil {
		t.Fatalf("truncated success body must be a retryable error, not silent success: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("handler called %d times, want 2 (one truncated attempt + retry)", got)
	}
}

func TestStatusWhitespaceOnlyBodyFails(t *testing.T) {
	shrinkBackoff(t)
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte("  \n"))
	}))
	defer ts.Close()
	if _, err := New(ts.URL, "", false).Status(t.Context()); err == nil {
		t.Fatal("whitespace-only response (no JSON value) must fail, not look like an empty status")
	}
	// EOF-without-value is classified retryable, so all attempts are used.
	if got := calls.Load(); got != 5 {
		t.Fatalf("handler called %d times, want 5 attempts", got)
	}
}

func TestUploadRetriesLongTruncatedBody(t *testing.T) {
	shrinkBackoff(t)
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			big := make([]byte, (1<<20)+12345)
			for i := range big {
				big[i] = 'x'
			}
			w.Header().Set("Content-Length", "4000000")
			_, _ = w.Write(big)

			return
		}
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer ts.Close()
	c := New(ts.URL, "", false)
	recs := []*record.Record{{ID: "r1", Host: "h", Tag: "opencode", Idx: 0, Timestamp: 1, Nonce: []byte("n"), Data: []byte("d")}}
	if err := c.Upload(t.Context(), recs); err != nil {
		t.Fatalf("body truncated after >1MiB must be retryable, not silent success: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("handler called %d times, want 2", got)
	}
}

func TestDownloadRangeFiltersToClaimedInterval(t *testing.T) {
	// Simulates an older server that ignores `end` and returns an
	// unbounded page: the client must still honour its claimed interval.
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var body strings.Builder
		body.WriteString("[")
		for i := range 6 {
			if i > 0 {
				body.WriteString(",")
			}
			fmt.Fprintf(&body, `{"id":"r%d","host":"h","tag":"opencode","idx":%d,"timestamp":1,"nonce":"bg==","data":"ZA=="}`, i, i)
		}
		body.WriteString("]")
		_, _ = w.Write([]byte(body.String()))
	}))
	defer ts.Close()
	recs, err := New(ts.URL, "", false).DownloadRange(t.Context(), "h", "opencode", 2, 4, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 || recs[0].Idx != 2 || recs[1].Idx != 3 {
		t.Fatalf("filtered page = %+v, want idx [2 3]", recs)
	}
}
