package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"time"

	"github.com/rodneyosodo/clacks/internal/record"
)

// Client talks to a clacks server.
type Client struct {
	base   string
	token  string
	client *http.Client
}

// New returns a Client. When insecure is true, TLS certificate verification
// is skipped — meant for tunnels (ngrok/cloudflared) and self-signed servers
// in containers without a CA bundle. Never use it on networks you don't trust.
func New(base, token string, insecure bool) *Client {
	// Clone the default transport and tune it for clacks' traffic: up to 4
	// downloads run concurrently (the default keeps only 2 idle conns per
	// host, so later pages pay fresh TLS handshakes), idle conns survive a
	// daemon's 5-minute interval, and automatic gzip is off because record
	// bodies are base64 ciphertext — incompressible, so gzipping them only
	// burns CPU on both ends. Cloning per Client is fine now that the
	// daemon builds its session once instead of per sync.
	transport := http.DefaultTransport
	if def, ok := http.DefaultTransport.(*http.Transport); ok {
		clone := def.Clone()
		clone.MaxIdleConnsPerHost = 4
		clone.IdleConnTimeout = 10 * time.Minute
		clone.DisableCompression = true
		if insecure {
			clone.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec
		}
		transport = clone
	}

	return &Client{base: base, token: token, client: &http.Client{Transport: transport}}
}

// Register creates an account and returns a token.
func (c *Client) Register(ctx context.Context, username, password string) (string, error) {
	var out map[string]string
	err := c.do(ctx, "POST", "/register", map[string]string{"username": username, "password": password}, &out)

	return out["token"], err
}

// Login returns a fresh token.
func (c *Client) Login(ctx context.Context, username, password string) (string, error) {
	var out map[string]string
	err := c.do(ctx, "POST", "/login", map[string]string{"username": username, "password": password}, &out)

	return out["token"], err
}

// Status fetches the remote record status.
func (c *Client) Status(ctx context.Context) (record.Status, error) {
	var st record.Status
	err := c.doIdempotent(ctx, "GET", "/api/v0/record", nil, &st)
	if st == nil {
		st = record.Status{}
	}

	return st, err
}

// Upload posts a batch of records.
func (c *Client) Upload(ctx context.Context, recs []*record.Record) error {
	if len(recs) == 0 {
		return nil
	}

	return c.doIdempotent(ctx, "POST", "/api/v0/record", recs, nil)
}

// Download fetches one page of a series.
func (c *Client) Download(ctx context.Context, host, tag string, start uint64, count int) ([]*record.Record, error) {
	return c.DownloadRange(ctx, host, tag, start, 0, count)
}

// DownloadRange fetches one page of a series bounded to idx in [start, end).
// end == 0 means unbounded (the historical behaviour). Bounding matters
// with sparse remote indices: an unbounded LIMIT page spills into the next
// claimed range, downloading the same records twice.
func (c *Client) DownloadRange(ctx context.Context, host, tag string, start, end uint64, count int) ([]*record.Record, error) {
	q := url.Values{}
	q.Set("host", host)
	q.Set("tag", tag)
	q.Set("start", strconv.FormatUint(start, 10))
	if end != 0 {
		q.Set("end", strconv.FormatUint(end, 10))
	}
	q.Set("count", strconv.Itoa(count))
	var out []*record.Record
	err := c.doIdempotent(ctx, "GET", "/api/v0/record/next?"+q.Encode(), nil, &out)
	if err == nil && end != 0 {
		// Filter to the claimed interval client-side too: an older server
		// ignores `end` and returns an unbounded page that would overlap
		// neighbouring workers' ranges.
		filtered := out[:0]
		for _, r := range out {
			if r.Idx >= start && r.Idx < end {
				filtered = append(filtered, r)
			}
		}
		out = filtered
	}

	return out, err
}

// NextIndex returns the smallest remote idx >= from for a series, if the
// server supports it and one exists. It lets download workers jump over
// long empty (sparse) ranges instead of probing every page. An older
// server without the endpoint answers 404, reported as not-ok.
func (c *Client) NextIndex(ctx context.Context, host, tag string, from uint64) (uint64, bool, error) {
	q := url.Values{}
	q.Set("host", host)
	q.Set("tag", tag)
	q.Set("from", strconv.FormatUint(from, 10))
	var out struct {
		Idx *uint64 `json:"idx"`
	}
	err := c.doIdempotent(ctx, "GET", "/api/v0/record/nextidx?"+q.Encode(), nil, &out)
	if err != nil {
		if he, ok := errors.AsType[*httpError](err); ok && he.code == http.StatusNotFound {
			return 0, false, nil
		}

		return 0, false, err
	}
	if out.Idx == nil {
		return 0, false, nil
	}

	return *out.Idx, true, nil
}

// Me returns the authenticated username.
func (c *Client) Me(ctx context.Context) (string, error) {
	var out map[string]string
	err := c.do(ctx, "GET", "/api/v0/me", nil, &out)

	return out["username"], err
}

// ChangePassword verifies the current password and sets a new one, revoking
// every other token for the account.
func (c *Client) ChangePassword(ctx context.Context, oldPassword, newPassword string) error {
	return c.do(ctx, "POST", "/api/v0/password", map[string]string{"old_password": oldPassword, "new_password": newPassword}, nil)
}

// Logout revokes the current token on the server.
func (c *Client) Logout(ctx context.Context) error {
	return c.do(ctx, "POST", "/api/v0/logout", nil, nil)
}

// Wipe deletes all remote records for the user.
func (c *Client) Wipe(ctx context.Context) error {
	return c.do(ctx, "DELETE", "/api/v0/store", nil, nil)
}

// httpError is a non-2xx response from the server, carrying the status code so
// retry logic can tell a transient 5xx/429 from a permanent 4xx.
type httpError struct {
	code int
	body string
}

func (e *httpError) Error() string {
	return fmt.Sprintf("server %d: %s", e.code, e.body)
}

// retryable reports whether an error is worth retrying: a server-side error
// (5xx or 429), or a network/transport failure — a reset, timeout or truncated
// response. Client errors (4xx) and serialisation failures are permanent and
// returned as-is.
func retryable(err error) bool {
	if he, ok := errors.AsType[*httpError](err); ok {
		return he.code == http.StatusTooManyRequests || he.code >= http.StatusInternalServerError
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	if _, ok := errors.AsType[*url.Error](err); ok {
		return true
	}
	_, ok := errors.AsType[net.Error](err)

	return ok
}

const maxRetries = 4

// retryBackoffBase is the delay before the first retry; it doubles each
// attempt. A var so tests can shrink it.
var retryBackoffBase = 500 * time.Millisecond

// doIdempotent runs do, retrying transient failures with exponential backoff.
// It is only safe for operations the server treats as idempotent — record
// upload (INSERT OR IGNORE) and download/status (read-only) — where a retried
// or partially-delivered request cannot corrupt state.
func (c *Client) doIdempotent(ctx context.Context, method, path string, body, out any) error {
	// Marshal once: retries re-send the same bytes instead of paying a
	// full re-marshal of (potentially large) record batches per attempt.
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	var err error
	for attempt := 0; ; attempt++ {
		if err = c.doRaw(ctx, method, path, raw, out); err == nil {
			return nil
		}
		if ctx.Err() != nil || attempt >= maxRetries || !retryable(err) {
			return err
		}
		delay := retryBackoffBase * (1 << attempt)
		slog.Warn("retrying request", slog.Int("attempt", attempt+1), slog.String("method", method),
			slog.String("path", path), slog.Duration("delay", delay), slog.Any("error", err))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}

	return c.doRaw(ctx, method, path, raw, out)
}

func (c *Client) doRaw(ctx context.Context, method, path string, raw []byte, out any) error {
	var rdr io.Reader
	if raw != nil {
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rdr)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		// Only a bounded slice of the error body is ever surfaced. A read
		// failure here is a transport error, not the HTTP status: surface
		// it so retry logic can classify it as transient.
		b, err := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
		if err != nil {
			return err
		}

		return &httpError{code: resp.StatusCode, body: string(b)}
	}
	if out == nil {
		// Drain to EOF (streamed to Discard, never retained) so the
		// connection can return to the pool and a truncated body at any
		// size surfaces as an error instead of silent success. A bounded
		// read would report success for a body cut after the limit.
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			return err
		}

		return nil
	}
	// Stream-decode instead of ReadAll + Unmarshal: one allocation pass
	// over the (potentially multi-megabyte) body instead of a full copy
	// plus a decode. Decode into a fresh value and assign only on full
	// success: a truncated first attempt can leave partial map entries
	// behind, and a retry decoding into the same map would keep stale
	// keys the successful response does not contain.
	fresh := reflect.New(reflect.ValueOf(out).Elem().Type())
	dec := json.NewDecoder(resp.Body)
	if err := dec.Decode(fresh.Interface()); err != nil {
		if errors.Is(err, io.EOF) {
			// No JSON value at all (empty/whitespace body): every
			// endpoint that takes `out` answers with a JSON value, so
			// this is a truncated/malformed response, not an empty
			// result — treating it as success would silently drop e.g.
			// a whole download page.
			return io.ErrUnexpectedEOF
		}

		return err
	}
	// A valid value followed by garbage is a malformed response, not a
	// success: the stream must hold exactly one value.
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("clacks: trailing data in response")
		}

		return fmt.Errorf("clacks: trailing data in response: %w", err)
	}
	reflect.ValueOf(out).Elem().Set(fresh.Elem())

	return nil
}
