package record

import (
	"errors"
	"sync"

	"github.com/goccy/go-json"
	"github.com/klauspost/compress/zstd"
	"github.com/rodneyosodo/clacks/internal/crypto"
)

// Change is a single row mutation synced between machines.
type Change struct {
	Table       string         `json:"table"`
	PK          string         `json:"pk"`
	TimeUpdated int64          `json:"time_updated"`
	Columns     map[string]any `json:"columns,omitempty"`
	Tombstone   bool           `json:"tombstone,omitempty"`
	Version     string         `json:"version,omitempty"`
}

// Payload is the decrypted body of a Record: a batch of changes.
type Payload struct {
	Changes []Change `json:"changes"`
}

// MaxBatchRows and MaxBatchBytes bound record sizes (~1MB / 500 rows).
const (
	MaxBatchRows  = 500
	MaxBatchBytes = 1 << 20
)

// Constructing a zstd Encoder or Decoder allocates window buffers and hash
// tables: measured at ~5ms per record against ~0.35ms for the compression
// itself. A sync encodes thousands of records, so we pool them instead.
//
// The pool also unlocks parallelism. EncodeAll and DecodeAll are safe for
// concurrent use, but each EncodeAll call runs on a single goroutine, so one
// shared encoder would serialise. Handing each worker its own encoder gets us
// both reuse and parallelism.
var (
	encoderPool = sync.Pool{New: func() any {
		// SpeedFastest: record bodies are repetitive JSON, so the fastest
		// level compresses marginally better than the default (2.1% either
		// way) at ~2x the speed. Level choice is a speed decision here, not
		// a storage one.
		enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			panic(err) // only fails on invalid options, which are constant
		}

		return enc
	}}
	decoderPool = sync.Pool{New: func() any {
		dec, err := zstd.NewReader(nil)
		if err != nil {
			panic(err) // only fails on invalid options, which are constant
		}

		return dec
	}}
)

// EncodePayload marshals, compresses and encrypts changes for a record.
func EncodePayload(key [32]byte, aad []byte, changes []Change) ([]byte, []byte, error) {
	p := Payload{Changes: changes}
	raw, err := json.Marshal(p)
	if err != nil {
		return nil, nil, err
	}

	return EncodeJSON(key, aad, raw)
}

// EncodeJSON compresses and encrypts an already-marshalled payload. Callers
// that went through BatchChanges should prefer this: it skips the second
// serialisation of the same rows.
func EncodeJSON(key [32]byte, aad, raw []byte) ([]byte, []byte, error) {
	enc, ok := encoderPool.Get().(*zstd.Encoder)
	if !ok {
		return nil, nil, errors.New("clacks: zstd encoder pool corrupted")
	}
	compressed := enc.EncodeAll(raw, nil)
	encoderPool.Put(enc)

	return crypto.Encrypt(key, aad, compressed)
}

// DecodePayload decrypts and decompresses a record body.
func DecodePayload(key [32]byte, aad, nonce, data []byte) ([]Change, error) {
	compressed, err := crypto.Decrypt(key, aad, nonce, data)
	if err != nil {
		return nil, err
	}
	dec, ok := decoderPool.Get().(*zstd.Decoder)
	if !ok {
		return nil, errors.New("clacks: zstd decoder pool corrupted")
	}
	raw, err := dec.DecodeAll(compressed, nil)
	decoderPool.Put(dec)
	if err != nil {
		return nil, err
	}
	var p Payload
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, err
	}

	return p.Changes, nil
}

// Batch is one record's worth of changes, already serialised. Serialising is
// the most expensive part of encoding, so the size check and the payload are
// produced by a single Marshal: every row is serialised exactly once.
type Batch struct {
	Changes []Change
	// JSON is the marshalled Payload for Changes.
	JSON []byte
}

// BatchChanges splits changes into ~1MB / 500-row batches, marshalling each
// one exactly once and returning the bytes ready for compression.
func BatchChanges(changes []Change) ([]Batch, error) {
	var out []Batch
	if n := len(changes); n > 0 {
		out = make([]Batch, 0, (n+MaxBatchRows-1)/MaxBatchRows)
	}
	// One change marshalled by the packing fallback that did not fit the
	// previous batch; carried over so it is marshalled exactly once.
	var pending []byte
	for len(changes) > 0 {
		if pending == nil {
			batch, n, probePending, err := tryBulkBatch(changes)
			if err != nil {
				return nil, err
			}
			if n > 0 {
				out = append(out, batch)
				changes = changes[n:]

				continue
			}
			pending = probePending
		}
		// The batch is over MaxBatchBytes (or a carried-over change must be
		// packed first). Halving and re-marshalling measured ~63MB of throw-
		// away allocations on 200 large rows, so pack per-change instead:
		// each change is marshalled once and joined under the same
		// {"changes":[...]} envelope Payload produces.
		batch, n, nextPending, err := packChanges(changes, pending)
		if err != nil {
			return nil, err
		}
		pending = nextPending
		out = append(out, batch)
		changes = changes[n:]
	}

	return out, nil
}

// tryBulkBatch marshals up to MaxBatchRows changes in one Marshal, the fast
// path when the batch fits. It first probes with the first change: if that
// alone implies an over-size batch, the bulk marshal (which would be thrown
// away) is skipped and the probe is returned as the pending marshal for
// packChanges — marshalling a discarded oversize batch measured ~62MB of
// allocations for 200 large rows. A small first change costs one extra small
// marshal per batch. A small first change followed by huge ones returns
// n == 0 with no pending, and packChanges re-marshals per change.
func tryBulkBatch(changes []Change) (Batch, int, []byte, error) {
	end := min(len(changes), MaxBatchRows)
	probe, err := json.Marshal(changes[0])
	if err != nil {
		return Batch{}, 0, nil, err
	}
	if end > 1 && len(probe)*end > MaxBatchBytes {
		return Batch{}, 0, probe, nil
	}
	raw, err := json.Marshal(Payload{Changes: changes[:end]})
	if err != nil {
		return Batch{}, 0, nil, err
	}
	if len(raw) <= MaxBatchBytes || end == 1 {
		return Batch{Changes: changes[:end], JSON: raw}, end, nil, nil
	}

	return Batch{}, 0, nil, nil
}

// sliceWriter appends to a []byte through an io.Writer, letting a
// json.Encoder write straight into the batch buffer being built.
type sliceWriter struct{ b *[]byte }

func (w sliceWriter) Write(p []byte) (int, error) {
	*w.b = append(*w.b, p...)

	return len(p), nil
}

// packChanges marshals changes one at a time into a Payload JSON envelope,
// stopping before MaxBatchBytes (a single oversize change is allowed, as in
// BatchChanges) or MaxBatchRows. pending, when set, is the already-marshalled
// first change. It returns the batch, how many changes it consumed, and the
// marshalled bytes of the first change that did not fit (nil if none).
//
// Each change is encoded into a reused scratch buffer (the encoder reuses
// its internal buffer across calls, so a steady stream of same-sized rows
// allocates ~nothing per change), size-checked, then appended to buf. The
// scratch bytes transfer to the next batch as pending when a change does
// not fit, so nothing is re-marshalled.
func packChanges(changes []Change, pending []byte) (Batch, int, []byte, error) {
	// {"changes":[]} overhead.
	const overhead = len(`{"changes":[]}`)
	buf := make([]byte, 0, min(MaxBatchBytes, overhead+len(changes)*64))
	buf = append(buf, `{"changes":[`...)
	var scratch []byte
	enc := json.NewEncoder(sliceWriter{b: &scratch})
	count := 0
	for i := range changes {
		if count >= MaxBatchRows {
			break
		}
		var b []byte
		if i == 0 && pending != nil {
			b = pending
		} else {
			scratch = scratch[:0]
			if err := enc.Encode(changes[i]); err != nil {
				return Batch{}, 0, nil, err
			}
			// Encoder.Encode appends a trailing newline.
			b = scratch[:len(scratch)-1]
		}
		extra := len(b)
		if count > 0 {
			extra++ // comma
		}
		if count > 0 && len(buf)+extra+2 > MaxBatchBytes {
			// Does not fit: hand this change's marshal to the next batch.
			if i == 0 {
				// Unreachable (count > 0 implies i > 0), but pending must
				// not alias the caller's slice if this ever changes.
				b = append([]byte(nil), b...)
			}

			return Batch{Changes: changes[:count], JSON: append(buf, ']', '}')}, count, b, nil
		}
		if count > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, b...)
		count++
		if count == 1 {
			// Grow once to the estimated final size instead of doubling
			// (and copying) our way to 1MB per batch.
			want := min(len(buf)+len(b)*(min(len(changes), MaxBatchRows)-1)+2, MaxBatchBytes)
			if cap(buf) < want {
				grown := make([]byte, len(buf), want)
				copy(grown, buf)
				buf = grown
			}
		}
	}
	if count == 0 {
		// changes was empty or the first change failed above; BatchChanges
		// only calls packChanges with len(changes) > 0, so count >= 1 here
		// unless MaxBatchRows == 0 (it is not).
		return Batch{}, 0, nil, errors.New("clacks: empty batch")
	}
	// If we stopped at MaxBatchRows the caller re-enters BatchChanges' loop,
	// which will try the bulk marshal again; no pending marshal is carried.
	return Batch{Changes: changes[:count], JSON: append(buf, ']', '}')}, count, nil, nil
}
