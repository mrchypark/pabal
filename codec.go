package pabal

import (
	"bytes"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"

	gojson "github.com/goccy/go-json"
	kgzip "github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
)

const (
	// minCompressBytes avoids compression overhead on tiny JSON payloads.
	minCompressBytes = 256
	// maxPooledBufBytes prevents retaining abnormally large buffers in sync.Pool.
	maxPooledBufBytes = 4 << 20
	// maxDecompressedReqBytes bounds request decompression against zip bombs.
	maxDecompressedReqBytes = MaxAttachmentBytes + (1 << 20)
)

var (
	zstdMagic = []byte{0x28, 0xB5, 0x2F, 0xFD}

	bufPool = sync.Pool{
		New: func() any {
			return bytes.NewBuffer(make([]byte, 0, 4096))
		},
	}

	zstdFastEncPool = sync.Pool{
		New: func() any {
			enc, _ := zstd.NewWriter(nil,
				zstd.WithEncoderLevel(zstd.SpeedFastest),
				zstd.WithEncoderConcurrency(1),
			)
			return enc
		},
	}

	zstdArchiveEncPool = sync.Pool{
		New: func() any {
			enc, _ := zstd.NewWriter(nil,
				zstd.WithEncoderLevel(zstd.SpeedDefault),
				zstd.WithWindowSize(8<<20),
				zstd.WithEncoderConcurrency(1),
			)
			return enc
		},
	}

	zstdDecPool = sync.Pool{
		New: func() any {
			dec, _ := zstd.NewReader(nil,
				zstd.WithDecoderConcurrency(1),
				zstd.WithDecoderMaxMemory(64<<20),
			)
			return dec
		},
	}

	gzipFastEncPool = sync.Pool{
		New: func() any {
			w, _ := kgzip.NewWriterLevel(io.Discard, kgzip.BestSpeed)
			return w
		},
	}
)

func getBuf() *bytes.Buffer {
	b := bufPool.Get().(*bytes.Buffer)
	b.Reset()
	return b
}

func putBuf(b *bytes.Buffer) {
	if b == nil || b.Cap() > maxPooledBufBytes {
		return
	}
	b.Reset()
	bufPool.Put(b)
}

// isZstd reports whether data begins with the Zstandard frame magic bytes.
func isZstd(data []byte) bool {
	return len(data) >= 4 && bytes.Equal(data[:4], zstdMagic)
}

// compressZstdFast compresses src with Zstandard SpeedFastest using a pooled encoder.
func compressZstdFast(src []byte) []byte {
	enc := zstdFastEncPool.Get().(*zstd.Encoder)
	defer zstdFastEncPool.Put(enc)
	dst := make([]byte, 0, len(src)/4+64)
	return enc.EncodeAll(src, dst)
}

// compressZstdArchive compresses cold archive payloads with Zstandard SpeedDefault
// and an 8 MiB match window for high compression ratio.
func compressZstdArchive(src []byte) []byte {
	enc := zstdArchiveEncPool.Get().(*zstd.Encoder)
	defer zstdArchiveEncPool.Put(enc)
	dst := make([]byte, 0, len(src)/16+64)
	return enc.EncodeAll(src, dst)
}

// decompressZstd decodes a Zstandard frame using a pooled decoder.
func decompressZstd(src []byte) ([]byte, error) {
	dec := zstdDecPool.Get().(*zstd.Decoder)
	defer zstdDecPool.Put(dec)
	return dec.DecodeAll(src, nil)
}

// compressGzipFast compresses src with klauspost gzip BestSpeed using a pooled writer.
func compressGzipFast(src []byte) ([]byte, error) {
	buf := getBuf()
	defer putBuf(buf)
	gw := gzipFastEncPool.Get().(*kgzip.Writer)
	gw.Reset(buf)
	defer func() {
		gw.Reset(io.Discard)
		gzipFastEncPool.Put(gw)
	}()
	if _, err := gw.Write(src); err != nil {
		return nil, err
	}
	if err := gw.Close(); err != nil {
		return nil, err
	}
	out := make([]byte, buf.Len())
	copy(out, buf.Bytes())
	return out, nil
}

// negotiateEncoding selects the best supported Content-Encoding from Accept-Encoding
// per RFC 9110 q-values (tie-breaker: zstd > gzip). Zero-allocation fast path for common headers.
func negotiateEncoding(r *http.Request) string {
	if r == nil {
		return ""
	}
	vals := r.Header.Values("Accept-Encoding")
	if len(vals) == 0 {
		return ""
	}
	if len(vals) == 1 {
		switch vals[0] {
		case "":
			return ""
		case "zstd", "zstd, gzip", "zstd, gzip, br", "gzip, deflate, br, zstd", "gzip, br, zstd":
			return "zstd"
		case "gzip", "gzip, deflate", "gzip, deflate, br":
			return "gzip"
		}
	}
	zstdQ := -1.0
	gzipQ := -1.0
	for _, ae := range vals {
		for len(ae) > 0 {
			var part string
			if idx := strings.IndexByte(ae, ','); idx >= 0 {
				part = ae[:idx]
				ae = ae[idx+1:]
			} else {
				part = ae
				ae = ""
			}
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			enc, params, hasParams := strings.Cut(part, ";")
			enc = strings.TrimSpace(enc)
			q := 1.0
			if hasParams {
				parsed, ok := parseQuality(params)
				if !ok {
					continue
				}
				q = parsed
			}
			if strings.EqualFold(enc, "zstd") {
				if q > zstdQ {
					zstdQ = q
				}
			} else if strings.EqualFold(enc, "gzip") || strings.EqualFold(enc, "x-gzip") {
				if q > gzipQ {
					gzipQ = q
				}
			}
		}
	}
	if zstdQ <= 0 && gzipQ <= 0 {
		return ""
	}
	if zstdQ >= gzipQ && zstdQ > 0 {
		return "zstd"
	}
	if gzipQ > 0 {
		return "gzip"
	}
	return ""
}

func parseQuality(params string) (float64, bool) {
	for len(params) > 0 {
		var p string
		if idx := strings.IndexByte(params, ';'); idx >= 0 {
			p = params[:idx]
			params = params[idx+1:]
		} else {
			p = params
			params = ""
		}
		k, v, ok := strings.Cut(strings.TrimSpace(p), "=")
		if !ok || !strings.EqualFold(strings.TrimSpace(k), "q") {
			continue
		}
		q, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil || math.IsNaN(q) || math.IsInf(q, 0) || q < 0 || q > 1 {
			return 0, false
		}
		return q, true
	}
	return 1.0, true
}

func addVaryHeader(hdr http.Header, value string) {
	for _, existing := range hdr.Values("Vary") {
		for _, tok := range strings.Split(existing, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), value) {
				return
			}
		}
	}
	hdr.Add("Vary", value)
}

// marshalJSONFast encodes v to compact JSON bytes using goccy/go-json.
func marshalJSONFast(v any) ([]byte, error) {
	return gojson.Marshal(v)
}

// unmarshalJSONFast decodes JSON bytes using goccy/go-json.
func unmarshalJSONFast(data []byte, v any) error {
	return gojson.Unmarshal(data, v)
}

// decodeJSONBody decodes a bounded JSON request body using goccy/go-json,
// rejects trailing tokens, and writes 413 or 400 on failure.
func decodeJSONBody(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any, allowEmpty bool) bool {
	if r.Body == nil {
		if allowEmpty {
			return true
		}
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return false
	}
	limited := http.MaxBytesReader(w, r.Body, maxBytes)
	dec := gojson.NewDecoder(limited)
	err := dec.Decode(dst)
	if err != nil {
		if allowEmpty && errors.Is(err, io.EOF) {
			return true
		}
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return false
		}
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return false
	}
	var trailing any
	if tErr := dec.Decode(&trailing); !errors.Is(tErr, io.EOF) {
		var maxErr *http.MaxBytesError
		if errors.As(tErr, &maxErr) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return false
		}
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return false
	}
	return true
}

// writeJSONNegotiated encodes payload as JSON and compresses it with zstd/gzip
// when the client advertises support via Accept-Encoding.
func writeJSONNegotiated(w http.ResponseWriter, r *http.Request, status int, payload any) {
	raw, err := marshalJSONFast(payload)
	if err != nil {
		http.Error(w, "json encode failed", http.StatusInternalServerError)
		return
	}
	writeRawJSON(w, r, status, raw)
}

func writeRawJSON(w http.ResponseWriter, r *http.Request, status int, raw []byte) {
	hdr := w.Header()
	hdr.Set("Content-Type", "application/json")
	if hdr.Get("Cache-Control") == "" {
		hdr.Set("Cache-Control", "no-store")
	}
	addVaryHeader(hdr, "Accept-Encoding")

	enc := negotiateEncoding(r)
	if len(raw) >= minCompressBytes {
		switch enc {
		case "zstd":
			compressed := compressZstdFast(raw)
			hdr.Set("Content-Encoding", "zstd")
			hdr.Set("Content-Length", strconv.Itoa(len(compressed)))
			w.WriteHeader(status)
			_, _ = w.Write(compressed)
			return
		case "gzip":
			if compressed, err := compressGzipFast(raw); err == nil {
				hdr.Set("Content-Encoding", "gzip")
				hdr.Set("Content-Length", strconv.Itoa(len(compressed)))
				w.WriteHeader(status)
				_, _ = w.Write(compressed)
				return
			}
		}
	}
	hdr.Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

// withRequestDecompression wraps next to transparently decompress zstd or gzip
// HTTP request bodies sent with Content-Encoding, with strict compressed &
// decompressed size bounds and deterministic decoder cleanup.
func withRequestDecompression(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		vals := r.Header.Values("Content-Encoding")
		if len(vals) == 0 {
			next.ServeHTTP(w, r)
			return
		}
		if len(vals) > 1 {
			http.Error(w, "unsupported stacked content-encoding", http.StatusUnsupportedMediaType)
			return
		}
		ce := strings.ToLower(strings.TrimSpace(vals[0]))
		switch ce {
		case "", "identity":
			next.ServeHTTP(w, r)
			return
		case "zstd":
			if r.Body == nil {
				next.ServeHTTP(w, r)
				return
			}
			origBody := http.MaxBytesReader(w, r.Body, maxDecompressedReqBytes)
			zr, err := zstd.NewReader(origBody,
				zstd.WithDecoderConcurrency(1),
				zstd.WithDecoderMaxWindow(4<<20),
				zstd.WithDecoderMaxMemory(8<<20),
			)
			if err != nil {
				http.Error(w, "invalid zstd request body", http.StatusBadRequest)
				return
			}
			defer zr.Close()
			r.Body = http.MaxBytesReader(w, &decompressedReadCloser{
				Reader: zr,
				closeFn: func() error {
					return origBody.Close()
				},
			}, maxDecompressedReqBytes)
			r.Header.Del("Content-Encoding")
			r.ContentLength = -1
			next.ServeHTTP(w, r)
			return
		case "gzip", "x-gzip":
			if r.Body == nil {
				next.ServeHTTP(w, r)
				return
			}
			origBody := http.MaxBytesReader(w, r.Body, maxDecompressedReqBytes)
			gr, err := kgzip.NewReader(origBody)
			if err != nil {
				http.Error(w, "invalid gzip request body", http.StatusBadRequest)
				return
			}
			defer gr.Close()
			r.Body = http.MaxBytesReader(w, &decompressedReadCloser{
				Reader: gr,
				closeFn: func() error {
					err1 := gr.Close()
					err2 := origBody.Close()
					return errors.Join(err1, err2)
				},
			}, maxDecompressedReqBytes)
			r.Header.Del("Content-Encoding")
			r.ContentLength = -1
			next.ServeHTTP(w, r)
			return
		default:
			http.Error(w, "unsupported content-encoding", http.StatusUnsupportedMediaType)
		}
	})
}

type decompressedReadCloser struct {
	io.Reader
	closeFn func() error
}

func (d *decompressedReadCloser) Close() error {
	if d.closeFn != nil {
		return d.closeFn()
	}
	return nil
}

// sseStreamWriter wraps an http.ResponseWriter + http.Flusher with optional
// streaming zstd or gzip compression for SSE responses.
type sseStreamWriter struct {
	w       io.Writer
	flusher http.Flusher
	flushFn func() error
	closeFn func() error
}

func newSSEStreamWriter(w http.ResponseWriter, r *http.Request, flusher http.Flusher) *sseStreamWriter {
	addVaryHeader(w.Header(), "Accept-Encoding")
	enc := negotiateEncoding(r)
	switch enc {
	case "zstd":
		zw, err := zstd.NewWriter(w,
			zstd.WithEncoderLevel(zstd.SpeedFastest),
			zstd.WithWindowSize(64<<10),
			zstd.WithEncoderConcurrency(1),
		)
		if err == nil {
			w.Header().Set("Content-Encoding", "zstd")
			return &sseStreamWriter{
				w:       zw,
				flusher: flusher,
				flushFn: zw.Flush,
				closeFn: zw.Close,
			}
		}
	case "gzip":
		gw, err := kgzip.NewWriterLevel(w, kgzip.BestSpeed)
		if err == nil {
			w.Header().Set("Content-Encoding", "gzip")
			return &sseStreamWriter{
				w:       gw,
				flusher: flusher,
				flushFn: gw.Flush,
				closeFn: gw.Close,
			}
		}
	}
	return &sseStreamWriter{
		w:       w,
		flusher: flusher,
	}
}

func (sw *sseStreamWriter) Write(p []byte) (int, error) {
	return sw.w.Write(p)
}

func (sw *sseStreamWriter) Flush() error {
	if sw.flushFn != nil {
		if err := sw.flushFn(); err != nil {
			return err
		}
	}
	sw.flusher.Flush()
	return nil
}

func (sw *sseStreamWriter) Close() {
	if sw.closeFn != nil {
		_ = sw.closeFn()
	}
}
