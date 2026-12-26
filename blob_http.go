package pabal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const defaultHTTPBlobTimeout = 30 * time.Second

func noHTTPRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func newDefaultHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:       timeout,
		CheckRedirect: noHTTPRedirect,
	}
}

func drainAndClose(rc io.ReadCloser) {
	if rc == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(rc, 4096))
	_ = rc.Close()
}

// HTTPBlobStoreConfig configures a standard HTTP content-addressed BlobStore client.
type HTTPBlobStoreConfig struct {
	// BaseURL is the HTTP origin of the external blob/artifact service.
	BaseURL string
	// Collection optionally scopes blob operations to
	// /api/v1/artifact/workspaces/{ws}/collections/{collection}/blobs.
	// When empty, workspace-scoped /api/v1/blobs/workspaces/{ws} is used.
	Collection string
	// HTTPClient overrides the default HTTP client when non-nil.
	HTTPClient *http.Client
	// AutoEnableCollection enables automatic collection registration
	// (PUT .../collections/{collection} with {"blob_enabled":true}) when
	// a collection-scoped blob request returns 409 Conflict. Defaults to true
	// when Collection is set.
	AutoEnableCollection *bool
}

// HTTPBlobStore implements BlobStore against a standard HTTP content-addressed
// immutable blob/artifact service supporting POST upload and GET Range reads.
type HTTPBlobStore struct {
	baseURL    string
	collection string
	autoEnable bool
	client     *http.Client

	mu      sync.RWMutex
	enabled map[string]bool
}

// NewHTTPBlobStore constructs an HTTPBlobStore from cfg.
func NewHTTPBlobStore(cfg HTTPBlobStoreConfig) (*HTTPBlobStore, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if base == "" {
		return nil, fmt.Errorf("%w: blob store base URL is required", ErrInvalidInput)
	}
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("%w: invalid blob store base URL %q", ErrInvalidInput, cfg.BaseURL)
	}
	col := strings.TrimSpace(cfg.Collection)
	if col != "" && !ValidID(col) {
		return nil, fmt.Errorf("%w: invalid blob store collection %q", ErrInvalidInput, col)
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = newDefaultHTTPClient(defaultHTTPBlobTimeout)
	}
	autoEnable := col != ""
	if cfg.AutoEnableCollection != nil {
		autoEnable = *cfg.AutoEnableCollection
	}
	return &HTTPBlobStore{
		baseURL:    base,
		collection: col,
		autoEnable: autoEnable,
		client:     hc,
		enabled:    make(map[string]bool),
	}, nil
}

// OpenBlobStoreFromEnv creates an HTTPBlobStore when PABAL_ARTIFACT_URL (or
// PABAL_BLOB_STORE_URL) is set, falling back to an in-memory MemBlobStore otherwise.
func OpenBlobStoreFromEnv() (BlobStore, error) {
	baseURL := strings.TrimSpace(os.Getenv("PABAL_ARTIFACT_URL"))
	if baseURL == "" {
		baseURL = strings.TrimSpace(os.Getenv("PABAL_BLOB_STORE_URL"))
	}
	if baseURL == "" {
		return NewMemBlobStore(), nil
	}
	collection := strings.TrimSpace(os.Getenv("PABAL_ARTIFACT_COLLECTION"))
	if collection == "" {
		collection = strings.TrimSpace(os.Getenv("PABAL_BLOB_STORE_COLLECTION"))
	}
	timeout := defaultHTTPBlobTimeout
	if raw := strings.TrimSpace(os.Getenv("PABAL_ARTIFACT_TIMEOUT")); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("%w: invalid PABAL_ARTIFACT_TIMEOUT %q", ErrInvalidInput, raw)
		}
		timeout = d
	}
	return NewHTTPBlobStore(HTTPBlobStoreConfig{
		BaseURL:    baseURL,
		Collection: collection,
		HTTPClient: newDefaultHTTPClient(timeout),
	})
}

func (s *HTTPBlobStore) blobCollectionURL(workspaceID string) string {
	return s.baseURL + "/api/v1/artifact/workspaces/" + url.PathEscape(workspaceID) + "/collections/" + url.PathEscape(s.collection)
}

func (s *HTTPBlobStore) blobsBaseURL(workspaceID string) string {
	if s.collection != "" {
		return s.blobCollectionURL(workspaceID) + "/blobs"
	}
	return s.baseURL + "/api/v1/blobs/workspaces/" + url.PathEscape(workspaceID)
}

func (s *HTTPBlobStore) blobObjectURL(workspaceID, assetID string) string {
	return s.blobsBaseURL(workspaceID) + "/" + url.PathEscape(assetID)
}

func (s *HTTPBlobStore) ensureCollectionBlobEnabled(ctx context.Context, workspaceID string) error {
	if s.collection == "" || !s.autoEnable {
		return nil
	}
	s.mu.RLock()
	ok := s.enabled[workspaceID]
	s.mu.RUnlock()
	if ok {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, s.blobCollectionURL(workspaceID), strings.NewReader(`{"blob_enabled":true}`))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("enable blob collection: %w", err)
	}
	drainAndClose(resp.Body)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("enable blob collection failed: status %d", resp.StatusCode)
	}
	s.mu.Lock()
	s.enabled[workspaceID] = true
	s.mu.Unlock()
	return nil
}

func (s *HTTPBlobStore) Create(ctx context.Context, workspaceID, _, mimeType, _ string, body []byte, _ map[string]string) (BlobMeta, bool, error) {
	if !ValidID(workspaceID) || len(body) == 0 {
		return BlobMeta{}, false, ErrInvalidInput
	}
	if s.collection != "" && s.autoEnable {
		if err := s.ensureCollectionBlobEnabled(ctx, workspaceID); err != nil {
			return BlobMeta{}, false, err
		}
	}
	return s.doCreate(ctx, workspaceID, mimeType, body, true)
}

func (s *HTTPBlobStore) doCreate(ctx context.Context, workspaceID, mimeType string, body []byte, allowRetry bool) (BlobMeta, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.blobsBaseURL(workspaceID), bytes.NewReader(body))
	if err != nil {
		return BlobMeta{}, false, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.ContentLength = int64(len(body))

	resp, err := s.client.Do(req)
	if err != nil {
		return BlobMeta{}, false, fmt.Errorf("upload blob: %w", err)
	}

	if resp.StatusCode == http.StatusConflict && allowRetry && s.collection != "" && s.autoEnable {
		drainAndClose(resp.Body)
		s.mu.Lock()
		delete(s.enabled, workspaceID)
		s.mu.Unlock()
		if err := s.ensureCollectionBlobEnabled(ctx, workspaceID); err != nil {
			return BlobMeta{}, false, err
		}
		return s.doCreate(ctx, workspaceID, mimeType, body, false)
	}
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		drainAndClose(resp.Body)
		if resp.StatusCode == http.StatusRequestEntityTooLarge {
			return BlobMeta{}, false, fmt.Errorf("%w: %s", ErrQuotaExceeded, strings.TrimSpace(string(errBody)))
		}
		return BlobMeta{}, false, fmt.Errorf("upload blob failed (status %d): %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024))
	drainAndClose(resp.Body)
	if err != nil {
		return BlobMeta{}, false, err
	}
	var out struct {
		SHA256 string `json:"sha256"`
		Size   int64  `json:"size"`
	}
	if err := unmarshalJSONFast(raw, &out); err != nil {
		return BlobMeta{}, false, fmt.Errorf("decode blob upload response: %w", err)
	}
	if out.SHA256 == "" {
		sum := sha256.Sum256(body)
		out.SHA256 = hex.EncodeToString(sum[:])
	}
	if !ValidID(out.SHA256) {
		return BlobMeta{}, false, fmt.Errorf("invalid blob id returned by server: %q", out.SHA256)
	}
	if out.Size <= 0 {
		out.Size = int64(len(body))
	}
	return BlobMeta{
		ID:     out.SHA256,
		SHA256: out.SHA256,
		Size:   out.Size,
		MIME:   mimeType,
	}, resp.StatusCode == http.StatusCreated, nil
}

// Get retrieves immutable blob metadata via a 1-byte Range probe (GET with
// Range: bytes=0-0) so backends that do not implement HEAD still work cleanly.
func (s *HTTPBlobStore) Get(ctx context.Context, workspaceID, assetID string) (BlobMeta, error) {
	if !ValidID(workspaceID) || !ValidID(assetID) {
		return BlobMeta{}, ErrInvalidInput
	}
	meta, rc, err := s.ContentRange(ctx, workspaceID, assetID, 0, 1)
	if err != nil {
		return BlobMeta{}, err
	}
	drainAndClose(rc)
	return meta, nil
}

// ContentRange streams the requested byte range [offset, offset+length) from the
// external HTTP blob service using standard HTTP Range requests.
func (s *HTTPBlobStore) ContentRange(ctx context.Context, workspaceID, assetID string, offset, length int64) (BlobMeta, io.ReadCloser, error) {
	if !ValidID(workspaceID) || !ValidID(assetID) {
		return BlobMeta{}, nil, ErrInvalidInput
	}
	if offset < 0 {
		offset = 0
	}
	return s.doContentRange(ctx, workspaceID, assetID, offset, length, true)
}

func (s *HTTPBlobStore) doContentRange(ctx context.Context, workspaceID, assetID string, offset, length int64, allowRetry bool) (BlobMeta, io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.blobObjectURL(workspaceID, assetID), nil)
	if err != nil {
		return BlobMeta{}, nil, err
	}
	sentRange := false
	if length > 0 {
		if offset > math.MaxInt64-length {
			return BlobMeta{}, nil, fmt.Errorf("%w: byte range overflow", ErrInvalidInput)
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
		sentRange = true
	} else if offset > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
		sentRange = true
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return BlobMeta{}, nil, fmt.Errorf("fetch blob: %w", err)
	}
	if resp.StatusCode == http.StatusConflict && allowRetry && s.collection != "" && s.autoEnable {
		drainAndClose(resp.Body)
		s.mu.Lock()
		delete(s.enabled, workspaceID)
		s.mu.Unlock()
		if err := s.ensureCollectionBlobEnabled(ctx, workspaceID); err != nil {
			return BlobMeta{}, nil, err
		}
		return s.doContentRange(ctx, workspaceID, assetID, offset, length, false)
	}
	if resp.StatusCode == http.StatusNotFound {
		drainAndClose(resp.Body)
		return BlobMeta{}, nil, ErrNotFound
	}
	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		totalSize := parseContentRangeTotal(resp.Header.Get("Content-Range"))
		drainAndClose(resp.Body)
		if totalSize >= 0 {
			return BlobMeta{
				ID:     assetID,
				SHA256: cleanETagDigest(resp.Header.Get("ETag"), assetID),
				Size:   totalSize,
				MIME:   resp.Header.Get("Content-Type"),
			}, io.NopCloser(bytes.NewReader(nil)), nil
		}
		return BlobMeta{}, nil, fmt.Errorf("fetch blob failed: unsatisfiable range (416)")
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		drainAndClose(resp.Body)
		return BlobMeta{}, nil, fmt.Errorf("fetch blob failed (status %d): %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}
	if sentRange && offset > 0 && resp.StatusCode == http.StatusOK {
		drainAndClose(resp.Body)
		return BlobMeta{}, nil, fmt.Errorf("blob server ignored Range header for offset %d (returned 200 OK)", offset)
	}

	totalSize := parseContentRangeTotal(resp.Header.Get("Content-Range"))
	if totalSize < 0 && resp.ContentLength >= 0 {
		totalSize = resp.ContentLength
	}
	meta := BlobMeta{
		ID:     assetID,
		SHA256: cleanETagDigest(resp.Header.Get("ETag"), assetID),
		Size:   totalSize,
		MIME:   resp.Header.Get("Content-Type"),
	}
	return meta, resp.Body, nil
}

// Delete is a safe no-op for immutable content-addressed HTTP blob stores.
func (s *HTTPBlobStore) Delete(_ context.Context, _, _ string) error {
	return nil
}

// PutDerivative is a safe no-op for raw content-addressed HTTP blob stores.
func (s *HTTPBlobStore) PutDerivative(_ context.Context, _, _, _, _, _ string, _ []byte) error {
	return nil
}

func cleanETagDigest(etag, fallback string) string {
	s := strings.TrimSpace(etag)
	s = strings.TrimPrefix(s, "W/")
	s = strings.Trim(s, `"`)
	if s == "" {
		return fallback
	}
	return s
}

// parseContentRangeTotal extracts total size from "bytes start-end/total" or "bytes */total".
func parseContentRangeTotal(hdr string) int64 {
	if hdr == "" {
		return -1
	}
	_, totalStr, ok := strings.Cut(hdr, "/")
	if !ok {
		return -1
	}
	totalStr = strings.TrimSpace(totalStr)
	if totalStr == "" || totalStr == "*" {
		return -1
	}
	v, err := strconv.ParseInt(totalStr, 10, 64)
	if err != nil || v < 0 {
		return -1
	}
	return v
}
