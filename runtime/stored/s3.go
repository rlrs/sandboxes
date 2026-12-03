package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	fillDeadline       = 60 * time.Second
	attemptReadTimeout = 20 * time.Second
	stallTimeout       = 5 * time.Second
	storeRetryDeadline = 300 * time.Second
	maxBackoff         = 15 * time.Second
	hedgeMin           = 150 * time.Millisecond
	hedgeMax           = 2 * time.Second
	maxHedges          = 2
	readBlockBytes     = 256 * 1024
)

var (
	errNotFound    = errors.New("object is not in the chunk store bucket")
	contentRangeRe = regexp.MustCompile(`^bytes (\d+)-(\d+)/(\d+)$`)
	starRangeRe    = regexp.MustCompile(`^bytes \*/(\d+)$`)
)

type errRangeNotSatisfiable struct {
	total    int64
	hasTotal bool
}

func (e *errRangeNotSatisfiable) Error() string { return "range is not satisfiable" }

type errS3Status struct {
	status int
	method string
	key    string
	body   string
}

func (e *errS3Status) Error() string {
	return fmt.Sprintf("S3 %s %s answered %d: %s", e.method, e.key, e.status, e.body)
}

type errRetryable struct {
	err error
}

func (e *errRetryable) Error() string { return e.err.Error() }
func (e *errRetryable) Unwrap() error { return e.err }

// --- AWS Signature V4 (query presigner + header signer) ---

type s3Signer struct {
	endpoint        string
	scheme          string
	netloc          string
	bucket          string
	region          string
	accessKeyID     string
	secretAccessKey string
	pathStyle       bool
}

func newS3Signer(endpoint, bucket, region, accessKeyID, secretAccessKey string, pathStyle bool) (*s3Signer, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid S3 endpoint %q", endpoint)
	}
	return &s3Signer{
		endpoint:        strings.TrimRight(endpoint, "/"),
		scheme:          u.Scheme,
		netloc:          u.Host,
		bucket:          bucket,
		region:          region,
		accessKeyID:     accessKeyID,
		secretAccessKey: secretAccessKey,
		pathStyle:       pathStyle,
	}, nil
}

func awsEscape(s string, keepSlash bool) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' || (keepSlash && c == '/') {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

func (s *s3Signer) signingKey(date string) []byte {
	k := hmacSHA256([]byte("AWS4"+s.secretAccessKey), date)
	k = hmacSHA256(k, s.region)
	k = hmacSHA256(k, "s3")
	return hmacSHA256(k, "aws4_request")
}

func (s *s3Signer) hostAndPath(key string) (host, canonicalPath string) {
	if s.pathStyle {
		host = s.netloc
		if key == "" {
			canonicalPath = "/" + awsEscape(s.bucket, false)
		} else {
			canonicalPath = "/" + awsEscape(s.bucket, false) + "/" + awsEscape(key, true)
		}
		return host, canonicalPath
	}
	host = s.bucket + "." + s.netloc
	if key == "" {
		canonicalPath = "/"
	} else {
		canonicalPath = "/" + awsEscape(key, true)
	}
	return host, canonicalPath
}

// presignURL matches sandboxes/chunk_index.py:S3Presigner.url exactly.
func (s *s3Signer) presignURL(key, method string, expires int, now time.Time) string {
	host, path := s.hostAndPath(key)
	stamp := now.UTC().Format("20060102T150405Z")
	date := stamp[:8]
	scope := fmt.Sprintf("%s/%s/s3/aws4_request", date, s.region)
	params := [][2]string{
		{"X-Amz-Algorithm", "AWS4-HMAC-SHA256"},
		{"X-Amz-Credential", s.accessKeyID + "/" + scope},
		{"X-Amz-Date", stamp},
		{"X-Amz-Expires", strconv.Itoa(expires)},
		{"X-Amz-SignedHeaders", "host"},
	}
	var q partsBuilder
	for i, kv := range params {
		if i > 0 {
			q.WriteByte('&')
		}
		q.WriteString(awsEscape(kv[0], false))
		q.WriteByte('=')
		q.WriteString(awsEscape(kv[1], false))
	}
	canonicalQuery := q.String()
	canonical := strings.Join([]string{
		method, path, canonicalQuery, "host:" + host + "\n", "host", "UNSIGNED-PAYLOAD",
	}, "\n")
	cHash := sha256.Sum256([]byte(canonical))
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256", stamp, scope, hex.EncodeToString(cHash[:]),
	}, "\n")
	sig := hex.EncodeToString(hmacSHA256(s.signingKey(date), stringToSign))
	return fmt.Sprintf("%s://%s%s?%s&X-Amz-Signature=%s", s.scheme, host, path, canonicalQuery, sig)
}

type partsBuilder = strings.Builder

func (s *s3Signer) signedRequest(ctx context.Context, method, key string, query url.Values, body []byte) (*http.Request, error) {
	host, path := s.hostAndPath(key)
	now := time.Now().UTC()
	stamp := now.Format("20060102T150405Z")
	date := stamp[:8]
	scope := fmt.Sprintf("%s/%s/s3/aws4_request", date, s.region)

	payloadHash := "UNSIGNED-PAYLOAD"
	var bodyReader io.Reader
	if body != nil {
		sum := sha256.Sum256(body)
		payloadHash = hex.EncodeToString(sum[:])
		bodyReader = bytes.NewReader(body)
	} else {
		empty := sha256.Sum256(nil)
		payloadHash = hex.EncodeToString(empty[:])
	}

	var canonicalQuery string
	if len(query) > 0 {
		keys := make([]string, 0, len(query))
		for k := range query {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var qb strings.Builder
		first := true
		for _, k := range keys {
			vals := append([]string(nil), query[k]...)
			sort.Strings(vals)
			for _, v := range vals {
				if !first {
					qb.WriteByte('&')
				}
				first = false
				qb.WriteString(awsEscape(k, false))
				qb.WriteByte('=')
				qb.WriteString(awsEscape(v, false))
			}
		}
		canonicalQuery = qb.String()
	}

	rawURL := fmt.Sprintf("%s://%s%s", s.scheme, host, path)
	if canonicalQuery != "" {
		rawURL += "?" + canonicalQuery
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, bodyReader)
	if err != nil {
		return nil, err
	}
	req.Host = host
	if body != nil {
		req.ContentLength = int64(len(body))
	}
	req.Header.Set("x-amz-content-sha256", payloadHash)
	req.Header.Set("x-amz-date", stamp)

	canonicalHeaders := fmt.Sprintf("host:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n", host, payloadHash, stamp)
	signedHeaders := "host;x-amz-content-sha256;x-amz-date"
	canonical := strings.Join([]string{method, path, canonicalQuery, canonicalHeaders, signedHeaders, payloadHash}, "\n")
	cHash := sha256.Sum256([]byte(canonical))
	stringToSign := strings.Join([]string{"AWS4-HMAC-SHA256", stamp, scope, hex.EncodeToString(cHash[:])}, "\n")
	sig := hex.EncodeToString(hmacSHA256(s.signingKey(date), stringToSign))
	req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		s.accessKeyID, scope, signedHeaders, sig))
	return req, nil
}

// --- Samples ring buffer for metrics percentiles ---

type samples struct {
	mu     sync.Mutex
	values []float64
	cap    int
	pos    int
	full   bool
	count  int64
}

func newSamples(capacity int) *samples {
	return &samples{values: make([]float64, 0, capacity), cap: capacity}
}

func (s *samples) add(seconds float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.values) < s.cap {
		s.values = append(s.values, seconds)
	} else {
		s.values[s.pos] = seconds
		s.pos = (s.pos + 1) % s.cap
		s.full = true
	}
	s.count++
}

func (s *samples) percentile(fraction, def float64) float64 {
	s.mu.Lock()
	ordered := append([]float64(nil), s.values...)
	s.mu.Unlock()
	if len(ordered) == 0 {
		return def
	}
	sort.Float64s(ordered)
	idx := int(fraction * float64(len(ordered)))
	if idx >= len(ordered) {
		idx = len(ordered) - 1
	}
	return ordered[idx]
}

func (s *samples) summary() map[string]any {
	s.mu.Lock()
	ordered := append([]float64(nil), s.values...)
	count := s.count
	s.mu.Unlock()
	pick := func(q float64) any {
		if len(ordered) == 0 {
			return nil
		}
		idx := int(q * float64(len(ordered)))
		if idx >= len(ordered) {
			idx = len(ordered) - 1
		}
		return math.Round(ordered[idx]*10000) / 10
	}
	sort.Float64s(ordered)
	var maxMS any
	if len(ordered) > 0 {
		maxMS = math.Round(ordered[len(ordered)-1]*10000) / 10
	}
	return map[string]any{
		"count":  count,
		"p50_ms": pick(0.5),
		"p90_ms": pick(0.9),
		"p99_ms": pick(0.99),
		"max_ms": maxMS,
	}
}

// --- S3 Client (index + mirror operations) + Hedged S3Source (extent fills) ---

type s3ObjectInfo struct {
	Key  string
	Size int64
}

type s3Backend interface {
	PresignGet(key string, expires int) string
	Stat(ctx context.Context, key string) (int64, bool, error)
	Get(ctx context.Context, key string, maxBytes int64) ([]byte, error)
	GetRange(ctx context.Context, key string, start int64, length int64, suffix bool) ([]byte, error)
	PutBytes(ctx context.Context, key string, payload []byte) (bool, error)
	ListObjects(ctx context.Context, prefix string) ([]s3ObjectInfo, error)
	FetchExtent(ctx context.Context, relative string, start, length int64, cache *extentCache, hedge bool) (tmpPath, sha string, size, total int64, err error)
	Stats() map[string]any
}

type httpS3Client struct {
	signer      *s3Signer
	prefix      string
	urlSeconds  int
	concurrency int
	deadline    time.Duration
	retryLimit  time.Duration
	client      *http.Client
	slots       chan struct{}
	ttfb        *samples
	latency     *samples

	mu       sync.Mutex
	counters map[string]int64
}

func newHTTPS3Client(signer *s3Signer, prefix string, concurrency, urlSeconds int) *httpS3Client {
	if concurrency < 1 {
		concurrency = 64
	}
	transport := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          concurrency * 4,
		MaxIdleConnsPerHost:   concurrency * 2,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: attemptReadTimeout,
		DisableCompression:    true,
	}
	return &httpS3Client{
		signer:      signer,
		prefix:      strings.Trim(prefix, "/"),
		urlSeconds:  urlSeconds,
		concurrency: concurrency,
		deadline:    fillDeadline,
		retryLimit:  storeRetryDeadline,
		client:      &http.Client{Transport: transport},
		slots:       make(chan struct{}, concurrency),
		ttfb:        newSamples(2048),
		latency:     newSamples(2048),
		counters: map[string]int64{
			"requests": 0, "bytes": 0, "errors": 0, "retries": 0, "hedged": 0, "hedge_wins": 0,
		},
	}
}

func (c *httpS3Client) inc(name string, delta int64) {
	c.mu.Lock()
	c.counters[name] += delta
	c.mu.Unlock()
}

func (c *httpS3Client) Stats() map[string]any {
	c.mu.Lock()
	out := make(map[string]any, len(c.counters)+2)
	for k, v := range c.counters {
		out[k] = v
	}
	c.mu.Unlock()
	out["ttfb"] = c.ttfb.summary()
	out["fill"] = c.latency.summary()
	return out
}

func (c *httpS3Client) PresignGet(key string, expires int) string {
	if expires <= 0 {
		expires = c.urlSeconds
	}
	return c.signer.presignURL(key, http.MethodGet, expires, time.Now())
}

func isRetryableStatus(status int) bool {
	return status >= 500 || status == 405 || status == 408 || status == 429
}

func (c *httpS3Client) withRetry(ctx context.Context, fn func() error) error {
	deadline := time.Now().Add(c.retryLimit)
	backoff := 500 * time.Millisecond
	for {
		err := fn()
		if err == nil {
			return nil
		}
		var re *errRetryable
		if !errors.As(err, &re) {
			return err
		}
		if time.Now().Add(backoff).After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (c *httpS3Client) Stat(ctx context.Context, key string) (int64, bool, error) {
	var size int64
	var exists bool
	err := c.withRetry(ctx, func() error {
		reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		req, err := c.signer.signedRequest(reqCtx, http.MethodHead, key, nil, nil)
		if err != nil {
			return err
		}
		resp, err := c.client.Do(req)
		if err != nil {
			return &errRetryable{err}
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			exists = false
			return nil
		}
		if isRetryableStatus(resp.StatusCode) {
			return &errRetryable{&errS3Status{status: resp.StatusCode, method: "HEAD", key: key}}
		}
		if resp.StatusCode >= 400 {
			return &errS3Status{status: resp.StatusCode, method: "HEAD", key: key}
		}
		size = resp.ContentLength
		exists = true
		return nil
	})
	return size, exists, err
}

func (c *httpS3Client) PutBytes(ctx context.Context, key string, payload []byte) (bool, error) {
	sz, exists, err := c.Stat(ctx, key)
	if err != nil {
		return false, err
	}
	if exists && sz == int64(len(payload)) {
		return false, nil
	}
	err = c.withRetry(ctx, func() error {
		reqCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		req, err := c.signer.signedRequest(reqCtx, http.MethodPut, key, nil, payload)
		if err != nil {
			return err
		}
		resp, err := c.client.Do(req)
		if err != nil {
			return &errRetryable{err}
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		resp.Body.Close()
		if isRetryableStatus(resp.StatusCode) {
			return &errRetryable{&errS3Status{status: resp.StatusCode, method: "PUT", key: key, body: string(body)}}
		}
		if resp.StatusCode >= 400 {
			return &errS3Status{status: resp.StatusCode, method: "PUT", key: key, body: string(body)}
		}
		return nil
	})
	return err == nil, err
}

func (c *httpS3Client) Get(ctx context.Context, key string, maxBytes int64) ([]byte, error) {
	var out []byte
	err := c.withRetry(ctx, func() error {
		reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		rawURL := c.PresignGet(key, c.urlSeconds)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
		if err != nil {
			return err
		}
		resp, err := c.client.Do(req)
		if err != nil {
			return &errRetryable{err}
		}
		defer resp.Body.Close()
		payload, err := readWithStall(resp.Body, maxBytes+1, stallTimeout)
		if err != nil {
			return &errRetryable{err}
		}
		if resp.StatusCode == http.StatusNotFound {
			return errNotFound
		}
		if isRetryableStatus(resp.StatusCode) {
			return &errRetryable{&errS3Status{status: resp.StatusCode, method: "GET", key: key, body: string(payload[:min(len(payload), 256)])}}
		}
		if resp.StatusCode >= 400 {
			return &errS3Status{status: resp.StatusCode, method: "GET", key: key, body: string(payload[:min(len(payload), 256)])}
		}
		if int64(len(payload)) > maxBytes {
			return errors.New("chunk store response exceeds its bound")
		}
		out = payload
		return nil
	})
	return out, err
}

func (c *httpS3Client) GetRange(ctx context.Context, key string, start, length int64, suffix bool) ([]byte, error) {
	if length <= 0 || (!suffix && start < 0) {
		return nil, errors.New("invalid chunk store range")
	}
	spec := fmt.Sprintf("bytes=%d-%d", start, start+length-1)
	if suffix {
		spec = fmt.Sprintf("bytes=-%d", length)
	}
	var out []byte
	err := c.withRetry(ctx, func() error {
		reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		rawURL := c.PresignGet(key, c.urlSeconds)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Range", spec)
		resp, err := c.client.Do(req)
		if err != nil {
			return &errRetryable{err}
		}
		defer resp.Body.Close()
		payload, err := readWithStall(resp.Body, length+1, stallTimeout)
		if err != nil {
			return &errRetryable{err}
		}
		if resp.StatusCode == http.StatusNotFound {
			return errNotFound
		}
		if isRetryableStatus(resp.StatusCode) {
			return &errRetryable{&errS3Status{status: resp.StatusCode, method: "GET", key: key}}
		}
		if resp.StatusCode >= 400 {
			return &errS3Status{status: resp.StatusCode, method: "GET", key: key}
		}
		if suffix {
			if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
				return errors.New("object store did not serve the requested range")
			}
			if int64(len(payload)) > length {
				return errors.New("chunk store response exceeds its bound")
			}
			out = payload
			return nil
		}
		cr := resp.Header.Get("Content-Range")
		expectedPrefix := fmt.Sprintf("bytes %d-%d/", start, start+length-1)
		if resp.StatusCode != http.StatusPartialContent || !strings.HasPrefix(cr, expectedPrefix) || int64(len(payload)) != length {
			return errors.New("object store did not serve the requested range")
		}
		out = payload
		return nil
	})
	return out, err
}

func readWithStall(r io.Reader, limit int64, stall time.Duration) ([]byte, error) {
	var buf bytes.Buffer
	chunk := make([]byte, 256*1024)
	type res struct {
		n   int
		err error
	}
	for {
		rem := limit - int64(buf.Len())
		if rem <= 0 {
			return buf.Bytes(), nil
		}
		toRead := chunk
		if int64(len(toRead)) > rem {
			toRead = chunk[:rem]
		}
		ch := make(chan res, 1)
		go func() {
			n, err := r.Read(toRead)
			ch <- res{n, err}
		}()
		select {
		case got := <-ch:
			if got.n > 0 {
				buf.Write(toRead[:got.n])
			}
			if got.err == io.EOF {
				return buf.Bytes(), nil
			}
			if got.err != nil {
				return nil, got.err
			}
		case <-time.After(stall):
			return nil, errors.New("object store read stalled")
		}
	}
}

type listBucketResult struct {
	IsTruncated           bool   `xml:"IsTruncated"`
	NextContinuationToken string `xml:"NextContinuationToken"`
	Contents              []struct {
		Key  string `xml:"Key"`
		Size int64  `xml:"Size"`
	} `xml:"Contents"`
}

func (c *httpS3Client) ListObjects(ctx context.Context, prefix string) ([]s3ObjectInfo, error) {
	var all []s3ObjectInfo
	token := ""
	for {
		var page listBucketResult
		err := c.withRetry(ctx, func() error {
			reqCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
			defer cancel()
			q := url.Values{"list-type": {"2"}, "prefix": {prefix}}
			if token != "" {
				q.Set("continuation-token", token)
			}
			req, err := c.signer.signedRequest(reqCtx, http.MethodGet, "", q, nil)
			if err != nil {
				return err
			}
			resp, err := c.client.Do(req)
			if err != nil {
				return &errRetryable{err}
			}
			body, rerr := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
			resp.Body.Close()
			if rerr != nil {
				return &errRetryable{rerr}
			}
			if isRetryableStatus(resp.StatusCode) {
				return &errRetryable{&errS3Status{status: resp.StatusCode, method: "LIST", key: prefix}}
			}
			if resp.StatusCode >= 400 {
				return &errS3Status{status: resp.StatusCode, method: "LIST", key: prefix, body: string(body[:min(len(body), 256)])}
			}
			page = listBucketResult{}
			return xml.Unmarshal(body, &page)
		})
		if err != nil {
			return nil, err
		}
		for _, item := range page.Contents {
			all = append(all, s3ObjectInfo{Key: item.Key, Size: item.Size})
		}
		if !page.IsTruncated || page.NextContinuationToken == "" {
			break
		}
		token = page.NextContinuationToken
	}
	return all, nil
}

// --- Hedged ranged extent fill (matching chunk_store_node.py: S3Source) ---

func (c *httpS3Client) hedgeAfter() time.Duration {
	median := c.ttfb.percentile(0.5, hedgeMin.Seconds())
	d := time.Duration(3 * median * float64(time.Second))
	if d < hedgeMin {
		return hedgeMin
	}
	if d > hedgeMax {
		return hedgeMax
	}
	return d
}

type attemptOutcome struct {
	path   string
	sha    string
	size   int64
	total  int64
	hedged bool
	err    error
}

func (c *httpS3Client) FetchExtent(ctx context.Context, relative string, start, length int64, cache *extentCache, hedge bool) (string, string, int64, int64, error) {
	deadline := time.Now().Add(c.deadline)
	backoff := 100 * time.Millisecond
	started := time.Now()
	maxH := 0
	if hedge {
		maxH = maxHedges
	}
	for {
		path, sha, size, total, err := c.hedgedFetch(ctx, relative, start, length, cache, deadline, maxH)
		if err == nil {
			c.latency.add(time.Since(started).Seconds())
			return path, sha, size, total, nil
		}
		var re *errRetryable
		if !errors.As(err, &re) {
			return "", "", 0, 0, err
		}
		if time.Now().Add(backoff).After(deadline) {
			return "", "", 0, 0, fmt.Errorf("S3 fill did not complete: %w", err)
		}
		c.inc("retries", 1)
		select {
		case <-ctx.Done():
			return "", "", 0, 0, ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 2*time.Second)
	}
}

func (c *httpS3Client) hedgedFetch(ctx context.Context, relative string, start, length int64, cache *extentCache, deadline time.Time, maxH int) (string, string, int64, int64, error) {
	waitDur := time.Until(deadline)
	if waitDur <= 0 {
		return "", "", 0, 0, &errRetryable{errors.New("S3 attempts exceeded the fill deadline")}
	}
	// Acquire primary slot.
	timer := time.NewTimer(waitDur)
	select {
	case c.slots <- struct{}{}:
		timer.Stop()
	case <-timer.C:
		return "", "", 0, 0, &errRetryable{errors.New("no S3 request slot")}
	case <-ctx.Done():
		timer.Stop()
		return "", "", 0, 0, ctx.Err()
	}

	raceCtx, cancelRace := context.WithDeadline(ctx, deadline)
	defer cancelRace()

	var progMu sync.Mutex
	progress := map[int]time.Time{}
	stalledFor := func() time.Duration {
		progMu.Lock()
		defer progMu.Unlock()
		var latest time.Time
		for _, t := range progress {
			if t.After(latest) {
				latest = t
			}
		}
		if latest.IsZero() {
			return 0
		}
		return time.Since(latest)
	}
	touch := func(id int) {
		progMu.Lock()
		progress[id] = time.Now()
		progMu.Unlock()
	}

	results := make(chan attemptOutcome, maxH+1)
	launch := func(id int) {
		touch(id)
		go func() {
			defer func() {
				progMu.Lock()
				delete(progress, id)
				progMu.Unlock()
				<-c.slots
			}()
			p, sha, sz, tot, err := c.fetchAttempt(raceCtx, relative, start, length, cache, func() { touch(id) })
			results <- attemptOutcome{path: p, sha: sha, size: sz, total: tot, hedged: id > 0, err: err}
		}()
	}

	launch(0)
	pending, hedges := 1, 0
	threshold := c.hedgeAfter()
	var lastErr error

	defer func() {
		cancelRace()
		// Drain any late temp files asynchronously so the winning caller isn't delayed.
		if pending > 0 {
			rem := pending
			go func() {
				for i := 0; i < rem; i++ {
					out := <-results
					if out.path != "" {
						os.Remove(out.path)
					}
				}
			}()
		}
	}()

	for pending > 0 {
		rem := time.Until(deadline)
		if rem <= 0 {
			return "", "", 0, 0, &errRetryable{errors.New("S3 attempts exceeded the fill deadline")}
		}
		wait := rem
		if hedges < maxH && threshold/4 < wait {
			wait = max(time.Millisecond, threshold/4)
		}
		t := time.NewTimer(wait)
		select {
		case out := <-results:
			t.Stop()
			pending--
			if out.err == nil {
				if out.hedged {
					c.inc("hedge_wins", 1)
				}
				return out.path, out.sha, out.size, out.total, nil
			}
			lastErr = out.err
			var re *errRetryable
			if !errors.As(out.err, &re) {
				return "", "", 0, 0, out.err
			}
		case <-t.C:
			if hedges < maxH && stalledFor() >= threshold {
				select {
				case c.slots <- struct{}{}:
					hedges++
					pending++
					c.inc("hedged", 1)
					launch(hedges)
				default:
					// Never wait for a hedge slot.
				}
			}
		case <-ctx.Done():
			t.Stop()
			return "", "", 0, 0, ctx.Err()
		}
	}
	return "", "", 0, 0, lastErr
}

func (c *httpS3Client) fetchAttempt(ctx context.Context, relative string, start, length int64, cache *extentCache, touch func()) (string, string, int64, int64, error) {
	key := prefixedKey(c.prefix, relative)
	rawURL := c.PresignGet(key, 900)
	file, tmpPath, err := cache.temporary()
	if err != nil {
		return "", "", 0, 0, err
	}
	if err := cache.reserve(length); err != nil {
		file.Close()
		os.Remove(tmpPath)
		return "", "", 0, 0, err
	}
	defer cache.release(length)

	c.inc("requests", 1)
	began := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		file.Close()
		os.Remove(tmpPath)
		return "", "", 0, 0, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, start+length-1))

	resp, err := c.client.Do(req)
	if err != nil {
		file.Close()
		os.Remove(tmpPath)
		if ctx.Err() == nil {
			c.inc("errors", 1)
		}
		return "", "", 0, 0, &errRetryable{fmt.Errorf("S3 request failed: %w", err)}
	}
	defer resp.Body.Close()
	touch()
	c.ttfb.add(time.Since(began).Seconds())

	cr := resp.Header.Get("Content-Range")
	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		file.Close()
		os.Remove(tmpPath)
		if m := starRangeRe.FindStringSubmatch(cr); m != nil {
			tot, _ := strconv.ParseInt(m[1], 10, 64)
			return "", "", 0, 0, &errRangeNotSatisfiable{total: tot, hasTotal: true}
		}
		return "", "", 0, 0, &errRangeNotSatisfiable{}
	}
	if resp.StatusCode == http.StatusNotFound {
		file.Close()
		os.Remove(tmpPath)
		return "", "", 0, 0, errNotFound
	}
	if isRetryableStatus(resp.StatusCode) {
		file.Close()
		os.Remove(tmpPath)
		c.inc("errors", 1)
		return "", "", 0, 0, &errRetryable{fmt.Errorf("S3 answered %d", resp.StatusCode)}
	}
	match := contentRangeRe.FindStringSubmatch(cr)
	if resp.StatusCode != http.StatusPartialContent || match == nil {
		file.Close()
		os.Remove(tmpPath)
		c.inc("errors", 1)
		return "", "", 0, 0, &errS3Status{status: resp.StatusCode, method: "GET", key: relative, body: "S3 did not serve the range"}
	}
	gotStart, _ := strconv.ParseInt(match[1], 10, 64)
	gotEnd, _ := strconv.ParseInt(match[2], 10, 64)
	total, _ := strconv.ParseInt(match[3], 10, 64)
	if gotStart != start {
		file.Close()
		os.Remove(tmpPath)
		c.inc("errors", 1)
		return "", "", 0, 0, &errS3Status{status: resp.StatusCode, method: "GET", key: relative, body: "S3 did not serve the range"}
	}
	expected := min(length, total-start)
	if gotEnd != start+expected-1 {
		file.Close()
		os.Remove(tmpPath)
		c.inc("errors", 1)
		return "", "", 0, 0, &errRetryable{errors.New("S3 served another range")}
	}

	hasher := sha256.New()
	buf := make([]byte, readBlockBytes)
	var written int64
	for {
		if ctx.Err() != nil {
			file.Close()
			os.Remove(tmpPath)
			return "", "", 0, 0, &errRetryable{errors.New("attempt lost its race")}
		}
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			touch()
			written += int64(n)
			if written > expected {
				file.Close()
				os.Remove(tmpPath)
				c.inc("errors", 1)
				return "", "", 0, 0, &errRetryable{errors.New("S3 served more than the range")}
			}
			if _, werr := file.Write(buf[:n]); werr != nil {
				file.Close()
				os.Remove(tmpPath)
				c.inc("errors", 1)
				return "", "", 0, 0, &errRetryable{werr}
			}
			hasher.Write(buf[:n])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			file.Close()
			os.Remove(tmpPath)
			if ctx.Err() == nil {
				c.inc("errors", 1)
			}
			return "", "", 0, 0, &errRetryable{fmt.Errorf("S3 body failed: %w", rerr)}
		}
	}
	file.Close()
	if ctx.Err() != nil {
		os.Remove(tmpPath)
		return "", "", 0, 0, &errRetryable{errors.New("attempt lost its race")}
	}
	if written != expected {
		os.Remove(tmpPath)
		c.inc("errors", 1)
		return "", "", 0, 0, &errRetryable{errors.New("S3 body ended early")}
	}
	c.inc("bytes", written)
	return tmpPath, hex.EncodeToString(hasher.Sum(nil)), written, total, nil
}
