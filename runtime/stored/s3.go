package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const (
	fillDeadline       = 60 * time.Second
	attemptReadTimeout = 20 * time.Second
	hedgeMin           = 150 * time.Millisecond
	hedgeMax           = 2 * time.Second
	maxHedges          = 2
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
	msg    string
}

func (e *errS3Status) Error() string { return fmt.Sprintf("S3 status %d: %s", e.status, e.msg) }

type errRetryable struct{ err error }

func (e *errRetryable) Error() string { return e.err.Error() }
func (e *errRetryable) Unwrap() error { return e.err }

// samples tracks a sliding window of durations for percentile metrics & adaptive hedging.
type samples struct {
	mu    sync.Mutex
	vals  []float64
	cap   int
	pos   int
	count int64
}

func newSamples(cap int) *samples { return &samples{vals: make([]float64, 0, cap), cap: cap} }

func (s *samples) add(sec float64) {
	s.mu.Lock()
	if len(s.vals) < s.cap {
		s.vals = append(s.vals, sec)
	} else {
		s.vals[s.pos] = sec
		s.pos = (s.pos + 1) % s.cap
	}
	s.count++
	s.mu.Unlock()
}

func (s *samples) percentile(q, def float64) float64 {
	s.mu.Lock()
	cp := append([]float64(nil), s.vals...)
	s.mu.Unlock()
	if len(cp) == 0 {
		return def
	}
	sort.Float64s(cp)
	return cp[min(len(cp)-1, int(q*float64(len(cp))))]
}

func (s *samples) summary() map[string]any {
	s.mu.Lock()
	cp, count := append([]float64(nil), s.vals...), s.count
	s.mu.Unlock()
	sort.Float64s(cp)
	pick := func(q float64) any {
		if len(cp) == 0 {
			return nil
		}
		return math.Round(cp[min(len(cp)-1, int(q*float64(len(cp))))]*10000) / 10
	}
	var maxMS any
	if len(cp) > 0 {
		maxMS = math.Round(cp[len(cp)-1]*10000) / 10
	}
	return map[string]any{"count": count, "p50_ms": pick(0.5), "p90_ms": pick(0.9), "p99_ms": pick(0.99), "max_ms": maxMS}
}

type s3ObjectInfo struct {
	Key  string
	Size int64
}

// s3Store wraps aws-sdk-go-v2/service/s3 plus hedged ranged extent fills.
type s3Store struct {
	bucket     string
	prefix     string
	urlSeconds int
	client     *s3.Client
	presigner  *s3.PresignClient
	httpClient *http.Client
	slots      chan struct{}
	ttfb       *samples
	latency    *samples

	mu       sync.Mutex
	counters map[string]int64
}

func newS3Store(endpoint, bucket, region, ak, sk string, pathStyle bool, prefix string, conc, urlSeconds int) *s3Store {
	if conc < 1 {
		conc = 64
	}
	hc := &http.Client{
		Transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:          conc * 4,
			MaxIdleConnsPerHost:   conc * 2,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: attemptReadTimeout,
			DisableCompression:    true,
		},
	}
	client := s3.New(s3.Options{
		Region:           region,
		BaseEndpoint:     aws.String(strings.TrimRight(endpoint, "/")),
		UsePathStyle:     pathStyle,
		Credentials:      credentials.NewStaticCredentialsProvider(ak, sk, ""),
		HTTPClient:       hc,
		RetryMaxAttempts: 5,
	})
	return &s3Store{
		bucket:     bucket,
		prefix:     strings.Trim(prefix, "/"),
		urlSeconds: urlSeconds,
		client:     client,
		presigner:  s3.NewPresignClient(client),
		httpClient: hc,
		slots:      make(chan struct{}, conc),
		ttfb:       newSamples(2048),
		latency:    newSamples(2048),
		counters:   map[string]int64{"requests": 0, "bytes": 0, "errors": 0, "retries": 0, "hedged": 0, "hedge_wins": 0},
	}
}

func (s *s3Store) inc(k string, n int64) {
	s.mu.Lock()
	s.counters[k] += n
	s.mu.Unlock()
}

func (s *s3Store) stats() map[string]any {
	s.mu.Lock()
	out := make(map[string]any, len(s.counters)+2)
	for k, v := range s.counters {
		out[k] = v
	}
	s.mu.Unlock()
	out["ttfb"], out["fill"] = s.ttfb.summary(), s.latency.summary()
	return out
}

func isHTTPStatus(err error, code int) bool {
	var re *smithyhttp.ResponseError
	return errors.As(err, &re) && re.HTTPStatusCode() == code
}

func (s *s3Store) presignGet(key string, expires int) string {
	if expires <= 0 {
		expires = s.urlSeconds
	}
	req, err := s.presigner.PresignGetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	}, s3.WithPresignExpires(time.Duration(expires)*time.Second))
	if err != nil {
		return ""
	}
	return req.URL
}

func (s *s3Store) stat(ctx context.Context, key string) (int64, bool, error) {
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	if err != nil {
		if isHTTPStatus(err, http.StatusNotFound) {
			return 0, false, nil
		}
		return 0, false, err
	}
	return aws.ToInt64(out.ContentLength), true, nil
}

func (s *s3Store) putBytes(ctx context.Context, key string, payload []byte) (bool, error) {
	if sz, ok, err := s.stat(ctx, key); err != nil {
		return false, err
	} else if ok && sz == int64(len(payload)) {
		return false, nil
	}
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(key),
		Body:          bytes.NewReader(payload),
		ContentLength: aws.Int64(int64(len(payload))),
	})
	return err == nil, err
}

func (s *s3Store) get(ctx context.Context, key string, maxBytes int64) ([]byte, error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	if err != nil {
		if isHTTPStatus(err, http.StatusNotFound) {
			return nil, errNotFound
		}
		return nil, err
	}
	defer out.Body.Close()
	data, err := io.ReadAll(io.LimitReader(out.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, errors.New("chunk store response exceeds its bound")
	}
	return data, nil
}

func (s *s3Store) getRange(ctx context.Context, key string, start, length int64, suffix bool) ([]byte, error) {
	spec := fmt.Sprintf("bytes=%d-%d", start, start+length-1)
	if suffix {
		spec = fmt.Sprintf("bytes=-%d", length)
	}
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
		Range:  aws.String(spec),
	})
	if err != nil {
		if isHTTPStatus(err, http.StatusNotFound) {
			return nil, errNotFound
		}
		return nil, err
	}
	defer out.Body.Close()
	data, err := io.ReadAll(io.LimitReader(out.Body, length+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > length || (!suffix && int64(len(data)) != length) {
		return nil, errors.New("object store did not serve the requested range")
	}
	return data, nil
}

func (s *s3Store) listObjects(ctx context.Context, prefix string) ([]s3ObjectInfo, error) {
	var all []s3ObjectInfo
	p := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{Bucket: aws.String(s.bucket), Prefix: aws.String(prefix)})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, obj := range page.Contents {
			all = append(all, s3ObjectInfo{Key: aws.ToString(obj.Key), Size: aws.ToInt64(obj.Size)})
		}
	}
	return all, nil
}

// fetchExtent performs a hedged, bounded-concurrency ranged GET directly into a temp file.
func (s *s3Store) fetchExtent(ctx context.Context, relative string, start, length int64, cache *extentCache, hedge bool) (string, string, int64, int64, error) {
	deadline := time.Now().Add(fillDeadline)
	backoff, started := 100*time.Millisecond, time.Now()
	maxH := 0
	if hedge {
		maxH = maxHedges
	}
	for {
		path, sha, sz, tot, err := s.hedgedRace(ctx, relative, start, length, cache, deadline, maxH)
		if err == nil {
			s.latency.add(time.Since(started).Seconds())
			return path, sha, sz, tot, nil
		}
		var re *errRetryable
		if !errors.As(err, &re) || time.Now().Add(backoff).After(deadline) {
			return "", "", 0, 0, err
		}
		s.inc("retries", 1)
		select {
		case <-ctx.Done():
			return "", "", 0, 0, ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 2*time.Second)
	}
}

func (s *s3Store) hedgedRace(ctx context.Context, relative string, start, length int64, cache *extentCache, deadline time.Time, maxH int) (string, string, int64, int64, error) {
	rem := time.Until(deadline)
	if rem <= 0 {
		return "", "", 0, 0, &errRetryable{errors.New("fill deadline exceeded")}
	}
	timer := time.NewTimer(rem)
	select {
	case s.slots <- struct{}{}:
		timer.Stop()
	case <-timer.C:
		return "", "", 0, 0, &errRetryable{errors.New("no S3 request slot")}
	case <-ctx.Done():
		timer.Stop()
		return "", "", 0, 0, ctx.Err()
	}

	raceCtx, cancel := context.WithDeadline(ctx, deadline)
	type outcome struct {
		path, sha   string
		size, total int64
		hedged      bool
		err         error
	}
	results := make(chan outcome, maxH+1)
	var progMu sync.Mutex
	progress := map[int]time.Time{}
	touch := func(id int) { progMu.Lock(); progress[id] = time.Now(); progMu.Unlock() }
	stalled := func() time.Duration {
		progMu.Lock()
		defer progMu.Unlock()
		var last time.Time
		for _, t := range progress {
			if t.After(last) {
				last = t
			}
		}
		if last.IsZero() {
			return 0
		}
		return time.Since(last)
	}
	launch := func(id int) {
		touch(id)
		go func() {
			defer func() { progMu.Lock(); delete(progress, id); progMu.Unlock(); <-s.slots }()
			p, sha, sz, tot, err := s.fetchAttempt(raceCtx, relative, start, length, cache, func() { touch(id) })
			results <- outcome{p, sha, sz, tot, id > 0, err}
		}()
	}

	launch(0)
	pending, hedges := 1, 0
	threshold := min(hedgeMax, max(hedgeMin, time.Duration(3*s.ttfb.percentile(0.5, hedgeMin.Seconds())*float64(time.Second))))
	var lastErr error
	defer func() {
		cancel()
		if pending > 0 {
			n := pending
			go func() {
				for i := 0; i < n; i++ {
					if o := <-results; o.path != "" {
						_ = os.Remove(o.path)
					}
				}
			}()
		}
	}()

	for pending > 0 {
		wait := time.Until(deadline)
		if wait <= 0 {
			return "", "", 0, 0, &errRetryable{errors.New("fill deadline exceeded")}
		}
		if hedges < maxH {
			wait = min(wait, max(time.Millisecond, threshold/4))
		}
		t := time.NewTimer(wait)
		select {
		case o := <-results:
			t.Stop()
			pending--
			if o.err == nil {
				if o.hedged {
					s.inc("hedge_wins", 1)
				}
				return o.path, o.sha, o.size, o.total, nil
			}
			lastErr = o.err
			var re *errRetryable
			if !errors.As(o.err, &re) {
				return "", "", 0, 0, o.err
			}
		case <-t.C:
			if hedges < maxH && stalled() >= threshold {
				select {
				case s.slots <- struct{}{}:
					hedges++
					pending++
					s.inc("hedged", 1)
					launch(hedges)
				default:
				}
			}
		case <-ctx.Done():
			t.Stop()
			return "", "", 0, 0, ctx.Err()
		}
	}
	return "", "", 0, 0, lastErr
}

func (s *s3Store) fetchAttempt(ctx context.Context, relative string, start, length int64, cache *extentCache, touch func()) (tmpPath, sha string, written, total int64, err error) {
	file, tmpPath, err := cache.temporary()
	if err != nil {
		return "", "", 0, 0, err
	}
	if err = cache.reserve(length); err != nil {
		file.Close()
		_ = os.Remove(tmpPath)
		return "", "", 0, 0, err
	}
	defer func() {
		cache.release(length)
		file.Close()
		if err != nil {
			_ = os.Remove(tmpPath)
			var rns *errRangeNotSatisfiable
			if !errors.Is(err, errNotFound) && !errors.As(err, &rns) && ctx.Err() == nil {
				s.inc("errors", 1)
			}
		}
	}()

	s.inc("requests", 1)
	began := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.presignGet(prefixedKey(s.prefix, relative), 900), nil)
	if err != nil {
		return
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, start+length-1))
	resp, rerr := s.httpClient.Do(req)
	if rerr != nil {
		err = &errRetryable{rerr}
		return
	}
	defer resp.Body.Close()
	touch()
	s.ttfb.add(time.Since(began).Seconds())

	cr := resp.Header.Get("Content-Range")
	switch {
	case resp.StatusCode == http.StatusRequestedRangeNotSatisfiable:
		if m := starRangeRe.FindStringSubmatch(cr); m != nil {
			tot, _ := strconv.ParseInt(m[1], 10, 64)
			err = &errRangeNotSatisfiable{total: tot, hasTotal: true}
		} else {
			err = &errRangeNotSatisfiable{}
		}
		return
	case resp.StatusCode == http.StatusNotFound:
		err = errNotFound
		return
	case resp.StatusCode >= 500 || resp.StatusCode == 405 || resp.StatusCode == 408 || resp.StatusCode == 429:
		err = &errRetryable{fmt.Errorf("S3 answered %d", resp.StatusCode)}
		return
	}
	m := contentRangeRe.FindStringSubmatch(cr)
	if resp.StatusCode != http.StatusPartialContent || m == nil {
		err = &errS3Status{resp.StatusCode, "S3 did not serve the range"}
		return
	}
	gotStart, _ := strconv.ParseInt(m[1], 10, 64)
	gotEnd, _ := strconv.ParseInt(m[2], 10, 64)
	total, _ = strconv.ParseInt(m[3], 10, 64)
	expected := min(length, total-start)
	if gotStart != start || gotEnd != start+expected-1 {
		err = &errRetryable{errors.New("S3 served another range")}
		return
	}

	h := sha256.New()
	buf := make([]byte, 256*1024)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			touch()
			written += int64(n)
			if written > expected {
				err = &errRetryable{errors.New("S3 served more than range")}
				return
			}
			if _, werr := file.Write(buf[:n]); werr != nil {
				err = &errRetryable{werr}
				return
			}
			h.Write(buf[:n])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			err = &errRetryable{rerr}
			return
		}
	}
	if ctx.Err() != nil || written != expected {
		err = &errRetryable{errors.New("S3 body incomplete")}
		return
	}
	s.inc("bytes", written)
	return tmpPath, hex.EncodeToString(h.Sum(nil)), written, total, nil
}
