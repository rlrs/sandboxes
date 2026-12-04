package main

import (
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
	hedgeMin           = 150 * time.Millisecond
	hedgeMax           = 2 * time.Second
	maxHedges          = 2
	emptySHA256        = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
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

// s3Store implements pure-stdlib AWS SigV4 ranged GET (with adaptive hedging) and ListObjectsV2.
type s3Store struct {
	scheme, host   string
	bucket, region string
	ak, sk, prefix string
	pathStyle      bool
	urlSeconds     int
	httpClient     *http.Client
	slots          chan struct{}
	ttfb, latency  *samples

	mu       sync.Mutex
	counters map[string]int64
}

func newS3Store(endpoint, bucket, region, ak, sk string, pathStyle bool, prefix string, conc, urlSeconds int) (*s3Store, error) {
	u, err := url.Parse(strings.TrimRight(endpoint, "/"))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid S3 endpoint %q", endpoint)
	}
	if conc < 1 {
		conc = 64
	}
	host := u.Host
	if !pathStyle {
		host = bucket + "." + host
	}
	return &s3Store{
		scheme: u.Scheme, host: host, bucket: bucket, region: region,
		ak: ak, sk: sk, prefix: strings.Trim(prefix, "/"), pathStyle: pathStyle, urlSeconds: urlSeconds,
		httpClient: &http.Client{
			Transport: &http.Transport{
				DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
				MaxIdleConns:          conc * 4,
				MaxIdleConnsPerHost:   conc * 2,
				IdleConnTimeout:       90 * time.Second,
				ResponseHeaderTimeout: attemptReadTimeout,
				DisableCompression:    true,
			},
		},
		slots:    make(chan struct{}, conc),
		ttfb:     newSamples(2048),
		latency:  newSamples(2048),
		counters: map[string]int64{"requests": 0, "bytes": 0, "errors": 0, "retries": 0, "hedged": 0, "hedge_wins": 0},
	}, nil
}

func (s *s3Store) inc(k string, n int64) { s.mu.Lock(); s.counters[k] += n; s.mu.Unlock() }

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
	h := hmac.New(sha256.New, key)
	_, _ = io.WriteString(h, data)
	return h.Sum(nil)
}

func (s *s3Store) sign(stamp, canonical string) string {
	date := stamp[:8]
	scope := date + "/" + s.region + "/s3/aws4_request"
	sum := sha256.Sum256([]byte(canonical))
	toSign := "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + hex.EncodeToString(sum[:])
	k := hmacSHA256([]byte("AWS4"+s.sk), date)
	k = hmacSHA256(k, s.region)
	k = hmacSHA256(k, "s3")
	k = hmacSHA256(k, "aws4_request")
	return hex.EncodeToString(hmacSHA256(k, toSign))
}

func (s *s3Store) canonicalQuery(params [][2]string) string {
	sort.Slice(params, func(i, j int) bool { return params[i][0] < params[j][0] })
	parts := make([]string, len(params))
	for i, p := range params {
		parts[i] = awsEscape(p[0], false) + "=" + awsEscape(p[1], false)
	}
	return strings.Join(parts, "&")
}

func (s *s3Store) objectPath(key string) string {
	if s.pathStyle {
		return "/" + awsEscape(s.bucket, false) + "/" + awsEscape(key, true)
	}
	return "/" + awsEscape(key, true)
}

// presignGet builds an AWS SigV4 presigned GET URL matching sandboxes.chunk_index.S3Presigner.
func (s *s3Store) presignGet(key string, expires int, now time.Time) string {
	if expires <= 0 {
		expires = s.urlSeconds
	}
	stamp := now.UTC().Format("20060102T150405Z")
	scope := stamp[:8] + "/" + s.region + "/s3/aws4_request"
	path := s.objectPath(key)
	cq := s.canonicalQuery([][2]string{
		{"X-Amz-Algorithm", "AWS4-HMAC-SHA256"},
		{"X-Amz-Credential", s.ak + "/" + scope},
		{"X-Amz-Date", stamp},
		{"X-Amz-Expires", strconv.Itoa(expires)},
		{"X-Amz-SignedHeaders", "host"},
	})
	canonical := "GET\n" + path + "\n" + cq + "\nhost:" + s.host + "\n\nhost\nUNSIGNED-PAYLOAD"
	sig := s.sign(stamp, canonical)
	return s.scheme + "://" + s.host + path + "?" + cq + "&X-Amz-Signature=" + sig
}

func (s *s3Store) listObjects(ctx context.Context, prefix string) ([]s3ObjectInfo, error) {
	path := "/"
	if s.pathStyle {
		path = "/" + awsEscape(s.bucket, false)
	}
	var all []s3ObjectInfo
	token := ""
	for {
		params := [][2]string{{"list-type", "2"}}
		if prefix != "" {
			params = append(params, [2]string{"prefix", prefix})
		}
		if token != "" {
			params = append(params, [2]string{"continuation-token", token})
		}
		cq := s.canonicalQuery(params)
		stamp := time.Now().UTC().Format("20060102T150405Z")
		scope := stamp[:8] + "/" + s.region + "/s3/aws4_request"
		hdrs := "host:" + s.host + "\nx-amz-content-sha256:" + emptySHA256 + "\nx-amz-date:" + stamp + "\n"
		signedHdrs := "host;x-amz-content-sha256;x-amz-date"
		sig := s.sign(stamp, "GET\n"+path+"\n"+cq+"\n"+hdrs+"\n"+signedHdrs+"\n"+emptySHA256)

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.scheme+"://"+s.host+path+"?"+cq, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("X-Amz-Date", stamp)
		req.Header.Set("X-Amz-Content-Sha256", emptySHA256)
		req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s", s.ak, scope, signedHdrs, sig))
		resp, err := s.httpClient.Do(req)
		if err != nil {
			return nil, err
		}
		body, rerr := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
		resp.Body.Close()
		if rerr != nil {
			return nil, rerr
		}
		if resp.StatusCode != http.StatusOK {
			return nil, &errS3Status{resp.StatusCode, strings.TrimSpace(string(body[:min(len(body), 256)]))}
		}
		var page struct {
			IsTruncated           bool   `xml:"IsTruncated"`
			NextContinuationToken string `xml:"NextContinuationToken"`
			Contents              []struct {
				Key  string `xml:"Key"`
				Size int64  `xml:"Size"`
			} `xml:"Contents"`
		}
		if err := xml.Unmarshal(body, &page); err != nil {
			return nil, err
		}
		for _, obj := range page.Contents {
			all = append(all, s3ObjectInfo{Key: obj.Key, Size: obj.Size})
		}
		if !page.IsTruncated || page.NextContinuationToken == "" {
			return all, nil
		}
		token = page.NextContinuationToken
	}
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
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.presignGet(prefixedKey(s.prefix, relative), 900, began), nil)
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
