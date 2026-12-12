package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	workerTunnelPath     = "/v1/worker-tunnel"
	workerTunnelProtocol = "ucloud-worker-tunnel-v1"
)

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.r.Read(p)
}

// trackedConn notifies a callback once when the underlying tunnel connection closes,
// so the dialer can replenish the outbound connection pool cleanly.
type trackedConn struct {
	net.Conn
	onClose func()
	once    sync.Once
}

func (c *trackedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.onClose)
	return err
}

// chanListener adapts outbound reverse-tunnel net.Conns into a standard net.Listener
// consumed by http.Server.
type chanListener struct {
	ch     chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newChanListener(buffer int) *chanListener {
	return &chanListener{
		ch:     make(chan net.Conn, buffer),
		closed: make(chan struct{}),
	}
}

func (l *chanListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *chanListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *chanListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0}
}

// TunnelDialer maintains N concurrent outbound HTTP/1.1 Upgrade connections
// to the gateway's /v1/worker-tunnel endpoint and feeds them to an http.Server.
type TunnelDialer struct {
	gatewayBaseURL string
	gatewayToken   string
	nodeID         string
	nodeEpoch      string
	poolSize       int
	tlsConfig      *tls.Config
	listener       *chanListener
	activeConns    atomic.Int64
}

func NewTunnelDialer(gatewayBaseURL, gatewayToken, nodeID, nodeEpoch string, poolSize int) *TunnelDialer {
	if poolSize <= 0 {
		poolSize = 8
	}
	return &TunnelDialer{
		gatewayBaseURL: strings.TrimRight(gatewayBaseURL, "/"),
		gatewayToken:   gatewayToken,
		nodeID:         nodeID,
		nodeEpoch:      nodeEpoch,
		poolSize:       poolSize,
		listener:       newChanListener(poolSize * 2),
	}
}

func (d *TunnelDialer) Listener() net.Listener {
	return d.listener
}

func (d *TunnelDialer) ActiveConns() int64 {
	return d.activeConns.Load()
}

func (d *TunnelDialer) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < d.poolSize; i++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			d.slotLoop(ctx, slot)
		}(i)
	}
	<-ctx.Done()
	_ = d.listener.Close()
	wg.Wait()
}

func (d *TunnelDialer) slotLoop(ctx context.Context, slot int) {
	backoff := 200 * time.Millisecond
	const maxBackoff = 10 * time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		conn, err := d.dialOne(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("ucloud-podworker: tunnel slot %d dial failed: %v", slot, err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			continue
		}
		backoff = 200 * time.Millisecond
		done := make(chan struct{})
		d.activeConns.Add(1)
		tracked := &trackedConn{
			Conn: conn,
			onClose: func() {
				d.activeConns.Add(-1)
				close(done)
			},
		}
		select {
		case d.listener.ch <- tracked:
		case <-ctx.Done():
			_ = tracked.Close()
			return
		}
		select {
		case <-done:
		case <-ctx.Done():
			_ = tracked.Close()
			return
		}
	}
}

func (d *TunnelDialer) dialOne(ctx context.Context) (net.Conn, error) {
	parsed, err := url.Parse(d.gatewayBaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse gateway url: %w", err)
	}
	host := parsed.Host
	if !strings.Contains(host, ":") {
		if parsed.Scheme == "https" {
			host += ":443"
		} else {
			host += ":80"
		}
	}
	dialer := &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	var conn net.Conn
	if parsed.Scheme == "https" {
		tlsCfg := d.tlsConfig
		if tlsCfg == nil {
			tlsCfg = &tls.Config{ServerName: parsed.Hostname(), MinVersion: tls.VersionTLS12}
		}
		conn, err = (&tls.Dialer{NetDialer: dialer, Config: tlsCfg}).DialContext(ctx, "tcp", host)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", host)
	}
	if err != nil {
		return nil, err
	}

	reqPath := strings.TrimRight(parsed.Path, "/") + workerTunnelPath
	reqLine := fmt.Sprintf(
		"GET %s?node_id=%s&node_epoch=%s HTTP/1.1\r\n"+
			"Host: %s\r\n"+
			"Authorization: Bearer %s\r\n"+
			"Connection: Upgrade\r\n"+
			"Upgrade: %s\r\n\r\n",
		reqPath,
		url.QueryEscape(d.nodeID),
		url.QueryEscape(d.nodeEpoch),
		parsed.Host,
		d.gatewayToken,
		workerTunnelProtocol,
	)
	_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
	if _, err := io.WriteString(conn, reqLine); err != nil {
		_ = conn.Close()
		return nil, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("tunnel upgrade rejected with HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	_ = conn.SetDeadline(time.Time{})
	return &bufferedConn{Conn: conn, r: br}, nil
}
