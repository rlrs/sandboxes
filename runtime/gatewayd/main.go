package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func readTokenFile(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

type stringListFlag []string

func (f *stringListFlag) String() string { return strings.Join(*f, ",") }
func (f *stringListFlag) Set(val string) error {
	*f = append(*f, val)
	return nil
}

func main() {
	listen := flag.String("listen", "0.0.0.0:8090", "TCP listen address")
	tunnelProxyListen := flag.String("tunnel-proxy-listen", "", "Optional loopback TCP listen address for worker reverse/forward tunnel proxy (e.g. 127.0.0.1:18091)")
	var forwardProxies stringListFlag
	flag.Var(&forwardProxies, "forward-proxy", "Repeatable HPC forward proxy mapping: <site>=socks5://<host>:<port>[|<allowlist>]")
	upstream := flag.String("upstream", "http://127.0.0.1:18090", "Upstream Python control-plane base URL")
	gatewayTokenFile := flag.String("gateway-token-file", "", "Path to gateway control bearer token")
	sandboxTokenFile := flag.String("sandbox-api-token-file", "", "Path to public sandbox API bearer token")
	nodeControlTokenFile := flag.String("node-control-token-file", "", "Path to worker node-control bearer token")
	heartbeatTTL := flag.Duration("heartbeat-ttl", 45*time.Second, "Worker heartbeat freshness TTL")
	routeTTL := flag.Duration("route-cache-ttl", 300*time.Second, "Bounded TTL for cached live sandbox routes")
	seedInterval := flag.Duration("seed-interval", 10*time.Second, "Interval to refresh worker table from upstream /v1/nodes")
	flag.Parse()

	if *gatewayTokenFile == "" || *sandboxTokenFile == "" || *nodeControlTokenFile == "" {
		log.Fatal("ucloud-gatewayd: --gateway-token-file, --sandbox-api-token-file, and --node-control-token-file are required")
	}
	gwTok, err := readTokenFile(*gatewayTokenFile)
	if err != nil {
		log.Fatalf("ucloud-gatewayd: read gateway token: %v", err)
	}
	sbTok, err := readTokenFile(*sandboxTokenFile)
	if err != nil {
		log.Fatalf("ucloud-gatewayd: read sandbox API token: %v", err)
	}
	ncTok, err := readTokenFile(*nodeControlTokenFile)
	if err != nil {
		log.Fatalf("ucloud-gatewayd: read node-control token: %v", err)
	}

	fd, err := NewGatewayFrontDoor(
		*upstream,
		Credentials{
			GatewayToken:     gwTok,
			SandboxAPIToken:  sbTok,
			NodeControlToken: ncTok,
		},
		*heartbeatTTL,
		*routeTTL,
	)
	if err != nil {
		log.Fatalf("ucloud-gatewayd: init failed: %v", err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Warm worker table immediately and refresh periodically in background.
	go func() {
		_ = fd.SeedWorkers(ctx)
		ticker := time.NewTicker(*seedInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = fd.SeedWorkers(ctx)
			}
		}
	}()

	srv := &http.Server{
		Addr:              *listen,
		Handler:           fd,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	for _, rawSpec := range forwardProxies {
		cfg, err := ParseForwardProxySpec(rawSpec)
		if err != nil {
			log.Fatalf("ucloud-gatewayd: %v", err)
		}
		if err := fd.forwards.AddSite(cfg); err != nil {
			log.Fatalf("ucloud-gatewayd: add forward proxy %s: %v", cfg.Name, err)
		}
	}

	var tunnelSrv *http.Server
	if addr := strings.TrimSpace(*tunnelProxyListen); addr != "" {
		tunnelSrv = &http.Server{
			Addr:              addr,
			Handler:           NewInternalProxyHandler(fd.tunnels, fd.forwards),
			ReadHeaderTimeout: 30 * time.Second,
			IdleTimeout:       120 * time.Second,
		}
		go func() {
			log.Printf("ucloud-gatewayd: worker tunnel/forward proxy listening on %s (forward_sites=%d)", addr, fd.forwards.SiteCount())
			if err := tunnelSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Printf("ucloud-gatewayd: tunnel proxy failed: %v", err)
				cancel()
			}
		}()
	}

	go func() {
		<-ctx.Done()
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 35*time.Second)
		defer shutCancel()
		if tunnelSrv != nil {
			_ = tunnelSrv.Shutdown(shutCtx)
		}
		_ = srv.Shutdown(shutCtx)
		fd.tunnels.Close()
		fd.forwards.Close()
	}()

	log.Printf("ucloud-gatewayd: listening on %s -> upstream %s (heartbeat_ttl=%s route_ttl=%s)",
		*listen, *upstream, *heartbeatTTL, *routeTTL)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("ucloud-gatewayd: serve failed: %v", err)
	}
}
