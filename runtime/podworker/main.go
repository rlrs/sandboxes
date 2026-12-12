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

func loadSecret(filePath, envName string) string {
	if strings.TrimSpace(filePath) != "" {
		raw, err := os.ReadFile(filePath)
		if err != nil {
			log.Fatalf("ucloud-podworker: read secret %s: %v", filePath, err)
		}
		return strings.TrimSpace(string(raw))
	}
	val := strings.TrimSpace(os.Getenv(envName))
	// Immediately scrub secret env var so child sandbox processes never inherit it.
	_ = os.Unsetenv(envName)
	return val
}

func main() {
	mode := flag.String("mode", "sandbox", "Worker mode: sandbox or gpu-jobs")
	executorKind := flag.String("executor", "auto", "Executor backend: auto, ucloud-pod, or local")
	stateDir := flag.String("state-dir", "/tmp/ucloud-podworker", "Local NVMe state directory for sandboxes and caches")
	nodeID := flag.String("node-id", "", "Unique worker node id")
	jobID := flag.String("job-id", "", "Provider job/instance id (defaults to node-id)")
	poolName := flag.String("pool", "", "Logical worker pool name")
	gatewayURL := flag.String("gateway-url", "", "Public gateway base URL for heartbeats and outbound reverse tunnel")
	tunnelProxyBase := flag.String("tunnel-proxy-base", "http://127.0.0.1:18091", "Internal gateway loopback tunnel base URL advertised in heartbeat node_url")
	directListen := flag.String("listen", "", "Optional direct HTTP listen address (disables outbound reverse tunnel when set without gateway-url)")
	directNodeURL := flag.String("node-url", "", "Explicit node_url to advertise in heartbeats (defaults to <tunnel-proxy-base>/tunnel/<node-id>)")
	tunnelConns := flag.Int("tunnel-conns", 8, "Number of concurrent outbound reverse-tunnel connections")
	gatewayTokenFile := flag.String("gateway-token-file", "", "Path to gateway token file (or UCLOUD_GATEWAY_TOKEN env; never pass tokens via CLI flags)")
	nodeControlTokenFile := flag.String("node-control-token-file", "", "Path to node-control token file (or UCLOUD_NODE_CONTROL_TOKEN env)")
	gpuModel := flag.String("gpu-model", "", "Override detected GPU model label (e.g. nvidia-b200-mig-1g)")
	gpuCount := flag.Int("gpu-count", 0, "Override detected GPU count")
	gpuVramMB := flag.Int("gpu-vram-mb", 0, "Override detected per-GPU VRAM in MiB")
	totalVCPU := flag.Float64("vcpu", 6, "Total vCPU advertised by this worker")
	totalMemoryMB := flag.Int("memory-mb", 36864, "Total memory in MiB advertised by this worker")
	totalDiskMB := flag.Int("disk-mb", 262144, "Total scratch disk in MiB advertised by this worker")
	maxSandboxes := flag.Int("max-sandboxes", 1, "Maximum concurrent sandboxes admitted on this worker")
	terminateAfterSandbox := flag.Bool("terminate-after-sandbox", true, "Exit cleanly after the first sandbox is deleted (1 pod = 1 sandbox)")
	heartbeatInterval := flag.Duration("heartbeat-interval", 10*time.Second, "Interval between gateway heartbeats")
	flag.Parse()

	if strings.TrimSpace(*nodeID) == "" {
		host, _ := os.Hostname()
		*nodeID = strings.TrimSpace(host)
		if *nodeID == "" {
			*nodeID = "pod-" + randomHex(6)
		}
	}
	if strings.TrimSpace(*jobID) == "" {
		*jobID = *nodeID
	}

	gatewayToken := loadSecret(*gatewayTokenFile, "UCLOUD_GATEWAY_TOKEN")
	nodeControlToken := loadSecret(*nodeControlTokenFile, "UCLOUD_NODE_CONTROL_TOKEN")

	fallbackGPU := GpuInfo{Model: *gpuModel, Count: *gpuCount, VramMB: *gpuVramMB}
	var execBackend Executor
	switch strings.ToLower(strings.TrimSpace(*executorKind)) {
	case "local":
		execBackend = NewLocalDirExecutor(*stateDir, fallbackGPU)
	case "auto", "ucloud-pod":
		execBackend = defaultExecutor(*stateDir, fallbackGPU)
	default:
		log.Fatalf("ucloud-podworker: unknown --executor %q", *executorKind)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	if err := execBackend.Prepare(ctx); err != nil {
		log.Fatalf("ucloud-podworker: executor prepare failed: %v", err)
	}
	detectedGPU := execBackend.ProbeGPU(ctx)
	if *gpuModel != "" {
		detectedGPU.Model = *gpuModel
	}
	if *gpuCount > 0 {
		detectedGPU.Count = *gpuCount
	}
	if *gpuVramMB > 0 {
		detectedGPU.VramMB = *gpuVramMB
	}

	if *mode == "gpu-jobs" {
		runGpuJobsWorker(ctx, gpuJobsWorkerConfig{
			NodeID:       *nodeID,
			PoolName:     *poolName,
			GatewayURL:   *gatewayURL,
			GatewayToken: gatewayToken,
			StateDir:     *stateDir,
			GPU:          detectedGPU,
			Executor:     execBackend,
		})
		return
	}
	if *mode != "sandbox" {
		log.Fatalf("ucloud-podworker: unsupported --mode %q (expected sandbox or gpu-jobs)", *mode)
	}

	nodeURL := strings.TrimSpace(*directNodeURL)
	if nodeURL == "" {
		if *directListen != "" && *gatewayURL == "" {
			nodeURL = "http://" + *directListen
		} else {
			nodeURL = strings.TrimRight(*tunnelProxyBase, "/") + "/tunnel/" + *nodeID
		}
	}

	cfg := WorkerConfig{
		NodeID:                *nodeID,
		JobID:                 *jobID,
		PoolName:              *poolName,
		NodeURL:               nodeURL,
		GatewayURL:            *gatewayURL,
		GatewayToken:          gatewayToken,
		NodeControlToken:      nodeControlToken,
		NodeEpoch:             randomHex(12),
		GPU:                   detectedGPU,
		TotalVCPU:             *totalVCPU,
		TotalMemoryMB:         *totalMemoryMB,
		TotalDiskMB:           *totalDiskMB,
		MaxSandboxes:          *maxSandboxes,
		TerminateAfterSandbox: *terminateAfterSandbox,
		HeartbeatInterval:     *heartbeatInterval,
	}
	worker := NewWorkerServer(cfg, execBackend)
	httpSrv := &http.Server{
		Handler:           worker,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	// Shut down cleanly on either OS signal or single-use sandbox completion.
	go func() {
		select {
		case <-ctx.Done():
		case <-worker.SingleUseDone():
			log.Printf("ucloud-podworker: single-use sandbox completed; exiting cleanly")
			// Send one final draining heartbeat before closing.
			hbCtx, hbCancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = worker.SendHeartbeat(hbCtx)
			hbCancel()
			cancel()
		}
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutCancel()
		_ = httpSrv.Shutdown(shutCtx)
	}()

	if *gatewayURL != "" {
		go worker.RunHeartbeatLoop(ctx)
	}

	if *directListen != "" {
		httpSrv.Addr = *directListen
		log.Printf("ucloud-podworker: listening directly on %s (node=%s executor=%s gpu=%dx%s)",
			*directListen, cfg.NodeID, execBackend.Name(), cfg.GPU.Count, cfg.GPU.Model)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("ucloud-podworker: listen failed: %v", err)
		}
		return
	}

	if *gatewayURL == "" {
		log.Fatal("ucloud-podworker: either --gateway-url or --listen is required")
	}

	dialer := NewTunnelDialer(*gatewayURL, gatewayToken, cfg.NodeID, cfg.NodeEpoch, *tunnelConns)
	go dialer.Run(ctx)
	log.Printf("ucloud-podworker: serving via outbound tunnel to %s (node=%s pool=%s executor=%s gpu=%dx%s)",
		*gatewayURL, cfg.NodeID, cfg.PoolName, execBackend.Name(), cfg.GPU.Count, cfg.GPU.Model)
	if err := httpSrv.Serve(dialer.Listener()); err != nil && err != http.ErrServerClosed {
		log.Fatalf("ucloud-podworker: serve tunnel failed: %v", err)
	}
}
