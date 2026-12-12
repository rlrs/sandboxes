package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type gpuJobsWorkerConfig struct {
	NodeID       string
	PoolName     string
	GatewayURL   string
	GatewayToken string
	StateDir     string
	GPU          GpuInfo
	Executor     Executor
	PollInterval time.Duration
}

type claimedGpuJob struct {
	JobID             string            `json:"job_id"`
	Attempt           int               `json:"attempt"`
	LeaseToken        string            `json:"lease_token"`
	Command           []string          `json:"command"`
	Workdir           string            `json:"workdir"`
	Env               map[string]string `json:"env"`
	Image             string            `json:"image"`
	TimeoutSeconds    int               `json:"timeout_seconds"`
	InputDownloadURL  string            `json:"input_download_url"`
	OutputUploadURL   string            `json:"output_upload_url"`
	OutputPaths       []string          `json:"output_paths"`
	AllowEgress       bool              `json:"allow_egress"`
	GpuCount          int               `json:"gpu_count"`
}

func runGpuJobsWorker(ctx context.Context, cfg gpuJobsWorkerConfig) {
	if cfg.GatewayURL == "" {
		log.Fatal("ucloud-podworker: --gateway-url is required for --mode=gpu-jobs")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 2 * time.Second
	}
	client := &http.Client{Timeout: 30 * time.Second}
	log.Printf("ucloud-podworker: starting serverless gpu-jobs worker (node=%s pool=%s gpu=%dx%s)",
		cfg.NodeID, cfg.PoolName, cfg.GPU.Count, cfg.GPU.Model)

	for {
		if ctx.Err() != nil {
			return
		}
		if err := cfg.Executor.HealthCheckGPU(ctx); err != nil {
			log.Printf("ucloud-podworker: GPU health check failed, exiting worker: %v", err)
			return
		}
		job, err := claimNextGpuJob(ctx, client, cfg)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("ucloud-podworker: claim error: %v", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(cfg.PollInterval):
			}
			continue
		}
		if job == nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(cfg.PollInterval):
			}
			continue
		}
		executeClaimedGpuJob(ctx, client, cfg, job)
	}
}

func claimNextGpuJob(ctx context.Context, client *http.Client, cfg gpuJobsWorkerConfig) (*claimedGpuJob, error) {
	reqBody, _ := json.Marshal(map[string]any{
		"worker_id":   cfg.NodeID,
		"pool":        cfg.PoolName,
		"gpu_model":   cfg.GPU.Model,
		"gpu_count":   cfg.GPU.Count,
		"gpu_vram_mb": cfg.GPU.VramMB,
	})
	url := strings.TrimRight(cfg.GatewayURL, "/") + "/v1/gpu-jobs:claim"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(reqBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if cfg.GatewayToken != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.GatewayToken)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return nil, nil
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxJSONBodyBytes))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("claim HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var envelope struct {
		Job *claimedGpuJob `json:"job"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, err
	}
	return envelope.Job, nil
}

func executeClaimedGpuJob(ctx context.Context, client *http.Client, cfg gpuJobsWorkerConfig, job *claimedGpuJob) {
	sbxID := "gpujob-" + job.JobID
	if len(sbxID) > 64 {
		sbxID = sbxID[:64]
	}
	timeout := time.Duration(job.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Minute
	}
	jobCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Heartbeat lease goroutine.
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-jobCtx.Done():
				return
			case <-ticker.C:
				postGpuJobJSON(jobCtx, client, cfg, fmt.Sprintf("/v1/gpu-jobs/%s/heartbeat", job.JobID), map[string]any{
					"worker_id":   cfg.NodeID,
					"lease_token": job.LeaseToken,
				})
			}
		}
	}()

	gpuDevices := make([]int, 0, cfg.GPU.Count)
	limit := job.GpuCount
	if limit <= 0 || limit > cfg.GPU.Count {
		limit = cfg.GPU.Count
	}
	for i := 0; i < limit; i++ {
		gpuDevices = append(gpuDevices, i)
	}

	defer func() {
		_ = cfg.Executor.DeleteSandbox(context.Background(), sbxID)
		cancel()
		<-hbDone
	}()

	if err := cfg.Executor.CreateSandbox(jobCtx, SandboxCreateParams{
		ID:          sbxID,
		Image:       job.Image,
		Workdir:     job.Workdir,
		Env:         job.Env,
		AllowEgress: job.AllowEgress,
		GpuDevices:  gpuDevices,
	}); err != nil {
		commitGpuJob(context.Background(), client, cfg, job, "failed", -1, "", err.Error())
		return
	}

	if job.InputDownloadURL != "" {
		if err := downloadAndExtractInput(jobCtx, client, cfg.Executor, sbxID, job.InputDownloadURL); err != nil {
			commitGpuJob(context.Background(), client, cfg, job, "failed", -1, "", "input download failed: "+err.Error())
			return
		}
	}

	proc, err := cfg.Executor.StartExec(jobCtx, sbxID, ExecParams{
		Command: job.Command,
		Workdir: job.Workdir,
		Env:     job.Env,
	})
	if err != nil {
		commitGpuJob(context.Background(), client, cfg, job, "failed", -1, "", "exec start failed: "+err.Error())
		return
	}
	_ = proc.Stdin().Close()

	var stdoutTail, stderrTail bytes.Buffer
	var wg sync.WaitGroup
	wg.Add(2)
	streamOutput := func(stream string, r io.ReadCloser, tail *bytes.Buffer) {
		defer wg.Done()
		defer r.Close()
		buf := make([]byte, 16*1024)
		for {
			n, rerr := r.Read(buf)
			if n > 0 {
				chunk := string(buf[:n])
				if tail.Len() < 64*1024 {
					tail.WriteString(chunk)
				}
				postGpuJobJSON(jobCtx, client, cfg, fmt.Sprintf("/v1/gpu-jobs/%s/events", job.JobID), map[string]any{
					"worker_id":   cfg.NodeID,
					"lease_token": job.LeaseToken,
					"stream":      stream,
					"data":        chunk,
				})
			}
			if rerr != nil {
				return
			}
		}
	}
	go streamOutput("stdout", proc.Stdout(), &stdoutTail)
	go streamOutput("stderr", proc.Stderr(), &stderrTail)
	wg.Wait()
	_ = proc.Wait()
	exitCode := proc.ExitCode()

	outputUploaded := false
	if job.OutputUploadURL != "" && exitCode == 0 {
		if err := uploadWorkspaceArchive(jobCtx, client, cfg.StateDir, sbxID, job.OutputPaths, job.OutputUploadURL); err != nil {
			commitGpuJob(context.Background(), client, cfg, job, "failed", exitCode, stdoutTail.String(), "output upload failed: "+err.Error())
			return
		}
		outputUploaded = true
	}

	status := "succeeded"
	errMsg := ""
	if jobCtx.Err() == context.DeadlineExceeded {
		status = "timed_out"
		errMsg = "gpu job timed out"
	} else if exitCode != 0 {
		status = "failed"
		errMsg = strings.TrimSpace(stderrTail.String())
		if len(errMsg) > 1024 {
			errMsg = errMsg[len(errMsg)-1024:]
		}
	}
	commitGpuJobWithFlag(context.Background(), client, cfg, job, status, exitCode, stdoutTail.String(), errMsg, outputUploaded)
}

func downloadAndExtractInput(ctx context.Context, client *http.Client, exec Executor, sbxID, downloadURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, downloadURL, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	br := bufio.NewReader(resp.Body)
	magic, _ := br.Peek(2)
	gzipped := len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b
	_, _, err = exec.ExtractArchive(ctx, sbxID, "/workspace", br, gzipped)
	return err
}

func uploadWorkspaceArchive(ctx context.Context, client *http.Client, stateDir, sbxID string, paths []string, uploadURL string) error {
	root := filepath.Join(stateDir, "sandboxes", sbxID, "workspace")
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)

	addTarget := func(rel string) error {
		clean := filepath.Clean(strings.TrimPrefix(rel, "/"))
		if clean == "." || clean == "" {
			clean = ""
		}
		if strings.HasPrefix(clean, "..") {
			return fmt.Errorf("invalid output path %q", rel)
		}
		start := filepath.Join(root, clean)
		return filepath.Walk(start, func(p string, info os.FileInfo, err error) error {
			if err != nil {
				if os.IsNotExist(err) {
					return nil
				}
				return err
			}
			if !info.Mode().IsRegular() {
				return nil
			}
			relPath, err := filepath.Rel(root, p)
			if err != nil {
				return err
			}
			hdr, err := tar.FileInfoHeader(info, "")
			if err != nil {
				return err
			}
			hdr.Name = filepath.ToSlash(relPath)
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
			f, err := os.Open(p)
			if err != nil {
				return err
			}
			_, copyErr := io.Copy(tw, f)
			_ = f.Close()
			return copyErr
		})
	}

	if len(paths) == 0 {
		if err := addTarget(""); err != nil {
			return err
		}
	} else {
		for _, p := range paths {
			if err := addTarget(p); err != nil {
				return err
			}
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	if err := gz.Close(); err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, uploadURL, bytes.NewReader(buf.Bytes()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/gzip")
	req.ContentLength = int64(buf.Len())
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("upload HTTP %d", resp.StatusCode)
	}
	return nil
}

func commitGpuJob(ctx context.Context, client *http.Client, cfg gpuJobsWorkerConfig, job *claimedGpuJob, status string, exitCode int, stdoutTail, errMsg string) {
	commitGpuJobWithFlag(ctx, client, cfg, job, status, exitCode, stdoutTail, errMsg, false)
}

func commitGpuJobWithFlag(ctx context.Context, client *http.Client, cfg gpuJobsWorkerConfig, job *claimedGpuJob, status string, exitCode int, stdoutTail, errMsg string, outputUploaded bool) {
	postGpuJobJSON(ctx, client, cfg, fmt.Sprintf("/v1/gpu-jobs/%s/commit", job.JobID), map[string]any{
		"worker_id":       cfg.NodeID,
		"lease_token":     job.LeaseToken,
		"status":          status,
		"exit_code":       exitCode,
		"stdout_tail":     stdoutTail,
		"error":           errMsg,
		"output_uploaded": outputUploaded,
	})
}

func postGpuJobJSON(ctx context.Context, client *http.Client, cfg gpuJobsWorkerConfig, path string, payload map[string]any) {
	body, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(cfg.GatewayURL, "/")+path, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if cfg.GatewayToken != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.GatewayToken)
	}
	resp, err := client.Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
}
