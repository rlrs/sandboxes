package main

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	frontDoorHeader         = "X-UCloud-Gateway-Front-Door"
	routeHintHeader         = "X-UCloud-Gateway-Route"
	sandboxGenerationHeader = "X-UCloud-Sandbox-Generation"
	maxCachedRoutes         = 65536
)

type RouteKind int

const (
	RoutePassthrough RouteKind = iota
	RouteExecSession
	RouteSandboxExecStart
	RouteSandboxJobRead
	RouteSandboxFileGet
	RouteSandboxUpload
	RouteSandboxEvict
	RouteBatchEvict
	RouteHeartbeat
	RouteStats
	RouteWorkerTunnel
)

type ParsedRoute struct {
	Kind      RouteKind
	SandboxID string
	SessionID string
	Action    string
}

func classifyRequest(method, rawPath string) ParsedRoute {
	method = strings.ToUpper(method)
	if method == http.MethodGet && rawPath == "/_gatewayd/stats" {
		return ParsedRoute{Kind: RouteStats}
	}
	if (method == http.MethodGet || method == http.MethodPost) && rawPath == workerTunnelPath {
		return ParsedRoute{Kind: RouteWorkerTunnel}
	}
	if method == http.MethodPost && rawPath == "/v1/nodes/heartbeat" {
		return ParsedRoute{Kind: RouteHeartbeat}
	}
	if method == http.MethodDelete && strings.HasPrefix(rawPath, "/v1/sandboxes:batch/") {
		rawGroup := strings.TrimPrefix(rawPath, "/v1/sandboxes:batch/")
		if rawGroup != "" && !strings.Contains(rawGroup, "/") {
			if groupID, err := url.PathUnescape(rawGroup); err == nil && groupID != "" && !strings.Contains(groupID, "/") {
				return ParsedRoute{Kind: RouteBatchEvict, SandboxID: groupID}
			}
		}
		return ParsedRoute{Kind: RouteBatchEvict}
	}
	if strings.HasPrefix(rawPath, "/v1/exec/") {
		rest := rawPath[len("/v1/exec/"):]
		parts := strings.Split(rest, "/")
		if len(parts) >= 1 && parts[0] != "" {
			sessionID, err := url.PathUnescape(parts[0])
			if err == nil && !strings.Contains(sessionID, "/") {
				if len(parts) == 1 && method == http.MethodGet {
					return ParsedRoute{Kind: RouteExecSession, SessionID: sessionID, Action: "status"}
				}
				if len(parts) == 2 {
					switch {
					case parts[1] == "events" && method == http.MethodGet:
						return ParsedRoute{Kind: RouteExecSession, SessionID: sessionID, Action: "events"}
					case (parts[1] == "stdin" || parts[1] == "close-stdin" || parts[1] == "signal") && method == http.MethodPost:
						return ParsedRoute{Kind: RouteExecSession, SessionID: sessionID, Action: parts[1]}
					}
				}
			}
		}
		return ParsedRoute{Kind: RoutePassthrough}
	}
	if !strings.HasPrefix(rawPath, "/v1/sandboxes/") {
		return ParsedRoute{Kind: RoutePassthrough}
	}
	rest := rawPath[len("/v1/sandboxes/"):]
	rawParts := strings.Split(rest, "/")
	if len(rawParts) == 0 {
		return ParsedRoute{Kind: RoutePassthrough}
	}
	parts := make([]string, len(rawParts))
	for i, seg := range rawParts {
		if seg == "" {
			return ParsedRoute{Kind: RoutePassthrough}
		}
		decoded, err := url.PathUnescape(seg)
		if err != nil || strings.Contains(decoded, "/") {
			return ParsedRoute{Kind: RoutePassthrough}
		}
		parts[i] = decoded
	}
	sandboxID := parts[0]
	suffix := parts[1:]

	switch {
	case len(suffix) == 0 && method == http.MethodDelete:
		return ParsedRoute{Kind: RouteSandboxEvict, SandboxID: sandboxID, Action: "delete"}
	case len(suffix) == 1 && (suffix[0] == "park" || suffix[0] == "wake" || suffix[0] == "detach" || suffix[0] == "migration") && (method == http.MethodPost || method == http.MethodDelete):
		return ParsedRoute{Kind: RouteSandboxEvict, SandboxID: sandboxID, Action: suffix[0]}
	case len(suffix) == 1 && suffix[0] == "exec" && method == http.MethodPost:
		return ParsedRoute{Kind: RouteSandboxExecStart, SandboxID: sandboxID, Action: "exec"}
	case len(suffix) == 1 && suffix[0] == "files" && method == http.MethodGet:
		return ParsedRoute{Kind: RouteSandboxFileGet, SandboxID: sandboxID, Action: "files"}
	case len(suffix) == 1 && (suffix[0] == "files" || suffix[0] == "archive") && method == http.MethodPut:
		return ParsedRoute{Kind: RouteSandboxUpload, SandboxID: sandboxID, Action: suffix[0]}
	case len(suffix) == 2 && suffix[0] == "jobs" && method == http.MethodGet:
		return ParsedRoute{Kind: RouteSandboxJobRead, SandboxID: sandboxID, Action: "job_status"}
	case len(suffix) == 4 && suffix[0] == "jobs" && suffix[2] == "logs" && (suffix[3] == "stdout" || suffix[3] == "stderr") && method == http.MethodGet:
		return ParsedRoute{Kind: RouteSandboxJobRead, SandboxID: sandboxID, Action: "job_logs"}
	default:
		return ParsedRoute{Kind: RoutePassthrough, SandboxID: sandboxID}
	}
}

type WorkerEntry struct {
	JobID      string
	NodeID     string
	NodeURL    string
	NodeEpoch  string
	FreshUntil time.Time
	Draining   bool
}

type SandboxRouteEntry struct {
	SandboxID  string
	NodeID     string
	JobID      string
	Generation int64
	NodeURL    string
	ExpiresAt  time.Time
}

type RouteState struct {
	mu           sync.RWMutex
	workers      map[string]WorkerEntry
	routes       map[string]SandboxRouteEntry
	heartbeatTTL time.Duration
	routeTTL     time.Duration
}

func NewRouteState(heartbeatTTL, routeTTL time.Duration) *RouteState {
	return &RouteState{
		workers:      make(map[string]WorkerEntry),
		routes:       make(map[string]SandboxRouteEntry),
		heartbeatTTL: heartbeatTTL,
		routeTTL:     routeTTL,
	}
}

func (s *RouteState) UpsertWorker(w WorkerEntry, now time.Time) {
	if w.JobID == "" || w.NodeURL == "" {
		return
	}
	w.NodeURL = strings.TrimRight(w.NodeURL, "/")
	if w.FreshUntil.IsZero() {
		w.FreshUntil = now.Add(s.heartbeatTTL)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	prev, exists := s.workers[w.JobID]
	s.workers[w.JobID] = w
	if exists && prev.NodeEpoch != "" && w.NodeEpoch != "" && prev.NodeEpoch != w.NodeEpoch {
		// Rebooted worker: immediately evict every cached sandbox route on it.
		for id, r := range s.routes {
			if r.JobID == w.JobID {
				delete(s.routes, id)
			}
		}
	}
}

func (s *RouteState) FreshWorker(jobID string, now time.Time) (WorkerEntry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	w, ok := s.workers[jobID]
	if !ok || w.NodeURL == "" || !now.Before(w.FreshUntil) {
		return WorkerEntry{}, false
	}
	return w, true
}

func (s *RouteState) SetSandboxRoute(entry SandboxRouteEntry, now time.Time) {
	if entry.SandboxID == "" || entry.JobID == "" || entry.NodeURL == "" || entry.Generation <= 0 {
		return
	}
	entry.NodeURL = strings.TrimRight(entry.NodeURL, "/")
	entry.ExpiresAt = now.Add(s.routeTTL)
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.routes) >= maxCachedRoutes {
		// Evict expired entries first; if still full, drop arbitrary entries to keep memory bounded.
		for id, r := range s.routes {
			if !now.Before(r.ExpiresAt) {
				delete(s.routes, id)
			}
		}
		if len(s.routes) >= maxCachedRoutes {
			for id := range s.routes {
				delete(s.routes, id)
				if len(s.routes) < maxCachedRoutes*3/4 {
					break
				}
			}
		}
	}
	s.routes[entry.SandboxID] = entry
}

func (s *RouteState) LookupSandbox(sandboxID string, now time.Time) (SandboxRouteEntry, WorkerEntry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.routes[sandboxID]
	if !ok || !now.Before(r.ExpiresAt) {
		return SandboxRouteEntry{}, WorkerEntry{}, false
	}
	w, ok := s.workers[r.JobID]
	if !ok || w.NodeURL == "" || !now.Before(w.FreshUntil) {
		return SandboxRouteEntry{}, WorkerEntry{}, false
	}
	// Always prefer the freshest heartbeat URL for the worker.
	r.NodeURL = w.NodeURL
	return r, w, true
}

func (s *RouteState) EvictSandbox(sandboxID string) {
	if sandboxID == "" {
		return
	}
	s.mu.Lock()
	delete(s.routes, sandboxID)
	s.mu.Unlock()
}

func (s *RouteState) EvictSandboxPrefix(prefix string) {
	if prefix == "" {
		return
	}
	s.mu.Lock()
	for id := range s.routes {
		if strings.HasPrefix(id, prefix) {
			delete(s.routes, id)
		}
	}
	s.mu.Unlock()
}

func (s *RouteState) EvictAllSandboxes() {
	s.mu.Lock()
	clear(s.routes)
	s.mu.Unlock()
}

func (s *RouteState) Counts(now time.Time) (freshWorkers int, cachedRoutes int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, w := range s.workers {
		if now.Before(w.FreshUntil) {
			freshWorkers++
		}
	}
	for _, r := range s.routes {
		if now.Before(r.ExpiresAt) {
			cachedRoutes++
		}
	}
	return freshWorkers, cachedRoutes
}

// ParseRouteHint parses "sandbox_id|node_id|job_id|generation|node_url".
func ParseRouteHint(raw string) (SandboxRouteEntry, bool) {
	parts := strings.SplitN(strings.TrimSpace(raw), "|", 5)
	if len(parts) != 5 {
		return SandboxRouteEntry{}, false
	}
	gen, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || gen <= 0 {
		return SandboxRouteEntry{}, false
	}
	if parts[0] == "" || parts[1] == "" || parts[2] == "" || parts[4] == "" {
		return SandboxRouteEntry{}, false
	}
	return SandboxRouteEntry{
		SandboxID:  parts[0],
		NodeID:     parts[1],
		JobID:      parts[2],
		Generation: gen,
		NodeURL:    strings.TrimRight(parts[4], "/"),
	}, true
}

type heartbeatBody struct {
	JobID      string `json:"job_id"`
	NodeID     string `json:"node_id"`
	NodeURL    string `json:"node_url"`
	NodeEpoch  string `json:"node_epoch"`
	Draining   bool   `json:"draining"`
	ReceivedAt string `json:"received_at"`
	UpdatedAt  string `json:"updated_at"`
}

func parseHeartbeatBody(body []byte, now time.Time, ttl time.Duration) (WorkerEntry, bool) {
	var hb heartbeatBody
	if err := json.Unmarshal(body, &hb); err != nil {
		return WorkerEntry{}, false
	}
	if hb.JobID == "" || hb.NodeURL == "" {
		return WorkerEntry{}, false
	}
	ts := now
	for _, raw := range []string{hb.ReceivedAt, hb.UpdatedAt} {
		if raw == "" {
			continue
		}
		if parsed, err := time.Parse(time.RFC3339Nano, raw); err == nil {
			ts = parsed
			break
		}
	}
	// For live incoming POST /v1/nodes/heartbeat, received_at isn't set yet; use now.
	if hb.ReceivedAt == "" {
		ts = now
	}
	return WorkerEntry{
		JobID:      hb.JobID,
		NodeID:     hb.NodeID,
		NodeURL:    strings.TrimRight(hb.NodeURL, "/"),
		NodeEpoch:  hb.NodeEpoch,
		FreshUntil: ts.Add(ttl),
		Draining:   hb.Draining,
	}, true
}

type nodesListResponse struct {
	Nodes []heartbeatBody `json:"nodes"`
}

func parseNodesList(body []byte, now time.Time, ttl time.Duration) []WorkerEntry {
	var resp nodesListResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil
	}
	out := make([]WorkerEntry, 0, len(resp.Nodes))
	for _, n := range resp.Nodes {
		if n.JobID == "" || n.NodeURL == "" {
			continue
		}
		ts := now
		for _, raw := range []string{n.ReceivedAt, n.UpdatedAt} {
			if raw == "" {
				continue
			}
			if parsed, err := time.Parse(time.RFC3339Nano, raw); err == nil {
				ts = parsed
				break
			}
		}
		out = append(out, WorkerEntry{
			JobID:      n.JobID,
			NodeID:     n.NodeID,
			NodeURL:    strings.TrimRight(n.NodeURL, "/"),
			NodeEpoch:  n.NodeEpoch,
			FreshUntil: ts.Add(ttl),
			Draining:   n.Draining,
		})
	}
	return out
}
