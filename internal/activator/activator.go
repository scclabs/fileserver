/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package activator

import (
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/metrics"
)

const (
	defaultPollInterval      = 300 * time.Millisecond
	defaultDialTimeout       = 250 * time.Millisecond
	defaultHeartbeatInterval = 15 * time.Second
	defaultShutdownTimeout   = 30 * time.Second
	defaultAuthTimeout       = 5 * time.Second
	readyTouchThreshold      = 15 * time.Second
	startingTouchThreshold   = 2 * time.Second
	idleTouchCoalesce        = 500 * time.Millisecond
	healthzPath              = "/healthz"
	defaultRWScope           = "files:rw"
)

// Options configures the scale-from-zero activator HTTP server.
type Options struct {
	Client            client.Client
	Config            *config.Loader
	Metrics           *metrics.Collector
	BindAddress       string
	TargetURL         func(fs *v1.FileServer) string
	PollInterval      time.Duration
	DialTimeout       time.Duration
	HeartbeatInterval time.Duration
	ShutdownTimeout   time.Duration
	CacheTTL          time.Duration
	AuthHTTPClient    *http.Client
	Now               func() time.Time
}

type touchCall struct {
	done chan struct{}
	err  error
}

// Server wakes idle FileServers on incoming HTTP/WebDAV requests and proxies traffic
// to the underlying dufs Service once Ready.
type Server struct {
	opts       Options
	tracker    *InFlightTracker
	transport  *http.Transport
	authClient *http.Client

	routeMu    sync.RWMutex
	routeGen   atomic.Uint64
	byHost     map[string][]v1.FileServer
	cachedGen  uint64
	cachedCfgV uint64
	cachedAt   time.Time

	touchMu       sync.Mutex
	lastTouch     map[types.NamespacedName]time.Time
	inFlightTouch map[types.NamespacedName]*touchCall
}

// NewServer constructs an activator Server implementing manager.Runnable.
func NewServer(opts Options) *Server {
	if opts.PollInterval <= 0 {
		opts.PollInterval = defaultPollInterval
	}
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = defaultDialTimeout
	}
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = defaultHeartbeatInterval
	}
	if opts.ShutdownTimeout <= 0 {
		opts.ShutdownTimeout = defaultShutdownTimeout
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.TargetURL == nil {
		opts.TargetURL = defaultTargetURL
	}
	authClient := opts.AuthHTTPClient
	if authClient == nil {
		authClient = &http.Client{
			Timeout:   defaultAuthTimeout,
			Transport: &http.Transport{Proxy: nil},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	var gauge prometheus.Gauge
	if opts.Metrics != nil {
		gauge = opts.Metrics.ActivatorInFlightRequests
	}
	s := &Server{
		opts: opts,
		transport: &http.Transport{
			Proxy:                 nil,
			DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			ForceAttemptHTTP2:     false,
			MaxIdleConns:          100,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: 0, // allow unbounded long transfers
		},
		authClient:    authClient,
		lastTouch:     make(map[types.NamespacedName]time.Time),
		inFlightTouch: make(map[types.NamespacedName]*touchCall),
	}
	s.tracker = NewInFlightTracker(gauge, s.touchFileServer, opts.HeartbeatInterval)
	return s
}

func defaultTargetURL(fs *v1.FileServer) string {
	return fmt.Sprintf("http://%s.%s.svc:80", config.WorkloadName(fs.Name), fs.Namespace)
}

// InvalidateRoutes invalidates the host-to-FileServer lookup cache so the next request rebuilds it.
func (s *Server) InvalidateRoutes() {
	s.routeGen.Add(1)
}

// Tracker returns the server's in-flight request tracker.
func (s *Server) Tracker() *InFlightTracker {
	return s.tracker
}

// NeedLeaderElection returns false so every operator replica serves activator traffic.
func (s *Server) NeedLeaderElection() bool {
	return false
}

// Start runs the activator HTTP server and in-flight heartbeat refresher until ctx stops.
func (s *Server) Start(ctx context.Context) error {
	log := logf.FromContext(ctx).WithName("activator")
	srv := &http.Server{
		Addr:              s.opts.BindAddress,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 15 * time.Second,
	}

	errCh := make(chan error, 1)
	go s.tracker.RunHeartbeat(ctx)
	go func() {
		log.Info("Starting activator server", "address", s.opts.BindAddress)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), s.opts.ShutdownTimeout)
		defer cancel()
		return srv.Shutdown(shutCtx)
	case err := <-errCh:
		return err
	}
}

// Handler returns the HTTP handler for activator routing, waking, and proxying.
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(s.serveHTTP)
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	cfg, err := s.opts.Config.Get(ctx)
	if err != nil {
		if r.URL.Path == healthzPath {
			writeHealthOK(w)
			return
		}
		s.recordWakeup("error")
		http.Error(w, "operator config unavailable", http.StatusServiceUnavailable)
		return
	}
	if !cfg.Activator.Enabled || !cfg.Gateway.Published() {
		if r.URL.Path == healthzPath {
			writeHealthOK(w)
			return
		}
		s.recordWakeup("error")
		http.Error(w, "activator or gateway is not enabled", http.StatusServiceUnavailable)
		return
	}

	fs, err := s.matchFileServer(ctx, cfg, r)
	if err != nil {
		s.recordWakeup("error")
		http.Error(w, "failed to resolve FileServer", http.StatusServiceUnavailable)
		return
	}
	if fs == nil {
		if r.URL.Path == healthzPath {
			writeHealthOK(w)
			return
		}
		http.NotFound(w, r)
		return
	}

	key := types.NamespacedName{Namespace: fs.Namespace, Name: fs.Name}
	if !s.preflightFileServer(ctx, w, r, cfg, fs, key) {
		return
	}

	wasReady := fs.Status.Phase == v1.FileServerReady
	release := s.tracker.Acquire(key)
	defer release()

	if err := s.ensureAwakeAnnotation(ctx, fs); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to update last-active heartbeat", "fileserver", key)
	}

	target, err := url.Parse(s.opts.TargetURL(fs))
	if err != nil || target.Host == "" {
		s.recordWakeup("error")
		http.Error(w, "invalid backend target", http.StatusInternalServerError)
		return
	}

	ready, err := s.waitUntilReady(ctx, cfg, key, target.Host)
	if err != nil {
		s.handleWaitError(ctx, w, err)
		return
	}
	if !ready {
		s.recordWakeup("timeout")
		if isBrowserGET(r) {
			writeWaitPage(w, fs.Name)
			return
		}
		http.Error(w, "timed out waiting for FileServer to start", http.StatusGatewayTimeout)
		return
	}

	if !wasReady {
		s.recordWakeup("success")
	}
	s.proxyToTarget(w, r, key, target, fs.Spec.AuthMode == v1.AuthModeExternal)
}

func writeHealthOK(w http.ResponseWriter) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) preflightFileServer(
	ctx context.Context, w http.ResponseWriter, r *http.Request, cfg *config.Config, fs *v1.FileServer, key types.NamespacedName,
) bool {
	if fs.Spec.Suspend {
		s.recordWakeup("suspended")
		w.Header().Set("Retry-After", "30")
		http.Error(w, "FileServer is suspended", http.StatusServiceUnavailable)
		return false
	}
	if fs.Status.Phase == v1.FileServerFailed {
		s.recordWakeup("error")
		http.Error(w, "FileServer is in Failed state", http.StatusServiceUnavailable)
		return false
	}
	if fs.Status.Phase == v1.FileServerIdle && len(fs.Status.Volumes) == 0 {
		s.recordWakeup("error")
		http.Error(w, "FileServer has no volumes to serve", http.StatusServiceUnavailable)
		return false
	}
	if fs.Spec.AuthMode != v1.AuthModeExternal {
		return true
	}
	if !cfg.ExternalAuth.Configured() && len(cfg.Gateway.Labels) == 0 && len(cfg.Gateway.Annotations) == 0 {
		s.recordWakeup("error")
		http.Error(w, "external auth is not configured", http.StatusServiceUnavailable)
		return false
	}
	if !cfg.ExternalAuth.Configured() {
		return true
	}
	status, wwwAuth, authErr := s.verifyExternalAuth(ctx, cfg, fs, r)
	if authErr != nil {
		logf.FromContext(ctx).Error(authErr, "External auth verification failed", "fileserver", key)
		s.recordWakeup("error")
		http.Error(w, "external authorization unavailable", http.StatusServiceUnavailable)
		return false
	}
	if status < 200 || status >= 300 {
		s.recordWakeup("unauthorized")
		if wwwAuth != "" {
			w.Header().Set("WWW-Authenticate", wwwAuth)
		}
		if status != http.StatusUnauthorized && status != http.StatusForbidden {
			status = http.StatusForbidden
		}
		http.Error(w, http.StatusText(status), status)
		return false
	}
	return true
}

func (s *Server) handleWaitError(ctx context.Context, w http.ResponseWriter, err error) {
	if ctx.Err() != nil {
		return
	}
	if errors.Is(err, errSuspended) {
		s.recordWakeup("suspended")
		w.Header().Set("Retry-After", "30")
		http.Error(w, "FileServer is suspended", http.StatusServiceUnavailable)
		return
	}
	if errors.Is(err, errFailed) {
		s.recordWakeup("error")
		http.Error(w, "FileServer is in Failed state", http.StatusServiceUnavailable)
		return
	}
	s.recordWakeup("error")
	http.Error(w, "failed waiting for FileServer", http.StatusServiceUnavailable)
}

func (s *Server) proxyToTarget(w http.ResponseWriter, r *http.Request, key types.NamespacedName, target *url.URL, stripAuth bool) {
	proxy := &httputil.ReverseProxy{
		Transport:     s.transport,
		FlushInterval: -1,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.Out.Host = pr.In.Host
			if stripAuth {
				pr.Out.Header.Del("Authorization")
			}
			pr.SetXForwarded()
		},
		ErrorHandler: func(rw http.ResponseWriter, req *http.Request, proxyErr error) {
			logf.FromContext(req.Context()).Error(proxyErr, "Backend proxy error", "fileserver", key)
			http.Error(rw, "bad gateway", http.StatusBadGateway)
		},
	}
	proxy.ServeHTTP(w, r)
}

var (
	errSuspended = errors.New("suspended")
	errFailed    = errors.New("failed")
)

func activatorExternalAuthScope(cfg *config.Config, fs *v1.FileServer) string {
	scope := cfg.ExternalAuth.Scope
	if scope == "" {
		scope = defaultRWScope
	}
	if scope != "files:ro" {
		return scope
	}
	if len(fs.Spec.VolumeMounts) == 0 || len(fs.Spec.Volumes) > 0 {
		return defaultRWScope
	}
	for i := range fs.Spec.VolumeMounts {
		if !fs.Spec.VolumeMounts[i].ReadOnly {
			return defaultRWScope
		}
	}
	return scope
}

func (s *Server) verifyExternalAuth(ctx context.Context, cfg *config.Config, fs *v1.FileServer, r *http.Request) (int, string, error) {
	verifyURL := strings.TrimRight(cfg.ExternalAuth.VerifyURL, "/") + cfg.ExternalAuth.VerifyPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, verifyURL, nil)
	if err != nil {
		return 0, "", err
	}
	req.Host = r.Host
	if auth := r.Header.Get("Authorization"); auth != "" {
		req.Header.Set("Authorization", auth)
	}
	if apiKey := r.Header.Get("X-Api-Key"); apiKey != "" {
		req.Header.Set("X-Api-Key", apiKey)
	}
	req.Header.Set("X-Kubeport-Namespace", fs.Namespace)
	req.Header.Set("X-Kubeport-Expected-Audience", cfg.ExternalAuth.Audience)
	req.Header.Set("X-Kubeport-Required-Scope", activatorExternalAuthScope(cfg, fs))
	req.Header.Set("X-Kubeport-Require-Namespace", "true")

	resp, err := s.authClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	return resp.StatusCode, resp.Header.Get("WWW-Authenticate"), nil
}

func (s *Server) candidatesForHost(ctx context.Context, cfg *config.Config, reqHost string) ([]v1.FileServer, error) {
	hostKey := strings.ToLower(reqHost)
	now := s.opts.Now()
	curGen := s.routeGen.Load()

	if s.opts.CacheTTL > 0 {
		s.routeMu.RLock()
		valid := s.byHost != nil && s.cachedGen == curGen && s.cachedCfgV == cfg.Version && now.Sub(s.cachedAt) < s.opts.CacheTTL
		var cached []v1.FileServer
		if valid {
			cached = s.byHost[hostKey]
		}
		s.routeMu.RUnlock()
		if valid {
			return cached, nil
		}
	}

	list := &v1.FileServerList{}
	if err := s.opts.Client.List(ctx, list); err != nil {
		return nil, err
	}
	table := make(map[string][]v1.FileServer, len(list.Items))
	for i := range list.Items {
		fs := list.Items[i]
		expectedHost := strings.ToLower(config.RouteHost(cfg, &fs))
		if expectedHost == "" {
			continue
		}
		table[expectedHost] = append(table[expectedHost], fs)
	}

	if s.opts.CacheTTL > 0 {
		s.routeMu.Lock()
		s.byHost = table
		s.cachedGen = s.routeGen.Load()
		s.cachedCfgV = cfg.Version
		s.cachedAt = now
		s.routeMu.Unlock()
	}
	return table[hostKey], nil
}

func (s *Server) matchFileServer(ctx context.Context, cfg *config.Config, r *http.Request) (*v1.FileServer, error) {
	reqHost := stripPort(r.Host)
	candidates, err := s.candidatesForHost(ctx, cfg, reqHost)
	if err != nil {
		return nil, err
	}
	var best *v1.FileServer
	bestPrefixLen := -1
	for i := range candidates {
		fs := &candidates[i]
		prefix := config.RoutePathPrefix(cfg, fs)
		if prefix == "" {
			if best == nil || fileServerMatchWins(fs, best) {
				best = fs
				bestPrefixLen = 0
			}
			continue
		}
		if pathMatchesPrefix(r.URL.Path, prefix) && len(prefix) > bestPrefixLen {
			best = fs
			bestPrefixLen = len(prefix)
		}
	}
	if best == nil {
		return nil, nil
	}
	if s.opts.CacheTTL > 0 {
		fresh := &v1.FileServer{}
		err := s.opts.Client.Get(ctx, types.NamespacedName{Namespace: best.Namespace, Name: best.Name}, fresh)
		if apierrors.IsNotFound(err) {
			s.InvalidateRoutes()
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		return fresh, nil
	}
	return best, nil
}

func fileServerMatchWins(candidate, current *v1.FileServer) bool {
	candFailed := candidate.Status.Phase == v1.FileServerFailed
	currFailed := current.Status.Phase == v1.FileServerFailed
	if candFailed != currFailed {
		return !candFailed
	}
	if !candidate.CreationTimestamp.Equal(&current.CreationTimestamp) {
		return candidate.CreationTimestamp.Before(&current.CreationTimestamp)
	}
	if candidate.Name != current.Name && (candidate.Name == v1.DefaultName || current.Name == v1.DefaultName) {
		return candidate.Name == v1.DefaultName
	}
	return candidate.Namespace+"/"+candidate.Name < current.Namespace+"/"+current.Name
}

func pathMatchesPrefix(reqPath, prefix string) bool {
	return reqPath == prefix || strings.HasPrefix(reqPath, prefix+"/")
}

func stripPort(hostport string) string {
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		return h
	}
	return hostport
}

func (s *Server) ensureAwakeAnnotation(ctx context.Context, fs *v1.FileServer) error {
	key := types.NamespacedName{Namespace: fs.Namespace, Name: fs.Name}
	now := s.opts.Now().UTC()

	threshold := idleTouchCoalesce
	switch fs.Status.Phase {
	case v1.FileServerReady:
		threshold = readyTouchThreshold
		if raw := fs.Annotations[v1.AnnotationLastActive]; raw != "" {
			if parsed, err := time.Parse(time.RFC3339, raw); err == nil && now.Sub(parsed) < readyTouchThreshold {
				return nil
			}
		}
	case v1.FileServerStarting:
		threshold = startingTouchThreshold
	}

	s.touchMu.Lock()
	if last, ok := s.lastTouch[key]; ok && now.Sub(last) < threshold {
		s.touchMu.Unlock()
		return nil
	}
	if call, inflight := s.inFlightTouch[key]; inflight {
		s.touchMu.Unlock()
		select {
		case <-call.done:
			return call.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	call := &touchCall{done: make(chan struct{})}
	s.inFlightTouch[key] = call
	s.touchMu.Unlock()

	touchCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err := s.touchFileServer(touchCtx, key)
	cancel()

	s.touchMu.Lock()
	delete(s.inFlightTouch, key)
	if err == nil {
		s.lastTouch[key] = s.opts.Now().UTC()
	}
	call.err = err
	close(call.done)
	s.touchMu.Unlock()
	return err
}

func (s *Server) touchFileServer(ctx context.Context, key types.NamespacedName) error {
	fs := &v1.FileServer{}
	if err := s.opts.Client.Get(ctx, key, fs); err != nil {
		return err
	}
	orig := fs.DeepCopy()
	if fs.Annotations == nil {
		fs.Annotations = make(map[string]string, 1)
	}
	fs.Annotations[v1.AnnotationLastActive] = s.opts.Now().UTC().Format(time.RFC3339)
	return s.opts.Client.Patch(ctx, fs, client.MergeFrom(orig))
}

func (s *Server) waitUntilReady(ctx context.Context, cfg *config.Config, key types.NamespacedName, backendAddr string) (bool, error) {
	deadline := s.opts.Now().Add(cfg.Activator.WakeTimeout.Duration)
	ticker := time.NewTicker(s.opts.PollInterval)
	defer ticker.Stop()

	for {
		fs := &v1.FileServer{}
		if err := s.opts.Client.Get(ctx, key, fs); err != nil {
			return false, err
		}
		if fs.Spec.Suspend {
			return false, errSuspended
		}
		if fs.Status.Phase == v1.FileServerFailed {
			return false, errFailed
		}
		if fs.Status.Phase == v1.FileServerReady && s.tcpReachable(ctx, backendAddr) {
			return true, nil
		}
		if !s.opts.Now().Before(deadline) {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *Server) tcpReachable(ctx context.Context, addr string) bool {
	dialCtx, cancel := context.WithTimeout(ctx, s.opts.DialTimeout)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(dialCtx, "tcp", addr)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func (s *Server) recordWakeup(result string) {
	if s.opts.Metrics != nil {
		s.opts.Metrics.ActivatorWakeupsTotal.WithLabelValues(result).Inc()
	}
}

func isBrowserGET(r *http.Request) bool {
	return r.Method == http.MethodGet && strings.Contains(r.Header.Get("Accept"), "text/html")
}

func writeWaitPage(w http.ResponseWriter, name string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Retry-After", "2")
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = fmt.Fprintf(w, `<!DOCTYPE html><html><head><meta charset="utf-8"><meta http-equiv="refresh" content="2"><title>Starting %s...</title></head><body><h2>Starting file server %s...</h2><p>The volume is waking from idle and will reload automatically.</p></body></html>`,
		html.EscapeString(name), html.EscapeString(name))
}
