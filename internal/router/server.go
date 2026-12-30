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

package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sync/singleflight"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/backend"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/fileserve"
	"github.com/scclabs/fileserver/internal/metrics"
	"github.com/scclabs/fileserver/internal/route"
)

const (
	flushWorkers      = 8
	flushPatchTimeout = 5 * time.Second
	maxCachedTokens   = 4096
	proxyBufSize      = 64 << 10
	// activityTick is how often the flush loop looks for activity due to be
	// written, and the shortest interval between two writes to the same Pod.
	activityTick       = time.Second
	rwoCheckTimeout    = 10 * time.Second
	inflightTimeout    = 3 * time.Second
	defaultDrain       = 30 * time.Second
	maxVanishedRetries = 20
)

// Server serves file server requests.
type Server struct {
	Index       *Index
	Config      *config.Loader
	Reader      client.Reader
	APIReader   client.Reader
	Client      client.Client
	Backends    *backend.Manager
	Credentials *CredentialStore
	Metrics     *metrics.Collector
	Log         logr.Logger
	// WakeTimeout bounds how long a request waits for a backend Pod.
	WakeTimeout time.Duration
	// FlushInterval is how often backend activity is written to Pods.
	FlushInterval time.Duration
	// DrainTimeout bounds how long shutdown waits for requests in flight.
	DrainTimeout time.Duration

	ready    atomic.Bool
	actMu    sync.Mutex
	activity map[route.Key]*activity
	tokens   *tokenCache
	wake     singleflight.Group
	limiter  *failureLimiter
	auth     *forwardAuth
	kauth    *kubeAuth
	proxy    *httputil.ReverseProxy
}

type tokenCacheKey struct {
	uid   types.UID
	ns    string
	name  string
	nonce string
}

type tokenCache struct {
	mu sync.RWMutex
	m  map[tokenCacheKey]string
}

func newTokenCache() *tokenCache {
	return &tokenCache{m: make(map[tokenCacheKey]string)}
}

func (tc *tokenCache) getOrCompute(seed []byte, pod *corev1.Pod, nonce string) string {
	k := tokenCacheKey{uid: pod.UID, ns: pod.Namespace, name: pod.Name, nonce: nonce}
	tc.mu.RLock()
	tok, ok := tc.m[k]
	tc.mu.RUnlock()
	if ok {
		return tok
	}
	tok = backend.Token(seed, pod.Namespace, pod.Name, nonce)
	tc.mu.Lock()
	if len(tc.m) >= maxCachedTokens {
		clear(tc.m)
	}
	tc.m[k] = tok
	tc.mu.Unlock()
	return tok
}

type proxyBufferPool struct {
	pool sync.Pool
}

func newProxyBufferPool() *proxyBufferPool {
	return &proxyBufferPool{
		pool: sync.Pool{New: func() any {
			b := make([]byte, proxyBufSize)
			return &b
		}},
	}
}

func (p *proxyBufferPool) Get() []byte {
	return *(p.pool.Get().(*[]byte))
}

func (p *proxyBufferPool) Put(b []byte) {
	if cap(b) >= proxyBufSize {
		b = b[:proxyBufSize]
		p.pool.Put(&b)
	}
}

type activity struct {
	inflight atomic.Int32
	last     atomic.Int64 // unix nano of the last request end/start
	flushed  atomic.Int64
	// interval is the longest time (ns) between two flushes while active.
	interval atomic.Int64
}

type ctxKey int

const (
	ctxTarget ctxKey = iota
)

type target struct {
	addr, token, access, prefix string
	pass                        http.Header
	stripPass                   []string
}

// internal headers clients may not set.
var strippedHeaders = []string{backend.HeaderToken, backend.HeaderAccess, backend.HeaderPrefix, backend.HeaderControl}

// Init prepares the server; it must run before serving.
func (s *Server) Init() {
	s.activity = make(map[route.Key]*activity)
	s.tokens = newTokenCache()
	s.limiter = newFailureLimiter(10, time.Minute)
	s.auth = newForwardAuth()
	s.kauth = newKubeAuth()
	if s.WakeTimeout == 0 {
		s.WakeTimeout = 90 * time.Second
	}
	if s.FlushInterval == 0 {
		s.FlushInterval = 20 * time.Second
	}
	if s.DrainTimeout == 0 {
		s.DrainTimeout = defaultDrain
	}
	tr := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          1024,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 10 * time.Minute,
		ExpectContinueTimeout: time.Second,
		ReadBufferSize:        proxyBufSize,
		WriteBufferSize:       proxyBufSize,
		DisableCompression:    true,
	}
	s.proxy = &httputil.ReverseProxy{
		Transport:  tr,
		BufferPool: newProxyBufferPool(),
		Rewrite: func(pr *httputil.ProxyRequest) {
			t := pr.In.Context().Value(ctxTarget).(*target)
			for _, h := range strippedHeaders {
				pr.Out.Header.Del(h)
			}
			pr.Out.Header.Del("Authorization")
			pr.Out.Header.Del(fileserve.HeaderProxyAuthorization)
			for _, h := range t.stripPass {
				pr.Out.Header.Del(h)
			}
			for k, vals := range t.pass {
				pr.Out.Header[k] = slices.Clone(vals)
			}
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = t.addr
			pr.Out.Host = pr.In.Host
			if t.prefix != "" {
				pr.Out.URL.Path = strings.TrimPrefix(pr.In.URL.Path, t.prefix)
				if rest, ok := strings.CutPrefix(pr.In.URL.RawPath, t.prefix); ok {
					pr.Out.URL.RawPath = rest
				} else {
					pr.Out.URL.RawPath = ""
				}
				pr.Out.Header.Set(backend.HeaderPrefix, t.prefix)
			} else {
				pr.Out.Header.Del(backend.HeaderPrefix)
			}
			pr.Out.Header.Set(backend.HeaderToken, t.token)
			pr.Out.Header.Set(backend.HeaderAccess, t.access)
			pr.SetXForwarded()
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if !errors.Is(err, context.Canceled) {
				s.Log.V(1).Info("Backend request failed", "host", r.Host, "error", err.Error())
			}
			fileserve.WriteError(w, http.StatusBadGateway, fileserve.CodeBackendUnavailable, "backend unavailable")
		},
		ModifyResponse: func(resp *http.Response) error {
			// ServeHTTP already set the CORS headers of every response.
			for k := range resp.Header {
				if strings.HasPrefix(k, "Access-Control-") {
					delete(resp.Header, k)
				}
			}
			vary := slices.DeleteFunc(resp.Header.Values("Vary"), func(v string) bool { return v == "Origin" })
			if len(vary) == 0 {
				resp.Header.Del("Vary")
			} else {
				resp.Header["Vary"] = vary
			}
			return nil
		},
	}
	s.Index.OnRemove = s.onRemove
}

// MarkReady opens the server for traffic.
func (s *Server) MarkReady() { s.ready.Store(true) }

// Ready is a readiness check.
func (s *Server) Ready(_ *http.Request) error {
	if !s.ready.Load() {
		return errors.New("routes not compiled yet")
	}
	return nil
}

func (s *Server) onRemove(old *route.Route, removed bool) {
	if removed {
		s.deleteActivity(old.Key)
	}
}

func normalizeHost(h string) string {
	if host, _, err := net.SplitHostPort(h); err == nil {
		h = host
	}
	return strings.ToLower(strings.TrimSuffix(h, "."))
}

// match finds the route of a request and the URL path prefix it is served under.
func (s *Server) match(cfg *config.Config, r *http.Request) (*route.Route, string) {
	host := normalizeHost(r.Host)
	if cfg.Gateway.RoutingMode == config.RoutingModePath {
		if rt := s.Index.LookupHost(host); rt != nil {
			return rt, ""
		}
		if host == cfg.Gateway.Domain ||
			slices.Contains(cfg.Gateway.InternalHosts, "*") ||
			slices.Contains(cfg.Gateway.InternalHosts, host) {
			base := cfg.Gateway.PathBase()
			p := r.URL.Path
			if !strings.HasPrefix(p, base+"/") {
				return nil, ""
			}
			ns, rest, _ := strings.Cut(p[len(base)+1:], "/")
			name, _, _ := strings.Cut(rest, "/")
			if ns == "" || name == "" {
				return nil, ""
			}
			rt := s.Index.LookupPath(ns, name)
			if rt == nil {
				return nil, ""
			}
			return rt, rt.PathPrefix
		}
		return nil, ""
	}
	return s.Index.LookupHost(host), ""
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (w *statusRecorder) WriteHeader(code int) {
	if w.code == 0 {
		w.code = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusRecorder) Write(b []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (w *statusRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusRecorder) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func statusClass(code int) string {
	switch code / 100 {
	case 1:
		return "1xx"
	case 2:
		return "2xx"
	case 3:
		return "3xx"
	case 4:
		return "4xx"
	case 5:
		return "5xx"
	default:
		return strconv.Itoa(code/100) + "xx"
	}
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rec := &statusRecorder{ResponseWriter: w}
	if s.Metrics != nil {
		s.Metrics.InFlight.Inc()
		defer func() {
			s.Metrics.InFlight.Dec()
			code := rec.code
			if code == 0 {
				code = http.StatusOK
			}
			s.Metrics.Requests.WithLabelValues(statusClass(code)).Inc()
		}()
	}
	if !s.ready.Load() {
		fileserve.WriteError(rec, http.StatusServiceUnavailable, fileserve.CodeBackendStarting, "router starting")
		return
	}
	cfg, err := s.Config.Get(r.Context())
	if err != nil {
		fileserve.WriteError(rec, http.StatusServiceUnavailable, fileserve.CodeInternalError, "router misconfigured")
		return
	}
	rt, prefix := s.match(cfg, r)
	if rt == nil {
		fileserve.WriteError(rec, http.StatusNotFound, fileserve.CodeNotFound, "file server not found")
		return
	}
	if rt.Caps.EnableCORS {
		if fileserve.IsCORSPreflight(r) {
			fileserve.WriteCORSPreflight(rec, r, fileserveCORS(rt.CORS))
			return
		}
		fileserve.ApplyCORS(rec, r, fileserveCORS(rt.CORS))
	}
	if prefix != "" && r.URL.Path == prefix {
		u := *r.URL
		u.Path += "/"
		u.RawPath = ""
		http.Redirect(rec, r, u.RequestURI(), http.StatusPermanentRedirect)
		return
	}
	switch {
	case rt.Failure != nil:
		fileserve.WriteError(rec, http.StatusServiceUnavailable, fileserve.CodeAuthUnavailable, "file server failed: "+rt.Failure.Message)
		return
	case rt.Suspended:
		fileserve.WriteError(rec, http.StatusServiceUnavailable, fileserve.CodeSuspended, "file server is suspended")
		return
	}
	access, pass, ok := s.authenticate(rec, r, cfg, rt, prefix)
	if !ok {
		return
	}
	if access == accessRO && !fileserve.IsReadRequest(r) {
		s.authFailure(rt, "read-only")
		fileserve.WriteError(rec, http.StatusForbidden, fileserve.CodeForbidden, "read-only access")
		return
	}
	if len(rt.Mounts) == 0 {
		fileserve.WriteError(rec, http.StatusNotFound, fileserve.CodeNotFound, "no volumes are served")
		return
	}
	relURLPath := r.URL.Path
	if prefix != "" {
		relURLPath = strings.TrimPrefix(relURLPath, prefix)
	}
	if r.Method == http.MethodPost && r.URL.Query().Get("op") == "release" && (relURLPath == "" || relURLPath == "/") {
		s.serveRelease(rec, r, rt)
		return
	}

	s.serveIsolated(rec, r, cfg, rt, access, prefix, pass)
}

func fileserveCORS(c config.CORS) fileserve.CORSConfig {
	return fileserve.CORSConfig{
		AllowedOrigins:   c.AllowedOrigins,
		AllowCredentials: c.AllowCredentials,
		MaxAge:           c.MaxAge,
	}
}

func (s *Server) authFailure(rt *route.Route, reason string) {
	if s.Metrics != nil {
		s.Metrics.AuthFailures.WithLabelValues(string(rt.AuthMode), reason).Inc()
	}
}

// authenticate returns the access level and headers to pass to the backend,
// or writes the rejection.
func (s *Server) authenticate(w http.ResponseWriter, r *http.Request, cfg *config.Config, rt *route.Route, prefix string) (string, http.Header, bool) {
	if rt.AuthMode == v1.AuthModeExternal {
		access := accessRW
		if fileserve.IsReadRequest(r) || rt.ReadOnly() {
			access = accessRO
		}
		pass, status, body := s.auth.verify(r.Context(), cfg.Version, &cfg.ExternalAuth, rt, r, access)
		if status == 0 && access == accessRW {
			// A move or copy also writes to its destination, so the auth service
			// must allow the same operation on that path.
			if dst, ok := fileserve.PeekDestination(r, prefix); ok {
				dr := *r
				dr.URL = &url.URL{Path: dst, RawQuery: r.URL.RawQuery}
				var denied http.Header
				if denied, status, body = s.auth.verify(r.Context(), cfg.Version, &cfg.ExternalAuth, rt, &dr, access); status != 0 {
					pass = denied
				} else if v := r.Header.Get(fileserve.HeaderDestination); v != "" {
					// Pin the verified header: "Connection: X-Destination" would strip
					// it and make the backend use the destination in the body.
					pass = pass.Clone()
					if pass == nil {
						pass = http.Header{}
					}
					pass.Set(fileserve.HeaderDestination, v)
				}
			}
		}
		if status != 0 {
			s.authFailure(rt, strconv.Itoa(status))
			for k, vals := range pass {
				w.Header()[k] = slices.Clone(vals)
			}
			code := fileserve.CodeAuthUnavailable
			switch status {
			case http.StatusUnauthorized:
				code = fileserve.CodeUnauthorized
			case http.StatusForbidden:
				code = fileserve.CodeForbidden
			}
			fileserve.WriteError(w, status, code, strings.TrimSpace(string(body)))
			return "", nil, false
		}
		return access, pass, true
	}
	if rt.AuthMode == v1.AuthModeKubernetes {
		access := accessRW
		if fileserve.IsReadRequest(r) || rt.ReadOnly() {
			access = accessRO
		}
		tok := bearerToken(r)
		status, code, msg := s.kauth.verify(r.Context(), s.Client, cfg.Version, &cfg.KubernetesAuth, rt, tok, access)
		if status != 0 {
			s.authFailure(rt, strconv.Itoa(status))
			if status == http.StatusUnauthorized {
				w.Header().Set("WWW-Authenticate", `Bearer realm="fileserver"`)
			}
			fileserve.WriteError(w, status, code, msg)
			return "", nil, false
		}
		return access, nil, true
	}
	ip := clientIP(r)
	now := time.Now()
	if s.limiter.blocked(ip, now) {
		s.authFailure(rt, "throttled")
		w.Header().Set("Retry-After", "60")
		fileserve.WriteError(w, http.StatusTooManyRequests, fileserve.CodeRateLimited, "too many failed logins")
		return "", nil, false
	}
	user, pass, ok := basicAuth(r)
	creds := s.Credentials.GetKey(route.Key{Namespace: rt.Namespace, Name: rt.CredentialsSecret})
	access := ""
	if ok && creds != nil {
		access = creds.Check(user, pass)
	}
	if access == "" {
		if ok {
			s.limiter.fail(ip, now)
			s.authFailure(rt, "invalid")
		}
		w.Header().Set("WWW-Authenticate", `Basic realm="fileserver", charset="UTF-8"`)
		fileserve.WriteError(w, http.StatusUnauthorized, fileserve.CodeUnauthorized, "unauthorized")
		return "", nil, false
	}
	return access, nil, true
}

func (s *Server) beginActivity(k route.Key) *activity {
	now := time.Now().UnixNano()
	s.actMu.Lock()
	if s.activity == nil {
		s.activity = make(map[route.Key]*activity)
	}
	act := s.activity[k]
	if act == nil {
		act = &activity{}
		s.activity[k] = act
	}
	act.inflight.Add(1)
	act.last.Store(now)
	s.actMu.Unlock()
	return act
}

func (s *Server) endActivity(act *activity) {
	act.last.Store(time.Now().UnixNano())
	act.inflight.Add(-1)
}

func (s *Server) deleteActivity(k route.Key) {
	s.actMu.Lock()
	delete(s.activity, k)
	s.actMu.Unlock()
}

func (s *Server) serveRelease(w http.ResponseWriter, r *http.Request, rt *route.Route) {
	writeRel := func(released bool, reason string) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(struct {
			Released bool   `json:"released"`
			Reason   string `json:"reason,omitempty"`
		}{Released: released, Reason: reason})
	}
	force := r.URL.Query().Get("force") == "1" || strings.EqualFold(r.URL.Query().Get("force"), "true")
	if !force {
		s.actMu.Lock()
		act := s.activity[rt.Key]
		s.actMu.Unlock()
		if act != nil && act.inflight.Load() > 0 {
			fileserve.WriteError(w, http.StatusConflict, fileserve.CodeBusy, "active transfers in progress; retry or pass force=1")
			return
		}
	}
	pod := &corev1.Pod{}
	if err := s.Reader.Get(r.Context(), backend.PodKey(rt.Key), pod); err != nil {
		if apierrors.IsNotFound(err) {
			writeRel(false, "not_running")
			return
		}
		fileserve.WriteError(w, http.StatusInternalServerError, fileserve.CodeInternalError, "cannot look up backend pod")
		return
	}
	if addr, ok := backend.Ready(pod); ok && !force {
		// Other router replicas may be proxying to this Pod too.
		n, err := s.backendInflight(r.Context(), pod, addr)
		if err != nil {
			s.Log.Info("Cannot ask the backend for active transfers", "fileserver", rt.String(), "error", err.Error())
		} else if n > 0 {
			fileserve.WriteError(w, http.StatusConflict, fileserve.CodeBusy, "active transfers in progress; retry or pass force=1")
			return
		}
	}
	if err := s.Backends.Delete(r.Context(), pod); err != nil {
		fileserve.WriteError(w, http.StatusInternalServerError, fileserve.CodeInternalError, "cannot delete backend pod")
		return
	}
	if s.Metrics != nil {
		s.Metrics.BackendPodsDeleted.WithLabelValues("released").Inc()
	}
	writeRel(true, "")
}

// backendInflight asks a backend Pod how many requests it is serving.
func (s *Server) backendInflight(ctx context.Context, pod *corev1.Pod, addr string) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, inflightTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/", nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set(backend.HeaderToken, s.podToken(pod))
	req.Header.Set(backend.HeaderControl, backend.ControlInflight)
	resp, err := s.proxy.Transport.RoundTrip(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out backend.Inflight
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<10)).Decode(&out); err != nil {
		return 0, err
	}
	if resp.StatusCode != http.StatusOK || out.Inflight == nil {
		return 0, fmt.Errorf("unexpected answer with status %d", resp.StatusCode)
	}
	return *out.Inflight, nil
}

func (s *Server) podToken(pod *corev1.Pod) string {
	return s.tokens.getOrCompute(s.Backends.Seed, pod, pod.Annotations[backend.AnnotationNonce])
}

// usablePod is readyPod making sure that the Pod is not about to be deleted as
// idle: when the recorded activity is old, it is renewed before proxying.
func (s *Server) usablePod(ctx context.Context, cfg *config.Config, rt *route.Route, act *activity) (*corev1.Pod, string, error) {
	for range maxVanishedRetries {
		pod, addr, err := s.readyPod(ctx, cfg, rt)
		if err != nil || rt.AlwaysOn || rt.IdleTimeout <= 0 {
			return pod, addr, err
		}
		last := route.ParseTime(pod.Annotations[v1.AnnotationLastActive])
		if t := time.Unix(0, act.flushed.Load()); t.After(last) && t.After(pod.CreationTimestamp.Time) {
			last = t
		}
		if time.Since(last) < rt.IdleTimeout/2 {
			return pod, addr, nil
		}
		now := time.Now()
		_, err, _ = s.wake.Do("touch/"+rt.String(), func() (any, error) {
			tctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), flushPatchTimeout)
			defer cancel()
			return nil, s.touchPod(tctx, rt.Key, now)
		})
		if !errors.Is(err, errPodGone) {
			if err != nil {
				s.Log.V(1).Info("Cannot record backend activity", "fileserver", rt.String(), "error", err.Error())
			} else {
				act.flushed.Store(now.UnixNano())
			}
			return pod, addr, nil
		}
		// The cache still shows a Pod that is gone; wait for it to catch up.
		select {
		case <-ctx.Done():
			return nil, "", ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	return nil, "", errPodGone
}

func (s *Server) serveIsolated(w http.ResponseWriter, r *http.Request, cfg *config.Config, rt *route.Route, access, prefix string, pass http.Header) {
	act := s.beginActivity(rt.Key)
	defer s.endActivity(act)
	if rt.IdleTimeout > 0 {
		act.interval.Store(int64(max(min(s.FlushInterval, rt.IdleTimeout/3), activityTick)))
	}

	pod, addr, err := s.usablePod(r.Context(), cfg, rt, act)
	if err != nil {
		if viu, ok := errors.AsType[*backend.VolumeInUseError](err); ok {
			fileserve.WriteError(w, http.StatusConflict, fileserve.CodeVolumeInUse, viu.Error())
			return
		}
		status := http.StatusServiceUnavailable
		code := fileserve.CodeBackendStarting
		if errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusGatewayTimeout
			code = fileserve.CodeWakeTimeout
		}
		if r.Context().Err() == nil {
			s.Log.Info("Backend not available", "fileserver", rt.String(), "error", err.Error())
		}
		w.Header().Set("Retry-After", "5")
		fileserve.WriteError(w, status, code, "file server is starting, retry shortly")
		return
	}
	t := &target{
		addr:      addr,
		token:     s.podToken(pod),
		access:    access,
		prefix:    prefix,
		pass:      pass,
		stripPass: cfg.ExternalAuth.PassResponseHeaders,
	}
	s.proxy.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxTarget, t)))
}

// readyPod returns a ready backend Pod of rt, creating it and waiting for it when needed.
func (s *Server) readyPod(ctx context.Context, cfg *config.Config, rt *route.Route) (*corev1.Pod, string, error) {
	key := backend.PodKey(rt.Key)
	if pod, addr, ok := s.cachedPod(ctx, key, rt); ok {
		return pod, addr, nil
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, s.WakeTimeout)
	defer cancel()
	result := "success"
	defer func() {
		if s.Metrics != nil {
			s.Metrics.Wakeups.WithLabelValues(result).Inc()
			s.Metrics.WakeDuration.Observe(time.Since(start).Seconds())
		}
	}()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		if pod, addr, ok := s.cachedPod(ctx, key, rt); ok {
			return pod, addr, nil
		}
		cur := s.Index.Get(rt.Key)
		if cur == nil || !cur.Serving() || len(cur.Mounts) == 0 || cur.BackendHash != rt.BackendHash {
			result = "error"
			return nil, "", errors.New("file server route changed or no longer served")
		}
		if s.podNeedsEnsure(ctx, key, rt) {
			_, err, _ := s.wake.Do("pod/"+rt.String(), func() (any, error) {
				// Re-check under singleflight with the latest route.
				latest := s.Index.Get(rt.Key)
				if latest == nil || !latest.Serving() || len(latest.Mounts) == 0 {
					return nil, errors.New("file server no longer served")
				}
				// Other requests share this result, so it must not depend on the
				// request that happens to compute it.
				cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rwoCheckTimeout)
				defer cancel()
				if err := backend.CheckRWOConflict(cctx, s.APIReader, latest); err != nil {
					return nil, err
				}
				return s.Backends.Ensure(context.WithoutCancel(ctx), cfg, latest)
			})
			if err != nil && !backend.IsReplacing(err) && !apierrors.IsAlreadyExists(err) {
				result = "error"
				return nil, "", err
			}
		}
		select {
		case <-ctx.Done():
			result = "timeout"
			return nil, "", ctx.Err()
		case <-tick.C:
		}
	}
}

func (s *Server) podNeedsEnsure(ctx context.Context, key types.NamespacedName, rt *route.Route) bool {
	pod := &corev1.Pod{}
	if err := s.Reader.Get(ctx, key, pod); err != nil {
		return true
	}
	return !pod.DeletionTimestamp.IsZero() ||
		pod.Status.Phase == corev1.PodFailed ||
		pod.Status.Phase == corev1.PodSucceeded ||
		pod.Annotations[backend.AnnotationConfigHash] != rt.BackendHash ||
		pod.Annotations[backend.AnnotationOwner] != rt.Name
}

func (s *Server) cachedPod(ctx context.Context, key types.NamespacedName, rt *route.Route) (*corev1.Pod, string, bool) {
	pod := &corev1.Pod{}
	if err := s.Reader.Get(ctx, key, pod); err != nil {
		return nil, "", false
	}
	if pod.Annotations[backend.AnnotationConfigHash] != rt.BackendHash || pod.Annotations[backend.AnnotationOwner] != rt.Name {
		return nil, "", false
	}
	addr, ok := backend.Ready(pod)
	return pod, addr, ok
}

// Start serves on addr and flushes activity until ctx ends (manager.Runnable).
func (s *Server) Run(ctx context.Context, addr string) error {
	defer func() {
		if s.auth != nil {
			s.auth.client.CloseIdleConnections()
		}
		if s.proxy != nil {
			if tr, ok := s.proxy.Transport.(*http.Transport); ok {
				tr.CloseIdleConnections()
			}
		}
	}()
	srv := &http.Server{
		Addr:              addr,
		Handler:           s,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       5 * time.Minute,
		MaxHeaderBytes:    64 << 10,
	}
	// Keep recording activity while draining, or the backends of long transfers
	// are deleted as idle.
	fctx, stopFlush := context.WithCancel(context.WithoutCancel(ctx))
	defer stopFlush()
	go s.flushLoop(fctx)
	go s.metricsLoop(ctx)
	errc := make(chan error, 1)
	tcp, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	ln := &drainListener{Listener: tcp}
	go func() { errc <- srv.Serve(ln) }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.Background(), s.DrainTimeout)
	defer cancel()
	ln.drain(s.DrainTimeout)
	if err := srv.Shutdown(sctx); err != nil {
		return err
	}
	return ln.wait(sctx)
}

func (s *Server) metricsLoop(ctx context.Context) {
	if s.Metrics == nil {
		return
	}
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		s.Metrics.Routes.Set(float64(s.Index.Count()))
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// flushLoop writes recent backend activity to the Pods' last-active
// annotation, which the controller uses to delete idle Pods.
func (s *Server) flushLoop(ctx context.Context) {
	t := time.NewTicker(min(s.FlushInterval, activityTick))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		s.flushOnce(ctx)
	}
}

type flushJob struct {
	key route.Key
	act *activity
}

func (s *Server) flushOnce(ctx context.Context) {
	now := time.Now()
	staleCutoff := now.Add(-2 * s.FlushInterval).UnixNano()
	var jobs []flushJob
	s.actMu.Lock()
	for key, act := range s.activity {
		// Load inflight before last so an endActivity (which stores last before
		// decrementing inflight) cannot be dropped between the two loads.
		inflight := act.inflight.Load()
		last := act.last.Load()
		flushed := act.flushed.Load()
		if inflight == 0 && last <= flushed {
			if last < staleCutoff {
				delete(s.activity, key)
			}
			continue
		}
		if now.Sub(time.Unix(0, flushed)) < time.Duration(act.interval.Load()) {
			continue // written recently enough
		}
		jobs = append(jobs, flushJob{key: key, act: act})
	}
	s.actMu.Unlock()
	if len(jobs) == 0 {
		return
	}
	sem := make(chan struct{}, flushWorkers)
	var wg sync.WaitGroup
	for _, job := range jobs {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case sem <- struct{}{}:
		}
		wg.Go(func() {
			defer func() { <-sem }()
			pctx, cancel := context.WithTimeout(ctx, flushPatchTimeout)
			defer cancel()
			ts := time.Now()
			if err := s.touchPod(pctx, job.key, ts); err != nil && !errors.Is(err, errPodGone) {
				s.Log.V(1).Info("Cannot record backend activity", "fileserver", job.key.String(), "error", err.Error())
				return
			}
			job.act.flushed.Store(ts.UnixNano())
		})
	}
	wg.Wait()
}

// errPodGone means that the backend Pod is deleted or being deleted.
var errPodGone = errors.New("backend pod is gone")

func (s *Server) touchPod(ctx context.Context, key route.Key, now time.Time) error {
	pk := backend.PodKey(key)
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, v1.AnnotationLastActive, now.UTC().Format(time.RFC3339))
	pod := &corev1.Pod{}
	pod.Name, pod.Namespace = pk.Name, pk.Namespace
	err := s.Client.Patch(ctx, pod, client.RawPatch(types.MergePatchType, []byte(patch)))
	if apierrors.IsNotFound(err) || (err == nil && !pod.DeletionTimestamp.IsZero()) {
		return errPodGone
	}
	return err
}
