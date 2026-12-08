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
	"errors"
	"fmt"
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

// Server serves file server requests.
type Server struct {
	Index       *Index
	Config      *config.Loader
	Reader      client.Reader
	Client      client.Client
	Backends    *backend.Manager
	Credentials *CredentialStore
	Metrics     *metrics.Collector
	Log         logr.Logger
	// WakeTimeout bounds how long a request waits for a backend Pod.
	WakeTimeout time.Duration
	// FlushInterval is how often backend activity is written to Pods.
	FlushInterval time.Duration

	ready    atomic.Bool
	shared   sync.Map // route.Key -> *sharedHandler
	activity sync.Map // route.Key -> *activity
	wake     singleflight.Group
	limiter  *failureLimiter
	auth     *forwardAuth
	proxy    *httputil.ReverseProxy
}

type sharedHandler struct {
	digest string
	h      *fileserve.Handler
}

type activity struct {
	inflight atomic.Int32
	last     atomic.Int64 // unix nano of the last request end/start
	flushed  atomic.Int64
}

type ctxKey int

const (
	ctxTarget ctxKey = iota
)

type target struct {
	addr, token, access, prefix string
}

// internal headers clients may not set.
var strippedHeaders = []string{backend.HeaderToken, backend.HeaderAccess, backend.HeaderPrefix}

// Init prepares the server; it must run before serving.
func (s *Server) Init() {
	s.limiter = newFailureLimiter(10, time.Minute)
	s.auth = newForwardAuth()
	if s.WakeTimeout == 0 {
		s.WakeTimeout = 90 * time.Second
	}
	if s.FlushInterval == 0 {
		s.FlushInterval = 20 * time.Second
	}
	tr := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          1024,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 10 * time.Minute,
		ExpectContinueTimeout: time.Second,
		DisableCompression:    true,
	}
	s.proxy = &httputil.ReverseProxy{
		Transport:     tr,
		FlushInterval: -1,
		Rewrite: func(pr *httputil.ProxyRequest) {
			t := pr.In.Context().Value(ctxTarget).(*target)
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = t.addr
			pr.Out.Host = pr.In.Host
			pr.Out.Header.Set(backend.HeaderToken, t.token)
			pr.Out.Header.Set(backend.HeaderAccess, t.access)
			if t.prefix != "" {
				pr.Out.Header.Set(backend.HeaderPrefix, t.prefix)
			} else {
				pr.Out.Header.Del(backend.HeaderPrefix)
			}
			pr.SetXForwarded()
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if !errors.Is(err, context.Canceled) {
				s.Log.V(1).Info("Backend request failed", "host", r.Host, "error", err.Error())
			}
			http.Error(w, "backend unavailable", http.StatusBadGateway)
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
	if v, ok := s.shared.Load(old.Key); ok {
		sh := v.(*sharedHandler)
		if removed || sh.digest == old.Digest {
			s.shared.CompareAndDelete(old.Key, sh)
			// In-flight requests may still use the roots; close them later.
			time.AfterFunc(10*time.Minute, func() { _ = sh.h.Close() })
		}
	}
	if removed {
		s.activity.Delete(old.Key)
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
	if cfg.Gateway.RoutingMode == config.RoutingModePath && host == cfg.Gateway.Domain {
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
		rt := s.Index.Lookup(PathKey(ns, name))
		if rt == nil {
			return nil, ""
		}
		return rt, rt.PathPrefix
	}
	return s.Index.Lookup(HostKey(host)), ""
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

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rec := &statusRecorder{ResponseWriter: w}
	mode := "none"
	if s.Metrics != nil {
		s.Metrics.InFlight.Inc()
		defer func() {
			s.Metrics.InFlight.Dec()
			code := rec.code
			if code == 0 {
				code = http.StatusOK
			}
			s.Metrics.Requests.WithLabelValues(mode, strconv.Itoa(code/100)+"xx").Inc()
		}()
	}
	if !s.ready.Load() {
		http.Error(rec, "router starting", http.StatusServiceUnavailable)
		return
	}
	cfg, err := s.Config.Get(r.Context())
	if err != nil {
		http.Error(rec, "router misconfigured", http.StatusServiceUnavailable)
		return
	}
	rt, prefix := s.match(cfg, r)
	if rt == nil {
		http.Error(rec, "file server not found", http.StatusNotFound)
		return
	}
	mode = string(rt.Mode)
	if prefix != "" && r.URL.Path == prefix {
		u := *r.URL
		u.Path += "/"
		u.RawPath = ""
		http.Redirect(rec, r, u.RequestURI(), http.StatusPermanentRedirect)
		return
	}
	switch {
	case rt.Failure != nil:
		http.Error(rec, "file server failed: "+rt.Failure.Message, http.StatusServiceUnavailable)
		return
	case rt.Suspended:
		http.Error(rec, "file server is suspended", http.StatusServiceUnavailable)
		return
	}
	if rt.Caps.EnableCORS && fileserve.IsCORSPreflight(r) {
		fileserve.WriteCORSPreflight(rec)
		return
	}
	access, pass, ok := s.authenticate(rec, r, cfg, rt)
	if !ok {
		return
	}
	if access == accessRO && !readMethod(r.Method) {
		s.authFailure(rt, "read-only")
		http.Error(rec, "read-only access", http.StatusForbidden)
		return
	}
	if len(rt.Mounts) == 0 {
		http.Error(rec, "no volumes are served", http.StatusNotFound)
		return
	}

	out := r.Clone(r.Context())
	for _, h := range strippedHeaders {
		out.Header.Del(h)
	}
	out.Header.Del("Authorization")
	for _, h := range cfg.ExternalAuth.PassResponseHeaders {
		out.Header.Del(h)
	}
	for k, vals := range pass {
		out.Header[k] = slices.Clone(vals)
	}
	if prefix != "" {
		out.URL.Path = strings.TrimPrefix(r.URL.Path, prefix)
		if r.URL.RawPath != "" {
			out.URL.RawPath = strings.TrimPrefix(r.URL.RawPath, prefix)
		}
	}
	if rt.Mode == v1.ExecutionModeShared {
		s.serveShared(rec, out, rt, access, prefix)
		return
	}
	s.serveIsolated(rec, out, cfg, rt, access, prefix)
}

func readMethod(m string) bool {
	switch m {
	case http.MethodGet, http.MethodHead, http.MethodOptions, "PROPFIND":
		return true
	}
	return false
}

func (s *Server) authFailure(rt *route.Route, reason string) {
	if s.Metrics != nil {
		s.Metrics.AuthFailures.WithLabelValues(string(rt.AuthMode), reason).Inc()
	}
}

// authenticate returns the access level and headers to pass to the backend,
// or writes the rejection.
func (s *Server) authenticate(w http.ResponseWriter, r *http.Request, cfg *config.Config, rt *route.Route) (string, http.Header, bool) {
	if rt.AuthMode == v1.AuthModeExternal {
		access := accessRW
		if readMethod(r.Method) || rt.ReadOnly() {
			access = accessRO
		}
		pass, status, body := s.auth.verify(r.Context(), cfg.Version, &cfg.ExternalAuth, rt, r, access)
		if status != 0 {
			s.authFailure(rt, strconv.Itoa(status))
			for k, vals := range pass {
				w.Header()[k] = slices.Clone(vals)
			}
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(status)
			_, _ = w.Write(body)
			return "", nil, false
		}
		return access, pass, true
	}
	ip := clientIP(r)
	now := time.Now()
	if s.limiter.blocked(ip, now) {
		s.authFailure(rt, "throttled")
		w.Header().Set("Retry-After", "60")
		http.Error(w, "too many failed logins", http.StatusTooManyRequests)
		return "", nil, false
	}
	user, pass, ok := r.BasicAuth()
	creds := s.Credentials.Get(rt.Namespace, rt.CredentialsSecret)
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
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return "", nil, false
	}
	return access, nil, true
}

func (s *Server) serveShared(w http.ResponseWriter, r *http.Request, rt *route.Route, access, prefix string) {
	h, err := s.sharedHandler(rt)
	if err != nil {
		s.Log.Error(err, "Cannot open shared volumes", "fileserver", rt.String())
		http.Error(w, "volumes unavailable", http.StatusServiceUnavailable)
		return
	}
	a := fileserve.AccessReadOnly
	if access == accessRW {
		a = fileserve.AccessReadWrite
	}
	ctx := fileserve.WithBasePath(fileserve.WithAccess(r.Context(), a), prefix)
	h.ServeHTTP(w, r.WithContext(ctx))
}

func (s *Server) sharedHandler(rt *route.Route) (*fileserve.Handler, error) {
	if v, ok := s.shared.Load(rt.Key); ok {
		if sh := v.(*sharedHandler); sh.digest == rt.Digest {
			return sh.h, nil
		}
	}
	v, err, _ := s.wake.Do("shared/"+rt.String()+"/"+rt.Digest, func() (any, error) {
		if v, ok := s.shared.Load(rt.Key); ok {
			if sh := v.(*sharedHandler); sh.digest == rt.Digest {
				return sh.h, nil
			}
		}
		h, err := fileserve.New(backend.FileserveOptions(rt.Mounts, rt.MountAtRoot, rt.Caps))
		if err != nil {
			return nil, err
		}
		if old, loaded := s.shared.Swap(rt.Key, &sharedHandler{digest: rt.Digest, h: h}); loaded {
			oh := old.(*sharedHandler).h
			time.AfterFunc(10*time.Minute, func() { _ = oh.Close() })
		}
		return h, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*fileserve.Handler), nil
}

func (s *Server) activityOf(k route.Key) *activity {
	if v, ok := s.activity.Load(k); ok {
		return v.(*activity)
	}
	v, _ := s.activity.LoadOrStore(k, &activity{})
	return v.(*activity)
}

func (s *Server) serveIsolated(w http.ResponseWriter, r *http.Request, cfg *config.Config, rt *route.Route, access, prefix string) {
	act := s.activityOf(rt.Key)
	act.inflight.Add(1)
	act.last.Store(time.Now().UnixNano())
	defer func() {
		act.last.Store(time.Now().UnixNano())
		act.inflight.Add(-1)
	}()

	pod, addr, err := s.readyPod(r.Context(), cfg, rt)
	if err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusGatewayTimeout
		}
		if r.Context().Err() == nil {
			s.Log.Info("Backend not available", "fileserver", rt.String(), "error", err.Error())
		}
		w.Header().Set("Retry-After", "5")
		http.Error(w, "file server is starting, retry shortly", status)
		return
	}
	t := &target{
		addr:   addr,
		token:  backend.Token(s.Backends.Seed, pod.Namespace, pod.Name, pod.Annotations[backend.AnnotationNonce]),
		access: access,
		prefix: prefix,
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
		_, err, _ := s.wake.Do("pod/"+rt.String(), func() (any, error) {
			// Re-check under singleflight with the latest route.
			cur := s.Index.Get(rt.Key)
			if cur == nil || !cur.Serving() {
				return nil, errors.New("file server no longer served")
			}
			return s.Backends.Ensure(context.WithoutCancel(ctx), cfg, cur)
		})
		if err != nil && !backend.IsReplacing(err) && !apierrors.IsAlreadyExists(err) {
			result = "error"
			return nil, "", err
		}
		select {
		case <-ctx.Done():
			result = "timeout"
			return nil, "", ctx.Err()
		case <-tick.C:
		}
	}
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
	srv := &http.Server{
		Addr:              addr,
		Handler:           s,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       5 * time.Minute,
		MaxHeaderBytes:    64 << 10,
	}
	go s.flushLoop(ctx)
	go s.metricsLoop(ctx)
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return srv.Shutdown(sctx)
}

func (s *Server) metricsLoop(ctx context.Context) {
	if s.Metrics == nil {
		return
	}
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		counts := s.Index.Counts()
		for _, m := range []v1.ExecutionMode{v1.ExecutionModeShared, v1.ExecutionModeIsolatedPod} {
			s.Metrics.Routes.WithLabelValues(string(m)).Set(float64(counts[string(m)]))
		}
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
	t := time.NewTicker(s.FlushInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		s.activity.Range(func(k, v any) bool {
			key, act := k.(route.Key), v.(*activity)
			last := act.last.Load()
			if act.inflight.Load() == 0 && last <= act.flushed.Load() {
				return true
			}
			now := time.Now()
			if err := s.touchPod(ctx, key, now); err != nil {
				s.Log.V(1).Info("Cannot record backend activity", "fileserver", key.String(), "error", err.Error())
				return true
			}
			act.flushed.Store(now.UnixNano())
			return true
		})
	}
}

func (s *Server) touchPod(ctx context.Context, key route.Key, now time.Time) error {
	pk := backend.PodKey(key)
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, v1.AnnotationLastActive, now.UTC().Format(time.RFC3339))
	pod := &corev1.Pod{}
	pod.Name, pod.Namespace = pk.Name, pk.Namespace
	err := s.Client.Patch(ctx, pod, client.RawPatch(types.MergePatchType, []byte(patch)))
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// TargetURL is exported for tests: the URL a request for rt is proxied to.
func TargetURL(addr string) *url.URL { return &url.URL{Scheme: "http", Host: addr} }
