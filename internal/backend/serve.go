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

package backend

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/fileserve"
	"github.com/scclabs/fileserver/internal/route"
)

// FileserveOptions converts route mounts with local directories to engine options.
func FileserveOptions(mounts []route.Mount, atRoot bool, caps route.Capabilities, cors config.CORS) fileserve.Options {
	opts := fileserve.Options{
		Caps: fileserve.Capabilities{
			AllowUpload: caps.AllowUpload, AllowDelete: caps.AllowDelete, AllowSearch: caps.AllowSearch,
			AllowArchive: caps.AllowArchive, AllowSymlink: caps.AllowSymlink, EnableCORS: caps.EnableCORS,
			Hidden: caps.Hidden,
		},
		CORS: fileserve.CORSConfig{
			AllowedOrigins:   cors.AllowedOrigins,
			AllowCredentials: cors.AllowCredentials,
			MaxAge:           cors.MaxAge,
		},
	}
	for _, m := range mounts {
		name := m.Name
		if atRoot && len(mounts) == 1 {
			name = ""
		}
		fm := fileserve.Mount{Name: name, Dir: m.Dir, SubPath: m.SubPath, ReadOnly: m.ReadOnly}
		opts.Mounts = append(opts.Mounts, fm)
	}
	return opts
}

// ValidPrefix reports whether p is an acceptable X-Forwarded-Prefix: empty or
// a clean absolute path without trailing slash.
func ValidPrefix(p string) bool {
	if p == "" {
		return true
	}
	if !strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") || strings.Contains(p, "//") {
		return false
	}
	for seg := range strings.SplitSeq(p[1:], "/") {
		if seg == "." || seg == ".." {
			return false
		}
	}
	for i := range len(p) {
		if b := p[i]; b <= 0x20 || b == 0x7f || b == '\\' || b == '?' || b == '#' || b == '%' {
			return false
		}
	}
	return true
}

// Inflight is the answer to a ControlInflight request.
type Inflight struct {
	Inflight *int64 `json:"inflight"`
}

// Handler authenticates proxied requests with the Pod token and serves them.
// A request with HeaderControl set to ControlInflight is answered with the
// number of requests being served, whichever router replica proxied them.
func Handler(token string, files http.Handler) http.Handler {
	want := []byte(token)
	var inflight atomic.Int64
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := []byte(r.Header.Get(HeaderToken))
		if len(want) == 0 || subtle.ConstantTimeCompare(got, want) != 1 {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		if r.Header.Get(HeaderControl) == ControlInflight {
			n := inflight.Load()
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			_ = json.NewEncoder(w).Encode(Inflight{Inflight: &n})
			return
		}
		inflight.Add(1)
		defer inflight.Add(-1)
		prefix := r.Header.Get(HeaderPrefix)
		if !ValidPrefix(prefix) {
			http.Error(w, "bad prefix", http.StatusBadRequest)
			return
		}
		access := fileserve.AccessReadOnly
		if r.Header.Get(HeaderAccess) == "rw" {
			access = fileserve.AccessReadWrite
		}
		r.Header.Del(HeaderToken)
		ctx := fileserve.WithBasePath(fileserve.WithAccess(r.Context(), access), prefix)
		files.ServeHTTP(w, r.WithContext(ctx))
	})
}

// Serve runs the backend server of an isolated Pod until ctx ends.
func Serve(ctx context.Context) error {
	var spec Spec
	if err := json.Unmarshal([]byte(os.Getenv(EnvSpec)), &spec); err != nil {
		return fmt.Errorf("parse %s: %w", EnvSpec, err)
	}
	token := os.Getenv(EnvToken)
	if len(token) < 32 {
		return errors.New(EnvToken + " is not set")
	}
	var files http.Handler
	if len(spec.Mounts) == 0 {
		files = http.NotFoundHandler()
	} else {
		h, err := fileserve.New(FileserveOptions(spec.Mounts, spec.MountAtRoot, spec.Caps, spec.CORS))
		if err != nil {
			return err
		}
		defer func() { _ = h.Close() }()
		files = h
	}
	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", Port),
		Handler:           Handler(token, files),
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       5 * time.Minute,
		MaxHeaderBytes:    64 << 10,
	}
	health := &http.Server{
		Addr: fmt.Sprintf(":%d", HealthPort),
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("ok"))
		}),
		ReadHeaderTimeout: 5 * time.Second,
	}
	errc := make(chan error, 2)
	go func() { errc <- srv.ListenAndServe() }()
	go func() { errc <- health.ListenAndServe() }()
	select {
	case <-ctx.Done():
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	}
	sctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	_ = health.Shutdown(sctx)
	return srv.Shutdown(sctx)
}
