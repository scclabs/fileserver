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
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/scclabs/fileserver/internal/route"
)

// FuzzRouteResolution feeds arbitrary Host headers and paths to the route
// matcher and the full request path in both routing modes.
func FuzzRouteResolution(f *testing.F) {
	seeds := []struct{ host, path string }{
		{sharedHost, "/data/hello.txt"},
		{"DOCS.files.example.com.:443", "/"},
		{testDomain, "/files/team/docs"},
		{testDomain, "/files/team/docs/data/hello.txt"},
		{testDomain, "/files//docs/"},
		{testDomain, "/files/team/docs/../../x"},
		{testDomain + ":8443", "/files/team/docs%2f/x"},
		{"[::1]:80", "/"},
		{"", ""},
		{"a\x00b", "/\x00"},
	}
	for _, s := range seeds {
		f.Add(s.host, s.path, false)
		f.Add(s.host, s.path, true)
	}
	hs := newHarness(f, subdomainCfg)
	hp := newHarness(f, pathCfg)

	sub := hs.sharedRoute("docs")
	hs.s.Index.Replace(teamNS, []*route.Route{sub})
	pr := hp.sharedRoute("docs")
	pr.Host, pr.PathPrefix = testDomain, "/files/"+teamNS+"/docs"
	pr2 := hp.sharedRoute("other")
	pr2.Host, pr2.PathPrefix = testDomain, "/files/"+teamNS+"/other"
	custom := hp.sharedRoute("custom")
	custom.Host = "custom.example.org"
	hp.s.Index.Replace(teamNS, []*route.Route{pr, pr2, custom})

	f.Fuzz(func(t *testing.T, host, p string, pathMode bool) {
		h := hs
		if pathMode {
			h = hp
		}
		r := &http.Request{
			Method:     http.MethodGet,
			Host:       host,
			URL:        &url.URL{Path: p},
			Header:     http.Header{},
			RemoteAddr: "192.0.2.1:1234",
			Proto:      "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		}
		r = r.WithContext(context.Background())
		rt, prefix := h.s.match(h.cfg, r)
		if rt != nil {
			if !strings.HasPrefix(p, prefix) {
				t.Fatalf("match(%q, %q) prefix %q is not a prefix of the path", host, p, prefix)
			}
			if prefix != "" {
				if prefix != rt.PathPrefix {
					t.Fatalf("prefix %q differs from the route's %q", prefix, rt.PathPrefix)
				}
				if len(p) > len(prefix) && p[len(prefix)] != '/' {
					t.Fatalf("match(%q, %q) prefix %q ends mid-segment", host, p, prefix)
				}
			} else if rt.Host != normalizeHost(host) {
				t.Fatalf("host match %q for Host %q", rt.Host, host)
			}
		}
		// The full handler must never panic; authenticated so that
		// matched requests reach the file engine.
		r.SetBasicAuth(rwUser, rwPass)
		w := httptest.NewRecorder()
		h.s.ServeHTTP(w, r)
		if rt == nil && w.Code != http.StatusNotFound {
			t.Fatalf("unmatched request answered %d", w.Code)
		}
	})
}

// FuzzCredentialsExtract checks Basic credential parsing: a Secret that
// parses always authenticates its own users, and an Authorization header
// grants access only for the exact user and password.
func FuzzCredentialsExtract(f *testing.F) {
	f.Add("alice", "secret", "bob", "ro", "Basic "+base64.StdEncoding.EncodeToString([]byte("alice:secret")))
	f.Add("", "pw", "", "", "Basic "+base64.StdEncoding.EncodeToString([]byte("fileserver:pw")))
	f.Add("a:b", "p", "", "", "Basic YTpiOnA=")
	f.Add("x", "p\x00", "x", "q", "basic eDpw")
	f.Add("u", "p", "fileserver-ro", "q", "Bearer token")
	f.Add("u", "p", "", "", "Basic !!!")
	f.Fuzz(func(t *testing.T, user, pass, roUser, roPass, authz string) {
		data := map[string]string{"password": pass}
		if user != "" {
			data["username"] = user
		}
		if roPass != "" {
			data["readOnlyPassword"] = roPass
		}
		if roUser != "" {
			data["readOnlyUsername"] = roUser
		}
		sec := basicSecret(data)
		c, err := ParseCredentials(sec)

		opaque := sec.DeepCopy()
		opaque.Type = corev1.SecretTypeOpaque
		if _, err := ParseCredentials(opaque); err == nil {
			t.Fatal("opaque secret accepted")
		}
		if err != nil {
			return
		}
		if strings.ContainsAny(c.User, ": ") || (c.HasRO && strings.ContainsAny(c.ROUser, ": ")) {
			t.Fatalf("unsafe username accepted: %q %q", c.User, c.ROUser)
		}
		if got := c.Check(c.User, pass); got != accessRW {
			t.Fatalf("owner rejected: %q", got)
		}
		if c.HasRO {
			if c.ROUser == c.User {
				t.Fatal("same username for both users")
			}
			if got := c.Check(c.ROUser, roPass); got != accessRO {
				t.Fatalf("read-only user got %q", got)
			}
		}

		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", authz)
		u, p, ok := r.BasicAuth()
		got := ""
		if ok {
			got = c.Check(u, p)
		}
		switch got {
		case accessRW:
			if u != c.User || p != pass {
				t.Fatalf("rw granted to %q:%q", u, p)
			}
		case accessRO:
			if !c.HasRO || u != c.ROUser || p != roPass {
				t.Fatalf("ro granted to %q:%q", u, p)
			}
		case "":
			if ok && u == c.User && p == pass {
				t.Fatalf("exact owner credentials rejected")
			}
		default:
			t.Fatalf("unexpected access %q", got)
		}
	})
}
