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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/route"
)

// TestCustomHostnameCannotTakeOverGeneratedHost: with
// gateway.allowCustomHostname, a FileServer in another namespace that was
// created earlier must not be able to claim the generated host of a
// different FileServer by setting spec.hostname to it.
func TestCustomHostnameCannotTakeOverGeneratedHost(t *testing.T) {
	h := newHarness(t, subdomainCfg)
	cfg := *h.cfg
	cfg.Gateway.AllowCustomHostname = true

	victim := &v1.FileServer{ObjectMeta: metav1.ObjectMeta{
		Namespace: "victim", Name: "files", CreationTimestamp: metav1.NewTime(time.Unix(2000, 0)),
	}}
	vr, err := route.Compile(context.Background(), &cfg, h.c, victim)
	if err != nil {
		t.Fatal(err)
	}
	attacker := &v1.FileServer{
		ObjectMeta: metav1.ObjectMeta{Namespace: "attacker", Name: "x", CreationTimestamp: metav1.NewTime(time.Unix(1000, 0))},
		Spec:       v1.FileServerSpec{Hostname: vr.Host},
	}
	ar, err := route.Compile(context.Background(), &cfg, h.c, attacker)
	if err != nil {
		t.Fatal(err)
	}
	ix := NewIndex()
	ix.Replace("victim", []*route.Route{vr})
	ix.Replace("attacker", []*route.Route{ar})
	if got := ix.Lookup(HostKey(vr.Host)); got == nil || got.Key != vr.Key {
		t.Errorf("generated host %s served by %v, want %v", vr.Host, got.Key, vr.Key)
	}
	if ar.Serving() || ar.Host == vr.Host {
		t.Errorf("attacker route must fail without claiming the host: %+v", ar)
	}
	// The bare domain (the Path-mode host) is reserved too.
	attacker.Spec.Hostname = cfg.Gateway.Domain
	if ar, _ = route.Compile(context.Background(), &cfg, h.c, attacker); ar.Serving() {
		t.Error("custom hostname equal to gateway.domain accepted")
	}

	// A prior spec failure (e.g. disallowed allowSymlink or unconfigured External auth)
	// must NOT bypass hostname validation or let a failed route claim the victim's host.
	tr := true
	for _, tc := range []struct {
		name string
		spec v1.FileServerSpec
	}{
		{"invalid capabilities", v1.FileServerSpec{Hostname: vr.Host, Capabilities: &v1.FileServerCapabilities{AllowSymlink: &tr}}},
		{"external auth unconfigured", v1.FileServerSpec{Hostname: vr.Host, AuthMode: v1.AuthModeExternal}},
		{"invalid pod spec", v1.FileServerSpec{Hostname: vr.Host, Pod: &v1.FileServerPodSpec{PriorityClassName: "system-node-critical"}}},
		{"trailing dot on generated host", v1.FileServerSpec{Hostname: vr.Host + ".", AuthMode: v1.AuthModeExternal}},
		{"bare domain with prior failure", v1.FileServerSpec{Hostname: cfg.Gateway.Domain, AuthMode: v1.AuthModeExternal}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			att := &v1.FileServer{
				ObjectMeta: metav1.ObjectMeta{Namespace: "attacker", Name: "x", CreationTimestamp: metav1.NewTime(time.Unix(1000, 0))},
				Spec:       tc.spec,
			}
			ar, err := route.Compile(context.Background(), &cfg, h.c, att)
			if err != nil {
				t.Fatal(err)
			}
			if ar.Host == vr.Host || ar.Host == cfg.Gateway.Domain {
				t.Fatalf("failed attacker route still claimed forbidden host %q: %+v", ar.Host, ar)
			}
			ix2 := NewIndex()
			ix2.Replace("victim", []*route.Route{vr})
			ix2.Replace("attacker", []*route.Route{ar})
			if got := ix2.Lookup(HostKey(vr.Host)); got == nil || got.Key != vr.Key {
				t.Errorf("victim host hijacked by failed attacker route: got %+v", got)
			}
		})
	}
}
