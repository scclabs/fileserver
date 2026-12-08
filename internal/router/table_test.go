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
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/route"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func mkRoute(ns, name, host string, created time.Duration, digest string) *route.Route {
	return &route.Route{
		Key:     route.Key{Namespace: ns, Name: name},
		Host:    host,
		Created: t0.Add(created),
		Digest:  digest,
		Mode:    v1.ExecutionModeShared,
	}
}

type removal struct {
	key     route.Key
	digest  string
	removed bool
}

func recordRemovals(ix *Index) *[]removal {
	var mu sync.Mutex
	out := &[]removal{}
	ix.OnRemove = func(old *route.Route, removed bool) {
		mu.Lock()
		defer mu.Unlock()
		*out = append(*out, removal{old.Key, old.Digest, removed})
	}
	return out
}

func TestIndexReplaceAndLookup(t *testing.T) {
	ix := NewIndex()
	rem := recordRemovals(ix)
	a := mkRoute("ns1", "a", "a.example.com", 0, "d1")
	b := mkRoute("ns1", "b", "b.example.com", 0, "d1")
	unpub := mkRoute("ns1", "u", "", 0, "d1")
	p := mkRoute("ns1", "p", "files.example.com", 0, "d1")
	p.PathPrefix = "/ns1/p"
	ix.Replace("ns1", []*route.Route{a, b, unpub, p})

	if got := ix.Lookup(HostKey("a.example.com")); got != a {
		t.Errorf("lookup a = %v", got)
	}
	if got := ix.Lookup(HostKey("b.example.com")); got != b {
		t.Errorf("lookup b = %v", got)
	}
	if got := ix.Lookup(PathKey("ns1", "p")); got != p {
		t.Errorf("lookup path = %v", got)
	}
	if got := ix.Lookup(HostKey("files.example.com")); got != nil {
		t.Errorf("path route must not claim the host key: %v", got)
	}
	if got := ix.Lookup(HostKey("")); got != nil {
		t.Errorf("unpublished route is routable: %v", got)
	}
	if ix.Get(unpub.Key) != unpub {
		t.Error("Get must return unpublished routes")
	}
	if c := ix.Counts(); c[string(v1.ExecutionModeShared)] != 4 {
		t.Errorf("counts = %v", c)
	}
	if !slices.Equal(ix.Namespaces(), []string{"ns1"}) {
		t.Errorf("namespaces = %v", ix.Namespaces())
	}
	if len(*rem) != 0 {
		t.Errorf("unexpected removals %v", *rem)
	}

	// Same digest keeps the old pointer and fires no callback.
	a2 := mkRoute("ns1", "a", "a.example.com", 0, "d1")
	// b changes, unpub disappears, p disappears.
	b2 := mkRoute("ns1", "b", "b2.example.com", 0, "d2")
	ix.Replace("ns1", []*route.Route{a2, b2})
	if ix.Get(a.Key) != a || ix.Lookup(HostKey("a.example.com")) != a {
		t.Error("identical route pointer must be kept")
	}
	if ix.Lookup(HostKey("b.example.com")) != nil {
		t.Error("stale host key of a changed route still routes")
	}
	if ix.Lookup(HostKey("b2.example.com")) != b2 {
		t.Error("new host key of a changed route does not route")
	}
	if ix.Lookup(PathKey("ns1", "p")) != nil {
		t.Error("removed path route still routes")
	}
	slices.SortFunc(*rem, func(x, y removal) int {
		if x.key.Name < y.key.Name {
			return -1
		}
		return 1
	})
	want := []removal{
		{route.Key{Namespace: "ns1", Name: "b"}, "d1", false},
		{route.Key{Namespace: "ns1", Name: "p"}, "d1", true},
		{route.Key{Namespace: "ns1", Name: "u"}, "d1", true},
	}
	if !slices.Equal(*rem, want) {
		t.Errorf("removals = %v, want %v", *rem, want)
	}

	// An empty replacement drops the namespace and every key.
	*rem = nil
	ix.Replace("ns1", nil)
	if ix.Lookup(HostKey("a.example.com")) != nil || ix.Lookup(HostKey("b2.example.com")) != nil || ix.Get(a.Key) != nil {
		t.Error("routes survive an empty replacement")
	}
	if len(ix.Namespaces()) != 0 {
		t.Errorf("namespaces = %v", ix.Namespaces())
	}
	if len(*rem) != 2 {
		t.Errorf("removals = %v", *rem)
	}
	for _, r := range *rem {
		if !r.removed {
			t.Errorf("removal %v must be marked removed", r)
		}
	}
	if len(ix.claims) != 0 {
		t.Errorf("claims leak: %v", ix.claims)
	}
}

func TestIndexHostnameConflict(t *testing.T) {
	const host = "shared.example.com"
	ix := NewIndex()
	late := mkRoute("ns-a", "late", host, time.Hour, "1")
	early := mkRoute("ns-z", "early", host, 0, "1")
	ix.Replace("ns-a", []*route.Route{late})
	if ix.Lookup(HostKey(host)) != late {
		t.Fatal("single claimant must win")
	}
	ix.Replace("ns-z", []*route.Route{early})
	if ix.Lookup(HostKey(host)) != early {
		t.Error("earliest created must win across namespaces")
	}
	// Re-replacing the loser's namespace must not steal the key.
	ix.Replace("ns-a", []*route.Route{mkRoute("ns-a", "late", host, time.Hour, "2")})
	if ix.Lookup(HostKey(host)) != early {
		t.Error("loser update stole the hostname")
	}
	// Removing the winner hands the key to the next claimant.
	ix.Replace("ns-z", nil)
	if got := ix.Lookup(HostKey(host)); got == nil || got.Name != "late" || got.Digest != "2" {
		t.Errorf("after winner removal lookup = %v", got)
	}
	ix.Replace("ns-a", nil)
	if ix.Lookup(HostKey(host)) != nil {
		t.Error("key survives removal of all claimants")
	}

	// Ties break by namespace, then name.
	ix.Replace("b", []*route.Route{mkRoute("b", "a", host, 0, "1")})
	ix.Replace("a", []*route.Route{mkRoute("a", "z", host, 0, "1"), mkRoute("a", "y", host, 0, "1")})
	if got := ix.Lookup(HostKey(host)); got == nil || got.Key != (route.Key{Namespace: "a", Name: "y"}) {
		t.Errorf("tie winner = %v", got)
	}
	// Moving the winner to another host releases the old one.
	ix.Replace("a", []*route.Route{mkRoute("a", "z", host, 0, "1"), mkRoute("a", "y", "other.example.com", 0, "2")})
	if got := ix.Lookup(HostKey(host)); got == nil || got.Key != (route.Key{Namespace: "a", Name: "z"}) {
		t.Errorf("after move winner = %v", got)
	}
	if got := ix.Lookup(HostKey("other.example.com")); got == nil || got.Name != "y" {
		t.Errorf("moved route = %v", got)
	}
}

func TestWinnerDeterministic(t *testing.T) {
	// winner must not depend on map iteration order.
	for range 50 {
		cands := map[route.Key]*route.Route{}
		for i := range 10 {
			r := mkRoute(fmt.Sprintf("ns%d", i%3), fmt.Sprintf("n%d", i), "h", 0, "")
			cands[r.Key] = r
		}
		if w := winner(cands); w.Key != (route.Key{Namespace: "ns0", Name: "n0"}) {
			t.Fatalf("winner = %v", w.Key)
		}
	}
	if winner(nil) != nil {
		t.Error("winner(nil)")
	}
}

func TestIndexConcurrentLookup(t *testing.T) {
	ix := NewIndex()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if r := ix.Lookup(HostKey("h0.example.com")); r != nil && r.Host != "h0.example.com" {
					t.Error("torn read")
					return
				}
			}
		})
	}
	for i := range 200 {
		ix.Replace("ns", []*route.Route{mkRoute("ns", "a", fmt.Sprintf("h%d.example.com", i%3), 0, fmt.Sprint(i))})
	}
	close(stop)
	wg.Wait()
}

func buildTable(n int) (*Index, []string) {
	ix := NewIndex()
	keys := make([]string, n)
	byNS := map[string][]*route.Route{}
	for i := range n {
		ns := fmt.Sprintf("ns-%d", i%1000)
		host := fmt.Sprintf("files-%d.example.com", i)
		byNS[ns] = append(byNS[ns], mkRoute(ns, fmt.Sprintf("fs-%d", i), host, 0, "d"))
		keys[i] = HostKey(host)
	}
	for ns, rs := range byNS {
		ix.Replace(ns, rs)
	}
	return ix, keys
}

func TestTableLookupZeroAllocs(t *testing.T) {
	ix, keys := buildTable(1000)
	miss := HostKey("missing.example.com")
	i := 0
	allocs := testing.AllocsPerRun(1000, func() {
		if ix.Lookup(keys[i%len(keys)]) == nil {
			t.Fatal("miss")
		}
		_ = ix.Lookup(miss)
		i++
	})
	if allocs != 0 {
		t.Errorf("Table.Lookup allocs = %v, want 0", allocs)
	}
	var empty Table
	if empty.Lookup("x") != nil {
		t.Error("empty table lookup")
	}
}

func BenchmarkRouteLookup(b *testing.B) {
	ix, keys := buildTable(100_000)
	if a := testing.AllocsPerRun(100, func() { _ = ix.Lookup(keys[0]) }); a != 0 {
		b.Fatalf("Table.Lookup allocs = %v, want 0", a)
	}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		if ix.Lookup(keys[i%len(keys)]) == nil {
			b.Fatal("miss")
		}
		i++
	}
}

func BenchmarkLookup(b *testing.B) {
	ix, _ := buildTable(100_000)
	hosts := make([]string, 100_000)
	for i := range hosts {
		hosts[i] = fmt.Sprintf("files-%d.example.com", i)
	}
	if a := testing.AllocsPerRun(100, func() { _ = ix.LookupHost(hosts[0]) }); a != 0 {
		b.Fatalf("Table.LookupHost allocs = %v, want 0", a)
	}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		if ix.LookupHost(hosts[i%len(hosts)]) == nil {
			b.Fatal("miss")
		}
		i++
	}
}
