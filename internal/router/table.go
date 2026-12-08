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

// Package router is the single data-plane entry point: the platform routes
// every file server host (or path) to it, it authenticates requests, serves
// shared-pool volumes in-process and proxies the rest to on-demand isolated
// backend Pods.
package router

import (
	"cmp"
	"hash/maphash"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/route"
)

const shardCount = 256

var seed = maphash.MakeSeed()

// Table is the lock-free read side of the route index: 256 shards, each an
// immutable map replaced copy-on-write, so lookups never block and an update
// copies only one shard.
type Table struct {
	hostShards [shardCount]atomic.Pointer[map[string]*route.Route]
	pathShards [shardCount]atomic.Pointer[map[route.Key]*route.Route]
}

func shardOf(key string) int { return int(maphash.String(seed, key) % shardCount) }

func shardOfKey(k route.Key) int {
	var h maphash.Hash
	h.SetSeed(seed)
	_, _ = h.WriteString(k.Namespace)
	_ = h.WriteByte(0)
	_, _ = h.WriteString(k.Name)
	return int(h.Sum64() % shardCount)
}

// HostKey and PathKey build lookup keys.
func HostKey(host string) string { return "h:" + host }

// PathKey is the lookup key of ns/name in Path mode.
func PathKey(ns, name string) string { return "p:" + ns + "/" + name }

// LookupHost returns the route of host or nil with zero allocations.
func (t *Table) LookupHost(host string) *route.Route {
	m := t.hostShards[shardOf(host)].Load()
	if m == nil {
		return nil
	}
	return (*m)[host]
}

// LookupPath returns the route of ns/name in Path mode or nil with zero allocations.
func (t *Table) LookupPath(ns, name string) *route.Route {
	k := route.Key{Namespace: ns, Name: name}
	m := t.pathShards[shardOfKey(k)].Load()
	if m == nil {
		return nil
	}
	return (*m)[k]
}

// Lookup returns the route of key (produced by HostKey or PathKey) or nil.
func (t *Table) Lookup(key string) *route.Route {
	if host, ok := strings.CutPrefix(key, "h:"); ok {
		return t.LookupHost(host)
	}
	if rest, ok := strings.CutPrefix(key, "p:"); ok {
		if ns, name, ok := strings.Cut(rest, "/"); ok {
			return t.LookupPath(ns, name)
		}
	}
	return nil
}

type claimKey struct {
	isPath bool
	host   string
	path   route.Key
}

func (ck claimKey) valid() bool {
	return ck.isPath || ck.host != ""
}

// set applies updates (nil deletes) shard by shard.
func (t *Table) set(updates map[claimKey]*route.Route) {
	hostByShard := map[int][]string{}
	pathByShard := map[int][]route.Key{}
	for ck := range updates {
		if ck.isPath {
			s := shardOfKey(ck.path)
			pathByShard[s] = append(pathByShard[s], ck.path)
		} else {
			s := shardOf(ck.host)
			hostByShard[s] = append(hostByShard[s], ck.host)
		}
	}
	for s, hosts := range hostByShard {
		old := t.hostShards[s].Load()
		next := map[string]*route.Route{}
		if old != nil {
			next = maps.Clone(*old)
		}
		for _, host := range hosts {
			if r := updates[claimKey{host: host}]; r != nil {
				next[host] = r
			} else {
				delete(next, host)
			}
		}
		t.hostShards[s].Store(&next)
	}
	for s, keys := range pathByShard {
		old := t.pathShards[s].Load()
		next := map[route.Key]*route.Route{}
		if old != nil {
			next = maps.Clone(*old)
		}
		for _, pk := range keys {
			if r := updates[claimKey{isPath: true, path: pk}]; r != nil {
				next[pk] = r
			} else {
				delete(next, pk)
			}
		}
		t.pathShards[s].Store(&next)
	}
}

// Index is the write side: it owns the compiled routes per namespace and
// resolves which route wins a lookup key (earliest created).
type Index struct {
	Table

	mu     sync.Mutex
	byNS   map[string]map[route.Key]*route.Route
	claims map[claimKey]map[route.Key]*route.Route
	counts map[v1.ExecutionMode]int
	// OnRemove is called (outside the lock) for routes that disappeared or changed.
	OnRemove func(old *route.Route, removed bool)
}

// NewIndex returns an empty index.
func NewIndex() *Index {
	return &Index{
		byNS:   map[string]map[route.Key]*route.Route{},
		claims: map[claimKey]map[route.Key]*route.Route{},
		counts: map[v1.ExecutionMode]int{},
	}
}

func lookupKey(r *route.Route) claimKey {
	if r.Host == "" {
		return claimKey{}
	}
	if r.PathPrefix != "" {
		return claimKey{isPath: true, path: r.Key}
	}
	return claimKey{host: r.Host}
}

// Get returns the compiled route of key (whether or not it won its lookup key).
func (ix *Index) Get(k route.Key) *route.Route {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return ix.byNS[k.Namespace][k]
}

// Namespaces returns the namespaces holding routes.
func (ix *Index) Namespaces() []string {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return slices.Collect(maps.Keys(ix.byNS))
}

// Counts returns the number of routes per execution mode in O(1).
func (ix *Index) Counts() map[string]int {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	out := make(map[string]int, len(ix.counts))
	for m, n := range ix.counts {
		if n > 0 {
			out[string(m)] = n
		}
	}
	return out
}

// Replace sets the routes of namespace ns.
func (ix *Index) Replace(ns string, routes []*route.Route) {
	var changed []*route.Route
	var removed []*route.Route
	ix.mu.Lock()
	old := ix.byNS[ns]
	next := make(map[route.Key]*route.Route, len(routes))
	for _, r := range routes {
		next[r.Key] = r
	}
	touched := map[claimKey]bool{}
	for k, o := range old {
		n, ok := next[k]
		if ok && n.Digest == o.Digest {
			next[k] = o // keep the identical old pointer
			continue
		}
		ix.counts[o.Mode]--
		if lk := lookupKey(o); lk.valid() {
			delete(ix.claims[lk], k)
			if len(ix.claims[lk]) == 0 {
				delete(ix.claims, lk)
			}
			touched[lk] = true
		}
		if ok {
			changed = append(changed, o)
		} else {
			removed = append(removed, o)
		}
	}
	for k, n := range next {
		if o, ok := old[k]; ok && o == n {
			continue
		}
		ix.counts[n.Mode]++
		if lk := lookupKey(n); lk.valid() {
			if ix.claims[lk] == nil {
				ix.claims[lk] = map[route.Key]*route.Route{}
			}
			ix.claims[lk][k] = n
			touched[lk] = true
		}
	}
	if len(next) == 0 {
		delete(ix.byNS, ns)
	} else {
		ix.byNS[ns] = next
	}
	updates := make(map[claimKey]*route.Route, len(touched))
	for lk := range touched {
		updates[lk] = winner(ix.claims[lk])
	}
	ix.set(updates)
	ix.mu.Unlock()
	if ix.OnRemove != nil {
		for _, r := range changed {
			ix.OnRemove(r, false)
		}
		for _, r := range removed {
			ix.OnRemove(r, true)
		}
	}
}

// winner picks the earliest created route claiming a lookup key.
func winner(cands map[route.Key]*route.Route) *route.Route {
	var best *route.Route
	for _, r := range cands {
		if best == nil {
			best = r
			continue
		}
		if c := r.Created.Compare(best.Created); c < 0 ||
			(c == 0 && cmp.Or(cmp.Compare(r.Namespace, best.Namespace), cmp.Compare(r.Name, best.Name)) < 0) {
			best = r
		}
	}
	return best
}
