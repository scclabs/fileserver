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
	"sync"
	"sync/atomic"

	"github.com/scclabs/fileserver/internal/route"
)

const shardCount = 256

var seed = maphash.MakeSeed()

// Table is the lock-free read side of the route index: 256 shards, each an
// immutable map replaced copy-on-write, so lookups never block and an update
// copies only one shard.
type Table struct {
	shards [shardCount]atomic.Pointer[map[string]*route.Route]
}

func shardOf(key string) int { return int(maphash.String(seed, key) % shardCount) }

// HostKey and PathKey build lookup keys.
func HostKey(host string) string { return "h:" + host }

// PathKey is the lookup key of ns/name in Path mode.
func PathKey(ns, name string) string { return "p:" + ns + "/" + name }

// Lookup returns the route of key or nil.
func (t *Table) Lookup(key string) *route.Route {
	m := t.shards[shardOf(key)].Load()
	if m == nil {
		return nil
	}
	return (*m)[key]
}

// set applies updates (nil deletes) shard by shard.
func (t *Table) set(updates map[string]*route.Route) {
	byShard := map[int][]string{}
	for k := range updates {
		s := shardOf(k)
		byShard[s] = append(byShard[s], k)
	}
	for s, keys := range byShard {
		old := t.shards[s].Load()
		next := map[string]*route.Route{}
		if old != nil {
			next = maps.Clone(*old)
		}
		for _, k := range keys {
			if r := updates[k]; r != nil {
				next[k] = r
			} else {
				delete(next, k)
			}
		}
		t.shards[s].Store(&next)
	}
}

// Index is the write side: it owns the compiled routes per namespace and
// resolves which route wins a lookup key (earliest created).
type Index struct {
	Table

	mu     sync.Mutex
	byNS   map[string]map[route.Key]*route.Route
	claims map[string]map[route.Key]*route.Route
	// OnRemove is called (outside the lock) for routes that disappeared or changed.
	OnRemove func(old *route.Route, removed bool)
}

// NewIndex returns an empty index.
func NewIndex() *Index {
	return &Index{byNS: map[string]map[route.Key]*route.Route{}, claims: map[string]map[route.Key]*route.Route{}}
}

func lookupKey(r *route.Route) string {
	if r.Host == "" {
		return ""
	}
	if r.PathPrefix != "" {
		return PathKey(r.Namespace, r.Name)
	}
	return HostKey(r.Host)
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

// Counts returns the number of routes per execution mode.
func (ix *Index) Counts() map[string]int {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	out := map[string]int{}
	for _, rs := range ix.byNS {
		for _, r := range rs {
			out[string(r.Mode)]++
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
	touched := map[string]bool{}
	for k, o := range old {
		n, ok := next[k]
		if ok && n.Digest == o.Digest {
			next[k] = o // keep the identical old pointer
			continue
		}
		if lk := lookupKey(o); lk != "" {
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
		if lk := lookupKey(n); lk != "" {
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
	updates := make(map[string]*route.Route, len(touched))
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
