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

// Package activator implements the scale-from-zero reverse proxy and in-flight
// request tracker for FileServer instances.
package activator

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/types"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const defaultTrackerHeartbeatInterval = 15 * time.Second

// TouchFunc refreshes the activity heartbeat of a FileServer during long transfers.
type TouchFunc func(ctx context.Context, key types.NamespacedName) error

// InFlightTracker counts active requests per FileServer so the controller does not
// scale a server down while a large upload or download is still in progress.
type InFlightTracker struct {
	gauge    prometheus.Gauge
	touch    TouchFunc
	interval time.Duration

	mu     sync.RWMutex
	counts map[types.NamespacedName]int
}

// NewInFlightTracker creates a tracker updating gauge (optional) and calling touch
// on interval for every FileServer with active requests.
func NewInFlightTracker(gauge prometheus.Gauge, touch TouchFunc, interval time.Duration) *InFlightTracker {
	if interval <= 0 {
		interval = defaultTrackerHeartbeatInterval
	}
	return &InFlightTracker{
		gauge:    gauge,
		touch:    touch,
		interval: interval,
		counts:   make(map[types.NamespacedName]int),
	}
}

// Acquire increments the in-flight request count for key and returns a release
// callback that must be invoked once the request completes.
func (t *InFlightTracker) Acquire(key types.NamespacedName) func() {
	if t == nil {
		return func() {}
	}
	t.mu.Lock()
	t.counts[key]++
	t.mu.Unlock()
	if t.gauge != nil {
		t.gauge.Inc()
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			t.mu.Lock()
			if c := t.counts[key]; c <= 1 {
				delete(t.counts, key)
			} else {
				t.counts[key] = c - 1
			}
			t.mu.Unlock()
			if t.gauge != nil {
				t.gauge.Dec()
			}
		})
	}
}

// IsActive reports whether namespace/name currently has one or more in-flight requests.
func (t *InFlightTracker) IsActive(namespace, name string) bool {
	if t == nil {
		return false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.counts[types.NamespacedName{Namespace: namespace, Name: name}] > 0
}

// Count returns the number of active requests for key.
func (t *InFlightTracker) Count(key types.NamespacedName) int {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.counts[key]
}

// ActiveKeys returns a snapshot of all FileServers with active in-flight requests.
func (t *InFlightTracker) ActiveKeys() []types.NamespacedName {
	if t == nil {
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if len(t.counts) == 0 {
		return nil
	}
	keys := make([]types.NamespacedName, 0, len(t.counts))
	for k, c := range t.counts {
		if c > 0 {
			keys = append(keys, k)
		}
	}
	return keys
}

// RunHeartbeat periodically invokes touch for every FileServer with active requests
// until ctx is cancelled.
func (t *InFlightTracker) RunHeartbeat(ctx context.Context) {
	if t == nil || t.touch == nil {
		<-ctx.Done()
		return
	}
	ticker := time.NewTicker(t.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			log := logf.FromContext(ctx)
			for _, key := range t.ActiveKeys() {
				if err := t.touch(ctx, key); err != nil {
					log.Error(err, "Failed to refresh in-flight FileServer heartbeat", "fileserver", key)
				}
			}
		}
	}
}
