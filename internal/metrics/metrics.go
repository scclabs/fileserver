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

// Package metrics exposes Prometheus metrics for the FileServer operator and activator.
package metrics

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/types"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
)

// Collector holds all operator and activator Prometheus metrics and tracks per-instance state.
type Collector struct {
	Instances                 *prometheus.GaugeVec
	ScaleOperationsTotal      *prometheus.CounterVec
	StartupDurationSeconds    prometheus.Histogram
	ActivityProbeErrorsTotal  prometheus.Counter
	ActivatorWakeupsTotal     *prometheus.CounterVec
	ActivatorInFlightRequests prometheus.Gauge

	mu     sync.Mutex
	phases map[types.NamespacedName]v1.FileServerPhase
	wakeAt map[types.NamespacedName]time.Time
}

// NewCollector builds a Collector registered on reg.
// When reg is nil, controller-runtime's global metrics.Registry is used.
func NewCollector(reg prometheus.Registerer) *Collector {
	if reg == nil {
		reg = ctrlmetrics.Registry
	}
	c := &Collector{
		Instances: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "fileserver_instances",
			Help: "Number of FileServer instances by current phase.",
		}, []string{"phase"}),
		ScaleOperationsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "fileserver_scale_operations_total",
			Help: "Total number of FileServer scale transitions.",
		}, []string{"direction"}),
		StartupDurationSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "fileserver_startup_duration_seconds",
			Help:    "Duration from scale-up initiation to FileServer Ready phase.",
			Buckets: []float64{0.5, 1, 2, 5, 10, 20, 30, 60, 120},
		}),
		ActivityProbeErrorsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "fileserver_activity_probe_errors_total",
			Help: "Total number of dufs access-log activity probe errors.",
		}),
		ActivatorWakeupsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "fileserver_activator_wakeups_total",
			Help: "Total number of activator request wakeups by outcome.",
		}, []string{"result"}),
		ActivatorInFlightRequests: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "fileserver_activator_inflight_requests",
			Help: "Number of currently active requests proxied by the activator.",
		}),
		phases: make(map[types.NamespacedName]v1.FileServerPhase),
		wakeAt: make(map[types.NamespacedName]time.Time),
	}
	// Pre-initialize zero-valued series so dashboards always see expected label combinations.
	for _, p := range []v1.FileServerPhase{v1.FileServerIdle, v1.FileServerStarting, v1.FileServerReady, v1.FileServerFailed} {
		c.Instances.WithLabelValues(string(p)).Set(0)
	}
	for _, dir := range []string{"up", "down"} {
		c.ScaleOperationsTotal.WithLabelValues(dir)
	}
	for _, res := range []string{"success", "timeout", "error", "suspended", "unauthorized"} {
		c.ActivatorWakeupsTotal.WithLabelValues(res)
	}

	reg.MustRegister(
		c.Instances,
		c.ScaleOperationsTotal,
		c.StartupDurationSeconds,
		c.ActivityProbeErrorsTotal,
		c.ActivatorWakeupsTotal,
		c.ActivatorInFlightRequests,
	)
	return c
}

// SetPhase updates the tracked phase gauge for a single FileServer key.
func (c *Collector) SetPhase(key types.NamespacedName, phase v1.FileServerPhase) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if prev, ok := c.phases[key]; ok {
		if prev == phase {
			return
		}
		c.Instances.WithLabelValues(string(prev)).Dec()
	}
	if phase == "" {
		delete(c.phases, key)
		delete(c.wakeAt, key)
		return
	}
	if phase == v1.FileServerFailed || phase == v1.FileServerIdle {
		delete(c.wakeAt, key)
	}
	c.phases[key] = phase
	c.Instances.WithLabelValues(string(phase)).Inc()
}

// Delete removes a deleted FileServer from tracked phase gauges and pending wakeups.
func (c *Collector) Delete(key types.NamespacedName) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if prev, ok := c.phases[key]; ok {
		c.Instances.WithLabelValues(string(prev)).Dec()
		delete(c.phases, key)
	}
	delete(c.wakeAt, key)
}

// RecordScale increments the scale counter and tracks start time on scale-up.
func (c *Collector) RecordScale(key types.NamespacedName, up bool, now time.Time) {
	if c == nil {
		return
	}
	if up {
		c.ScaleOperationsTotal.WithLabelValues("up").Inc()
		c.mu.Lock()
		if _, exists := c.wakeAt[key]; !exists {
			c.wakeAt[key] = now
		}
		c.mu.Unlock()
		return
	}
	c.ScaleOperationsTotal.WithLabelValues("down").Inc()
	c.mu.Lock()
	delete(c.wakeAt, key)
	c.mu.Unlock()
}

// ObserveReady records startup latency if a scale-up start time was tracked for key.
func (c *Collector) ObserveReady(key types.NamespacedName, now time.Time) {
	if c == nil {
		return
	}
	c.mu.Lock()
	start, ok := c.wakeAt[key]
	if ok {
		delete(c.wakeAt, key)
	}
	c.mu.Unlock()
	if ok && !now.Before(start) {
		c.StartupDurationSeconds.Observe(now.Sub(start).Seconds())
	}
}
