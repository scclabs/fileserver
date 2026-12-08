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

// Package metrics exposes the Prometheus metrics of the controller and router.
package metrics

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
)

// Collector holds the operator metrics.
type Collector struct {
	// Instances counts FileServers by phase (controller).
	Instances *prometheus.GaugeVec
	// Routes counts compiled routes by execution mode (router).
	Routes *prometheus.GaugeVec
	// Requests counts router requests by mode and status class.
	Requests *prometheus.CounterVec
	// AuthFailures counts rejected requests by auth mode and reason.
	AuthFailures *prometheus.CounterVec
	// Wakeups counts backend Pod wakeups by result.
	Wakeups *prometheus.CounterVec
	// WakeDuration observes how long requests waited for a backend Pod.
	WakeDuration prometheus.Histogram
	// InFlight is the number of requests being served by this router.
	InFlight prometheus.Gauge
	// BackendPodsDeleted counts backend Pods deleted by reason (controller).
	BackendPodsDeleted *prometheus.CounterVec

	mu     sync.Mutex
	phases map[string]v1.FileServerPhase
}

// NewCollector builds a Collector registered on reg (nil: controller-runtime's registry).
func NewCollector(reg prometheus.Registerer) *Collector {
	if reg == nil {
		reg = ctrlmetrics.Registry
	}
	c := &Collector{
		Instances: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "fileserver_instances", Help: "Number of FileServer objects by phase.",
		}, []string{"phase"}),
		Routes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "fileserver_routes", Help: "Number of routes served by this router by execution mode.",
		}, []string{"mode"}),
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "fileserver_requests_total", Help: "Router requests by execution mode and status code class.",
		}, []string{"mode", "code"}),
		AuthFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "fileserver_auth_failures_total", Help: "Rejected requests by auth mode and reason.",
		}, []string{"auth", "reason"}),
		Wakeups: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "fileserver_wakeups_total", Help: "Backend Pod wakeups by result.",
		}, []string{"result"}),
		WakeDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "fileserver_wake_duration_seconds",
			Help:    "Time requests waited for an isolated backend Pod to become ready.",
			Buckets: []float64{0.25, 0.5, 1, 2, 5, 10, 20, 30, 60},
		}),
		InFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "fileserver_inflight_requests", Help: "Requests currently served by this router.",
		}),
		BackendPodsDeleted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "fileserver_backend_pods_deleted_total", Help: "Backend Pods deleted by the controller by reason.",
		}, []string{"reason"}),
		phases: map[string]v1.FileServerPhase{},
	}
	for _, p := range []v1.FileServerPhase{v1.FileServerIdle, v1.FileServerStarting, v1.FileServerReady, v1.FileServerFailed} {
		c.Instances.WithLabelValues(string(p)).Set(0)
	}
	for _, m := range []v1.ExecutionMode{v1.ExecutionModeShared, v1.ExecutionModeIsolatedPod} {
		c.Routes.WithLabelValues(string(m)).Set(0)
	}
	for _, r := range []string{"success", "timeout", "error"} {
		c.Wakeups.WithLabelValues(r)
	}
	reg.MustRegister(c.Instances, c.Routes, c.Requests, c.AuthFailures, c.Wakeups,
		c.WakeDuration, c.InFlight, c.BackendPodsDeleted)
	return c
}

// SetPhase tracks the phase of FileServer key ("" removes it).
func (c *Collector) SetPhase(key string, phase v1.FileServerPhase) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	prev, ok := c.phases[key]
	if ok && prev == phase {
		return
	}
	if ok {
		c.Instances.WithLabelValues(string(prev)).Dec()
	}
	if phase == "" {
		delete(c.phases, key)
		return
	}
	c.phases[key] = phase
	c.Instances.WithLabelValues(string(phase)).Inc()
}
