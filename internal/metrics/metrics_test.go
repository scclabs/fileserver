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

package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
)

func TestCollectorPhaseAndLifecycle(t *testing.T) {
	reg := prometheus.NewRegistry()
	c := NewCollector(reg)
	key := types.NamespacedName{Namespace: "ns-a", Name: "default"}

	c.SetPhase(key, v1.FileServerIdle)
	if got := testutil.ToFloat64(c.Instances.WithLabelValues("Idle")); got != 1 {
		t.Fatalf("Idle gauge = %v, want 1", got)
	}

	start := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	c.RecordScale(key, true, start)
	c.SetPhase(key, v1.FileServerStarting)
	if got := testutil.ToFloat64(c.Instances.WithLabelValues("Idle")); got != 0 {
		t.Fatalf("Idle gauge after transition = %v, want 0", got)
	}
	if got := testutil.ToFloat64(c.Instances.WithLabelValues("Starting")); got != 1 {
		t.Fatalf("Starting gauge = %v, want 1", got)
	}

	c.SetPhase(key, v1.FileServerReady)
	c.ObserveReady(key, start.Add(4*time.Second))
	if got := testutil.ToFloat64(c.ScaleOperationsTotal.WithLabelValues("up")); got != 1 {
		t.Fatalf("up counter = %v, want 1", got)
	}

	c.RecordScale(key, false, start.Add(10*time.Second))
	c.Delete(key)
	if got := testutil.ToFloat64(c.Instances.WithLabelValues("Ready")); got != 0 {
		t.Fatalf("Ready gauge after Delete = %v, want 0", got)
	}
	if got := testutil.ToFloat64(c.ScaleOperationsTotal.WithLabelValues("down")); got != 1 {
		t.Fatalf("down counter = %v, want 1", got)
	}
}
