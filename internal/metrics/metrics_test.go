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

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
)

func TestCollectorPhases(t *testing.T) {
	c := NewCollector(prometheus.NewRegistry())
	c.SetPhase("ns-a/a", v1.FileServerIdle)
	c.SetPhase("ns-a/b", v1.FileServerIdle)
	if got := testutil.ToFloat64(c.Instances.WithLabelValues("Idle")); got != 2 {
		t.Fatalf("Idle gauge = %v, want 2", got)
	}
	c.SetPhase("ns-a/a", v1.FileServerReady)
	c.SetPhase("ns-a/a", v1.FileServerReady)
	if got := testutil.ToFloat64(c.Instances.WithLabelValues("Idle")); got != 1 {
		t.Fatalf("Idle gauge after transition = %v, want 1", got)
	}
	if got := testutil.ToFloat64(c.Instances.WithLabelValues("Ready")); got != 1 {
		t.Fatalf("Ready gauge = %v, want 1", got)
	}
	c.SetPhase("ns-a/a", "")
	c.SetPhase("ns-a/missing", "")
	if got := testutil.ToFloat64(c.Instances.WithLabelValues("Ready")); got != 0 {
		t.Fatalf("Ready gauge after delete = %v, want 0", got)
	}
	var nilC *Collector
	nilC.SetPhase("x", v1.FileServerReady) // must not panic
}
