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

package controller

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
)

func TestAutomaticVolumeSelector(t *testing.T) {
	tests := []struct {
		name    string
		spec    *metav1.LabelSelector
		match   map[string]string
		noMatch map[string]string
		wantErr bool
	}{
		{name: "nil matches everything", match: map[string]string{"team": "x"}},
		{name: "empty matches everything", spec: &metav1.LabelSelector{},
			match: map[string]string{"team": "x"}},
		{name: "matchLabels", spec: &metav1.LabelSelector{MatchLabels: map[string]string{"team": "train"}},
			match: map[string]string{"team": "train"}, noMatch: map[string]string{"team": "infer"}},
		{name: "matchExpressions", spec: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
			{Key: "tier", Operator: metav1.LabelSelectorOpExists},
		}}, match: map[string]string{"tier": "gold"}, noMatch: map[string]string{}},
		{name: "invalid operator", spec: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
			{Key: "tier", Operator: "Bogus"},
		}}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs := &v1.FileServer{Spec: v1.FileServerSpec{VolumeSelector: tt.spec}}
			selector, err := automaticVolumeSelector(fs)
			if tt.wantErr {
				if err == nil {
					t.Fatal("invalid selector accepted")
				}
				if _, ok := err.(*invalidVolumeSelectorError); !ok {
					t.Fatalf("error %T is not an invalidVolumeSelectorError", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("automaticVolumeSelector: %v", err)
			}
			if !matchesClaim(selector, tt.match) {
				t.Errorf("selector %v does not match %v", selector, tt.match)
			}
			if tt.noMatch != nil && matchesClaim(selector, tt.noMatch) {
				t.Errorf("selector %v matches excluded labels %v", selector, tt.noMatch)
			}
		})
	}
}

// matchesClaim applies a nil-safe selector the way discovery does.
func matchesClaim(selector labels.Selector, lbls map[string]string) bool {
	return selector == nil || selector.Matches(labels.Set(lbls))
}
