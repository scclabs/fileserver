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

package config

import "testing"

func TestParseIngressAnnotations(t *testing.T) {
	raw := []byte(`
ingress:
  className: nginx
  domain: files.example.com
  annotations:
    nginx.ingress.kubernetes.io/auth-url: https://auth.example.com
    nginx.ingress.kubernetes.io/auth-signin: https://auth.example.com/login
`)
	cfg, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if cfg.Ingress.Annotations["nginx.ingress.kubernetes.io/auth-url"] != "https://auth.example.com" {
		t.Fatalf("got annotations = %+v", cfg.Ingress.Annotations)
	}
	if cfg.Ingress.Port != 443 || cfg.FileServer.HostPrefix != "files-" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}
