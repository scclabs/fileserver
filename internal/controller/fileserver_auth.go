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
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

// resolvedCredentials captures Basic auth Secret settings and a hash for rollout triggers.
type resolvedCredentials struct {
	SecretName string
	Username   string
	ROUsername string
	HasRO      bool
	CredHash   string
	SecretRV   string
}

func isSafePassword(pw []byte) bool {
	if len(pw) == 0 || bytes.ContainsAny(pw, "@:,\r\n\x00") {
		return false
	}
	for _, b := range pw {
		if b < 0x20 || b == 0x7f {
			return false
		}
	}
	return true
}

func isSafeCredentialToken(tok []byte) bool {
	if !isSafePassword(tok) || bytes.ContainsRune(tok, '$') {
		return false
	}
	for _, b := range tok {
		if b <= 0x20 {
			return false
		}
	}
	return true
}

func computeCredentialsHash(user, roUser string, pw, roPw []byte) string {
	h := sha256.New()
	_, _ = h.Write([]byte(user))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(pw)
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(roUser))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(roPw)
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func (r *FileServerReconciler) reconcileAuth(
	ctx context.Context, fs, orig *v1.FileServer, cfg *config.Config, name string, log logr.Logger,
) (*resolvedCredentials, bool, error) {
	if fs.Spec.AuthMode == v1.AuthModeExternal {
		if fs.Spec.CredentialsSecretRef != nil {
			const msg = "credentialsSecretRef is only valid when authMode is Basic"
			r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "InvalidAuthMode", msg)
			recordFailed(fs, orig, "InvalidAuthMode", msg, log)
			return nil, true, r.failAndStop(ctx, fs, orig, name, cfg)
		}
		externalProtected := cfg.ExternalAuth.Configured() || len(cfg.Gateway.Labels) > 0 || len(cfg.Gateway.Annotations) > 0
		if !externalProtected {
			const msg = "authMode is External but neither externalAuth.verifyURL nor gateway policy labels/annotations are configured"
			r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "ExternalAuthUnconfigured", msg)
			recordFailed(fs, orig, "ExternalAuthUnconfigured", msg, log)
			return nil, true, r.failAndStop(ctx, fs, orig, name, cfg)
		}
		if cfg.ExternalAuth.Configured() && cfg.ExternalAuth.Provider == config.ExternalAuthProviderEnvoyGateway {
			if _, _, _, err := parseEnvoyAuthBackend(cfg.ExternalAuth.VerifyURL); err != nil {
				msg := fmt.Sprintf("invalid externalAuth.verifyURL for EnvoyGateway: %v", err)
				r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "ExternalAuthUnconfigured", msg)
				recordFailed(fs, orig, "ExternalAuthUnconfigured", msg, log)
				return nil, true, r.failAndStop(ctx, fs, orig, name, cfg)
			}
		}
		return nil, false, nil
	}

	var creds *resolvedCredentials
	var err error
	if fs.Spec.CredentialsSecretRef != nil {
		creds, err = r.readExternalCredentialsSecret(ctx, fs)
		if err != nil {
			r.emitEvent(fs, corev1.EventTypeWarning, "Failed", "InvalidCredentialsSecret", err.Error())
			recordFailed(fs, orig, "InvalidCredentialsSecret", err.Error(), log)
			return nil, true, r.failAndStop(ctx, fs, orig, name, cfg)
		}
	} else {
		creds, err = r.ensureManagedSecret(ctx, fs)
		if err != nil {
			return nil, false, err
		}
	}

	prevExt := false
	if prev, ok := r.applied.Load(types.NamespacedName{Namespace: fs.Namespace, Name: fs.Name}); ok {
		prevExt = prev.(appliedSnapshot).extPolicy
	}
	if (orig.Status.Phase != "" && orig.Status.Secret == "") || prevExt {
		if err := r.deleteAllExternalAuthPolicies(ctx, fs.Namespace, name); err != nil {
			return nil, false, err
		}
	}
	return creds, false, nil
}

func (r *FileServerReconciler) readExternalCredentialsSecret(ctx context.Context, fs *v1.FileServer) (*resolvedCredentials, error) {
	refName := fs.Spec.CredentialsSecretRef.Name
	if refName == "" {
		return nil, fmt.Errorf("spec.credentialsSecretRef.name must not be empty")
	}
	key := types.NamespacedName{Namespace: fs.Namespace, Name: refName}
	s := &corev1.Secret{}
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	if err := reader.Get(ctx, key, s); err != nil {
		return nil, fmt.Errorf("get credentialsSecretRef %s/%s: %w", fs.Namespace, refName, err)
	}
	return extractCredentials(s)
}

func (r *FileServerReconciler) ensureManagedSecret(ctx context.Context, fs *v1.FileServer) (*resolvedCredentials, error) {
	key := types.NamespacedName{Namespace: fs.Namespace, Name: config.SecretName(fs.Name)}
	s := &corev1.Secret{}
	err := r.Get(ctx, key, s)
	if apierrors.IsNotFound(err) && r.APIReader != nil {
		// Secret cache is filtered by managed-by label, so fall back to an
		// uncached read on cold creation to detect foreign-owned or unlabelled Secrets.
		err = r.APIReader.Get(ctx, key, s)
	}
	if err == nil {
		ref := metav1.GetControllerOf(s)
		if ref != nil && (ref.Kind != "FileServer" || ref.Name != fs.Name) {
			return nil, fmt.Errorf("secret %s/%s is controlled by %s/%s", fs.Namespace, s.Name, ref.Kind, ref.Name)
		}
		if ref == nil && s.Type != corev1.SecretTypeBasicAuth {
			return nil, fmt.Errorf("secret %s/%s already exists with type %q", fs.Namespace, s.Name, s.Type)
		}
		if (ref == nil || metav1.IsControlledBy(s, fs)) && s.Type == corev1.SecretTypeBasicAuth {
			if creds, credErr := extractCredentials(s); credErr == nil {
				return creds, nil
			}
		}
	} else if !apierrors.IsNotFound(err) {
		return nil, err
	}

	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	pw := []byte(hex.EncodeToString(b))
	s = &corev1.Secret{
		TypeMeta: metav1.TypeMeta{APIVersion: corev1.SchemeGroupVersion.String(), Kind: kindSecret},
		ObjectMeta: metav1.ObjectMeta{
			Name: key.Name, Namespace: fs.Namespace,
			Labels: map[string]string{labelManagedBy: managedBy, labelComponent: componentFileServer},
		},
		Type: corev1.SecretTypeBasicAuth,
		Data: map[string][]byte{
			corev1.BasicAuthUsernameKey: []byte(fileServerUser),
			corev1.BasicAuthPasswordKey: pw,
		},
	}
	if err := ctrl.SetControllerReference(fs, s, r.Scheme); err != nil {
		return nil, err
	}
	if err := apply(ctx, r.Client, s); err != nil {
		return nil, err
	}
	r.emitEvent(fs, corev1.EventTypeNormal, "SecretCreated", "CreateSecret",
		"Created credentials Secret %s", key.Name)
	latest := &corev1.Secret{}
	if err := r.Get(ctx, key, latest); err == nil {
		s = latest
	}
	return &resolvedCredentials{
		SecretName: s.Name,
		Username:   fileServerUser,
		CredHash:   computeCredentialsHash(fileServerUser, "", pw, nil),
		SecretRV:   s.ResourceVersion,
	}, nil
}

func extractCredentials(s *corev1.Secret) (*resolvedCredentials, error) {
	pw := s.Data[corev1.BasicAuthPasswordKey]
	if !isSafePassword(pw) {
		return nil, fmt.Errorf("secret %s/%s has missing or unsafe %q", s.Namespace, s.Name, corev1.BasicAuthPasswordKey)
	}
	user := fileServerUser
	if uBytes := s.Data[corev1.BasicAuthUsernameKey]; len(uBytes) > 0 {
		if !isSafeCredentialToken(uBytes) {
			return nil, fmt.Errorf("secret %s/%s has unsafe %q", s.Namespace, s.Name, corev1.BasicAuthUsernameKey)
		}
		user = string(uBytes)
	}
	var roUser string
	roPw := s.Data[v1.SecretReadOnlyPasswordKey]
	hasRO := len(roPw) > 0
	if hasRO {
		if !isSafePassword(roPw) {
			return nil, fmt.Errorf("secret %s/%s has unsafe %q", s.Namespace, s.Name, v1.SecretReadOnlyPasswordKey)
		}
		roUser = defaultReadOnlyUser
		if ruBytes := s.Data[v1.SecretReadOnlyUsernameKey]; len(ruBytes) > 0 {
			if !isSafeCredentialToken(ruBytes) {
				return nil, fmt.Errorf("secret %s/%s has unsafe %q", s.Namespace, s.Name, v1.SecretReadOnlyUsernameKey)
			}
			roUser = string(ruBytes)
		}
		if roUser == user {
			return nil, fmt.Errorf("secret %s/%s read-only username %q must differ from primary username", s.Namespace, s.Name, roUser)
		}
	}
	return &resolvedCredentials{
		SecretName: s.Name,
		Username:   user,
		ROUsername: roUser,
		HasRO:      hasRO,
		CredHash:   computeCredentialsHash(user, roUser, pw, roPw),
		SecretRV:   s.ResourceVersion,
	}, nil
}

// effectiveExternalAuthScope prevents privilege downgrade: if any mount is
// writable, a configured "files:ro" scope is escalated to "files:rw".
func effectiveExternalAuthScope(configured string, mounts []resolvedMount) string {
	scope := configured
	if scope == "" {
		scope = "files:rw"
	}
	if scope == "files:ro" {
		for _, m := range mounts {
			if !m.ReadOnly {
				return "files:rw"
			}
		}
	}
	return scope
}

func agentgatewayPolicyRef(ns, name string) *unstructured.Unstructured {
	pol := &unstructured.Unstructured{}
	pol.SetAPIVersion("agentgateway.dev/v1alpha1")
	pol.SetKind("AgentgatewayPolicy")
	pol.SetNamespace(ns)
	pol.SetName(name)
	return pol
}

func envoySecurityPolicyRef(ns, name string) *unstructured.Unstructured {
	pol := &unstructured.Unstructured{}
	pol.SetAPIVersion("gateway.envoyproxy.io/v1alpha1")
	pol.SetKind("SecurityPolicy")
	pol.SetNamespace(ns)
	pol.SetName(name)
	return pol
}

func externalAuthPolicyObject(fs *v1.FileServer, cfg *config.Config, name string, labels map[string]string, mounts []resolvedMount) (*unstructured.Unstructured, error) {
	if cfg.ExternalAuth.Provider == config.ExternalAuthProviderEnvoyGateway {
		return fileServerEnvoySecurityPolicy(fs, cfg, name, labels)
	}
	return fileServerExternalAuthPolicy(fs, cfg, name, labels, mounts), nil
}

func activeExternalAuthPolicyRef(cfg *config.Config, ns, name string) *unstructured.Unstructured {
	if cfg.ExternalAuth.Provider == config.ExternalAuthProviderEnvoyGateway {
		return envoySecurityPolicyRef(ns, name)
	}
	return agentgatewayPolicyRef(ns, name)
}

func inactiveExternalAuthPolicyRef(cfg *config.Config, ns, name string) *unstructured.Unstructured {
	if cfg.ExternalAuth.Provider == config.ExternalAuthProviderEnvoyGateway {
		return agentgatewayPolicyRef(ns, name)
	}
	return envoySecurityPolicyRef(ns, name)
}

func (r *FileServerReconciler) deleteAllExternalAuthPolicies(ctx context.Context, ns, name string) error {
	if err := deleteIfExists(ctx, r.Client, agentgatewayPolicyRef(ns, name)); err != nil {
		return err
	}
	return deleteIfExists(ctx, r.Client, envoySecurityPolicyRef(ns, name))
}

// fileServerExternalAuthPolicy attaches an AgentgatewayPolicy to the
// FileServer's HTTPRoute so every request is verified fail-closed by
// kp-apiserver /v1/auth/verify with namespace, audience, scope, and
// require_namespace pinned by the gateway.
func fileServerExternalAuthPolicy(fs *v1.FileServer, cfg *config.Config, name string, labels map[string]string, mounts []resolvedMount) *unstructured.Unstructured {
	scope := effectiveExternalAuthScope(cfg.ExternalAuth.Scope, mounts)
	pol := &unstructured.Unstructured{
		Object: map[string]any{
			fieldSpec: map[string]any{
				"targetRefs": []any{
					map[string]any{
						fieldGroup: gwv1.GroupName,
						fieldKind:  kindHTTPRoute,
						fieldName:  name,
					},
				},
				"traffic": map[string]any{
					"extAuth": map[string]any{
						"url":         cfg.ExternalAuth.VerifyURL,
						"failureMode": "FailClosed",
						"http": map[string]any{
							"path":                   strconv.Quote(cfg.ExternalAuth.VerifyPath),
							"allowedRequestHeaders":  []any{headerAuthorization, "X-Api-Key"},
							"allowedResponseHeaders": []any{"X-Kubeport-User", headerKubeportNS},
							"addRequestHeaders": map[string]any{
								headerKubeportNS:               strconv.Quote(fs.Namespace),
								"X-Kubeport-Expected-Audience": strconv.Quote(cfg.ExternalAuth.Audience),
								"X-Kubeport-Required-Scope":    strconv.Quote(scope),
								"X-Kubeport-Require-Namespace": strconv.Quote("true"),
							},
						},
					},
				},
			},
		},
	}
	pol.SetAPIVersion("agentgateway.dev/v1alpha1")
	pol.SetKind("AgentgatewayPolicy")
	pol.SetName(name)
	pol.SetNamespace(fs.Namespace)
	pol.SetLabels(labels)
	return pol
}

func isDNSLabel(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		isAlnum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if i == 0 || i == len(s)-1 {
			if !isAlnum {
				return false
			}
			continue
		}
		if !isAlnum && c != '-' {
			return false
		}
	}
	return true
}

func parseEnvoyAuthBackend(rawURL string) (svcName, svcNS string, port int64, err error) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return "", "", 0, fmt.Errorf("invalid verifyURL %q", rawURL)
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if net.ParseIP(host) != nil {
		return "", "", 0, fmt.Errorf("verifyURL host %q must be a Kubernetes Service DNS name, not an IP address", host)
	}
	portStr := u.Port()
	if portStr != "" {
		p, pErr := strconv.ParseInt(portStr, 10, 32)
		if pErr != nil || p < 1 || p > 65535 {
			return "", "", 0, fmt.Errorf("invalid verifyURL port %q", portStr)
		}
		port = p
	} else if u.Scheme == "https" {
		port = 443
	} else {
		port = 80
	}
	parts := strings.Split(host, ".")
	switch {
	case len(parts) == 1 && isDNSLabel(parts[0]):
		svcName = parts[0]
	case len(parts) >= 3 && parts[2] == "svc" && isDNSLabel(parts[0]) && isDNSLabel(parts[1]):
		svcName = parts[0]
		svcNS = parts[1]
	default:
		return "", "", 0, fmt.Errorf("verifyURL host %q must be <svc> or <svc>.<namespace>.svc[.cluster.local]", host)
	}
	return svcName, svcNS, port, nil
}

func fileServerEnvoySecurityPolicy(fs *v1.FileServer, cfg *config.Config, name string, labels map[string]string) (*unstructured.Unstructured, error) {
	svcName, svcNS, port, err := parseEnvoyAuthBackend(cfg.ExternalAuth.VerifyURL)
	if err != nil {
		return nil, err
	}
	backendRef := map[string]any{
		fieldGroup: "",
		fieldKind:  kindService,
		fieldName:  svcName,
		"port":     port,
	}
	if svcNS != "" {
		backendRef["namespace"] = svcNS
	}
	pol := &unstructured.Unstructured{
		Object: map[string]any{
			fieldSpec: map[string]any{
				"targetRefs": []any{
					map[string]any{
						fieldGroup: gwv1.GroupName,
						fieldKind:  kindHTTPRoute,
						fieldName:  name,
					},
				},
				"extAuth": map[string]any{
					"failOpen":         false,
					"headersToExtAuth": []any{headerAuthorization, "X-Api-Key"},
					"http": map[string]any{
						"path":             cfg.ExternalAuth.VerifyPath,
						"backendRefs":      []any{backendRef},
						"headersToBackend": []any{"X-Kubeport-User", headerKubeportNS},
					},
				},
			},
		},
	}
	pol.SetAPIVersion("gateway.envoyproxy.io/v1alpha1")
	pol.SetKind("SecurityPolicy")
	pol.SetName(name)
	pol.SetNamespace(fs.Namespace)
	pol.SetLabels(labels)
	return pol, nil
}
