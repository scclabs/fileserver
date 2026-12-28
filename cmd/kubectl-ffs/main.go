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

// Command kubectl-ffs manages FileServer instances and transfers files to/from
// Kubernetes PVCs over the fileserver HTTP + JSON API.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/backend"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/controller"
	"github.com/scclabs/fileserver/internal/ffsclient"
	"github.com/scclabs/fileserver/internal/route"
	"github.com/scclabs/fileserver/internal/router"
)

const (
	labelTrue     = "true"
	flagNamespace = "namespace"
	flagJSON      = "json"
)

type clientFactory func(kubeconfig, contextName string) (client.Client, *rest.Config, string, error)

type app struct {
	stdin  io.Reader
	stdout io.Writer
	stderr io.Writer
	now    func() time.Time
	poll   time.Duration
	openFn func(url string) error
	newCl  clientFactory
	// httpClient overrides the HTTP client used for data-plane requests (tests).
	httpClient *http.Client
	// operatorNS, configName and routerService locate the operator config and router.
	operatorNS, configName, routerService string
	transport, endpoint, token, apiKey    string
	useKubeToken, jsonOut                 bool
}

func newScheme() (*kruntime.Scheme, error) {
	s := kruntime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		return nil, err
	}
	if err := v1.AddToScheme(s); err != nil {
		return nil, err
	}
	return s, nil
}

func defaultClientFactory(kubeconfig, contextName string) (client.Client, *rest.Config, string, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfig != "" {
		rules.ExplicitPath = kubeconfig
	}
	overrides := &clientcmd.ConfigOverrides{}
	if contextName != "" {
		overrides.CurrentContext = contextName
	}
	cc := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides)
	restCfg, err := cc.ClientConfig()
	if err != nil {
		return nil, nil, "", err
	}
	ns, _, err := cc.Namespace()
	if err != nil || ns == "" {
		ns = "default"
	}
	s, err := newScheme()
	if err != nil {
		return nil, nil, "", err
	}
	cl, err := client.New(restCfg, client.Options{Scheme: s})
	if err != nil {
		return nil, nil, "", err
	}
	return cl, restCfg, ns, nil
}

func openBrowser(u string) error {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.Command("open", u)
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", u)
	default:
		cmd = exec.Command("xdg-open", u)
	}
	return cmd.Start()
}

func main() {
	a := &app{
		stdin: os.Stdin, stdout: os.Stdout, stderr: os.Stderr,
		now: time.Now, poll: 500 * time.Millisecond,
		openFn: openBrowser, newCl: defaultClientFactory,
	}
	os.Exit(a.run(context.Background(), os.Args[1:]))
}

func extractGlobalFlags(args []string) (globals, restArgs []string, err error) {
	valueFlags := map[string]bool{
		"kubeconfig": true, "context": true, flagNamespace: true, "n": true,
		"operator-namespace": true, "config-name": true, "router-service": true,
		"transport": true, "endpoint": true, "token": true, "api-key": true,
	}
	boolFlags := map[string]bool{
		"all-namespaces": true, "A": true, "use-kube-token": true, flagJSON: true,
	}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			restArgs = append(restArgs, args[i:]...)
			break
		}
		if len(arg) > 1 && arg[0] == '-' {
			name := strings.TrimPrefix(strings.TrimPrefix(arg, "--"), "-")
			flagName, _, hasEq := strings.Cut(name, "=")
			if valueFlags[flagName] {
				globals = append(globals, arg)
				if !hasEq {
					if i+1 >= len(args) {
						return nil, nil, fmt.Errorf("flag needs an argument: %s", arg)
					}
					i++
					globals = append(globals, args[i])
				}
				continue
			}
			if boolFlags[flagName] {
				globals = append(globals, arg)
				continue
			}
		}
		restArgs = append(restArgs, arg)
	}
	return globals, restArgs, nil
}

func (a *app) run(ctx context.Context, args []string) int {
	gf := flag.NewFlagSet("kubectl-ffs", flag.ContinueOnError)
	gf.SetOutput(a.stderr)
	kubeconfig := gf.String("kubeconfig", "", "path to kubeconfig file")
	kubecontext := gf.String("context", "", "kubeconfig context name")
	namespace := gf.String(flagNamespace, "", "Kubernetes namespace")
	gf.StringVar(namespace, "n", "", "Kubernetes namespace")
	allNamespaces := gf.Bool("all-namespaces", false, "list across all namespaces")
	gf.BoolVar(allNamespaces, "A", false, "list across all namespaces")
	gf.StringVar(&a.operatorNS, "operator-namespace", "fileserver-system", "namespace of the operator config")
	gf.StringVar(&a.configName, "config-name", config.DefaultConfigMapName, "name of the operator config ConfigMap")
	gf.StringVar(&a.routerService, "router-service", "fileserver-router",
		"name of the router Service in operator-namespace")
	gf.StringVar(&a.transport, "transport", "auto", "connection transport: auto|gateway|service|apiserver-proxy")
	gf.StringVar(&a.endpoint, "endpoint", os.Getenv("FILESERVER_ENDPOINT"), "override base URL of the fileserver instance")
	gf.StringVar(&a.token, "token", os.Getenv("FILESERVER_TOKEN"), "Bearer token for External or Kubernetes auth")
	gf.StringVar(&a.apiKey, "api-key", os.Getenv("FILESERVER_API_KEY"), "X-Api-Key header for External auth")
	gf.BoolVar(&a.useKubeToken, "use-kube-token", false, "send the kubeconfig/ServiceAccount Bearer token")
	gf.BoolVar(&a.jsonOut, flagJSON, false, "emit machine-readable JSON output")

	globalArgs, restArgs, err := extractGlobalFlags(args)
	if err != nil {
		a.printError(err)
		return 2
	}
	if err := gf.Parse(globalArgs); err != nil {
		return 2
	}
	if len(restArgs) == 0 {
		a.printUsage()
		return 2
	}
	cl, restCfg, defaultNS, err := a.newCl(*kubeconfig, *kubecontext)
	if err != nil {
		a.printError(err)
		return 1
	}
	ns := *namespace
	if ns == "" {
		ns = defaultNS
	}

	sub, subArgs := restArgs[0], restArgs[1:]
	switch sub {
	case "list":
		err = a.cmdList(ctx, cl, ns, *allNamespaces, subArgs)
	case "wake":
		err = a.cmdWake(ctx, cl, restCfg, ns, subArgs)
	case "suspend":
		err = a.cmdSetSuspend(ctx, cl, ns, true, subArgs)
	case "resume":
		err = a.cmdSetSuspend(ctx, cl, ns, false, subArgs)
	case "creds":
		err = a.cmdCreds(ctx, cl, ns, subArgs)
	case "open":
		err = a.cmdOpen(ctx, cl, restCfg, ns, subArgs)
	case "ls":
		err = a.cmdLS(ctx, cl, restCfg, ns, subArgs)
	case "stat":
		err = a.cmdStat(ctx, cl, restCfg, ns, subArgs)
	case "search":
		err = a.cmdSearch(ctx, cl, restCfg, ns, subArgs)
	case "cat":
		err = a.cmdCat(ctx, cl, restCfg, ns, subArgs)
	case "put":
		err = a.cmdPut(ctx, cl, restCfg, ns, subArgs)
	case "cp":
		err = a.cmdCP(ctx, cl, restCfg, ns, subArgs)
	case "mkdir":
		err = a.cmdMkdir(ctx, cl, restCfg, ns, subArgs)
	case "mv":
		err = a.cmdMove(ctx, cl, restCfg, ns, subArgs)
	case "chmod":
		err = a.cmdChmod(ctx, cl, restCfg, ns, subArgs)
	case "append":
		err = a.cmdAppend(ctx, cl, restCfg, ns, subArgs)
	case "rm":
		err = a.cmdRM(ctx, cl, restCfg, ns, subArgs)
	case "release":
		err = a.cmdRelease(ctx, cl, restCfg, ns, subArgs)
	default:
		a.printUsage()
		return 2
	}
	if err != nil {
		a.printError(err)
		if apiErr, ok := errors.AsType[*ffsclient.APIError](err); ok {
			return apiErr.ExitCode()
		}
		if _, ok := errors.AsType[usageError](err); ok {
			return 2
		}
		return 1
	}
	return 0
}

type usageError struct{ err error }

func (u usageError) Error() string { return u.err.Error() }
func (u usageError) Unwrap() error { return u.err }

func (a *app) printError(err error) {
	if a.jsonOut {
		code := "ERROR"
		if apiErr, ok := errors.AsType[*ffsclient.APIError](err); ok && apiErr.Code != "" {
			code = apiErr.Code
		}
		_ = json.NewEncoder(a.stderr).Encode(map[string]any{
			"error": map[string]string{"code": code, "message": err.Error()},
		})
		return
	}
	_, _ = fmt.Fprintf(a.stderr, "error: %v\n", err)
}

func (a *app) writeJSON(v any) error {
	enc := json.NewEncoder(a.stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func (a *app) printUsage() {
	_, _ = fmt.Fprintln(a.stderr, "Usage: kubectl-ffs [-n ns] [-A] [--json] <command> [args]")
	_, _ = fmt.Fprintln(a.stderr,
		"  File commands:       ls | stat | search | cat | put | append | cp | mkdir | mv | chmod | rm | release")
	_, _ = fmt.Fprintln(a.stderr, "  Management commands: list | wake | suspend | resume | creds | open")
}

func parseFlexibleFlags(fs *flag.FlagSet, args []string) ([]string, error) {
	var pos []string
	cur := args
	for len(cur) > 0 {
		if err := fs.Parse(cur); err != nil {
			return nil, usageError{err}
		}
		rem := fs.Args()
		if len(rem) == 0 {
			break
		}
		if rem[0] == "--" {
			pos = append(pos, rem[1:]...)
			break
		}
		pos = append(pos, rem[0])
		cur = rem[1:]
	}
	return pos, nil
}

// platformConfig reads the operator config, or returns defaults when it is not readable.
func (a *app) platformConfig(ctx context.Context, cl client.Client) (*config.Config, bool) {
	cm := &corev1.ConfigMap{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: a.operatorNS, Name: a.configName}, cm); err == nil {
		if cfg, err := config.Parse([]byte(cm.Data[config.ConfigKey])); err == nil {
			return cfg, true
		}
	}
	cfg, _ := config.Parse(nil)
	return cfg, false
}

// target is a file server: an explicit FileServer or a virtual per-claim one.
type target struct {
	fs  *v1.FileServer
	pvc *corev1.PersistentVolumeClaim // virtual only
	ns  string
	nm  string
}

func (t *target) virtual() bool { return t.fs == nil }

func (a *app) resolve(ctx context.Context, cl client.Client, ns, raw string) (*target, error) {
	// Explicit disambiguation prefixes: ffs/<name> or pvc/<claim>.
	if explicitName, ok := strings.CutPrefix(raw, "ffs/"); ok {
		fs := &v1.FileServer{}
		if err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: explicitName}, fs); err != nil {
			return nil, err
		}
		return &target{fs: fs, ns: ns, nm: explicitName}, nil
	}
	if claim, ok := strings.CutPrefix(raw, "pvc/"); ok {
		vname := route.VirtualName(claim)
		fs := &v1.FileServer{}
		if err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: vname}, fs); err == nil {
			return &target{fs: fs, ns: ns, nm: vname}, nil
		}
		return a.resolveVirtual(ctx, cl, ns, claim, vname)
	}

	fs := &v1.FileServer{}
	err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: raw}, fs)
	if err == nil {
		return &target{fs: fs, ns: ns, nm: raw}, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, err
	}
	if claim, ok := strings.CutPrefix(raw, v1.AutoFileServerPrefix); ok {
		return a.resolveVirtual(ctx, cl, ns, claim, raw)
	}
	// Bare PVC name fallback: check if an explicit FileServer/pvc-<raw> or virtual pvc-<raw> exists.
	vname := route.VirtualName(raw)
	if err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: vname}, fs); err == nil {
		return &target{fs: fs, ns: ns, nm: vname}, nil
	}
	if vt, verr := a.resolveVirtual(ctx, cl, ns, raw, vname); verr == nil {
		return vt, nil
	}
	return nil, fmt.Errorf("FileServer %s/%s (or servable PVC %s) not found", ns, raw, raw)
}

func (a *app) resolveVirtual(ctx context.Context, cl client.Client, ns, claim, vname string) (*target, error) {
	nsObj := &corev1.Namespace{}
	err := cl.Get(ctx, types.NamespacedName{Name: ns}, nsObj)
	if err == nil && (nsObj.Labels[v1.LabelAutoFileServer] != labelTrue || !nsObj.DeletionTimestamp.IsZero()) {
		return nil, fmt.Errorf("namespace %s is not labelled %s=true; %s is not served", ns, v1.LabelAutoFileServer, vname)
	}
	pvc := &corev1.PersistentVolumeClaim{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: claim}, pvc); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("neither FileServer %s nor PersistentVolumeClaim %s exists in %s", vname, claim, ns)
		}
		return nil, err
	}
	cfg, _ := a.platformConfig(ctx, cl)
	if !route.AutoServable(cfg, pvc) {
		return nil, fmt.Errorf("PVC %s/%s is not eligible for a virtual file server", ns, claim)
	}
	return &target{pvc: pvc, ns: ns, nm: vname}, nil
}

func (a *app) urlOf(ctx context.Context, cl client.Client, t *target) string {
	if !t.virtual() {
		return t.fs.Status.URL
	}
	cfg, _ := a.platformConfig(ctx, cl)
	return config.URLFor(cfg, t.ns, t.nm, "")
}

type listRow struct {
	Namespace  string   `json:"namespace"`
	Name       string   `json:"name"`
	Mode       string   `json:"mode"`
	Phase      string   `json:"phase"`
	Volumes    []string `json:"volumes"`
	URL        string   `json:"url"`
	LastActive string   `json:"lastActive,omitempty"`
	Flags      []string `json:"flags,omitempty"`
}

func (a *app) cmdList(ctx context.Context, cl client.Client, ns string, allNS bool, args []string) error {
	fsFlags := flag.NewFlagSet("list", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	allFlag := fsFlags.Bool("all-namespaces", allNS, "list across all namespaces")
	fsFlags.BoolVar(allFlag, "A", allNS, "list across all namespaces")
	if _, err := parseFlexibleFlags(fsFlags, args); err != nil {
		return err
	}
	var opts []client.ListOption
	if !*allFlag {
		opts = append(opts, client.InNamespace(ns))
	}
	list := &v1.FileServerList{}
	if err := cl.List(ctx, list, opts...); err != nil {
		return err
	}
	var rows []listRow
	explicit := map[string]bool{}
	for i := range list.Items {
		item := &list.Items[i]
		explicit[item.Namespace+"/"+item.Name] = true
		var flags []string
		if item.Spec.Suspend {
			flags = append(flags, "suspended")
		}
		if item.Spec.AlwaysOn {
			flags = append(flags, "always-on")
		}
		last := ""
		if item.Status.LastActiveTime != nil {
			last = item.Status.LastActiveTime.UTC().Format(time.RFC3339)
		}
		rows = append(rows, listRow{
			Namespace:  item.Namespace,
			Name:       item.Name,
			Mode:       string(item.Status.ExecutionMode),
			Phase:      string(item.Status.Phase),
			Volumes:    item.Status.Volumes,
			URL:        item.Status.URL,
			LastActive: last,
			Flags:      flags,
		})
	}
	cfg, _ := a.platformConfig(ctx, cl)
	var virtualNamespaces []string
	if *allFlag {
		nsList := &corev1.NamespaceList{}
		if err := cl.List(ctx, nsList, client.MatchingLabels{v1.LabelAutoFileServer: labelTrue}); err == nil {
			for i := range nsList.Items {
				if nsList.Items[i].DeletionTimestamp.IsZero() {
					virtualNamespaces = append(virtualNamespaces, nsList.Items[i].Name)
				}
			}
		}
	} else {
		nsObj := &corev1.Namespace{}
		if err := cl.Get(ctx, types.NamespacedName{Name: ns}, nsObj); err == nil &&
			nsObj.Labels[v1.LabelAutoFileServer] == labelTrue && nsObj.DeletionTimestamp.IsZero() {
			virtualNamespaces = append(virtualNamespaces, ns)
		}
	}
	for _, vns := range virtualNamespaces {
		pvcs := &corev1.PersistentVolumeClaimList{}
		if err := cl.List(ctx, pvcs, client.InNamespace(vns)); err != nil {
			continue
		}
		for i := range pvcs.Items {
			pvc := &pvcs.Items[i]
			name := route.VirtualName(pvc.Name)
			if explicit[pvc.Namespace+"/"+name] || !route.AutoServable(cfg, pvc) {
				continue
			}
			rows = append(rows, listRow{
				Namespace:  pvc.Namespace,
				Name:       name,
				Mode:       "virtual",
				Phase:      "-",
				Volumes:    []string{pvc.Name},
				URL:        config.URLFor(cfg, pvc.Namespace, name, ""),
				LastActive: pvc.Annotations[v1.AnnotationLastActive],
			})
		}
	}
	slices.SortFunc(rows, func(x, y listRow) int {
		if c := strings.Compare(x.Namespace, y.Namespace); c != 0 {
			return c
		}
		return strings.Compare(x.Name, y.Name)
	})
	if a.jsonOut {
		return a.writeJSON(map[string]any{"items": rows})
	}
	tw := tabwriter.NewWriter(a.stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAMESPACE\tNAME\tMODE\tPHASE\tVOLUMES\tURL\tLAST ACTIVE\tFLAGS")
	for _, r := range rows {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			r.Namespace, r.Name, orDash(r.Mode), orDash(r.Phase),
			orDash(strings.Join(r.Volumes, ",")), orDash(r.URL),
			orDash(r.LastActive), orDash(strings.Join(r.Flags, ",")))
	}
	return tw.Flush()
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func (a *app) cmdWake(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("wake", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	wait := fsFlags.Bool("wait", false, "wait until the file server is ready")
	timeout := fsFlags.Duration("timeout", 90*time.Second, "wait timeout")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return usageError{errors.New("wake requires <name>")}
	}
	t, err := a.wake(ctx, cl, restCfg, ns, pos[0], *wait, *timeout)
	if err != nil {
		return err
	}
	if u := a.urlOf(ctx, cl, t); u != "" {
		if a.jsonOut {
			return a.writeJSON(map[string]any{"namespace": t.ns, "name": t.nm, "url": u})
		}
		_, _ = fmt.Fprintln(a.stdout, u)
	} else {
		_, _ = fmt.Fprintf(a.stdout, "%s/%s woken\n", t.ns, t.nm)
	}
	return nil
}

func heartbeatPatch(now time.Time) client.Patch {
	return client.RawPatch(types.MergePatchType, fmt.Appendf(nil, `{"metadata":{"annotations":{%q:%q}}}`,
		v1.AnnotationLastActive, now.UTC().Format(time.RFC3339)))
}

func (a *app) wake(
	ctx context.Context, cl client.Client, restCfg *rest.Config, ns, name string, wait bool, timeout time.Duration,
) (*target, error) {
	t, err := a.resolve(ctx, cl, ns, name)
	if err != nil {
		return nil, err
	}
	now := a.now().UTC().Truncate(time.Second)
	if t.virtual() {
		if err := a.ensureVirtualCredentials(ctx, cl, t); err != nil {
			return nil, err
		}
		if err := a.checkVirtualCompiles(ctx, cl, t); err != nil {
			return nil, err
		}
		// If a data-plane client is available (e.g. --endpoint or injected httpClient),
		// wake transparently over HTTP; otherwise check pod readiness when --wait is set.
		if a.endpoint != "" || a.httpClient != nil {
			if fc, ferr := a.dataClient(ctx, cl, restCfg, t); ferr == nil {
				fc.RetryTimeout = timeout
				if _, serr := fc.Stat(ctx, "/", false); serr != nil {
					return nil, serr
				}
				return t, nil
			}
		}
		if wait {
			return t, a.waitPod(ctx, cl, t, timeout)
		}
		return t, nil
	}
	if t.fs.Spec.Suspend {
		return nil, fmt.Errorf("FileServer %s/%s is suspended; run 'kubectl-ffs resume %s' first", t.ns, t.nm, t.nm)
	}
	if err := cl.Patch(ctx, t.fs, heartbeatPatch(now)); err != nil {
		return nil, err
	}
	if !wait {
		return t, nil
	}
	key := types.NamespacedName{Namespace: t.ns, Name: t.nm}
	deadline := a.now().Add(timeout)
	for {
		cur := &v1.FileServer{}
		if err := cl.Get(ctx, key, cur); err != nil {
			return nil, err
		}
		seen := cur.Status.ObservedGeneration >= cur.Generation &&
			cur.Status.LastActiveTime != nil && !cur.Status.LastActiveTime.Before(&metav1.Time{Time: now})
		switch {
		case cur.Spec.Suspend:
			return nil, fmt.Errorf("FileServer %s/%s is suspended", t.ns, t.nm)
		case seen && cur.Status.Phase == v1.FileServerFailed:
			msg := ""
			if c := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady); c != nil {
				msg = ": " + c.Message
			}
			return nil, fmt.Errorf("FileServer %s/%s failed%s", t.ns, t.nm, msg)
		case seen && cur.Status.Phase == v1.FileServerIdle:
			if c := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady); c != nil && c.Reason == "NoVolumes" {
				return nil, fmt.Errorf("FileServer %s/%s has no servable volumes", t.ns, t.nm)
			}
		case seen && cur.Status.Phase == v1.FileServerReady:
			t.fs = cur
			return t, nil
		}
		if !a.now().Before(deadline) {
			return nil, fmt.Errorf("timed out waiting for FileServer %s/%s (phase=%s)", t.ns, t.nm, cur.Status.Phase)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(a.poll):
		}
	}
}

func (a *app) checkVirtualCompiles(ctx context.Context, cl client.Client, t *target) error {
	cfg, ok := a.platformConfig(ctx, cl)
	if !ok {
		return nil
	}
	pv, err := route.BoundPV(ctx, cl, t.pvc)
	if err != nil {
		pv = nil
	}
	if rt := route.CompileVirtual(cfg, t.pvc, pv); rt != nil {
		if rt.Failure != nil && rt.Failure.Reason != "BackendImageUnconfigured" {
			return fmt.Errorf("virtual FileServer %s/%s failed: %s", t.ns, t.nm, rt.Failure.Message)
		}
	}
	return nil
}

// waitPod waits for the backend Pod of a virtual file server when it needs one.
func (a *app) waitPod(ctx context.Context, cl client.Client, t *target, timeout time.Duration) error {
	if cfg, ok := a.platformConfig(ctx, cl); ok {
		pv, err := route.BoundPV(ctx, cl, t.pvc)
		if err != nil {
			pv = nil
		}
		if rt := route.CompileVirtual(cfg, t.pvc, pv); rt != nil {
			if rt.Failure != nil && rt.Failure.Reason != "BackendImageUnconfigured" {
				return fmt.Errorf("virtual FileServer %s/%s failed: %s", t.ns, t.nm, rt.Failure.Message)
			}
			if rt.Mode == v1.ExecutionModeShared {
				return nil
			}
		}
	}
	key := backend.PodKey(route.Key{Namespace: t.ns, Name: t.nm})
	deadline := a.now().Add(timeout)
	for {
		pod := &corev1.Pod{}
		err := cl.Get(ctx, key, pod)
		switch {
		case err == nil:
			if _, ready := backend.Ready(pod); ready {
				return nil
			}
		case apierrors.IsForbidden(err):
			return nil
		case !apierrors.IsNotFound(err):
			return err
		}
		if !a.now().Before(deadline) {
			return fmt.Errorf("timed out waiting for backend pod of %s/%s", t.ns, t.nm)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(a.poll):
		}
	}
}

func (a *app) targetAuthMode(ctx context.Context, cl client.Client, t *target) v1.FileServerAuthMode {
	if !t.virtual() {
		if t.fs.Spec.AuthMode == "" {
			return v1.AuthModeBasic
		}
		return t.fs.Spec.AuthMode
	}
	cfg, _ := a.platformConfig(ctx, cl)
	if cfg.FileServer.DefaultAuthMode == "" {
		return v1.AuthModeBasic
	}
	return v1.FileServerAuthMode(cfg.FileServer.DefaultAuthMode)
}

func (a *app) ensureVirtualCredentials(ctx context.Context, cl client.Client, t *target) error {
	if a.targetAuthMode(ctx, cl, t) != v1.AuthModeBasic {
		return nil
	}
	owner := &metav1.OwnerReference{APIVersion: "v1", Kind: "PersistentVolumeClaim", Name: t.pvc.Name, UID: t.pvc.UID}
	_, err := controller.CreateCredentials(ctx, cl, cl, t.ns, config.SecretName(t.nm), owner)
	return err
}

func (a *app) cmdSetSuspend(ctx context.Context, cl client.Client, ns string, suspend bool, args []string) error {
	fsFlags := flag.NewFlagSet("suspend", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	clearAlwaysOn := fsFlags.Bool("clear-always-on", false,
		"also clear spec.alwaysOn (suspend and alwaysOn are exclusive)")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return usageError{errors.New("command requires <name>")}
	}
	key := types.NamespacedName{Namespace: ns, Name: pos[0]}
	fs := &v1.FileServer{}
	if err := cl.Get(ctx, key, fs); err != nil {
		if apierrors.IsNotFound(err) && strings.HasPrefix(pos[0], v1.AutoFileServerPrefix) {
			return fmt.Errorf("%s is a virtual file server; create a FileServer named %s to suspend it", pos[0], pos[0])
		}
		return err
	}
	orig := fs.DeepCopy()
	if suspend && fs.Spec.AlwaysOn {
		if !*clearAlwaysOn {
			return fmt.Errorf("FileServer %s/%s is alwaysOn; pass --clear-always-on to suspend it", ns, pos[0])
		}
		fs.Spec.AlwaysOn = false
	}
	fs.Spec.Suspend = suspend
	if err := cl.Patch(ctx, fs, client.MergeFrom(orig)); err != nil {
		return err
	}
	verb := "resumed"
	if suspend {
		verb = "suspended"
	}
	if a.jsonOut {
		return a.writeJSON(map[string]any{"namespace": ns, "name": pos[0], "suspended": suspend})
	}
	_, _ = fmt.Fprintf(a.stdout, "%s/%s %s\n", ns, pos[0], verb)
	return nil
}

type credentials struct {
	URL        string `json:"url"`
	User       string `json:"username"`
	Password   string `json:"password"`
	ROUser     string `json:"readOnlyUsername,omitempty"`
	ROPassword string `json:"readOnlyPassword,omitempty"`
}

func (a *app) loadCredentials(ctx context.Context, cl client.Client, t *target) (*credentials, error) {
	mode := a.targetAuthMode(ctx, cl, t)
	if mode != v1.AuthModeBasic {
		kind := "FileServer"
		if t.virtual() {
			kind = "virtual FileServer"
		}
		return nil, fmt.Errorf("%s %s/%s uses %s authMode and has no Basic Secret", kind, t.ns, t.nm, mode)
	}
	secName := config.SecretName(t.nm)
	if !t.virtual() {
		if t.fs.Spec.CredentialsSecretRef != nil {
			secName = t.fs.Spec.CredentialsSecretRef.Name
		}
	} else if err := a.ensureVirtualCredentials(ctx, cl, t); err != nil {
		return nil, err
	}
	sec := &corev1.Secret{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: t.ns, Name: secName}, sec); err != nil {
		return nil, err
	}
	user := string(sec.Data[corev1.BasicAuthUsernameKey])
	if user == "" {
		user = router.DefaultUser
	}
	pass := string(sec.Data[corev1.BasicAuthPasswordKey])
	if pass == "" {
		return nil, fmt.Errorf("secret %s/%s does not contain %q", t.ns, secName, corev1.BasicAuthPasswordKey)
	}
	roPass := string(sec.Data[v1.SecretReadOnlyPasswordKey])
	roUser := string(sec.Data[v1.SecretReadOnlyUsernameKey])
	if roPass != "" && roUser == "" {
		roUser = router.DefaultReadOnlyUser
	}
	return &credentials{URL: a.urlOf(ctx, cl, t), User: user, Password: pass, ROUser: roUser, ROPassword: roPass}, nil
}

func (a *app) cmdCreds(ctx context.Context, cl client.Client, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("creds", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	format := fsFlags.String("format", "table", "output format: table|env|curl|url|json")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return usageError{errors.New("creds requires <name>")}
	}
	t, err := a.resolve(ctx, cl, ns, pos[0])
	if err != nil {
		return err
	}
	creds, err := a.loadCredentials(ctx, cl, t)
	if err != nil {
		return err
	}
	base := strings.TrimSuffix(creds.URL, "/")
	f := *format
	if a.jsonOut {
		f = flagJSON
	}
	switch f {
	case flagJSON:
		return a.writeJSON(creds)
	case "url":
		_, _ = fmt.Fprintln(a.stdout, creds.URL)
	case "env":
		_, _ = fmt.Fprintf(a.stdout, "export FILESERVER_URL=%s\nexport FILESERVER_USER=%s\nexport FILESERVER_PASSWORD=%s\n",
			shellQuote(creds.URL), shellQuote(creds.User), shellQuote(creds.Password))
	case "curl":
		_, _ = fmt.Fprintf(a.stdout, "curl -u %s:%s %s/?format=json\n",
			shellQuote(creds.User), shellQuote(creds.Password), shellQuote(base))
	case "table":
		tw := tabwriter.NewWriter(a.stdout, 0, 4, 2, ' ', 0)
		_, _ = fmt.Fprintf(tw, "URL\t%s\nUSERNAME\t%s\nPASSWORD\t%s\n", creds.URL, creds.User, creds.Password)
		if creds.ROPassword != "" {
			_, _ = fmt.Fprintf(tw, "RO_USERNAME\t%s\nRO_PASSWORD\t%s\n", creds.ROUser, creds.ROPassword)
		}
		return tw.Flush()
	default:
		return usageError{fmt.Errorf("unsupported format %q (expected table, env, curl, url, or json)", f)}
	}
	return nil
}

func (a *app) cmdOpen(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("open", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	timeout := fsFlags.Duration("timeout", 90*time.Second, "wait timeout")
	browser := fsFlags.Bool("browser", false, "launch local web browser")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return usageError{errors.New("open requires <name>")}
	}
	t, err := a.wake(ctx, cl, restCfg, ns, pos[0], true, *timeout)
	if err != nil {
		return err
	}
	u := a.urlOf(ctx, cl, t)
	_, _ = fmt.Fprintf(a.stdout, "URL: %s\n", u)
	if creds, cerr := a.loadCredentials(ctx, cl, t); cerr == nil {
		_, _ = fmt.Fprintf(a.stdout, "curl -u %s:%s %s/?format=json\n",
			shellQuote(creds.User), shellQuote(creds.Password), shellQuote(strings.TrimSuffix(u, "/")))
	}
	if *browser && u != "" && a.openFn != nil {
		parsed, err := url.Parse(u)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return fmt.Errorf("refusing to open non-http(s) URL %q", u)
		}
		return a.openFn(u)
	}
	return nil
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'"
}
