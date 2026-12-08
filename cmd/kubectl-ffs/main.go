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

// Command kubectl-ffs manages on-demand FileServer instances from the command line.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/backend"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/controller"
	"github.com/scclabs/fileserver/internal/route"
	"github.com/scclabs/fileserver/internal/router"
)

type clientFactory func(kubeconfig, contextName string) (client.Client, string, error)

type app struct {
	stdout io.Writer
	stderr io.Writer
	now    func() time.Time
	poll   time.Duration
	openFn func(url string) error
	newCl  clientFactory
	// operatorNS and configName locate the operator config (to build URLs of virtual file servers).
	operatorNS, configName string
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

func defaultClientFactory(kubeconfig, contextName string) (client.Client, string, error) {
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
		return nil, "", err
	}
	ns, _, err := cc.Namespace()
	if err != nil || ns == "" {
		ns = "default"
	}
	s, err := newScheme()
	if err != nil {
		return nil, "", err
	}
	cl, err := client.New(restCfg, client.Options{Scheme: s})
	if err != nil {
		return nil, "", err
	}
	return cl, ns, nil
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
		stdout: os.Stdout, stderr: os.Stderr, now: time.Now, poll: 500 * time.Millisecond,
		openFn: openBrowser, newCl: defaultClientFactory,
	}
	os.Exit(a.run(context.Background(), os.Args[1:]))
}

func extractGlobalFlags(args []string) (globals, rest []string, err error) {
	valueFlags := map[string]bool{
		"kubeconfig": true, "context": true, "namespace": true, "n": true,
		"operator-namespace": true, "config-name": true,
	}
	boolFlags := map[string]bool{"all-namespaces": true, "A": true}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			rest = append(rest, args[i:]...)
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
		rest = append(rest, arg)
	}
	return globals, rest, nil
}

func (a *app) run(ctx context.Context, args []string) int {
	gf := flag.NewFlagSet("kubectl-ffs", flag.ContinueOnError)
	gf.SetOutput(a.stderr)
	kubeconfig := gf.String("kubeconfig", "", "path to kubeconfig file")
	kubecontext := gf.String("context", "", "kubeconfig context name")
	namespace := gf.String("namespace", "", "Kubernetes namespace")
	gf.StringVar(namespace, "n", "", "Kubernetes namespace")
	allNamespaces := gf.Bool("all-namespaces", false, "list across all namespaces")
	gf.BoolVar(allNamespaces, "A", false, "list across all namespaces")
	gf.StringVar(&a.operatorNS, "operator-namespace", "fileserver-system", "namespace of the operator config")
	gf.StringVar(&a.configName, "config-name", config.DefaultConfigMapName, "name of the operator config ConfigMap")

	globalArgs, rest, err := extractGlobalFlags(args)
	if err != nil {
		_, _ = fmt.Fprintf(a.stderr, "error: %v\n", err)
		return 2
	}
	if err := gf.Parse(globalArgs); err != nil {
		return 2
	}
	if len(rest) == 0 {
		a.printUsage()
		return 2
	}
	cl, defaultNS, err := a.newCl(*kubeconfig, *kubecontext)
	if err != nil {
		_, _ = fmt.Fprintf(a.stderr, "error: %v\n", err)
		return 1
	}
	ns := *namespace
	if ns == "" {
		ns = defaultNS
	}

	sub, subArgs := rest[0], rest[1:]
	switch sub {
	case "list":
		err = a.cmdList(ctx, cl, ns, *allNamespaces, subArgs)
	case "wake":
		err = a.cmdWake(ctx, cl, ns, subArgs)
	case "suspend":
		err = a.cmdSetSuspend(ctx, cl, ns, true, subArgs)
	case "resume":
		err = a.cmdSetSuspend(ctx, cl, ns, false, subArgs)
	case "creds":
		err = a.cmdCreds(ctx, cl, ns, subArgs)
	case "open":
		err = a.cmdOpen(ctx, cl, ns, subArgs)
	case "migrate":
		err = a.cmdMigrate(ctx, cl, ns, *allNamespaces, subArgs)
	default:
		a.printUsage()
		return 2
	}
	if err != nil {
		_, _ = fmt.Fprintf(a.stderr, "error: %v\n", err)
		return 1
	}
	return 0
}

func (a *app) printUsage() {
	_, _ = fmt.Fprintln(a.stderr, "Usage: kubectl-ffs [-n ns] [-A] <list|wake|suspend|resume|creds|open|migrate> [args]")
}

func parseFlexibleFlags(fs *flag.FlagSet, args []string) ([]string, error) {
	var pos []string
	cur := args
	for len(cur) > 0 {
		if err := fs.Parse(cur); err != nil {
			return nil, err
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

func (a *app) resolve(ctx context.Context, cl client.Client, ns, name string) (*target, error) {
	fs := &v1.FileServer{}
	err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, fs)
	if err == nil {
		return &target{fs: fs, ns: ns, nm: name}, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, err
	}
	claim, ok := strings.CutPrefix(name, v1.AutoFileServerPrefix)
	if !ok {
		return nil, fmt.Errorf("FileServer %s/%s not found", ns, name)
	}
	nsObj := &corev1.Namespace{}
	err = cl.Get(ctx, types.NamespacedName{Name: ns}, nsObj)
	if err == nil && nsObj.Labels[v1.LabelAutoFileServer] != "true" {
		return nil, fmt.Errorf("namespace %s is not labelled %s=true; %s is not served", ns, v1.LabelAutoFileServer, name)
	}
	pvc := &corev1.PersistentVolumeClaim{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: claim}, pvc); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("neither FileServer %s nor PersistentVolumeClaim %s exists in %s", name, claim, ns)
		}
		return nil, err
	}
	cfg, _ := a.platformConfig(ctx, cl)
	if !route.AutoServable(cfg, pvc) {
		return nil, fmt.Errorf("PVC %s/%s is not eligible for a virtual file server", ns, claim)
	}
	return &target{pvc: pvc, ns: ns, nm: name}, nil
}

func (a *app) urlOf(ctx context.Context, cl client.Client, t *target) string {
	if !t.virtual() {
		return t.fs.Status.URL
	}
	cfg, _ := a.platformConfig(ctx, cl)
	return config.URLFor(cfg, t.ns, t.nm, "")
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
	type row struct{ ns, name, kind, phase, vols, url, last, flags string }
	var rows []row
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
		last := "-"
		if item.Status.LastActiveTime != nil {
			last = item.Status.LastActiveTime.UTC().Format(time.RFC3339)
		}
		rows = append(rows, row{item.Namespace, item.Name, string(item.Status.ExecutionMode), string(item.Status.Phase),
			orDash(strings.Join(item.Status.Volumes, ",")), orDash(item.Status.URL), last, orDash(strings.Join(flags, ","))})
	}
	// Virtual per-claim file servers of labelled namespaces.
	cfg, _ := a.platformConfig(ctx, cl)
	nsList := &corev1.NamespaceList{}
	if err := cl.List(ctx, nsList, client.MatchingLabels{v1.LabelAutoFileServer: "true"}); err == nil {
		for _, n := range nsList.Items {
			if !*allFlag && n.Name != ns {
				continue
			}
			pvcs := &corev1.PersistentVolumeClaimList{}
			if err := cl.List(ctx, pvcs, client.InNamespace(n.Name)); err != nil {
				continue
			}
			for i := range pvcs.Items {
				pvc := &pvcs.Items[i]
				name := route.VirtualName(pvc.Name)
				if explicit[pvc.Namespace+"/"+name] || !route.AutoServable(cfg, pvc) {
					continue
				}
				last := orDash(pvc.Annotations[v1.AnnotationLastActive])
				rows = append(rows, row{pvc.Namespace, name, "virtual", "-", pvc.Name,
					orDash(config.URLFor(cfg, pvc.Namespace, name, "")), last, "-"})
			}
		}
	}
	slices.SortFunc(rows, func(x, y row) int {
		if c := strings.Compare(x.ns, y.ns); c != 0 {
			return c
		}
		return strings.Compare(x.name, y.name)
	})
	tw := tabwriter.NewWriter(a.stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAMESPACE\tNAME\tMODE\tPHASE\tVOLUMES\tURL\tLAST ACTIVE\tFLAGS")
	for _, r := range rows {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			r.ns, r.name, orDash(r.kind), orDash(r.phase), r.vols, r.url, r.last, r.flags)
	}
	return tw.Flush()
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func (a *app) cmdWake(ctx context.Context, cl client.Client, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("wake", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	wait := fsFlags.Bool("wait", false, "wait until the file server is ready")
	timeout := fsFlags.Duration("timeout", 90*time.Second, "wait timeout")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("wake requires <name>")
	}
	t, err := a.wake(ctx, cl, ns, pos[0], *wait, *timeout)
	if err != nil {
		return err
	}
	if u := a.urlOf(ctx, cl, t); u != "" {
		_, _ = fmt.Fprintln(a.stdout, u)
	} else {
		_, _ = fmt.Fprintf(a.stdout, "%s/%s woken\n", ns, pos[0])
	}
	return nil
}

func heartbeatPatch(now time.Time) client.Patch {
	return client.RawPatch(types.MergePatchType, fmt.Appendf(nil, `{"metadata":{"annotations":{%q:%q}}}`,
		v1.AnnotationLastActive, now.UTC().Format(time.RFC3339)))
}

func (a *app) wake(
	ctx context.Context, cl client.Client, ns, name string, wait bool, timeout time.Duration,
) (*target, error) {
	t, err := a.resolve(ctx, cl, ns, name)
	if err != nil {
		return nil, err
	}
	now := a.now().UTC().Truncate(time.Second)
	if t.virtual() {
		if err := cl.Patch(ctx, t.pvc, heartbeatPatch(now)); err != nil {
			return nil, err
		}
		if err := a.ensureVirtualCredentials(ctx, cl, t); err != nil {
			return nil, err
		}
		if wait {
			return t, a.waitPod(ctx, cl, t, timeout)
		}
		return t, nil
	}
	if t.fs.Spec.Suspend {
		return nil, fmt.Errorf("FileServer %s/%s is suspended; run 'kubectl-ffs resume %s' first", ns, name, name)
	}
	if err := cl.Patch(ctx, t.fs, heartbeatPatch(now)); err != nil {
		return nil, err
	}
	if !wait {
		return t, nil
	}
	key := types.NamespacedName{Namespace: ns, Name: name}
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
			return nil, fmt.Errorf("FileServer %s/%s is suspended", ns, name)
		case seen && cur.Status.Phase == v1.FileServerFailed:
			msg := ""
			if c := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady); c != nil {
				msg = ": " + c.Message
			}
			return nil, fmt.Errorf("FileServer %s/%s failed%s", ns, name, msg)
		case seen && cur.Status.Phase == v1.FileServerReady:
			t.fs = cur
			return t, nil
		}
		if !a.now().Before(deadline) {
			return nil, fmt.Errorf("timed out waiting for FileServer %s/%s (phase=%s)", ns, name, cur.Status.Phase)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(a.poll):
		}
	}
}

// waitPod waits for the backend Pod of a virtual file server when it needs one.
func (a *app) waitPod(ctx context.Context, cl client.Client, t *target, timeout time.Duration) error {
	if cfg, ok := a.platformConfig(ctx, cl); ok {
		var pv *corev1.PersistentVolume
		if t.pvc.Spec.VolumeName != "" {
			pv = &corev1.PersistentVolume{}
			if err := cl.Get(ctx, types.NamespacedName{Name: t.pvc.Spec.VolumeName}, pv); err != nil {
				pv = nil
			}
		}
		if rt := route.CompileVirtual(cfg, t.pvc, pv); rt != nil && rt.Mode == v1.ExecutionModeShared {
			return nil // served in-process by the router: no Pod to wait for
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
			return nil // cannot observe Pods: the router wakes it on the first request anyway
		case !apierrors.IsNotFound(err):
			return err
		}
		if !a.now().Before(deadline) {
			// Shared-pool volumes never get a Pod; the router serves them directly.
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(a.poll):
		}
	}
}

func (a *app) ensureVirtualCredentials(ctx context.Context, cl client.Client, t *target) error {
	cfg, _ := a.platformConfig(ctx, cl)
	if cfg.FileServer.DefaultAuthMode == string(v1.AuthModeExternal) {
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
		return errors.New("command requires <name>")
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
	_, _ = fmt.Fprintf(a.stdout, "%s/%s %s\n", ns, pos[0], verb)
	return nil
}

type credentials struct {
	URL, User, Password, ROUser, ROPassword string
}

func (a *app) loadCredentials(ctx context.Context, cl client.Client, t *target) (*credentials, error) {
	secName := config.SecretName(t.nm)
	if !t.virtual() {
		if t.fs.Spec.AuthMode == v1.AuthModeExternal {
			return nil, fmt.Errorf("FileServer %s/%s uses External authMode and has no Basic Secret", t.ns, t.nm)
		}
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
	format := fsFlags.String("format", "table", "output format: table|env|curl|rclone|url")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("creds requires <name>")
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
	switch *format {
	case "url":
		_, _ = fmt.Fprintln(a.stdout, creds.URL)
	case "env":
		_, _ = fmt.Fprintf(a.stdout, "export FILESERVER_URL=%s\nexport FILESERVER_USER=%s\nexport FILESERVER_PASSWORD=%s\n",
			shellQuote(creds.URL), shellQuote(creds.User), shellQuote(creds.Password))
	case "curl":
		_, _ = fmt.Fprintf(a.stdout, "curl -u %s:%s %s/\n",
			shellQuote(creds.User), shellQuote(creds.Password), shellQuote(base))
	case "rclone":
		_, _ = fmt.Fprintf(a.stdout,
			"rclone lsd :webdav: --webdav-url=%s --webdav-vendor=other "+
				"--webdav-user=%s --webdav-pass=\"$(rclone obscure %s)\"\n",
			shellQuote(creds.URL), shellQuote(creds.User), shellQuote(creds.Password))
	case "table":
		tw := tabwriter.NewWriter(a.stdout, 0, 4, 2, ' ', 0)
		_, _ = fmt.Fprintf(tw, "URL\t%s\nUSERNAME\t%s\nPASSWORD\t%s\n", creds.URL, creds.User, creds.Password)
		if creds.ROPassword != "" {
			_, _ = fmt.Fprintf(tw, "RO_USERNAME\t%s\nRO_PASSWORD\t%s\n", creds.ROUser, creds.ROPassword)
		}
		return tw.Flush()
	default:
		return fmt.Errorf("unsupported format %q (expected table, env, curl, rclone, or url)", *format)
	}
	return nil
}

func (a *app) cmdOpen(ctx context.Context, cl client.Client, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("open", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	timeout := fsFlags.Duration("timeout", 90*time.Second, "wait timeout")
	browser := fsFlags.Bool("browser", false, "launch local web browser")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("open requires <name>")
	}
	t, err := a.wake(ctx, cl, ns, pos[0], true, *timeout)
	if err != nil {
		return err
	}
	u := a.urlOf(ctx, cl, t)
	_, _ = fmt.Fprintf(a.stdout, "URL: %s\n", u)
	if creds, cerr := a.loadCredentials(ctx, cl, t); cerr == nil {
		_, _ = fmt.Fprintf(a.stdout, "curl -u %s:%s %s/\n",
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

// legacyName is the managed-by and component label value of v0.x objects.
const (
	legacyName         = "fileserver"
	gatewayGroup       = "gateway.networking.k8s.io"
	kindReferenceGrant = "ReferenceGrant"
)

// legacyKinds are the objects v0.x created per file server.
var legacyKinds = []schema.GroupVersionKind{
	{Group: "apps", Version: "v1", Kind: "Deployment"},
	{Group: "", Version: "v1", Kind: "Service"},
	{Group: "networking.k8s.io", Version: "v1", Kind: "NetworkPolicy"},
	{Group: gatewayGroup, Version: "v1", Kind: "HTTPRoute"},
	{Group: gatewayGroup, Version: "v1", Kind: kindReferenceGrant},
	{Group: gatewayGroup, Version: "v1beta1", Kind: kindReferenceGrant},
	{Group: "agentgateway.dev", Version: "v1alpha1", Kind: "AgentgatewayPolicy"},
	{Group: "gateway.envoyproxy.io", Version: "v1alpha1", Kind: "SecurityPolicy"},
}

// cmdMigrate removes the objects of v0.x: per-file-server Deployments,
// Services, HTTPRoutes, NetworkPolicies, ReferenceGrants and gateway auth
// policies, and the pvc-* FileServers v0.x created for claims (now virtual).
func (a *app) cmdMigrate(ctx context.Context, cl client.Client, ns string, allNS bool, args []string) error {
	fsFlags := flag.NewFlagSet("migrate", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	dryRun := fsFlags.Bool("dry-run", false, "only print what would be deleted")
	allFlag := fsFlags.Bool("all-namespaces", allNS, "migrate every namespace")
	fsFlags.BoolVar(allFlag, "A", allNS, "migrate every namespace")
	if _, err := parseFlexibleFlags(fsFlags, args); err != nil {
		return err
	}
	var opts []client.ListOption
	if !*allFlag {
		opts = append(opts, client.InNamespace(ns))
	}
	legacy := client.MatchingLabels{"app.kubernetes.io/managed-by": legacyName, "app.kubernetes.io/component": legacyName}
	del := func(o client.Object, kind string) error {
		_, _ = fmt.Fprintf(a.stdout, "delete %s %s/%s\n", kind, o.GetNamespace(), o.GetName())
		if *dryRun {
			return nil
		}
		return client.IgnoreNotFound(cl.Delete(ctx, o, client.PropagationPolicy(metav1.DeletePropagationBackground)))
	}
	seen := map[string]bool{} // a kind served at two versions is listed twice
	for _, gvk := range legacyKinds {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(gvk.GroupVersion().WithKind(gvk.Kind + "List"))
		lopts := append(slices.Clone(opts), legacy)
		if gvk.Kind == kindReferenceGrant {
			lopts = append(slices.Clone(opts), client.MatchingLabels{"app.kubernetes.io/managed-by": legacyName})
		}
		if err := cl.List(ctx, list, lopts...); err != nil {
			if meta.IsNoMatchError(err) || apierrors.IsNotFound(err) {
				continue
			}
			return fmt.Errorf("list %s: %w", gvk.Kind, err)
		}
		for i := range list.Items {
			id := gvk.Kind + "/" + list.Items[i].GetNamespace() + "/" + list.Items[i].GetName()
			if seen[id] {
				continue
			}
			seen[id] = true
			if err := del(&list.Items[i], gvk.Kind); err != nil {
				return err
			}
		}
	}
	fsList := &v1.FileServerList{}
	if err := cl.List(ctx, fsList, opts...); err != nil {
		return err
	}
	for i := range fsList.Items {
		fs := &fsList.Items[i]
		if !strings.HasPrefix(fs.Name, v1.AutoFileServerPrefix) {
			continue
		}
		for _, ref := range fs.OwnerReferences {
			if ref.Kind == "PersistentVolumeClaim" && ref.APIVersion == "v1" {
				if err := del(fs, "FileServer"); err != nil {
					return err
				}
				break
			}
		}
	}
	return nil
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'"
}
