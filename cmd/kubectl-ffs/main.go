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
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
)

type clientFactory func(kubeconfig, contextName string) (client.Client, string, error)

type app struct {
	stdout io.Writer
	stderr io.Writer
	now    func() time.Time
	poll   time.Duration
	openFn func(url string) error
	newCl  clientFactory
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
	s := clientgoscheme.Scheme
	if err := v1.AddToScheme(s); err != nil {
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
		stdout: os.Stdout,
		stderr: os.Stderr,
		now:    time.Now,
		poll:   500 * time.Millisecond,
		openFn: openBrowser,
		newCl:  defaultClientFactory,
	}
	os.Exit(a.run(context.Background(), os.Args[1:]))
}

func extractGlobalFlags(args []string) (globals, rest []string, err error) {
	valueFlags := map[string]bool{
		"kubeconfig": true,
		"context":    true,
		"namespace":  true,
		"n":          true,
	}
	boolFlags := map[string]bool{
		"all-namespaces": true,
		"A":              true,
	}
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
	_, _ = fmt.Fprintln(a.stderr, "Usage: kubectl-ffs [-n ns] [-A] <list|wake|suspend|resume|creds|open> [args]")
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

func (a *app) cmdList(ctx context.Context, cl client.Client, ns string, allNS bool, args []string) error {
	fsFlags := flag.NewFlagSet("list", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	allFlag := fsFlags.Bool("all-namespaces", allNS, "list across all namespaces")
	fsFlags.BoolVar(allFlag, "A", allNS, "list across all namespaces")
	if _, err := parseFlexibleFlags(fsFlags, args); err != nil {
		return err
	}
	list := &v1.FileServerList{}
	var opts []client.ListOption
	if !*allFlag {
		opts = append(opts, client.InNamespace(ns))
	}
	if err := cl.List(ctx, list, opts...); err != nil {
		return err
	}
	slices.SortFunc(list.Items, func(x, y v1.FileServer) int {
		if c := strings.Compare(x.Namespace, y.Namespace); c != 0 {
			return c
		}
		return strings.Compare(x.Name, y.Name)
	})
	tw := tabwriter.NewWriter(a.stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAMESPACE\tNAME\tPHASE\tVOLUMES\tURL\tLAST ACTIVE\tFLAGS")
	for i := range list.Items {
		item := &list.Items[i]
		vols := "-"
		if len(item.Status.Volumes) > 0 {
			vols = strings.Join(item.Status.Volumes, ",")
		}
		u := item.Status.URL
		if u == "" {
			u = "-"
		}
		last := "-"
		if item.Status.LastActiveTime != nil {
			last = item.Status.LastActiveTime.UTC().Format(time.RFC3339)
		}
		var flags []string
		if item.Spec.Suspend {
			flags = append(flags, "suspended")
		}
		if item.Spec.AlwaysOn {
			flags = append(flags, "always-on")
		}
		flagStr := "-"
		if len(flags) > 0 {
			flagStr = strings.Join(flags, ",")
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			item.Namespace, item.Name, item.Status.Phase, vols, u, last, flagStr)
	}
	return tw.Flush()
}

func (a *app) cmdWake(ctx context.Context, cl client.Client, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("wake", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	wait := fsFlags.Bool("wait", false, "wait until FileServer becomes Ready")
	timeout := fsFlags.Duration("timeout", 60*time.Second, "wait timeout")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("wake requires <name>")
	}
	name := pos[0]
	fs, err := a.wakeAndMaybeWait(ctx, cl, ns, name, *wait, *timeout)
	if err != nil {
		return err
	}
	if fs.Status.URL != "" {
		_, _ = fmt.Fprintf(a.stdout, "%s\n", fs.Status.URL)
	} else {
		_, _ = fmt.Fprintf(a.stdout, "%s/%s woken (%s)\n", fs.Namespace, fs.Name, fs.Status.Phase)
	}
	return nil
}

func (a *app) wakeAndMaybeWait(
	ctx context.Context, cl client.Client, ns, name string, wait bool, timeout time.Duration,
) (*v1.FileServer, error) {
	key := types.NamespacedName{Namespace: ns, Name: name}
	fs := &v1.FileServer{}
	if err := cl.Get(ctx, key, fs); err != nil {
		return nil, err
	}
	if fs.Spec.Suspend {
		return nil, fmt.Errorf("FileServer %s/%s is suspended; run 'kubectl-ffs resume %s' first", ns, name, name)
	}
	orig := fs.DeepCopy()
	if fs.Annotations == nil {
		fs.Annotations = make(map[string]string, 1)
	}
	fs.Annotations[v1.AnnotationLastActive] = a.now().UTC().Format(time.RFC3339)
	if err := cl.Patch(ctx, fs, client.MergeFrom(orig)); err != nil {
		return nil, err
	}
	if !wait || fs.Status.Phase == v1.FileServerReady {
		return fs, nil
	}
	deadline := a.now().Add(timeout)
	for {
		cur := &v1.FileServer{}
		if err := cl.Get(ctx, key, cur); err != nil {
			return nil, err
		}
		if cur.Spec.Suspend {
			return nil, fmt.Errorf("FileServer %s/%s is suspended", ns, name)
		}
		if cur.Status.Phase == v1.FileServerFailed {
			return nil, fmt.Errorf("FileServer %s/%s failed", ns, name)
		}
		if cur.Status.Phase == v1.FileServerReady {
			return cur, nil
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

func (a *app) cmdSetSuspend(ctx context.Context, cl client.Client, ns string, suspend bool, args []string) error {
	if len(args) != 1 {
		return errors.New("command requires <name>")
	}
	key := types.NamespacedName{Namespace: ns, Name: args[0]}
	fs := &v1.FileServer{}
	if err := cl.Get(ctx, key, fs); err != nil {
		return err
	}
	orig := fs.DeepCopy()
	fs.Spec.Suspend = suspend
	if err := cl.Patch(ctx, fs, client.MergeFrom(orig)); err != nil {
		return err
	}
	verb := "resumed"
	if suspend {
		verb = "suspended"
	}
	_, _ = fmt.Fprintf(a.stdout, "%s/%s %s\n", ns, args[0], verb)
	return nil
}

type credentials struct {
	URL        string
	User       string
	Password   string
	ROUser     string
	ROPassword string
}

func loadCredentials(ctx context.Context, cl client.Client, fs *v1.FileServer) (*credentials, error) {
	if fs.Spec.AuthMode == v1.AuthModeExternal {
		return nil, fmt.Errorf("FileServer %s/%s uses External authMode and has no Basic Secret", fs.Namespace, fs.Name)
	}
	secName := fs.Status.Secret
	if secName == "" && fs.Spec.CredentialsSecretRef != nil {
		secName = fs.Spec.CredentialsSecretRef.Name
	}
	if secName == "" {
		secName = config.SecretName(fs.Name)
	}
	sec := &corev1.Secret{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: fs.Namespace, Name: secName}, sec); err != nil {
		return nil, err
	}
	user := string(sec.Data[corev1.BasicAuthUsernameKey])
	if user == "" {
		user = "fileserver"
	}
	pass := string(sec.Data[corev1.BasicAuthPasswordKey])
	if pass == "" {
		return nil, fmt.Errorf("secret %s/%s does not contain %q", fs.Namespace, secName, corev1.BasicAuthPasswordKey)
	}
	roPass := string(sec.Data[v1.SecretReadOnlyPasswordKey])
	roUser := string(sec.Data[v1.SecretReadOnlyUsernameKey])
	if roPass != "" && roUser == "" {
		roUser = "fileserver-ro"
	}
	return &credentials{
		URL:        fs.Status.URL,
		User:       user,
		Password:   pass,
		ROUser:     roUser,
		ROPassword: roPass,
	}, nil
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
	fs := &v1.FileServer{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: pos[0]}, fs); err != nil {
		return err
	}
	creds, err := loadCredentials(ctx, cl, fs)
	if err != nil {
		return err
	}
	switch *format {
	case "url":
		_, _ = fmt.Fprintln(a.stdout, creds.URL)
	case "env":
		_, _ = fmt.Fprintf(a.stdout, "export FILESERVER_URL=%s\nexport FILESERVER_USER=%s\nexport FILESERVER_PASSWORD=%s\n",
			shellQuote(creds.URL), shellQuote(creds.User), shellQuote(creds.Password))
	case "curl":
		_, _ = fmt.Fprintf(a.stdout, "curl -u %s:%s %s/\n",
			shellQuote(creds.User), shellQuote(creds.Password), shellQuote(creds.URL))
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
	timeout := fsFlags.Duration("timeout", 60*time.Second, "wait timeout")
	browser := fsFlags.Bool("browser", false, "launch local web browser")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("open requires <name>")
	}
	fs, err := a.wakeAndMaybeWait(ctx, cl, ns, pos[0], true, *timeout)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(a.stdout, "URL: %s\n", fs.Status.URL)
	if fs.Spec.AuthMode != v1.AuthModeExternal {
		if creds, cerr := loadCredentials(ctx, cl, fs); cerr == nil {
			_, _ = fmt.Fprintf(a.stdout, "curl -u %s:%s %s/\n",
				shellQuote(creds.User), shellQuote(creds.Password), shellQuote(creds.URL))
		}
	}
	if *browser && fs.Status.URL != "" && a.openFn != nil {
		parsed, err := url.Parse(fs.Status.URL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return fmt.Errorf("refusing to open non-http(s) URL %q", fs.Status.URL)
		}
		return a.openFn(fs.Status.URL)
	}
	return nil
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'"
}
