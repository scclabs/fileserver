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

package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/backend"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/controller"
	"github.com/scclabs/fileserver/internal/metrics"
	"github.com/scclabs/fileserver/internal/router"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1.AddToScheme(scheme))
}

// routerRunnable serves on every replica, leader or not.
type routerRunnable struct {
	run func(context.Context) error
}

func (r routerRunnable) Start(ctx context.Context) error { return r.run(ctx) }
func (routerRunnable) NeedLeaderElection() bool          { return false }

func main() {
	if len(os.Args) > 1 && os.Args[1] == "serve" {
		ctrl.SetLogger(zap.New())
		if err := backend.Serve(ctrl.SetupSignalHandler()); err != nil {
			fmt.Fprintln(os.Stderr, "serve:", err)
			os.Exit(1)
		}
		return
	}

	var (
		metricsAddr, probeAddr, routerAddr  string
		configNamespace, configName         string
		enableLeaderElection, secureMetrics bool
		enableHTTP2, enableController       bool
		shardCount, shardIndex              int
		wakeTimeout                         time.Duration
	)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.StringVar(&routerAddr, "router-bind-address", ":8082",
		"The address the file server router binds to, or 0 to disable the router on this replica.")
	flag.BoolVar(&enableController, "controller", true, "Run the (leader-elected) controllers on this replica.")
	flag.StringVar(&configNamespace, "config-namespace", os.Getenv("POD_NAMESPACE"),
		"The namespace of the operator config ConfigMap. Defaults to the POD_NAMESPACE environment variable.")
	flag.StringVar(&configName, "config-name", config.DefaultConfigMapName, "The name of the operator config ConfigMap.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for the controllers. The router always runs on every replica.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false, "If set, HTTP/2 will be enabled for the metrics server")
	flag.IntVar(&shardCount, "shard-count", 1, "Number of controller shards (namespaces are hashed onto shards).")
	flag.IntVar(&shardIndex, "shard-index", 0, "The controller shard this replica set owns (0 ≤ index < shard-count).")
	flag.DurationVar(&wakeTimeout, "wake-timeout", 90*time.Second, "How long a request waits for a backend Pod to start.")
	opts := zap.Options{}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	if configNamespace == "" {
		setupLog.Error(nil, "The config namespace is not set; pass --config-namespace or set POD_NAMESPACE")
		os.Exit(1)
	}
	if shardCount < 1 || shardIndex < 0 || shardIndex >= shardCount {
		setupLog.Error(nil, "Invalid sharding", "shardCount", shardCount, "shardIndex", shardIndex)
		os.Exit(1)
	}
	if wakeTimeout <= 0 {
		setupLog.Error(nil, "Invalid wake timeout", "wakeTimeout", wakeTimeout)
		os.Exit(1)
	}

	// HTTP/2 is disabled unless asked for (Stream Cancellation and Rapid Reset CVEs).
	var tlsOpts []func(*tls.Config)
	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) { c.NextProtos = []string{"http/1.1"} })
	}
	metricsServerOptions := metricsserver.Options{BindAddress: metricsAddr, SecureServing: secureMetrics, TLSOpts: tlsOpts}
	if secureMetrics {
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	restCfg := ctrl.GetConfigOrDie()
	if restCfg.QPS == 0 {
		restCfg.QPS = 50
	}
	if restCfg.Burst == 0 {
		restCfg.Burst = 100
	}
	leaseID := "fileserver.scclabs.dev"
	if shardCount > 1 {
		leaseID = fmt.Sprintf("fileserver.scclabs.dev-shard-%d", shardIndex)
	}
	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme:                        scheme,
		Cache:                         controller.CacheOptions(configNamespace),
		Metrics:                       metricsServerOptions,
		HealthProbeBindAddress:        probeAddr,
		LeaderElection:                enableLeaderElection,
		LeaderElectionID:              leaseID,
		LeaderElectionReleaseOnCancel: true,
		GracefulShutdownTimeout:       new(shutdownTimeout),
	})
	if err != nil {
		setupLog.Error(err, "Failed to create manager")
		os.Exit(1)
	}

	ctx := ctrl.SetupSignalHandler()
	loader := &config.Loader{Reader: mgr.GetClient(), Namespace: configNamespace, Name: configName}
	collector := metrics.NewCollector(nil)
	seed, err := backend.LoadSeed(ctx, mgr.GetClient(), mgr.GetAPIReader(), configNamespace)
	if err != nil {
		setupLog.Error(err, "Failed to load the backend token seed")
		os.Exit(1)
	}
	backends := &backend.Manager{Client: mgr.GetClient(), Reader: mgr.GetClient(), Seed: seed}
	shard := controller.Shard{Count: shardCount, Index: shardIndex}

	if enableController {
		if err := (&controller.FileServerReconciler{
			Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Config: loader, Backends: backends,
			Recorder: mgr.GetEventRecorder("fileserver-controller"), Metrics: collector, Shard: shard,
		}).SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create controller", "controller", "fileserver")
			os.Exit(1)
		}
		if err := (&controller.BackendReconciler{
			Client: mgr.GetClient(), Config: loader, Backends: backends, Metrics: collector, Shard: shard,
		}).SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create controller", "controller", "backend")
			os.Exit(1)
		}
		if err := (&controller.AutoProvisionReconciler{
			Client: mgr.GetClient(), Config: loader, Recorder: mgr.GetEventRecorder("fileserver-autoprovision"),
			Shard: shard, OperatorNamespace: configNamespace,
		}).SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create controller", "controller", "autoprovision")
			os.Exit(1)
		}
	}

	readyz := healthz.Ping
	if routerAddr != "" && routerAddr != "0" {
		check, err := setupRouter(ctx, mgr, routerOptions{
			loader: loader, backends: backends, metrics: collector,
			configNamespace: configNamespace, addr: routerAddr, wakeTimeout: wakeTimeout,
		})
		if err != nil {
			setupLog.Error(err, "Failed to set up the router")
			os.Exit(1)
		}
		readyz = check
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", readyz); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctx); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

var _ manager.Runnable = routerRunnable{}

// The router drains requests in flight for drainTimeout; both fit the chart's
// default terminationGracePeriodSeconds of 60.
const (
	drainTimeout    = 55 * time.Second
	shutdownTimeout = 58 * time.Second
)

type routerOptions struct {
	loader          *config.Loader
	backends        *backend.Manager
	metrics         *metrics.Collector
	configNamespace string
	addr            string
	wakeTimeout     time.Duration
}

// setupRouter registers the route compiler and the router server, which
// serve on every replica; it returns the router's readiness check.
func setupRouter(ctx context.Context, mgr ctrl.Manager, o routerOptions) (healthz.Checker, error) {
	loader, backends, collector := o.loader, o.backends, o.metrics
	configNamespace, routerAddr, wakeTimeout := o.configNamespace, o.addr, o.wakeTimeout
	index := router.NewIndex()
	creds := &router.CredentialStore{}
	inf, err := mgr.GetCache().GetInformer(ctx, &corev1.Secret{})
	if err != nil {
		return nil, fmt.Errorf("watch credentials secrets: %w", err)
	}
	key := func(o any) (string, *corev1.Secret) {
		if d, ok := o.(toolscache.DeletedFinalStateUnknown); ok {
			o = d.Obj
		}
		s, ok := o.(*corev1.Secret)
		if !ok {
			return "", nil
		}
		return s.Namespace + "/" + s.Name, s
	}
	reg, err := inf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(o any) {
			if k, s := key(o); k != "" {
				creds.Set(k, s)
			}
		},
		UpdateFunc: func(_, o any) {
			if k, s := key(o); k != "" {
				creds.Set(k, s)
			}
		},
		DeleteFunc: func(o any) {
			if k, _ := key(o); k != "" {
				creds.Set(k, nil)
			}
		},
	})
	if err != nil {
		return nil, fmt.Errorf("watch credentials secrets: %w", err)
	}
	compiler := &router.Compiler{Client: mgr.GetClient(), Config: loader, Index: index, ConfigNamespace: configNamespace}
	if err := compiler.SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("create router controller: %w", err)
	}
	srv := &router.Server{
		Index: index, Config: loader, Reader: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Client: mgr.GetClient(),
		Backends: backends, Credentials: creds, Metrics: collector,
		Log: ctrl.Log.WithName("router"), WakeTimeout: wakeTimeout, DrainTimeout: drainTimeout,
	}
	srv.Init()
	if err := mgr.Add(routerRunnable{run: func(ctx context.Context) error {
		if !mgr.GetCache().WaitForCacheSync(ctx) {
			return fmt.Errorf("cache did not sync")
		}
		// The cache syncs before its handlers have seen the initial Secrets.
		if !toolscache.WaitForCacheSync(ctx.Done(), reg.HasSynced) {
			return fmt.Errorf("credentials did not sync")
		}
		if err := compiler.CompileAll(ctx); err != nil {
			return fmt.Errorf("compile routes: %w", err)
		}
		srv.MarkReady()
		setupLog.Info("Router serving", "address", routerAddr)
		return srv.Run(ctx, routerAddr)
	}}); err != nil {
		return nil, fmt.Errorf("add router: %w", err)
	}
	return srv.Ready, nil
}
