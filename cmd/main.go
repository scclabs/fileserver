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

// Command manager runs the FileServer operator: one dufs file server per
// namespace, scaled to zero while idle.
package main

import (
	"crypto/tls"
	"flag"
	"os"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that the manager can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/activator"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/controller"
	"github.com/scclabs/fileserver/internal/metrics"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1.AddToScheme(scheme))
	utilruntime.Must(gwv1.Install(scheme))
}

func main() {
	var metricsAddr string
	var probeAddr string
	var activatorAddr string
	var configNamespace string
	var configName string
	var enableLeaderElection bool
	var secureMetrics bool
	var enableHTTP2 bool
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.StringVar(&activatorAddr, "activator-bind-address", "0",
		"The address the scale-from-zero activator binds to (e.g. :8082), or 0 to disable.")
	flag.StringVar(&configNamespace, "config-namespace", os.Getenv("POD_NAMESPACE"),
		"The namespace of the operator config ConfigMap. Defaults to the POD_NAMESPACE environment variable.")
	flag.StringVar(&configName, "config-name", config.DefaultConfigMapName, "The name of the operator config ConfigMap.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics server")
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	if configNamespace == "" {
		setupLog.Error(nil, "The config namespace is not set; pass --config-namespace or set POD_NAMESPACE")
		os.Exit(1)
	}

	// HTTP/2 is disabled unless asked for, to be safe from the HTTP/2 Stream
	// Cancellation and Rapid Reset CVEs. See:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	var tlsOpts []func(*tls.Config)
	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) {
			setupLog.Info("Disabling HTTP/2")
			c.NextProtos = []string{"http/1.1"}
		})
	}

	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}
	if secureMetrics {
		// Protects the metrics endpoint with authn/authz; see
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/metrics/filters
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	restCfg := ctrl.GetConfigOrDie()
	if restCfg.QPS == 0 {
		restCfg.QPS = 50
	}
	if restCfg.Burst == 0 {
		restCfg.Burst = 100
	}
	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme:                 scheme,
		Cache:                  controller.CacheOptions(configNamespace),
		Metrics:                metricsServerOptions,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "fileserver.scclabs.dev",
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	clientset, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		setupLog.Error(err, "Failed to create clientset")
		os.Exit(1)
	}
	loader := &config.Loader{Reader: mgr.GetAPIReader(), Namespace: configNamespace, Name: configName}
	collector := metrics.NewCollector(nil)

	signalCtx := ctrl.SetupSignalHandler()

	var inFlight controller.InFlightChecker
	if activatorAddr != "" && activatorAddr != "0" {
		actSrv := activator.NewServer(activator.Options{
			Client:      mgr.GetClient(),
			Config:      loader,
			Metrics:     collector,
			BindAddress: activatorAddr,
			CacheTTL:    5 * time.Second,
		})
		inFlight = actSrv.Tracker()
		inf, err := mgr.GetCache().GetInformer(signalCtx, &v1.FileServer{})
		if err != nil {
			setupLog.Error(err, "Failed to register activator route cache informer")
			os.Exit(1)
		}
		if _, err := inf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
			AddFunc:    func(any) { actSrv.InvalidateRoutes() },
			UpdateFunc: func(any, any) { actSrv.InvalidateRoutes() },
			DeleteFunc: func(any) { actSrv.InvalidateRoutes() },
		}); err != nil {
			setupLog.Error(err, "Failed to attach activator route cache handler")
			os.Exit(1)
		}
		if err := mgr.Add(actSrv); err != nil {
			setupLog.Error(err, "Failed to register activator server")
			os.Exit(1)
		}
	}

	if err := (&controller.FileServerReconciler{
		Client:            mgr.GetClient(),
		APIReader:         mgr.GetAPIReader(),
		Scheme:            mgr.GetScheme(),
		Config:            loader,
		Activity:          controller.LogActivity(clientset),
		Recorder:          mgr.GetEventRecorder("fileserver-controller"),
		InFlight:          inFlight,
		Metrics:           collector,
		OperatorNamespace: configNamespace,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "fileserver")
		os.Exit(1)
	}

	if err := (&controller.VolumeReconciler{
		Client: mgr.GetClient(),
		Config: loader,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "volume")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(signalCtx); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
