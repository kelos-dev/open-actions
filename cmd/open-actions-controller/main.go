package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	"github.com/kelos-dev/open-actions/internal/artifact"
	"github.com/kelos-dev/open-actions/internal/controller"
	"github.com/kelos-dev/open-actions/internal/endpointurl"
	githubclient "github.com/kelos-dev/open-actions/internal/github"
	"github.com/kelos-dev/open-actions/internal/gitrepository"
	"github.com/kelos-dev/open-actions/internal/kubescope"
	actionmetrics "github.com/kelos-dev/open-actions/internal/metrics"
	githubwebhook "github.com/kelos-dev/open-actions/internal/webhook"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/selection"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/leaderelection"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	controllermetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

type webhookServer struct {
	server *http.Server
	logger *slog.Logger
	ready  atomic.Bool
}

func (s *webhookServer) Start(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.server.Addr)
	if err != nil {
		return err
	}
	s.ready.Store(true)
	defer s.ready.Store(false)
	go func() {
		<-ctx.Done()
		shutdownContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = s.server.Shutdown(shutdownContext)
	}()
	s.logger.Info("starting GitHub webhook server", "address", listener.Addr().String())
	if err := s.server.Serve(listener); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func (s *webhookServer) NeedLeaderElection() bool {
	return false
}

func (s *webhookServer) Readiness(_ *http.Request) error {
	if !s.ready.Load() {
		return fmt.Errorf("GitHub webhook server is not ready")
	}
	return nil
}

func main() {
	if err := runManager(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runManager(arguments []string) error {
	flags := flag.NewFlagSet("open-actions-controller", flag.ContinueOnError)
	metricsAddress := flags.String("metrics-bind-address", ":8082", "Address used by the metrics endpoint")
	healthAddress := flags.String("health-probe-bind-address", ":8081", "Address used by health probes")
	webhookAddress := flags.String("webhook-bind-address", ":8080", "Address used by the GitHub webhook endpoint (0 disables GitHub webhooks)")
	cacheEnabled := flags.Bool("cache-enabled", true, "Enable workflow cache credentials when the artifact service is configured")
	issuerURL := flags.String("oidc-issuer", "", "Public HTTPS origin for job identity tokens")
	oidcKeyFile := flags.String("oidc-signing-key-file", "", "Path to a dedicated RSA private key for job identity tokens")
	var oidcAudiences []string
	flags.Func("oidc-audience", "Allowed OIDC audience (repeat for multiple audiences)", func(value string) error {
		oidcAudiences = append(oidcAudiences, value)
		return nil
	})
	artifactServiceURL := flags.String("artifact-service-url", "", "Artifact service origin exposed to workflow jobs; omit to disable artifacts")
	artifactSigningKeyFile := flags.String("artifact-signing-key-file", "", "File containing the artifact credential signing key; required with artifact-service-url")
	artifactMaxRetentionDays := flags.Int("artifact-max-retention-days", 30, "Maximum artifact retention in days")
	watchNamespace := kubescope.WatchNamespaceFlag(flags)
	githubAPIURL := flags.String("github-api-url", "https://api.github.com/", "Base URL for the GitHub API")
	githubServerURL := flags.String("github-server-url", "https://github.com", "GitHub web-server URL exposed to workflows")
	actionCloneBaseURL := flags.String("action-clone-base-url", "", "Base URL used to clone external action repositories; defaults to the GitHub server URL")
	consoleURL := flags.String("console-url", "", "Public URL for the Open Actions Console")
	maxJobTimeout := flags.Duration("max-job-timeout", 6*time.Hour, "Maximum workflow job execution timeout")
	var workflowRunTTLSecondsAfterFinished *int32
	flags.Func("workflow-run-ttl-seconds-after-finished", "Default spec.ttlSecondsAfterFinished for generated WorkflowRuns; omit the flag to retain them indefinitely", func(value string) error {
		seconds, err := strconv.ParseInt(value, 10, 32)
		if err != nil || seconds < 0 {
			return fmt.Errorf("must be an integer between 0 and %d", int64(1<<31-1))
		}
		parsed := int32(seconds)
		workflowRunTTLSecondsAfterFinished = &parsed
		return nil
	})
	workers := flags.Int("workers", 4, "Maximum concurrent reconciliations per controller")
	leaderElection := flags.Bool("leader-elect", false, "Use leader election for the controller manager")
	eventsEnabled := flags.Bool("events-enabled", true, "Record Kubernetes Events for reconciliation and leader election")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	if *workers < 1 {
		return errors.New("--workers must be positive")
	}
	if *maxJobTimeout < time.Minute || *maxJobTimeout%time.Minute != 0 {
		return fmt.Errorf("max job timeout must be a positive whole number of minutes")
	}
	normalizedGitHubAPIURL, err := githubclient.NormalizeAPIURL(*githubAPIURL)
	if err != nil {
		return err
	}
	normalizedGitHubServerURL, err := githubclient.NormalizeServerURL(*githubServerURL)
	if err != nil {
		return err
	}
	normalizedActionCloneBaseURL, err := normalizeActionCloneBaseURL(*actionCloneBaseURL, normalizedGitHubServerURL)
	if err != nil {
		return err
	}
	normalizedConsoleURL := ""
	if *consoleURL != "" {
		normalizedConsoleURL, err = endpointurl.NormalizeOrigin(*consoleURL, "Console URL")
		if err != nil {
			return err
		}
	}
	var issuer *controller.OIDCIssuer
	if *issuerURL != "" || *oidcKeyFile != "" || len(oidcAudiences) > 0 {
		if *issuerURL == "" || *oidcKeyFile == "" || len(oidcAudiences) == 0 {
			return errors.New("oidc-issuer, oidc-signing-key-file and oidc-audience must be specified together")
		}
		if *webhookAddress == "0" {
			return errors.New("OIDC requires the webhook listener")
		}
		privateKey, err := os.ReadFile(*oidcKeyFile)
		if err != nil {
			return fmt.Errorf("read OIDC signing key: %w", err)
		}
		issuer, err = controller.NewOIDCIssuer(*issuerURL, privateKey, oidcAudiences)
		if err != nil {
			return err
		}
	}
	normalizedArtifactServiceURL := ""
	var artifactTokens *artifact.TokenCodec
	if (*artifactServiceURL == "") != (*artifactSigningKeyFile == "") {
		return errors.New("artifact-service-url and artifact-signing-key-file must be specified together")
	}
	if *artifactServiceURL != "" {
		normalizedArtifactServiceURL, err = endpointurl.NormalizeOrigin(*artifactServiceURL, "Artifact service URL")
		if err != nil {
			return err
		}
		if *artifactMaxRetentionDays < 1 || *artifactMaxRetentionDays > 3650 {
			return errors.New("artifact maximum retention must be between 1 and 3650 days")
		}
		signingKey, err := os.ReadFile(*artifactSigningKeyFile)
		if err != nil {
			return fmt.Errorf("read artifact signing key: %w", err)
		}
		artifactTokens, err = artifact.NewTokenCodec(signingKey)
		if err != nil {
			return err
		}
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zap.Options{Development: false})))
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return fmt.Errorf("add Kubernetes types to scheme: %w", err)
	}
	if err := actionsv1alpha1.AddToScheme(scheme); err != nil {
		return fmt.Errorf("add actions API to scheme: %w", err)
	}
	gitRepository, err := gitrepository.NewClient(normalizedGitHubServerURL)
	if err != nil {
		return err
	}
	configuration, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("load Kubernetes configuration: %w", err)
	}
	controllerManager, err := newControllerManager(configuration, ctrl.Options{
		Controller: config.Controller{MaxConcurrentReconciles: *workers},
		Scheme:     scheme,
		Cache:      controllerCacheOptions(*watchNamespace),
		Client: client.Options{Cache: &client.CacheOptions{
			DisableFor: []client.Object{&corev1.Secret{}},
		}},
		Metrics:                 metricsserver.Options{BindAddress: *metricsAddress},
		HealthProbeBindAddress:  *healthAddress,
		LeaderElection:          *leaderElection,
		LeaderElectionID:        "open-actions.actions.kelos.dev",
		LeaderElectionNamespace: *watchNamespace,
	}, *eventsEnabled)
	if err != nil {
		return fmt.Errorf("create controller manager: %w", err)
	}
	metrics, err := actionmetrics.New(controllermetrics.Registry)
	if err != nil {
		return fmt.Errorf("register metrics: %w", err)
	}
	github, err := githubclient.NewClientWithMetrics(normalizedGitHubAPIURL, nil, metrics.GitHubAPIRequest)
	if err != nil {
		return err
	}
	webhookDisabled := *webhookAddress == "0"
	if err := (&controller.ProjectReconciler{
		WebhookDisabled: webhookDisabled,
		Client:          controllerManager.GetClient(),
		APIReader:       controllerManager.GetAPIReader(),
		Recorder:        controllerManager.GetEventRecorder("project-controller"),
	}).SetupWithManager(controllerManager); err != nil {
		return fmt.Errorf("configure Project controller: %w", err)
	}
	schedules := &controller.ScheduleReconciler{
		WebhookDisabled:                    webhookDisabled,
		Client:                             controllerManager.GetClient(),
		APIReader:                          controllerManager.GetAPIReader(),
		GitHub:                             github,
		Logger:                             logger,
		WorkflowRunTTLSecondsAfterFinished: workflowRunTTLSecondsAfterFinished,
	}
	if err := schedules.SetupWithManager(controllerManager); err != nil {
		return fmt.Errorf("configure workflow schedule controller: %w", err)
	}
	if err := (&controller.WorkflowRunReconciler{
		Client:             controllerManager.GetClient(),
		APIReader:          controllerManager.GetAPIReader(),
		GitHub:             github,
		GitRepository:      gitRepository,
		GitHubAPIBase:      normalizedGitHubAPIURL,
		GitHubServerURL:    normalizedGitHubServerURL,
		ActionCloneBaseURL: normalizedActionCloneBaseURL,
		ConsoleURL:         normalizedConsoleURL,
		MaxJobTimeout:      *maxJobTimeout,
		Recorder:           controllerManager.GetEventRecorder("workflowrun-controller"),
		Metrics:            metrics,
	}).SetupWithManager(controllerManager); err != nil {
		return fmt.Errorf("configure WorkflowRun controller: %w", err)
	}
	if err := (&controller.GitHubStatusReconciler{
		Client:     controllerManager.GetClient(),
		APIReader:  controllerManager.GetAPIReader(),
		GitHub:     github,
		ConsoleURL: normalizedConsoleURL,
		Recorder:   controllerManager.GetEventRecorder("github-status-controller"),
	}).SetupWithManager(controllerManager); err != nil {
		return fmt.Errorf("configure GitHub status controller: %w", err)
	}
	if err := (&controller.RunnerReconciler{
		Client:                   controllerManager.GetClient(),
		APIReader:                controllerManager.GetAPIReader(),
		GitHub:                   github,
		MaxJobTimeout:            *maxJobTimeout,
		Recorder:                 controllerManager.GetEventRecorder("runner-controller"),
		ArtifactResultsURL:       normalizedArtifactServiceURL,
		ArtifactMaxRetentionDays: *artifactMaxRetentionDays,
		CacheEnabled:             *cacheEnabled,
		ArtifactTokens:           artifactTokens,
		OIDC:                     issuer,
		Metrics:                  metrics,
	}).SetupWithManager(controllerManager); err != nil {
		return fmt.Errorf("configure Runner controller: %w", err)
	}
	if err := (&controller.RunnerSetReconciler{
		Client:    controllerManager.GetClient(),
		APIReader: controllerManager.GetAPIReader(),
	}).SetupWithManager(controllerManager); err != nil {
		return fmt.Errorf("configure RunnerSet controller: %w", err)
	}
	if webhookDisabled {
		if err := controllerManager.AddReadyzCheck("ready", healthz.Ping); err != nil {
			return err
		}
	} else {
		if err := (&githubwebhook.DeliveryReconciler{
			Namespace:                          *watchNamespace,
			InvalidateSchedules:                schedules.InvalidateSchedules,
			Client:                             controllerManager.GetClient(),
			APIReader:                          controllerManager.GetAPIReader(),
			GitHub:                             github,
			GitRepository:                      gitRepository,
			Logger:                             logger,
			WorkflowRunTTLSecondsAfterFinished: workflowRunTTLSecondsAfterFinished,
			Metrics:                            metrics,
		}).SetupWithManager(controllerManager); err != nil {
			return fmt.Errorf("configure webhook delivery controller: %w", err)
		}
		var handler http.Handler = &githubwebhook.GitHubHandler{
			Namespace: *watchNamespace,
			Client:    controllerManager.GetClient(),
			APIReader: controllerManager.GetAPIReader(),
			Logger:    logger,
			Metrics:   metrics,
		}
		if issuer != nil {
			mux := http.NewServeMux()
			issuer.Register(mux, controllerManager.GetAPIReader(), logger)
			mux.Handle("/", handler)
			handler = mux
		}
		webhookRunnable := &webhookServer{server: &http.Server{
			Addr:              *webhookAddress,
			Handler:           http.TimeoutHandler(handler, 25*time.Second, "webhook processing timed out"),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       60 * time.Second,
		}, logger: logger}
		if err := controllerManager.Add(webhookRunnable); err != nil {
			return fmt.Errorf("register webhook server: %w", err)
		}
		if err := controllerManager.AddReadyzCheck("webhook", webhookRunnable.Readiness); err != nil {
			return err
		}
	}
	if err := controllerManager.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return err
	}
	logger.Info("starting Open Actions controller")
	return controllerManager.Start(ctrl.SetupSignalHandler())
}

type managerWithoutEvents struct{ ctrl.Manager }

func (managerWithoutEvents) GetEventRecorder(string) events.EventRecorder    { return nil }
func (managerWithoutEvents) GetEventRecorderFor(string) record.EventRecorder { return nil }

func newControllerManager(configuration *rest.Config, options ctrl.Options, eventsEnabled bool) (ctrl.Manager, error) {
	if eventsEnabled {
		return ctrl.NewManager(configuration, options)
	}

	// The manager creates a separate recorder for leader election. Build the
	// same Lease lock with recording disabled and the default renewal timeout.
	if options.LeaderElection {
		if options.RenewDeadline == nil {
			options.RenewDeadline = new(10 * time.Second)
		}
		lock, err := leaderelection.NewResourceLock(rest.CopyConfig(configuration), managerWithoutEvents{}, leaderelection.Options{
			LeaderElection:          true,
			LeaderElectionID:        options.LeaderElectionID,
			LeaderElectionNamespace: options.LeaderElectionNamespace,
			RenewDeadline:           *options.RenewDeadline,
		})
		if err != nil {
			return nil, fmt.Errorf("create leader election lock %q: %w", options.LeaderElectionID, err)
		}
		options.LeaderElectionResourceLockInterface = lock
	}
	manager, err := ctrl.NewManager(configuration, options)
	if err != nil {
		return nil, err
	}
	return managerWithoutEvents{manager}, nil
}

func controllerCacheOptions(namespace string) cache.Options {
	managedJob, err := labels.NewRequirement(actionsv1alpha1.LabelWorkflowJobUID, selection.Exists, nil)
	if err != nil {
		panic(err)
	}
	return cache.Options{
		ReaderFailOnMissingInformer: true,
		DefaultNamespaces:           kubescope.CacheNamespaces(namespace),
		DefaultTransform:            cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&batchv1.Job{}: {Label: labels.NewSelector().Add(*managedJob)},
		},
	}
}

func normalizeActionCloneBaseURL(value, githubServerURL string) (string, error) {
	if value == "" {
		return githubServerURL, nil
	}
	return githubclient.NormalizeActionCloneBaseURL(value)
}
