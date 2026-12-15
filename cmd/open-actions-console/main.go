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
	"strings"
	"time"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	"github.com/kelos-dev/open-actions/internal/console"
	githubclient "github.com/kelos-dev/open-actions/internal/github"
	"github.com/kelos-dev/open-actions/internal/joblog"
	"github.com/kelos-dev/open-actions/internal/kubescope"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func main() {
	if err := runConsole(ctrl.SetupSignalHandler(), os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runConsole(ctx context.Context, arguments []string) error {
	flags := flag.NewFlagSet("open-actions-console", flag.ContinueOnError)
	bindAddress := flags.String("bind-address", ":8080", "Address used by the Console HTTP server")
	watchNamespace := kubescope.WatchNamespaceFlag(flags)
	githubAPIURL := flags.String("github-api-url", "https://api.github.com/", "Base URL for the GitHub API")
	tokenFile := flags.String("token-file", "", "File containing the Console administrator token")
	allowAnonymousWorkflowRuns := flags.Bool("allow-anonymous-workflow-runs", false, "Allow unauthenticated visitors to manually dispatch and rerun workflows")
	var workflowRunTTLSecondsAfterFinished *int32
	flags.Func("workflow-run-ttl-seconds-after-finished", "Default spec.ttlSecondsAfterFinished for Console-generated WorkflowRuns; omit the flag to retain them indefinitely", func(value string) error {
		seconds, err := strconv.ParseInt(value, 10, 32)
		if err != nil || seconds < 0 {
			return fmt.Errorf("must be an integer between 0 and %d", int64(1<<31-1))
		}
		parsed := int32(seconds)
		workflowRunTTLSecondsAfterFinished = &parsed
		return nil
	})
	logServiceURL := flags.String("log-service-url", "", "Origin serving archived runner logs")
	logReadKeyFile := flags.String("log-read-key-file", "", "File containing the dedicated log read signing key")
	secureCookie := flags.Bool("secure-cookie", false, "Restrict the Console session cookie to HTTPS")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	normalizedGitHubAPIURL, err := githubclient.NormalizeAPIURL(*githubAPIURL)
	if err != nil {
		return err
	}
	token, err := readToken(*tokenFile)
	if err != nil {
		return err
	}

	if (*logServiceURL == "") != (*logReadKeyFile == "") {
		return errors.New("log-service-url and log-read-key-file must be specified together")
	}
	var archive *joblog.Client
	var logTokens *joblog.ReadTokenCodec
	if *logServiceURL != "" {
		archive, err = joblog.NewClient(*logServiceURL, &http.Client{Timeout: 10 * time.Second})
		if err != nil {
			return err
		}
		key, err := os.ReadFile(*logReadKeyFile)
		if err != nil {
			return fmt.Errorf("read log signing key: %w", err)
		}
		logTokens, err = joblog.NewReadTokenCodec(key)
		if err != nil {
			return err
		}
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return fmt.Errorf("add Kubernetes types to scheme: %w", err)
	}
	if err := actionsv1alpha1.AddToScheme(scheme); err != nil {
		return fmt.Errorf("add actions API to scheme: %w", err)
	}
	configuration, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("load Kubernetes configuration: %w", err)
	}
	kubernetesClient, err := client.New(configuration, client.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("create Kubernetes client: %w", err)
	}
	if *watchNamespace != "" {
		kubernetesClient = client.NewNamespacedClient(kubernetesClient, *watchNamespace)
	}
	clientset, err := kubernetes.NewForConfig(configuration)
	if err != nil {
		return fmt.Errorf("create Kubernetes clientset: %w", err)
	}
	noResync := time.Duration(0)
	workflowRunCache, err := ctrlcache.New(configuration, ctrlcache.Options{
		Scheme:                      scheme,
		ReaderFailOnMissingInformer: true,
		DefaultNamespaces:           kubescope.CacheNamespaces(*watchNamespace),
		ByObject: map[client.Object]ctrlcache.ByObject{
			&actionsv1alpha1.WorkflowRun{}: {Transform: console.WorkflowRunCacheTransform, SyncPeriod: &noResync},
		},
	})
	if err != nil {
		return fmt.Errorf("create Console WorkflowRun cache: %w", err)
	}
	workflowRunInformer, err := workflowRunCache.GetInformer(ctx, &actionsv1alpha1.WorkflowRun{}, ctrlcache.BlockUntilSynced(false))
	if err != nil {
		return fmt.Errorf("create Console WorkflowRun informer: %w", err)
	}
	workflowRuns, err := console.NewWorkflowRunStore(workflowRunInformer, logger)
	if err != nil {
		return fmt.Errorf("configure Console WorkflowRun store: %w", err)
	}
	github, err := githubclient.NewClient(normalizedGitHubAPIURL, nil)
	if err != nil {
		return err
	}
	repositories, err := console.NewGitHubRepositoryResolver(kubernetesClient, github)
	if err != nil {
		return fmt.Errorf("configure GitHub repository resolver: %w", err)
	}
	logs := console.NewKubernetesLogSource(clientset)
	if archive != nil {
		logs, err = console.NewArchivedLogSource(clientset, archive, logTokens)
		if err != nil {
			return err
		}
	}
	handler, err := console.New(console.Config{
		Client: kubernetesClient, WorkflowRuns: workflowRuns, Logs: logs, Repositories: repositories,
		Token: token, WorkflowRunTTLSecondsAfterFinished: workflowRunTTLSecondsAfterFinished,
		AllowAnonymousWorkflowRuns: *allowAnonymousWorkflowRuns,
		SecureCookie:               *secureCookie, Logger: logger,
	})
	if err != nil {
		return fmt.Errorf("configure Console: %w", err)
	}

	mux := http.NewServeMux()
	mux.Handle("/runs/", handler)
	mux.Handle("/login", handler)
	mux.Handle("/api/login", handler)
	mux.HandleFunc("/healthz", healthy)
	mux.HandleFunc("/readyz", readiness(workflowRuns.Synced))
	mux.Handle("/", handler)
	server := &http.Server{
		Addr:              *bindAddress,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return err
	}
	cacheErrors := make(chan error, 1)
	go func() {
		cacheErrors <- workflowRunCache.Start(ctx)
		if ctx.Err() == nil {
			_ = server.Close()
		}
	}()
	go func() {
		<-ctx.Done()
		shutdownContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownContext)
	}()
	logger.Info("starting Open Actions Console", "address", listener.Addr().String())
	serverError := server.Serve(listener)
	if ctx.Err() != nil {
		return nil
	}
	if serverError != nil && serverError != http.ErrServerClosed {
		return serverError
	}
	select {
	case cacheError := <-cacheErrors:
		if cacheError != nil {
			return fmt.Errorf("run Console WorkflowRun cache: %w", cacheError)
		}
		return errors.New("Console WorkflowRun cache stopped")
	default:
		return serverError
	}
}

func readToken(path string) (string, error) {
	if path == "" {
		return "", fmt.Errorf("Console token file is required")
	}
	value, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read Console token: %w", err)
	}
	token := strings.TrimSpace(string(value))
	if token == "" {
		return "", fmt.Errorf("Console token is empty")
	}
	return token, nil
}

func healthy(writer http.ResponseWriter, _ *http.Request) {
	writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = writer.Write([]byte("ok\n"))
}

func readiness(synced func() bool) http.HandlerFunc {
	return func(writer http.ResponseWriter, _ *http.Request) {
		if !synced() {
			http.Error(writer, "WorkflowRun cache is not ready", http.StatusServiceUnavailable)
			return
		}
		healthy(writer, nil)
	}
}
