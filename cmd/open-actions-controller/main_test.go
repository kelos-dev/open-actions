package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/rest/fake"
	ctrl "sigs.k8s.io/controller-runtime"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func TestRunManagerRejectsInvalidEndpointURLs(t *testing.T) {
	for _, tt := range []struct {
		name      string
		arguments []string
		want      string
	}{
		{name: "GitHub API URL", arguments: []string{"--github-api-url=https://user:password@github.example"}, want: "GitHub API URL must not include user information"},
		{name: "GitHub server URL", arguments: []string{"--github-server-url=git://github.example"}, want: "GitHub server URL must use http or https"},
		{name: "action clone base URL", arguments: []string{"--action-clone-base-url=https://github.example?token=secret"}, want: "action clone base URL must not include a query"},
		{name: "Console URL scheme", arguments: []string{"--console-url=git://actions.example"}, want: "Console URL must use http or https"},
		{name: "Console URL", arguments: []string{"--console-url=https://actions.example/open-actions"}, want: "Console URL must not include a path"},
		{name: "negative WorkflowRun TTL", arguments: []string{"--workflow-run-ttl-seconds-after-finished=-1"}, want: "must be an integer between"},
		{name: "excessive WorkflowRun TTL", arguments: []string{"--workflow-run-ttl-seconds-after-finished=2147483648"}, want: "must be an integer between"},
		{name: "empty watch namespace", arguments: []string{"--watch-namespace="}, want: "invalid namespace"},
		{name: "invalid watch namespace", arguments: []string{"--watch-namespace=bad/name"}, want: "invalid namespace"},
		{name: "zero workers", arguments: []string{"--workers=0"}, want: "--workers must be positive"},
		{name: "short maximum job timeout", arguments: []string{"--max-job-timeout=59s"}, want: "max job timeout must be a positive whole number of minutes"},
		{name: "fractional maximum job timeout", arguments: []string{"--max-job-timeout=90s"}, want: "max job timeout must be a positive whole number of minutes"},
		{name: "OIDC without listener", arguments: []string{"--webhook-bind-address=0", "--oidc-issuer=https://issuer.example", "--oidc-signing-key-file=/tmp/key", "--oidc-audience=sts"}, want: "OIDC requires the webhook listener"},
		{name: "artifact key without URL", arguments: []string{"--artifact-signing-key-file=/tmp/key"}, want: "must be specified together"},
		{name: "artifact URL without key", arguments: []string{"--artifact-service-url=https://artifacts.example"}, want: "must be specified together"},
		{name: "artifact URL scheme", arguments: []string{"--artifact-service-url=git://artifacts.example", "--artifact-signing-key-file=/tmp/key"}, want: "Artifact service URL must use http or https"},
		{name: "artifact retention", arguments: []string{"--artifact-service-url=https://artifacts.example", "--artifact-signing-key-file=/tmp/key", "--artifact-max-retention-days=0"}, want: "artifact maximum retention"},
		{name: "artifact key file", arguments: []string{"--artifact-service-url=https://artifacts.example", "--artifact-signing-key-file=/path/that/does/not/exist"}, want: "read artifact signing key"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := runManager(tt.arguments)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("runManager() error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestRunManagerRejectsShortArtifactSigningKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "signing-key")
	if err := os.WriteFile(path, []byte("short"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := runManager([]string{"--artifact-service-url=https://artifacts.example", "--artifact-signing-key-file=" + path})
	if err == nil || !strings.Contains(err.Error(), "at least 32 bytes") {
		t.Fatalf("runManager() error = %v", err)
	}
}

func TestNormalizeActionCloneBaseURL(t *testing.T) {
	for _, tt := range []struct {
		name            string
		value           string
		githubServerURL string
		want            string
	}{
		{name: "GitHub server URL", githubServerURL: "https://github.example", want: "https://github.example"},
		{name: "explicit URL", value: "https://actions.example/git/", githubServerURL: "https://github.example", want: "https://actions.example/git"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := normalizeActionCloneBaseURL(tt.value, tt.githubServerURL)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("normalizeActionCloneBaseURL() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestControllerManagerEventsWithLeaderElection(t *testing.T) {
	for _, test := range []struct {
		name    string
		enabled bool
	}{
		{name: "enabled", enabled: true},
		{name: "disabled"},
	} {
		t.Run(test.name, func(t *testing.T) {
			const leases = "/apis/coordination.k8s.io/v1/namespaces/team-ci/leases"
			writes := map[string]chan struct{}{
				"POST " + leases:                make(chan struct{}, 1),
				"PUT " + leases + "/controller": make(chan struct{}, 1),
			}
			if test.enabled {
				writes["POST /api/v1/namespaces/team-ci/events"] = make(chan struct{}, 1)
				writes["POST /apis/events.k8s.io/v1/namespaces/team-ci/events"] = make(chan struct{}, 1)
			}
			api := fake.CreateHTTPClient(func(r *http.Request) (*http.Response, error) {
				request := r.Method + " " + r.URL.Path
				if request == "GET "+leases+"/controller" {
					return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
				}
				observed, allowed := writes[request]
				if !allowed {
					t.Errorf("unexpected request: %s", request)
					return &http.Response{StatusCode: http.StatusForbidden, Body: http.NoBody}, nil
				}
				select {
				case observed <- struct{}{}:
				default:
				}
				return &http.Response{StatusCode: http.StatusOK, Header: r.Header, Body: r.Body}, nil
			})
			manager, err := newControllerManager(&rest.Config{Host: "https://localhost", Transport: api.Transport}, ctrl.Options{
				LeaderElection:          true,
				LeaderElectionID:        "controller",
				LeaderElectionNamespace: "team-ci",
				Metrics:                 metricsserver.Options{BindAddress: "0"},
				HealthProbeBindAddress:  "0",
			}, test.enabled)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- manager.Start(ctx) }()
			defer func() {
				cancel()
				if err := <-done; err != nil {
					t.Errorf("manager shutdown: %v", err)
				}
			}()
			waitFor := func(name string, ready <-chan struct{}) {
				t.Helper()
				select {
				case <-ready:
				case <-time.After(5 * time.Second):
					t.Fatalf("timed out waiting for %s", name)
				}
			}
			waitFor("election", manager.Elected())
			recorder := manager.GetEventRecorder("controller")
			if test.enabled {
				pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "team-ci"}}
				recorder.Eventf(pod, nil, corev1.EventTypeWarning, "Failed", "ReportFailure", "failed")
			} else if recorder != nil || manager.GetEventRecorderFor("controller") != nil {
				t.Fatal("manager provided a recorder with Events disabled")
			}
			for request, observed := range writes {
				waitFor(request, observed)
			}
		})
	}
}

func TestControllerCacheOptions(t *testing.T) {
	if options := controllerCacheOptions(""); options.DefaultNamespaces != nil {
		t.Fatalf("default cache namespace filter = %v", options.DefaultNamespaces)
	}
	options := controllerCacheOptions("team-ci")
	if _, ok := options.DefaultNamespaces["team-ci"]; !ok || len(options.DefaultNamespaces) != 1 {
		t.Fatalf("cache namespaces = %v", options.DefaultNamespaces)
	}
	if !options.ReaderFailOnMissingInformer {
		t.Fatal("cache permits reads to create undeclared informers")
	}
	object := &actionsv1alpha1.WorkflowRun{ObjectMeta: metav1.ObjectMeta{
		ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "test-manager"}},
	}}
	transformed, err := options.DefaultTransform(object)
	if err != nil {
		t.Fatal(err)
	}
	transformedObject, ok := transformed.(metav1.Object)
	if !ok {
		t.Fatalf("cache transformed object has type %T, want metav1.Object", transformed)
	}
	if transformedObject.GetManagedFields() != nil {
		t.Fatal("cache retains managed fields")
	}
	if len(options.ByObject) != 1 {
		t.Fatalf("cache has %d object-specific configurations, want 1", len(options.ByObject))
	}
	for object, configuration := range options.ByObject {
		if _, ok := object.(*batchv1.Job); !ok {
			t.Fatalf("cache configures unexpected object type %T", object)
		}
		if !configuration.Label.Matches(labels.Set{actionsv1alpha1.LabelWorkflowJobUID: "workflow-job-uid"}) {
			t.Fatal("cache excludes managed Jobs")
		}
		if configuration.Label.Matches(labels.Set{}) {
			t.Fatal("cache includes unmanaged Jobs")
		}
	}
}

func TestWebhookServerRunsWithoutLeaderElectionAndTracksReadiness(t *testing.T) {
	runnable := &webhookServer{
		server: &http.Server{Addr: "127.0.0.1:0", Handler: http.NotFoundHandler()},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if runnable.NeedLeaderElection() {
		t.Fatal("HTTP server requires leader election")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runnable.Start(ctx) }()
	deadline := time.Now().Add(time.Second)
	for runnable.Readiness(nil) != nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if err := runnable.Readiness(nil); err != nil {
		cancel()
		t.Fatalf("HTTP server did not become ready: %v", err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("HTTP server did not stop")
	}
	if err := runnable.Readiness(nil); err == nil {
		t.Fatal("stopped HTTP server remained ready")
	}
}
