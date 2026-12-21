package controller

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	githubclient "github.com/kelos-dev/open-actions/internal/github"
	"github.com/kelos-dev/open-actions/internal/workflow"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func TestScheduleReconcilerCreatesOneRunPerDueMinute(t *testing.T) {
	revision := strings.Repeat("a", 40)
	workflowPath := ".open-actions/workflows/refresh.yaml"
	invalidWorkflowPath := ".open-actions/workflows/invalid.yaml"
	workflowData := "name: Refresh\non:\n  schedule:\n    - cron: '0 6 * * *'\njobs:\n  refresh:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make refresh\n"
	var revisionCalls atomic.Int32
	var emptyRevisionCalls atomic.Int32
	var brokenRevisionCalls atomic.Int32
	var brokenTransient atomic.Bool
	var directoryCalls atomic.Int32
	var oversizedDirectoryCalls atomic.Int32
	var fileCalls atomic.Int32
	brokenTransient.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/app/installations/42/access_tokens":
			body := map[string]any{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if _, found := body["repositories"]; found {
				t.Error("installation-wide schedule token unexpectedly selected repositories")
			}
			_ = json.NewEncoder(writer).Encode(map[string]string{"token": "installation-token"})
		case "/installation/repositories":
			_ = json.NewEncoder(writer).Encode(map[string]any{"total_count": 4, "repositories": []any{
				map[string]any{"id": 1, "name": "empty", "default_branch": "main", "owner": map[string]string{"login": "acme"}},
				map[string]any{"id": 2, "name": "broken", "default_branch": "main", "owner": map[string]string{"login": "acme"}},
				map[string]any{"id": 3, "name": "example", "default_branch": "main", "pushed_at": "2026-08-10T05:59:00Z", "owner": map[string]string{"login": "acme"}},
				map[string]any{"id": 4, "name": "oversized", "default_branch": "main", "pushed_at": "2026-08-10T05:59:00Z", "owner": map[string]string{"login": "acme"}},
			}})
		case "/repos/acme/empty/commits":
			emptyRevisionCalls.Add(1)
			writer.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(writer).Encode(map[string]string{"message": "Git Repository is empty."})
		case "/repos/acme/broken/commits":
			brokenRevisionCalls.Add(1)
			if brokenTransient.Load() {
				http.Error(writer, "temporarily unavailable", http.StatusServiceUnavailable)
			} else {
				writer.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(writer).Encode(map[string]string{"message": "Git Repository is empty."})
			}
		case "/repos/acme/example/commits":
			revisionCalls.Add(1)
			_ = json.NewEncoder(writer).Encode([]map[string]any{{"sha": revision}})
		case "/repos/acme/oversized/commits":
			_ = json.NewEncoder(writer).Encode([]map[string]any{{"sha": revision}})
		case "/repos/acme/example/contents/.open-actions/workflows":
			directoryCalls.Add(1)
			_ = json.NewEncoder(writer).Encode([]map[string]string{
				{"name": "invalid.yaml", "path": invalidWorkflowPath, "type": "file"},
				{"name": "refresh.yaml", "path": workflowPath, "type": "file"},
			})
		case "/repos/acme/oversized/contents/.open-actions/workflows":
			oversizedDirectoryCalls.Add(1)
			contents := make([]map[string]string, maxScheduledWorkflows+1)
			for index := range contents {
				path := fmt.Sprintf(".open-actions/workflows/workflow-%03d.yaml", index)
				contents[index] = map[string]string{"name": filepath.Base(path), "path": path, "type": "file"}
			}
			_ = json.NewEncoder(writer).Encode(contents)
		case "/repos/acme/example/contents/.open-actions/workflows/invalid.yaml":
			fileCalls.Add(1)
			_ = json.NewEncoder(writer).Encode(map[string]string{"encoding": "base64", "content": base64.StdEncoding.EncodeToString([]byte("not a workflow"))})
		case "/repos/acme/example/contents/.open-actions/workflows/refresh.yaml":
			fileCalls.Add(1)
			_ = json.NewEncoder(writer).Encode(map[string]string{"encoding": "base64", "content": base64.StdEncoding.EncodeToString([]byte(workflowData))})
		default:
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()

	reconciler, project := newScheduleTest(t, server)
	clusterClient := reconciler.Client
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(project)}
	for range 2 {
		result, err := reconciler.Reconcile(context.Background(), request)
		if err != nil {
			t.Fatal(err)
		}
		if result.RequeueAfter != scheduleFailureRetry {
			t.Fatalf("requeue after = %v, want %v", result.RequeueAfter, scheduleFailureRetry)
		}
	}
	runs := &actionsv1alpha1.WorkflowRunList{}
	if err := clusterClient.List(context.Background(), runs); err != nil {
		t.Fatal(err)
	}
	if len(runs.Items) != 1 {
		t.Fatalf("WorkflowRuns = %d, want 1", len(runs.Items))
	}
	if revisionCalls.Load() != 1 || directoryCalls.Load() != 1 || fileCalls.Load() != 2 {
		t.Fatalf("GitHub discovery calls = revision %d, directory %d, files %d; cached reconcile repeated content discovery", revisionCalls.Load(), directoryCalls.Load(), fileCalls.Load())
	}
	if emptyRevisionCalls.Load() != 1 {
		t.Fatalf("empty repository revision calls = %d, want 1 cached discovery", emptyRevisionCalls.Load())
	}
	if brokenRevisionCalls.Load() != 2 {
		t.Fatalf("broken repository revision calls = %d, want 2 isolated attempts", brokenRevisionCalls.Load())
	}
	brokenTransient.Store(false)
	result, err := reconciler.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter != 30*time.Second {
		t.Fatalf("permanent failure requeue after = %v, want 30s minute boundary", result.RequeueAfter)
	}
	if oversizedDirectoryCalls.Load() != 1 {
		t.Fatalf("oversized repository directory calls = %d, want 1 cached discovery", oversizedDirectoryCalls.Load())
	}
	if runs.Items[0].Spec.TTLSecondsAfterFinished == nil || *runs.Items[0].Spec.TTLSecondsAfterFinished != 604800 {
		t.Fatalf("scheduled WorkflowRun TTL = %v", runs.Items[0].Spec.TTLSecondsAfterFinished)
	}
	if !controllerutil.ContainsFinalizer(&runs.Items[0], workflowRunScheduleFinalizer) {
		t.Fatalf("scheduled WorkflowRun finalizers = %v", runs.Items[0].Finalizers)
	}
	githubSource := runs.Items[0].Spec.Source.GitHub
	if githubSource.Event.Name != actionsv1alpha1.GitHubEventNameSchedule || githubSource.Event.Schedule != "0 6 * * *" || githubSource.Revision.SHA != revision || githubSource.Revision.Ref != "refs/heads/main" {
		t.Fatalf("scheduled source = %#v", githubSource)
	}
}

func TestScheduleReconcilerImmediatelyRequeuesAfterMinuteBoundary(t *testing.T) {
	reconciler := &ScheduleReconciler{
		Now: func() time.Time { return time.Date(2026, 8, 10, 6, 1, 10, 0, time.UTC) },
	}
	result := reconciler.scheduleRequeue(time.Date(2026, 8, 10, 6, 0, 0, 0, time.UTC))
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("requeue result = %#v, want immediate requeue", result)
	}
}

func TestScheduleReconcilerRetriesFailuresBeforeMinuteBoundary(t *testing.T) {
	reconciler := &ScheduleReconciler{
		Now: func() time.Time { return time.Date(2026, 8, 10, 6, 0, 58, 0, time.UTC) },
	}
	result := reconciler.scheduleFailureRequeue(time.Date(2026, 8, 10, 6, 0, 0, 0, time.UTC))
	if result.Requeue || result.RequeueAfter != time.Second {
		t.Fatalf("requeue result = %#v, want one-second retry", result)
	}
}

func TestScheduleRepositoryRetryClassification(t *testing.T) {
	if !retryScheduleRepository(errors.New("temporarily unavailable")) {
		t.Fatal("transient repository error was not retried")
	}
	if retryScheduleRepository(permanentScheduleRepositoryError(errors.New("invalid repository"))) {
		t.Fatal("permanent repository error was retried")
	}
}

func newScheduleTest(t *testing.T, server *httptest.Server) (*ScheduleReconciler, *actionsv1alpha1.Project) {
	t.Helper()
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	privateKeyData := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(privateKey)})
	scheme := runtime.NewScheme()
	if err := actionsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	project := &actionsv1alpha1.Project{
		ObjectMeta: metav1.ObjectMeta{Name: "project", Namespace: "default", UID: "project-uid", Generation: 1},
		Spec: actionsv1alpha1.ProjectSpec{
			Source: actionsv1alpha1.ProjectSource{Type: actionsv1alpha1.SourceTypeGitHub, GitHub: &actionsv1alpha1.GitHubAppConfiguration{
				AppID: 7, InstallationID: 42,
				PrivateKeySecretRef: corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "github"}, Key: "private-key"},
			}},
		},
		Status: actionsv1alpha1.ProjectStatus{Conditions: []metav1.Condition{{
			Type: actionsv1alpha1.ProjectConditionConfigured, Status: metav1.ConditionTrue, ObservedGeneration: 1,
		}}},
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "github", Namespace: "default"}, Data: map[string][]byte{"private-key": privateKeyData}}
	clusterClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(project, secret).Build()
	github, err := githubclient.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	reconciler := &ScheduleReconciler{
		Client: clusterClient, APIReader: clusterClient, GitHub: github, Logger: slog.Default(),
		WorkflowRunTTLSecondsAfterFinished: pointerTo(int32(604800)),
		Now:                                func() time.Time { return time.Date(2026, 8, 10, 6, 0, 30, 0, time.UTC) },
	}
	return reconciler, project
}

// Scheduled workflows run on the latest commit on the default branch.
// https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#onschedule
func TestScheduleDiscoveryAndDueMinuteRefresh(t *testing.T) {
	var requests, lists, heads atomic.Int32
	var removed atomic.Bool
	revision := func(n int32) string { return fmt.Sprintf("%040x", n) }
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		requests.Add(1)
		const repository = `{"id":1,"name":"example","owner":{"login":"acme"},"default_branch":"main","pushed_at":"2026-08-10T05:59:00Z"}`
		switch req.URL.Path {
		case "/app/installations/42/access_tokens":
			fmt.Fprint(w, `{"token":"token"}`)
		case "/installation/repositories":
			lists.Add(1)
			if removed.Load() {
				fmt.Fprint(w, `{"total_count":0,"repositories":[]}`)
				return
			}
			current := repository
			if heads.Load() >= 2 {
				current = strings.Replace(repository, "main", "stable", 1)
			}
			fmt.Fprintf(w, `{"total_count":1,"repositories":[%s]}`, current)
		case "/repos/acme/example":
			if heads.Load() >= 2 {
				fmt.Fprint(w, strings.Replace(repository, "main", "stable", 1))
				return
			}
			fmt.Fprint(w, repository)
		case "/repos/acme/example/commits":
			n := heads.Add(1)
			want := "main"
			if n >= 3 {
				want = "stable"
			}
			if got := req.URL.Query().Get("sha"); got != want {
				t.Errorf("resolved %q, want %q", got, want)
			}
			fmt.Fprintf(w, `[{"sha":%q}]`, revision(n))
		case "/repos/acme/example/contents/.open-actions/workflows":
			if ref := req.URL.Query().Get("ref"); ref == revision(1) || ref == revision(4) {
				w.WriteHeader(http.StatusNotFound)
				fmt.Fprint(w, `{"message":"Not Found"}`)
				return
			}
			fmt.Fprint(w, `[{"path":".open-actions/workflows/ci.yml","type":"file"}]`)
		case "/repos/acme/example/contents/.open-actions/workflows/ci.yml":
			data := "on:\n  schedule:\n    - cron: '*/5 * * * *'\njobs:\n  ci:\n    runs-on: ubuntu-latest\n    steps:\n      - run: make test\n"
			fmt.Fprintf(w, `{"encoding":"base64","content":%q}`, base64.StdEncoding.EncodeToString([]byte(data)))
		default:
			t.Errorf("unexpected request %s", req.URL)
			http.NotFound(w, req)
		}
	}))
	defer server.Close()
	r, project := newScheduleTest(t, server)
	reconcile := func(minute int) {
		t.Helper()
		r.Now = func() time.Time { return time.Date(2026, 8, 10, 6, minute, 0, 0, time.UTC) }
		result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(project)})
		if err != nil || result.RequeueAfter != time.Minute {
			t.Fatalf("minute %d: result=%v err=%v", minute, result, err)
		}
	}
	reconcile(0)
	initial := requests.Load()
	r.InvalidateSchedules(project, 1, "refs/heads/feature")
	reconcile(1)
	if requests.Load() != initial || lists.Load() != 1 || heads.Load() != 1 {
		t.Fatalf("idle minute made %d requests, lists=%d heads=%d", requests.Load()-initial, lists.Load(), heads.Load())
	}
	r.InvalidateSchedules(project, 1, "refs/heads/main")
	r.InvalidateSchedules(project, 1, "refs/heads/feature")
	reconcile(2)
	if lists.Load() != 1 || heads.Load() != 2 {
		t.Fatalf("default branch push: lists=%d heads=%d", lists.Load(), heads.Load())
	}
	reconcile(5)
	reconcile(5)
	runs := &actionsv1alpha1.WorkflowRunList{}
	if err := r.List(t.Context(), runs); err != nil {
		t.Fatal(err)
	}
	if lists.Load() != 1 || heads.Load() != 3 || len(runs.Items) != 1 {
		t.Fatalf("due minute: lists=%d heads=%d runs=%d", lists.Load(), heads.Load(), len(runs.Items))
	}
	if got := runs.Items[0].Spec.Source.GitHub.Revision; got.SHA != revision(3) || got.Ref != "refs/heads/stable" {
		t.Fatalf("scheduled revision = %#v", got)
	}
	reconcile(10)
	if err := r.List(t.Context(), runs); err != nil {
		t.Fatal(err)
	}
	if heads.Load() != 4 || len(runs.Items) != 1 {
		t.Fatalf("removed workflow: heads=%d runs=%d", heads.Load(), len(runs.Items))
	}
	removed.Store(true)
	r.InvalidateSchedules(project, 0, "")
	reconcile(11)
	if lists.Load() != 3 {
		t.Fatalf("membership change: lists=%d", lists.Load())
	}
	r.InvalidateSchedules(project, 1, "refs/heads/stable")
	reconcile(12)
	reconcile(27)
	if lists.Load() != 5 || heads.Load() != 4 {
		t.Fatalf("periodic refresh with repository removed: lists=%d heads=%d", lists.Load(), heads.Load())
	}
}

func TestScheduleDiscoveryWithoutWebhooks(t *testing.T) {
	var lists atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/app/installations/42/access_tokens":
			fmt.Fprint(w, `{"token":"token"}`)
		case "/installation/repositories":
			lists.Add(1)
			fmt.Fprint(w, `{"total_count":0,"repositories":[]}`)
		default:
			http.NotFound(w, req)
		}
	}))
	defer server.Close()
	r, project := newScheduleTest(t, server)
	r.WebhookDisabled = true
	for minute := range 2 {
		r.Now = func() time.Time { return time.Date(2026, 8, 10, 6, minute, 0, 0, time.UTC) }
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(project)}); err != nil {
			t.Fatal(err)
		}
	}
	if lists.Load() != 2 {
		t.Fatalf("repository list calls = %d, want 2", lists.Load())
	}
}

func TestDueScheduleChecksRepositoryMetadata(t *testing.T) {
	const repo = `{"id":1,"name":"example","owner":{"login":"acme"},"default_branch":"main","pushed_at":"2026-08-10T05:00:00Z"}`
	for _, tc := range []struct {
		name     string
		response string
		wantPath string
	}{
		{name: "renamed", response: strings.NewReplacer("acme", "other", "example", "renamed").Replace(repo), wantPath: "/repos/other/renamed/commits"},
		{name: "removed"},
		{name: "name reused", response: strings.Replace(repo, `"id":1`, `"id":2`, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var lists, lookups atomic.Int32
			revision := strings.Repeat("a", 40)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/app/installations/42/access_tokens":
					fmt.Fprint(w, `{"token":"token"}`)
				case "/installation/repositories":
					lists.Add(1)
					fmt.Fprint(w, `{"total_count":0,"repositories":[]}`)
				case tc.wantPath:
					fmt.Fprintf(w, `[{"sha":%q}]`, revision)
				case "/repos/acme/example":
					lookups.Add(1)
					if tc.response == "" {
						http.NotFound(w, req)
					} else {
						fmt.Fprint(w, tc.response)
					}
				default:
					t.Errorf("unexpected request %s", req.URL)
					http.NotFound(w, req)
				}
			}))
			defer server.Close()
			r, project := newScheduleTest(t, server)
			var repository githubclient.Repository
			if err := json.Unmarshal([]byte(repo), &repository); err != nil {
				t.Fatal(err)
			}
			const expression = "0 6 * * *"
			cron, err := workflow.ParseCron(expression)
			if err != nil {
				t.Fatal(err)
			}
			state := r.projectSchedules(project)
			state.refreshAt = r.now().Add(time.Minute)
			state.repositories = []scheduleCacheEntry{{
				Repository: repository, Revision: revision, CheckedAt: r.now().Add(-time.Minute),
				Workflows: []scheduledWorkflow{{Path: ".open-actions/workflows/ci.yml", Triggers: []scheduledTrigger{{Expression: expression, Schedule: cron}}}},
			}}
			request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(project)}
			result, err := r.Reconcile(t.Context(), request)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantPath == "" {
				if result.RequeueAfter != scheduleFailureRetry || lists.Load() != 0 {
					t.Fatalf("expected retry after missing repository, got %v and %d lists", result, lists.Load())
				}
				if _, err := r.Reconcile(t.Context(), request); err != nil {
					t.Fatal(err)
				}
			}
			runs := &actionsv1alpha1.WorkflowRunList{}
			if err := r.List(t.Context(), runs); err != nil {
				t.Fatal(err)
			}
			if lookups.Load() != 1 {
				t.Fatalf("repository lookups = %d, want 1", lookups.Load())
			}
			if tc.wantPath == "" {
				if len(runs.Items) != 0 || lists.Load() != 1 {
					t.Fatalf("unavailable repository: runs=%d lists=%d", len(runs.Items), lists.Load())
				}
				return
			}
			if len(runs.Items) != 1 {
				t.Fatalf("runs = %d, want 1", len(runs.Items))
			}
			got := runs.Items[0].Spec.Source.GitHub
			if got.Revision.SHA != revision || got.Repository.Owner != "other" || got.Repository.Name != "renamed" {
				t.Fatalf("scheduled source = %#v", got)
			}
		})
	}
}
