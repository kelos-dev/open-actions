package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	githubclient "github.com/kelos-dev/open-actions/internal/github"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

type githubStatusRequests struct {
	history []githubclient.CommitStatus
	reads   int
	writes  int
}

func (r *githubStatusRequests) publish(t *testing.T, writer http.ResponseWriter, request *http.Request) {
	t.Helper()
	r.writes++
	var report githubclient.CreateCommitStatusRequest
	if err := json.NewDecoder(request.Body).Decode(&report); err != nil {
		t.Error(err)
	}
	status := githubclient.CommitStatus{ID: int64(r.writes), State: report.State, Context: report.Context, TargetURL: report.TargetURL, Description: report.Description}
	status.Creator.Login = "open-actions[bot]"
	r.history = append([]githubclient.CommitStatus{status}, r.history...)
	fmt.Fprintf(writer, `{"id":%d}`, status.ID)
}

func (r *githubStatusRequests) list() []githubclient.CommitStatus {
	r.reads++
	return r.history
}

func TestGitHubStatusLifecycleRequestCounts(t *testing.T) {
	for _, count := range []int{1, 10, 100} {
		t.Run(fmt.Sprintf("jobs=%d", count), func(t *testing.T) {
			requests := &githubStatusRequests{}
			reporter, _, clusterClient, run, build, dependent := githubStatusTestControllers(t, func(w http.ResponseWriter, r *http.Request) {
				requests.publish(t, w, r)
			}, requests.list)
			for _, job := range []*actionsv1alpha1.WorkflowJob{build, dependent} {
				if err := clusterClient.Delete(t.Context(), job); err != nil {
					t.Fatal(err)
				}
			}
			jobs := make([]*actionsv1alpha1.WorkflowJob, count)
			for index := range jobs {
				name := fmt.Sprintf("job-%03d", index)
				jobs[index] = &actionsv1alpha1.WorkflowJob{
					ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: run.Namespace, UID: types.UID(name), Labels: map[string]string{actionsv1alpha1.LabelWorkflowRunUID: string(run.UID)}},
					Spec:       actionsv1alpha1.WorkflowJobSpec{WorkflowRunRef: corev1.LocalObjectReference{Name: run.Name}, JobID: name},
				}
				if err := clusterClient.Create(t.Context(), jobs[index]); err != nil {
					t.Fatal(err)
				}
			}
			reconcile := func() {
				t.Helper()
				restarted := &GitHubStatusReconciler{Client: clusterClient, APIReader: clusterClient, GitHub: reporter.GitHub, ConsoleURL: reporter.ConsoleURL}
				if err := restarted.reconcileGitHubStatuses(t.Context(), run); err != nil {
					t.Fatal(err)
				}
			}
			reconcile()
			start := metav1.NewTime(time.Date(2026, time.November, 5, 0, 0, 0, 0, time.UTC))
			for _, result := range []actionsv1alpha1.WorkflowJobResult{"", actionsv1alpha1.WorkflowJobResultSuccess} {
				for _, job := range jobs {
					if err := clusterClient.Get(t.Context(), client.ObjectKeyFromObject(job), job); err != nil {
						t.Fatal(err)
					}
					job.Status.StartTime = &start
					job.Status.Result = result
					if result != "" {
						completion := metav1.NewTime(start.Add(time.Second))
						job.Status.CompletionTime = &completion
					}
					if err := clusterClient.Status().Update(t.Context(), job); err != nil {
						t.Fatal(err)
					}
					reconcile()
				}
			}
			t.Logf("jobs=%d: status GETs=%d, status POSTs=%d", count, requests.reads, requests.writes)
			if requests.reads != 1 || requests.writes != 2*count {
				t.Fatalf("status requests: GETs=%d, POSTs=%d; want 1 and %d", requests.reads, requests.writes, 2*count)
			}
			if err := clusterClient.Get(t.Context(), client.ObjectKeyFromObject(run), run); err != nil {
				t.Fatal(err)
			}
			if workflowRunValidationStatus(run) != nil {
				t.Fatal("workflow without validation history published a validation status")
			}
		})
	}
}

func TestGitHubStatusReportingModes(t *testing.T) {
	for _, mode := range []actionsv1alpha1.GitHubStatusReportingMode{
		actionsv1alpha1.GitHubStatusReportingJob, actionsv1alpha1.GitHubStatusReportingWorkflow, actionsv1alpha1.GitHubStatusReportingDisabled,
	} {
		t.Run(string(mode), func(t *testing.T) {
			requests := &githubStatusRequests{}
			reporter, workflow, cluster, run, build, dependent := githubStatusTestControllers(t, func(w http.ResponseWriter, r *http.Request) {
				requests.publish(t, w, r)
			}, requests.list)
			ctx := t.Context()
			project := &actionsv1alpha1.Project{}
			if err := cluster.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: run.Spec.ProjectRef.Name}, project); err != nil {
				t.Fatal(err)
			}
			project.Spec.Source.GitHub.StatusReporting = &actionsv1alpha1.GitHubStatusReporting{Mode: mode}
			if err := cluster.Update(ctx, project); err != nil {
				t.Fatal(err)
			}
			key := client.ObjectKeyFromObject(run)
			if err := cluster.Get(ctx, key, run); err != nil {
				t.Fatal(err)
			}
			run.Finalizers = nil
			if err := cluster.Update(ctx, run); err != nil {
				t.Fatal(err)
			}
			run.Status.Identity = nil
			if err := cluster.Status().Update(ctx, run); err != nil {
				t.Fatal(err)
			}
			if _, err := workflow.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatal(err)
			}
			reconcile := func() {
				t.Helper()
				if _, err := reporter.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
					t.Fatal(err)
				}
				if err := cluster.Get(ctx, key, run); err != nil {
					t.Fatal(err)
				}
				if githubStatusReportingMode(run) != mode {
					t.Fatalf("reporting mode = %q, want %q", githubStatusReportingMode(run), mode)
				}
			}
			reconcile()
			switch mode {
			case actionsv1alpha1.GitHubStatusReportingDisabled:
				if controllerutil.ContainsFinalizer(run, workflowRunGitHubStatusFinalizer) || requests.reads != 0 || requests.writes != 0 {
					t.Fatalf("disabled reporting: finalizers=%v, requests=%+v", run.Finalizers, requests)
				}
				return
			case actionsv1alpha1.GitHubStatusReportingJob:
				if requests.reads != 1 || requests.writes != 2 {
					t.Fatalf("job reports = %+v", requests)
				}
				return
			}
			if requests.reads != 1 || requests.writes != 1 || requests.history[0].State != "pending" || requests.history[0].Description != "Pending" {
				t.Fatalf("initial workflow report = %+v", requests)
			}

			project.Spec.Source.GitHub.StatusReporting.Mode = actionsv1alpha1.GitHubStatusReportingDisabled
			if err := cluster.Update(ctx, project); err != nil {
				t.Fatal(err)
			}
			reconcile()
			for _, job := range []*actionsv1alpha1.WorkflowJob{build, dependent} {
				if err := cluster.Get(ctx, client.ObjectKeyFromObject(job), job); err != nil {
					t.Fatal(err)
				}
				if workflowJobCommitStatus(job) != nil {
					t.Fatalf("unexpected job status for %q", job.Name)
				}
				if job == build {
					job.Spec.ContinueOnError = true
					if err := cluster.Update(ctx, job); err != nil {
						t.Fatal(err)
					}
					job.Status.Result = actionsv1alpha1.WorkflowJobResultFailure
				} else {
					job.Status.Result = actionsv1alpha1.WorkflowJobResultSkipped
				}
				if err := cluster.Status().Update(ctx, job); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := workflow.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatal(err)
			}
			reconcile()
			reconcile()
			if requests.reads != 1 || requests.writes != 2 || requests.history[0].State != "success" {
				t.Fatalf("workflow reports = %+v, conditions = %+v", requests, run.Status.Conditions)
			}
			for _, status := range requests.history {
				if status.Context != "Open Actions / .open-actions/workflows/ci.yaml" || status.TargetURL != "https://console.example/runs/default/ci" {
					t.Fatalf("workflow status = %+v", status)
				}
			}
			github := run.Status.Source.GitHub
			if github.ValidationStatus != nil || github.CommitStatus == nil || github.CommitStatus.State != "success" || github.CommitStatus.ReportDigest == "" {
				t.Fatalf("stored workflow report = %+v", github)
			}
		})
	}
}

func TestGitHubStatusOwnershipAcrossReportingModes(t *testing.T) {
	requests := &githubStatusRequests{}
	reporter, _, cluster, root, _, _ := githubStatusTestControllers(t, func(w http.ResponseWriter, r *http.Request) {
		requests.publish(t, w, r)
	}, requests.list)
	ctx := t.Context()
	root.Status.Source = &actionsv1alpha1.WorkflowRunSourceStatus{GitHub: &actionsv1alpha1.GitHubWorkflowRunStatus{
		StatusReportingMode: actionsv1alpha1.GitHubStatusReportingWorkflow,
	}}
	if err := cluster.Status().Update(ctx, root); err != nil {
		t.Fatal(err)
	}
	if err := reporter.reconcileGitHubStatuses(ctx, root); err != nil {
		t.Fatal(err)
	}
	if requests.writes != 1 || requests.history[0].State != "pending" {
		t.Fatalf("initial workflow report = %+v", requests.history)
	}

	// The rerun can start before GitHub receives the original attempt's result.
	root.Status.Conditions = append(root.Status.Conditions, metav1.Condition{
		Type: actionsv1alpha1.WorkflowRunConditionSucceeded, Status: metav1.ConditionFalse, Reason: "JobFailed",
	})
	if err := cluster.Status().Update(ctx, root); err != nil {
		t.Fatal(err)
	}
	ref := actionsv1alpha1.WorkflowRunReference{Name: root.Name, UID: root.UID}
	rerun := &actionsv1alpha1.WorkflowRun{
		ObjectMeta: metav1.ObjectMeta{Name: "retry", Namespace: root.Namespace, UID: "retry-uid", Labels: map[string]string{actionsv1alpha1.LabelWorkflowRunRootUID: string(root.UID)}},
		Spec:       *root.Spec.DeepCopy(),
		Status:     actionsv1alpha1.WorkflowRunStatus{WorkflowName: root.Status.WorkflowName},
	}
	rerun.Spec.Rerun = &actionsv1alpha1.WorkflowRunRerun{OriginalRunRef: ref, PreviousRunRef: ref, Attempt: 2}
	if err := cluster.Create(ctx, rerun); err != nil {
		t.Fatal(err)
	}
	job := &actionsv1alpha1.WorkflowJob{
		ObjectMeta: metav1.ObjectMeta{Name: "retry-build", Namespace: root.Namespace, UID: "retry-build-uid", Labels: map[string]string{actionsv1alpha1.LabelWorkflowRunUID: string(rerun.UID)}},
		Spec:       actionsv1alpha1.WorkflowJobSpec{WorkflowRunRef: corev1.LocalObjectReference{Name: rerun.Name}, JobID: "build"},
		Status:     actionsv1alpha1.WorkflowJobStatus{Result: actionsv1alpha1.WorkflowJobResultSuccess},
	}
	if err := cluster.Create(ctx, job); err != nil {
		t.Fatal(err)
	}
	for _, run := range []*actionsv1alpha1.WorkflowRun{rerun, root} {
		if err := reporter.reconcileGitHubStatuses(ctx, run); err != nil {
			t.Fatal(err)
		}
	}
	if githubStatusKeyMatches(root, rerun) || root.Labels[actionsv1alpha1.LabelGitHubStatusKey] == rerun.Labels[actionsv1alpha1.LabelGitHubStatusKey] {
		t.Fatal("different reporting modes shared status ownership")
	}
	if requests.writes != 3 || requests.history[0].Context != requests.history[2].Context || requests.history[0].State != "failure" ||
		requests.history[1].Context != "Open Actions / CI / build" || requests.history[1].State != "success" {
		t.Fatalf("reports across modes = %+v", requests.history)
	}
}

func TestGitHubWorkflowStatusPlanningFailure(t *testing.T) {
	for _, reason := range []string{"RerunInvalid", "WorkflowInvalid"} {
		t.Run(reason, func(t *testing.T) {
			requests := &githubStatusRequests{}
			reporter, workflow, cluster, root, _, _ := githubStatusTestControllers(t, func(w http.ResponseWriter, r *http.Request) {
				requests.publish(t, w, r)
			}, requests.list)
			ctx := t.Context()
			run := &actionsv1alpha1.WorkflowRun{
				ObjectMeta: metav1.ObjectMeta{Name: "attempt", UID: "attempt-uid", Namespace: root.Namespace, Finalizers: []string{workflowRunGitHubStatusFinalizer}},
				Spec:       *root.Spec.DeepCopy(),
			}
			if reason == "RerunInvalid" {
				ref := actionsv1alpha1.WorkflowRunReference{Name: root.Name, UID: root.UID}
				run.Spec.Rerun = &actionsv1alpha1.WorkflowRunRerun{OriginalRunRef: ref, PreviousRunRef: ref, Attempt: 2, JobIDs: []string{"build"}}
			}
			if err := cluster.Create(ctx, run); err != nil {
				t.Fatal(err)
			}
			setTestWorkflowRunIdentity(run)
			_, run.Status.Identity.Attempt = workflowRunLineage(run)
			run.Status.Source = &actionsv1alpha1.WorkflowRunSourceStatus{GitHub: &actionsv1alpha1.GitHubWorkflowRunStatus{
				StatusReportingMode: actionsv1alpha1.GitHubStatusReportingWorkflow,
			}}
			if err := cluster.Status().Update(ctx, run); err != nil {
				t.Fatal(err)
			}
			reconcile := func() {
				t.Helper()
				key := client.ObjectKeyFromObject(run)
				if _, err := reporter.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
					t.Fatal(err)
				}
				if err := cluster.Get(ctx, key, run); err != nil {
					t.Fatal(err)
				}
			}
			reconcile()
			if requests.writes != 1 || requests.history[0].State != "pending" {
				t.Fatalf("pre-planning reports = %+v", requests.history)
			}
			run.Status.WorkflowName = run.Spec.WorkflowPath
			if _, err := workflow.planningFailed(ctx, run, reason, fmt.Errorf("cannot plan WorkflowRun %q", run.Name), planningFailureTerminal); err != nil {
				t.Fatal(err)
			}
			reconcile()
			reconcile()
			if requests.writes != 2 || requests.history[0].State != "failure" || requests.history[0].Context != requests.history[1].Context || requests.history[0].Context != "Open Actions / "+run.Spec.WorkflowPath {
				t.Fatalf("planning failure reports = %+v", requests.history)
			}
			github := run.Status.Source.GitHub
			if github.ValidationStatus != nil || github.CommitStatus == nil || github.CommitStatus.State != "failure" {
				t.Fatalf("stored workflow report = %+v", github)
			}
		})
	}
}

func TestWorkflowRunCommitStatusReport(t *testing.T) {
	for _, test := range []struct {
		reason, state, description string
	}{
		{"JobFailed", "failure", "Failing"},
		{"JobTimedOut", "error", "Timed out"},
		{"JobCancelled", "error", "Cancelled"},
		{"RevisionSuperseded", "error", "Cancelled"},
		{"WorkflowInvalid", "failure", "Workflow validation failed"},
	} {
		run := &actionsv1alpha1.WorkflowRun{}
		run.Status.Conditions = []metav1.Condition{{Type: actionsv1alpha1.WorkflowRunConditionSucceeded, Status: metav1.ConditionFalse, Reason: test.reason}}
		if got := workflowRunCommitStatusReport(run); got.State != test.state || got.Description != test.description {
			t.Errorf("%s: got %+v, want %s %q", test.reason, got, test.state, test.description)
		}
	}
	now := metav1.Now()
	run := &actionsv1alpha1.WorkflowRun{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now}}
	if got := workflowRunCommitStatusReport(run); got.State != "error" || got.Description != "Cancelled" {
		t.Errorf("deleting run = %+v", got)
	}
}

func TestGitHubStatusRecoversUnrecordedWrites(t *testing.T) {
	requests := &githubStatusRequests{}
	reporter, _, clusterClient, run, build, _ := githubStatusTestControllers(t, func(w http.ResponseWriter, r *http.Request) {
		requests.publish(t, w, r)
	}, requests.list)
	if err := reporter.reconcileGitHubStatuses(t.Context(), run); err != nil {
		t.Fatal(err)
	}
	if err := clusterClient.Get(t.Context(), client.ObjectKeyFromObject(build), build); err != nil {
		t.Fatal(err)
	}
	build.Status.Result = actionsv1alpha1.WorkflowJobResultSuccess
	if err := clusterClient.Status().Update(t.Context(), build); err != nil {
		t.Fatal(err)
	}
	reporter.Client = interceptor.NewClient(clusterClient.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, name string, object client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			return apierrors.NewConflict(actionsv1alpha1.GroupVersion.WithResource("workflowjobs").GroupResource(), object.GetName(), fmt.Errorf("status update unavailable"))
		},
	})
	if err := reporter.reconcileGitHubStatuses(t.Context(), run); err == nil {
		t.Fatal("reporting ignored a failed Kubernetes status update")
	}
	restarted := &GitHubStatusReconciler{Client: clusterClient, APIReader: clusterClient, GitHub: reporter.GitHub, ConsoleURL: reporter.ConsoleURL}
	if err := restarted.reconcileGitHubStatuses(t.Context(), run); err != nil {
		t.Fatal(err)
	}
	if requests.reads != 2 || requests.writes != 3 {
		t.Fatalf("retry duplicated an accepted report: GETs=%d, POSTs=%d", requests.reads, requests.writes)
	}
	if err := clusterClient.Get(t.Context(), client.ObjectKeyFromObject(build), build); err != nil {
		t.Fatal(err)
	}
	request := workflowJobCommitStatusRequest(reporter.ConsoleURL, run, build, workflowJobCommitStatusReport(run, build))
	if status := workflowJobCommitStatus(build); status == nil || status.ReportDigest != commitStatusReportDigest(request) {
		t.Fatalf("recovered status = %#v", status)
	}
}

func TestGitHubStatusRequiresDurableIntentBeforeWriting(t *testing.T) {
	requests := &githubStatusRequests{}
	reporter, _, clusterClient, run, _, _ := githubStatusTestControllers(t, func(w http.ResponseWriter, r *http.Request) {
		requests.publish(t, w, r)
	}, requests.list)
	reporter.Client = interceptor.NewClient(clusterClient.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, object client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if configMap, ok := object.(*corev1.ConfigMap); ok {
				owner := githubStatusOwner{}
				if err := json.Unmarshal([]byte(configMap.Data[githubStatusOwnerDataKey]), &owner); err != nil {
					t.Fatal(err)
				}
				if owner.Reporting != nil {
					return apierrors.NewConflict(corev1.Resource("configmaps"), object.GetName(), fmt.Errorf("report checkpoint unavailable"))
				}
			}
			return c.Patch(ctx, object, patch, opts...)
		},
	})
	if err := reporter.reconcileGitHubStatuses(t.Context(), run); err == nil {
		t.Fatal("reporting ignored a failed intent checkpoint")
	}
	if requests.writes != 0 {
		t.Fatalf("GitHub received %d writes without durable intent", requests.writes)
	}
	reporter.Client = clusterClient
	if err := reporter.reconcileGitHubStatuses(t.Context(), run); err != nil {
		t.Fatal(err)
	}
	if requests.writes != 2 {
		t.Fatalf("reports after checkpoint recovered = %d, want 2", requests.writes)
	}
}

func TestGitHubStatusRecoversUncertainResponse(t *testing.T) {
	requests := &githubStatusRequests{}
	reporter, _, clusterClient, run, _, _ := githubStatusTestControllers(t, func(w http.ResponseWriter, r *http.Request) {
		response := httptest.NewRecorder()
		requests.publish(t, response, r)
		if requests.writes == 1 {
			http.Error(w, "response unavailable", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, response.Body.String())
	}, requests.list)
	if err := reporter.reconcileGitHubStatuses(t.Context(), run); err == nil {
		t.Fatal("reporting ignored an uncertain GitHub response")
	}
	restarted := &GitHubStatusReconciler{Client: clusterClient, APIReader: clusterClient, GitHub: reporter.GitHub, ConsoleURL: reporter.ConsoleURL}
	for range 2 {
		if err := restarted.reconcileGitHubStatuses(t.Context(), run); err != nil {
			t.Fatal(err)
		}
	}
	if requests.reads != 2 || requests.writes != 2 {
		t.Fatalf("uncertain response recovery: GETs=%d, POSTs=%d; want 2 and 2", requests.reads, requests.writes)
	}
}
