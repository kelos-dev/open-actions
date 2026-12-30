package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	"github.com/kelos-dev/open-actions/internal/workflow"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func createWithJobUID(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
	if job, ok := obj.(*actionsv1alpha1.WorkflowJob); ok {
		job.UID = uuid.NewUUID()
	}
	return c.Create(ctx, obj, opts...)
}

func TestPackedJobPlanCreatesAndProjections(t *testing.T) {
	ctx := t.Context()
	definition, err := workflow.Parse([]byte(`name: CI
on: push
jobs:
  build:
    strategy:
      matrix:
        arch: [amd64, arm64]
    runs-on: ubuntu-latest
    steps:
      - run: make build
`))
	if err != nil {
		t.Fatal(err)
	}
	creates := 0
	cluster := fake.NewClientBuilder().WithScheme(runnerTestScheme(t)).
		WithStatusSubresource(&actionsv1alpha1.WorkflowRun{}, &actionsv1alpha1.WorkflowJob{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*corev1.ConfigMap); ok {
					creates++
				}
				return createWithJobUID(ctx, c, obj, opts...)
			},
		}).Build()
	r := &WorkflowRunReconciler{Client: cluster, APIReader: cluster}
	executor := &RunnerReconciler{Client: cluster}
	project := &actionsv1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "project", UID: "project-uid"}}
	runner := &actionsv1alpha1.Runner{Spec: actionsv1alpha1.RunnerSpec{Execution: runnerExecution("runner:test")}}
	for i := range 6 {
		name := fmt.Sprintf("ci-%d", i)
		run := &actionsv1alpha1.WorkflowRun{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID(name)}}
		run.Spec.Source.GitHub = &actionsv1alpha1.GitHubWorkflowRunSource{Event: actionsv1alpha1.GitHubEvent{Name: "push"}}
		setTestWorkflowRunIdentity(run)
		if err := cluster.Create(ctx, run); err != nil {
			t.Fatal(err)
		}
		plans, _, err := r.planWorkflowJobs(run, definition, map[string]any{"deploy": true}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.ensureWorkflowJobs(ctx, run, project, plans); err != nil {
			t.Fatal(err)
		}
		counter := &countingReader{Reader: cluster}
		observer := &WorkflowRunReconciler{Client: cluster, APIReader: counter}
		if _, err := observer.observeWorkflowJobs(ctx, run, "CI", 2); err != nil {
			t.Fatal(err)
		}
		if run.Status.Jobs.Queued != 2 || counter.getCount != 1 {
			t.Fatalf("queued jobs = %d, plan reads = %d, want 2 jobs and 1 read", run.Status.Jobs.Queued, counter.getCount)
		}
		jobs := &actionsv1alpha1.WorkflowJobList{}
		if err := cluster.List(ctx, jobs, client.MatchingLabels{actionsv1alpha1.LabelWorkflowRunUID: name}); err != nil || len(jobs.Items) != 2 {
			t.Fatalf("jobs = %d, error = %v", len(jobs.Items), err)
		}
		jobs.Items[0].Spec.If = "inputs.deploy"
		if inputs, err := r.workflowJobGraphInputValues(ctx, jobs.Items); err != nil || inputs["deploy"] != true {
			t.Fatalf("inputs = %v, error = %v", inputs, err)
		}
		for j := range jobs.Items {
			job := &jobs.Items[j]
			config, _, err := readJobPlan(ctx, cluster, job)
			if err != nil || !metav1.IsControlledBy(config, run) || len(config.Data) != 2 {
				t.Fatalf("packed ConfigMap = %+v, error = %v", config, err)
			}
			native, err := executor.buildJob(job, run, project, runner, nativeJobStartDeadline)
			if err != nil {
				t.Fatal(err)
			}
			volume := native.Spec.Template.Spec.Volumes[0].ConfigMap
			if volume.Name != config.Name || !slices.Equal(volume.Items, []corev1.KeyToPath{{Key: string(job.UID), Path: "job.json"}}) {
				t.Fatalf("plan projection for %s = %+v", job.Name, volume)
			}
			matrix, err := r.workflowJobMatrixExpressionContext(ctx, job)
			if err != nil || matrix["arch"] != job.Spec.Matrix.Values["arch"] {
				t.Fatalf("matrix = %v, error = %v", matrix, err)
			}
			if _, err := r.rerunMatrixJob(ctx, run, job); err != nil {
				t.Fatal(err)
			}
		}
	}
	configs := &corev1.ConfigMapList{}
	if err := cluster.List(ctx, configs); err != nil {
		t.Fatal(err)
	}
	if creates != 6 || len(configs.Items) != 6 {
		t.Fatalf("12 jobs across 6 runs made %d ConfigMap creates and left %d objects, want 6 each", creates, len(configs.Items))
	}
}

func TestJobPlanLayout(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		count, bytes              int
		partial, deferred, packed bool
	}{
		{name: "single", count: 1},
		{name: "size limit", count: 2, bytes: maxPackedPlanBytes, packed: true},
		{name: "byte overflow", count: 2, bytes: maxPackedPlanBytes + 1},
		{name: "job overflow", count: maxPackedJobs + 1},
		{name: "partially planned during upgrade", count: 2, partial: true},
		{name: "deferred batch", count: 2, deferred: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cluster := fake.NewClientBuilder().WithScheme(runnerTestScheme(t)).WithInterceptorFuncs(interceptor.Funcs{Create: createWithJobUID}).Build()
			r := &WorkflowRunReconciler{Client: cluster, APIReader: cluster}
			project := &actionsv1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "project", UID: "project-uid"}}
			run := &actionsv1alpha1.WorkflowRun{ObjectMeta: metav1.ObjectMeta{Name: "ci", Namespace: "default", UID: "run-uid"}}
			if tc.deferred {
				run.Annotations = map[string]string{actionsv1alpha1.AnnotationWorkflowPlan: "manifest"}
			}
			plans := make([]plannedWorkflowJob, tc.count)
			for i := range plans {
				plans[i] = plannedWorkflowJob{id: fmt.Sprintf("job-%d", i), plan: "{}"}
			}
			if tc.bytes > 0 {
				plans[0].plan += strings.Repeat(" ", tc.bytes-4)
			}
			if tc.partial {
				if err := r.ensureWorkflowJobs(ctx, run, project, plans[:1]); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 {
				if err := r.ensureWorkflowJobs(ctx, run, project, plans); err != nil {
					t.Fatal(err)
				}
			}
			configs := &corev1.ConfigMapList{}
			if err := cluster.List(ctx, configs); err != nil {
				t.Fatal(err)
			}
			want := tc.count
			if tc.packed {
				want = 1
			}
			if len(configs.Items) != want {
				t.Fatalf("ConfigMaps = %d, want %d", len(configs.Items), want)
			}
			jobs := &actionsv1alpha1.WorkflowJobList{}
			if err := cluster.List(ctx, jobs); err != nil {
				t.Fatal(err)
			}
			for _, job := range jobs.Items {
				if _, _, err := readJobPlan(ctx, cluster, &job); err != nil || hasPackedJobPlan(&job) != tc.packed {
					t.Fatalf("plan for %s, error = %v", job.Name, err)
				}
			}
		})
	}
}

func TestPackedJobPlanRetry(t *testing.T) {
	ctx := t.Context()
	interrupted := errors.New("interrupted before plan creation")
	attempts := 0
	cluster := fake.NewClientBuilder().WithScheme(runnerTestScheme(t)).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*corev1.ConfigMap); ok {
				attempts++
				if attempts == 1 {
					return interrupted
				}
			}
			return createWithJobUID(ctx, c, obj, opts...)
		},
	}).Build()
	r := &WorkflowRunReconciler{Client: cluster, APIReader: cluster}
	run := &actionsv1alpha1.WorkflowRun{ObjectMeta: metav1.ObjectMeta{Name: "ci", Namespace: "default", UID: "run-uid"}}
	project := &actionsv1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "project", UID: "project-uid"}}
	plans := []plannedWorkflowJob{{id: "build", plan: `{"jobID":"build"}`}, {id: "test", plan: `{"jobID":"test"}`}}
	if err := r.ensureWorkflowJobs(ctx, run, project, plans); !errors.Is(err, interrupted) {
		t.Fatalf("initial create = %v", err)
	}
	jobs := &actionsv1alpha1.WorkflowJobList{}
	if err := cluster.List(ctx, jobs); err != nil || len(jobs.Items) != 2 {
		t.Fatalf("jobs = %d, error = %v", len(jobs.Items), err)
	}
	job := &jobs.Items[0]
	if _, _, err := readJobPlan(ctx, cluster, job); !apierrors.IsNotFound(err) {
		t.Fatalf("missing plan = %v", err)
	}
	if err := r.ensureWorkflowJobs(ctx, run, project, plans); err != nil {
		t.Fatal(err)
	}
	config, _, err := readJobPlan(ctx, cluster, job)
	if err != nil {
		t.Fatal(err)
	}
	plans[1].plan = "{}"
	var terminal *terminalPlanningError
	if err := r.ensureWorkflowJobs(ctx, run, project, plans); !errors.As(err, &terminal) {
		t.Fatalf("changed retry = %v", err)
	}
	standalone := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: childName(job.Name, "plan"), Namespace: job.Namespace}, Immutable: pointerTo(true), Data: map[string]string{jobPlanKey: "{}"}}
	if err := controllerutil.SetControllerReference(job, standalone, cluster.Scheme()); err != nil {
		t.Fatal(err)
	}
	reader := fake.NewClientBuilder().WithScheme(cluster.Scheme()).WithObjects(standalone).Build()
	if _, _, err := readJobPlan(ctx, reader, job); !apierrors.IsNotFound(err) {
		t.Fatalf("missing packed snapshot with per-job plan = %v", err)
	}
	for _, tc := range []struct {
		name   string
		change func(*corev1.ConfigMap, *actionsv1alpha1.WorkflowJob)
	}{
		{"replaced job", func(_ *corev1.ConfigMap, j *actionsv1alpha1.WorkflowJob) { j.UID = "replacement" }},
		{"wrong run", func(cm *corev1.ConfigMap, _ *actionsv1alpha1.WorkflowJob) { cm.OwnerReferences[0].UID = "another-run" }},
		{"unowned job", func(_ *corev1.ConfigMap, j *actionsv1alpha1.WorkflowJob) { j.OwnerReferences = nil }},
		{"mutable", func(cm *corev1.ConfigMap, _ *actionsv1alpha1.WorkflowJob) { cm.Immutable = nil }},
		{"missing key", func(cm *corev1.ConfigMap, j *actionsv1alpha1.WorkflowJob) { delete(cm.Data, string(j.UID)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cm, j := config.DeepCopy(), job.DeepCopy()
			tc.change(cm, j)
			reader := fake.NewClientBuilder().WithScheme(cluster.Scheme()).WithObjects(cm, standalone).Build()
			if _, _, err := readJobPlan(ctx, reader, j); !errors.As(err, &terminal) {
				t.Fatalf("invalid plan = %v", err)
			}
		})
	}
}

func TestWorkflowCancellationWithMissingPackedPlan(t *testing.T) {
	f := newDeferredRerunFixture(t, `on: push
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - run: build
  test:
    runs-on: ubuntu-latest
    steps:
      - run: test
  upload:
    needs: test
    if: always()
    strategy:
      matrix:
        arch: [amd64]
    concurrency: upload-${{ matrix.arch }}
    runs-on: ubuntu-latest
    steps:
      - run: upload
`)
	ctx := t.Context()
	run := f.root
	running := f.jobs(run)["build"]
	running.Status.RunnerRef = &corev1.LocalObjectReference{Name: "runner"}
	if err := f.reconciler.Status().Update(ctx, &running); err != nil {
		t.Fatal(err)
	}
	native := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Namespace: run.Namespace, Name: running.Name,
		Labels: map[string]string{actionsv1alpha1.LabelWorkflowRunUID: string(run.UID)},
	}}
	if err := controllerutil.SetControllerReference(&running, native, f.reconciler.Scheme()); err != nil {
		t.Fatal(err)
	}
	if err := f.reconciler.Create(ctx, native); err != nil {
		t.Fatal(err)
	}
	if err := f.reconciler.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: packedJobPlanName(run.Name), Namespace: run.Namespace}}); err != nil {
		t.Fatal(err)
	}
	run.Spec.CancelRequested = true
	if err := f.reconciler.Update(ctx, run); err != nil {
		t.Fatal(err)
	}
	f.reconcile(run)
	jobs := f.jobs(run)
	running = jobs["build"]
	if workflowJobCancellationCondition(&running) == nil || jobs["test"].Status.Result != actionsv1alpha1.WorkflowJobResultCancelled {
		t.Fatalf("running and queued jobs did not receive cancellation: %+v", jobs)
	}
	// The dependent job becomes eligible for concurrency evaluation once test is cancelled.
	f.reconcile(run)
	upload, ok := f.jobs(run)["upload-matrix-1"]
	if !ok || upload.Status.Concurrency != nil || workflowJobReady(&upload) {
		t.Fatalf("matrix job without a plan = %+v", upload)
	}
}
