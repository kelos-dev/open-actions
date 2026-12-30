package controller

import (
	"context"
	"errors"
	"fmt"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Each kubelet fetches the whole ConfigMap to project one key. Bound the read
// cost as well as the size of the immutable snapshot.
const (
	maxPackedJobs      = 16
	maxPackedPlanBytes = 128 * 1024
)

func canPackJobPlans(run *actionsv1alpha1.WorkflowRun, plans []plannedWorkflowJob, existing map[string]*actionsv1alpha1.WorkflowJob) bool {
	// A run with a deferred plan creates jobs in separate batches.
	if run.Annotations[actionsv1alpha1.AnnotationWorkflowPlan] != "" || len(plans) < 2 || len(plans) > maxPackedJobs {
		return false
	}
	size := 0
	for _, item := range plans {
		size += len(item.plan)
		if size > maxPackedPlanBytes {
			return false
		}
		// Keep partially planned runs on their original layout across upgrades.
		if job := existing[item.id]; job != nil && !hasPackedJobPlan(job) {
			return false
		}
	}
	return true
}

// The immutable job name selects exactly one layout, even if a ConfigMap
// disappears or someone edits the job's labels or annotations.
func hasPackedJobPlan(job *actionsv1alpha1.WorkflowJob) bool {
	return job.Name == workflowJobNameForPlan(job.Spec.WorkflowRunRef.Name, job.Spec.JobID, true)
}

func packedJobPlanName(runName string) string {
	return childName(runName, "job-plans")
}

func jobPlanLocation(job *actionsv1alpha1.WorkflowJob) (name, key string) {
	if hasPackedJobPlan(job) {
		return packedJobPlanName(job.Spec.WorkflowRunRef.Name), string(job.UID)
	}
	return childName(job.Name, "plan"), jobPlanKey
}

func readJobPlan(ctx context.Context, reader client.Reader, job *actionsv1alpha1.WorkflowJob) (*corev1.ConfigMap, string, error) {
	plans := jobPlanReader{reader: reader}
	return plans.read(ctx, job)
}

// Reuse one immutable snapshot while observing a run. Every job still needs
// its own ownership and key checks.
type jobPlanReader struct {
	reader client.Reader
	packed *corev1.ConfigMap
}

func (plans *jobPlanReader) read(ctx context.Context, job *actionsv1alpha1.WorkflowJob) (*corev1.ConfigMap, string, error) {
	name, key := jobPlanLocation(job)
	config := plans.packed
	if config == nil || config.Name != name || config.Namespace != job.Namespace {
		config = &corev1.ConfigMap{}
		if err := plans.reader.Get(ctx, client.ObjectKey{Namespace: job.Namespace, Name: name}, config); err != nil {
			return nil, "", fmt.Errorf("get job plan ConfigMap %q for WorkflowJob %q: %w", name, job.Name, err)
		}
		if hasPackedJobPlan(job) {
			plans.packed = config
		}
	}
	if config.Immutable == nil || !*config.Immutable || !jobPlanOwnerMatches(config, job) || config.Data[key] == "" {
		return nil, "", &terminalPlanningError{cause: fmt.Errorf("ConfigMap %q does not contain a valid immutable plan for WorkflowJob %q", name, job.Name)}
	}
	return config, config.Data[key], nil
}

func jobPlanOwnerMatches(config *corev1.ConfigMap, job *actionsv1alpha1.WorkflowJob) bool {
	owner := metav1.GetControllerOf(config)
	if owner == nil || owner.APIVersion != actionsv1alpha1.GroupVersion.String() || job.UID == "" {
		return false
	}
	if !hasPackedJobPlan(job) {
		return owner.Kind == "WorkflowJob" && owner.Name == job.Name && owner.UID == job.UID
	}
	run := metav1.GetControllerOf(job)
	return run != nil && run.APIVersion == owner.APIVersion && run.Kind == "WorkflowRun" && owner.Kind == run.Kind &&
		run.Name == job.Spec.WorkflowRunRef.Name && owner.Name == run.Name && run.UID != "" && owner.UID == run.UID &&
		job.Labels[actionsv1alpha1.LabelWorkflowRunUID] == string(run.UID)
}

func jobPlanUnavailable(err error) bool {
	var invalid *terminalPlanningError
	return apierrors.IsNotFound(err) || errors.As(err, &invalid)
}
