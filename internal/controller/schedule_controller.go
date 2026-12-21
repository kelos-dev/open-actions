package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	githubclient "github.com/kelos-dev/open-actions/internal/github"
	"github.com/kelos-dev/open-actions/internal/workflow"
	"github.com/robfig/cron/v3"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	maxScheduledRepositories = 1000
	maxScheduledWorkflows    = 100
	scheduleFailureRetry     = 5 * time.Second
	scheduleRefreshInterval  = 15 * time.Minute
)

type ScheduleReconciler struct {
	client.Client
	APIReader                          client.Reader
	GitHub                             *githubclient.Client
	Logger                             *slog.Logger
	WorkflowRunTTLSecondsAfterFinished *int32
	Now                                func() time.Time
	WebhookDisabled                    bool
	cacheMutex                         sync.Mutex
	projects                           map[client.ObjectKey]*projectSchedules
}

// The controller work queue serializes reconciles per Project. Delivery workers
// only write invalidations under cacheMutex, including during a GitHub request.
type projectSchedules struct {
	uid          string
	generation   int64
	listedAt     time.Time
	refreshAt    time.Time
	repositories []scheduleCacheEntry

	refresh bool
	pushes  map[int64]map[string]bool
}

type scheduleCacheEntry struct {
	Repository githubclient.Repository
	Revision   string
	Workflows  []scheduledWorkflow
	CheckedAt  time.Time
}

func (entry scheduleCacheEntry) due(now time.Time) bool {
	for _, item := range entry.Workflows {
		for _, trigger := range item.Triggers {
			if workflow.ScheduleMatches(trigger.Schedule, now) {
				return true
			}
		}
	}
	return false
}

type scheduleRepositoryError struct {
	cause error
}

func (e scheduleRepositoryError) Error() string {
	return e.cause.Error()
}

func (e scheduleRepositoryError) Unwrap() error {
	return e.cause
}

func permanentScheduleRepositoryError(err error) error {
	return scheduleRepositoryError{cause: err}
}

func retryScheduleRepository(err error) bool {
	permanent := scheduleRepositoryError{}
	return !errors.As(err, &permanent)
}

type scheduledWorkflow struct {
	Path     string
	Triggers []scheduledTrigger
}

type scheduledTrigger struct {
	Expression string
	Schedule   cron.Schedule
}

func (r *ScheduleReconciler) Reconcile(ctx context.Context, request ctrl.Request) (result ctrl.Result, reconcileErr error) {
	defer func() {
		result, reconcileErr = requeueAfterGitHubRateLimit(ctx, result, reconcileErr, r.now())
	}()
	project := &actionsv1alpha1.Project{}
	if err := r.Get(ctx, request.NamespacedName, project); err != nil {
		if apierrors.IsNotFound(err) {
			r.cacheMutex.Lock()
			delete(r.projects, request.NamespacedName)
			r.cacheMutex.Unlock()
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	now := r.now().UTC().Truncate(time.Minute)
	configured := meta.FindStatusCondition(project.Status.Conditions, actionsv1alpha1.ProjectConditionConfigured)
	if configured == nil || configured.Status != metav1.ConditionTrue || configured.ObservedGeneration != project.Generation {
		return ctrl.Result{RequeueAfter: r.nextMinute()}, nil
	}
	state := r.projectSchedules(project)
	installation := sync.OnceValues(func() (*githubclient.InstallationClient, error) {
		githubConfig := project.Spec.Source.GitHub
		privateKey, err := secretValue(ctx, r.APIReader, project.Namespace, githubConfig.PrivateKeySecretRef)
		if err != nil {
			return nil, err
		}
		return r.GitHub.CachedInstallationForAllRepositories(ctx, githubConfig.AppID, githubConfig.InstallationID, privateKey, githubclient.InstallationPermissions{"contents": "read"})
	})
	if !now.Before(state.refreshAt) {
		gh, err := installation()
		if err != nil {
			return ctrl.Result{}, err
		}
		repositories, err := gh.ListRepositories(ctx, maxScheduledRepositories+1)
		if err != nil {
			return ctrl.Result{}, err
		}
		if len(repositories) > maxScheduledRepositories {
			return ctrl.Result{}, fmt.Errorf("GitHub App installation contains more than %d repositories; scheduled discovery supports at most %d", maxScheduledRepositories, maxScheduledRepositories)
		}
		state.updateRepositories(repositories, now)
		if r.WebhookDisabled {
			state.refreshAt = now.Add(time.Minute)
		}
	}
	created := 0
	repositoryFailed := false
	for i := range state.repositories {
		entry := &state.repositories[i]
		if !entry.CheckedAt.IsZero() && !entry.due(now) {
			continue
		}
		gh, err := installation()
		if err != nil {
			return ctrl.Result{}, err
		}
		count, err := r.reconcileRepository(ctx, project, gh, entry, state.listedAt.Equal(now), now)
		if err != nil {
			if _, limited := githubclient.RetryDelay(err, r.now()); limited {
				return ctrl.Result{}, err
			}
			repository := entry.Repository
			r.Logger.Warn("skipping repository during scheduled workflow discovery", "repository", repository.Owner.Login+"/"+repository.Name, "error", err)
			if retryScheduleRepository(err) {
				repositoryFailed = true
			}
			continue
		}
		created += count
	}
	if created > 0 {
		r.Logger.Info("created scheduled workflow runs", "project", project.Name, "namespace", project.Namespace, "workflow_runs", created)
	}
	if repositoryFailed {
		return r.scheduleFailureRequeue(now), nil
	}
	return r.scheduleRequeue(now), nil
}

// InvalidateSchedules marks installation changes or a pushed ref for the next
// minute. The leader resolves the current head even for out-of-order deliveries.
func (r *ScheduleReconciler) InvalidateSchedules(project *actionsv1alpha1.Project, repositoryID int64, ref string) {
	r.cacheMutex.Lock()
	defer r.cacheMutex.Unlock()
	state := r.projects[client.ObjectKeyFromObject(project)]
	if state == nil || state.uid != string(project.UID) {
		return
	}
	if ref == "" {
		state.refresh = true
		return
	}
	if state.pushes == nil {
		state.pushes = make(map[int64]map[string]bool)
	}
	if state.pushes[repositoryID] == nil {
		state.pushes[repositoryID] = make(map[string]bool)
	}
	state.pushes[repositoryID][ref] = true
}

func (r *ScheduleReconciler) projectSchedules(project *actionsv1alpha1.Project) *projectSchedules {
	r.cacheMutex.Lock()
	defer r.cacheMutex.Unlock()
	key := client.ObjectKeyFromObject(project)
	state := r.projects[key]
	if state == nil || state.uid != string(project.UID) || state.generation != project.Generation {
		if r.projects == nil {
			r.projects = make(map[client.ObjectKey]*projectSchedules)
		}
		state = &projectSchedules{uid: string(project.UID), generation: project.Generation}
		r.projects[key] = state
	}
	if state.refresh {
		state.refreshAt = time.Time{}
		state.refresh = false
	}
	if len(state.pushes) > 0 {
		for i := range state.repositories {
			entry := &state.repositories[i]
			repository := entry.Repository
			if state.pushes[repository.ID]["refs/heads/"+repository.DefaultBranch] {
				entry.CheckedAt = time.Time{}
			}
			delete(state.pushes, repository.ID)
		}
		if len(state.pushes) > 0 {
			state.refreshAt = time.Time{}
		}
		state.pushes = nil
	}
	return state
}

func (s *projectSchedules) updateRepositories(repositories []githubclient.Repository, now time.Time) {
	previous := make(map[int64]scheduleCacheEntry, len(s.repositories))
	for _, entry := range s.repositories {
		previous[entry.Repository.ID] = entry
	}
	s.repositories = make([]scheduleCacheEntry, len(repositories))
	for i, repository := range repositories {
		entry := previous[repository.ID]
		old := entry.Repository
		if old.DefaultBranch != repository.DefaultBranch || old.Owner != repository.Owner || old.Name != repository.Name ||
			!old.PushedAt.Equal(repository.PushedAt) || (repository.PushedAt.IsZero() && entry.Revision != "") {
			entry.CheckedAt = time.Time{}
		}
		entry.Repository = repository
		s.repositories[i] = entry
	}
	s.listedAt = now
	// Spread installation scans across the interval after the initial discovery.
	offset := time.Duration(sha256.Sum256([]byte(s.uid))[0]) * time.Minute % scheduleRefreshInterval
	s.refreshAt = now.Add(-offset).Truncate(scheduleRefreshInterval).Add(scheduleRefreshInterval + offset)
}

func (r *ScheduleReconciler) refreshSchedule(ctx context.Context, project *actionsv1alpha1.Project, installation *githubclient.InstallationClient, entry *scheduleCacheEntry, listed bool, now time.Time) error {
	repository := entry.Repository
	if repository.ID < 1 || repository.Owner.Login == "" || repository.Name == "" || repository.DefaultBranch == "" {
		return permanentScheduleRepositoryError(errors.New("GitHub returned an incomplete installation repository"))
	}
	if !listed {
		current, err := installation.GetRepository(ctx, repository.Owner.Login, repository.Name)
		if err != nil {
			apiError := &githubclient.APIError{}
			if errors.As(err, &apiError) && apiError.StatusCode == http.StatusNotFound {
				r.InvalidateSchedules(project, 0, "")
			}
			return err
		}
		if current.ID != repository.ID || current.Owner.Login == "" || current.Name == "" || current.DefaultBranch == "" {
			r.InvalidateSchedules(project, 0, "")
			return fmt.Errorf("invalid identity or default branch for repository %s/%s", repository.Owner.Login, repository.Name)
		}
		repository = current
	}
	// The push timestamp can be unchanged even when the due workflow was removed.
	revision, err := installation.ResolveRevision(ctx, repository.Owner.Login, repository.Name, repository.DefaultBranch)
	if err != nil {
		if emptyRepositoryError(err) {
			*entry = scheduleCacheEntry{Repository: repository, CheckedAt: now}
			return nil
		}
		return err
	}
	if entry.Revision != revision {
		workflows, err := r.discoverScheduledWorkflows(ctx, project, installation, repository, revision)
		if err != nil && retryScheduleRepository(err) {
			return err
		}
		*entry = scheduleCacheEntry{Repository: repository, Revision: revision, Workflows: workflows, CheckedAt: now}
		return err
	}
	entry.Repository = repository
	entry.CheckedAt = now
	return nil
}

func (r *ScheduleReconciler) reconcileRepository(ctx context.Context, project *actionsv1alpha1.Project, installation *githubclient.InstallationClient, entry *scheduleCacheEntry, listed bool, now time.Time) (int, error) {
	if !entry.CheckedAt.Equal(now) {
		if err := r.refreshSchedule(ctx, project, installation, entry, listed, now); err != nil {
			return 0, err
		}
	}
	created := 0
	for _, item := range entry.Workflows {
		for _, trigger := range item.Triggers {
			if !workflow.ScheduleMatches(trigger.Schedule, now) {
				continue
			}
			wasCreated, err := r.createWorkflowRun(ctx, project, entry.Repository, item.Path, trigger.Expression, entry.Revision, now)
			if err != nil {
				return 0, err
			}
			if wasCreated {
				created++
			}
		}
	}
	return created, nil
}

func emptyRepositoryError(err error) bool {
	apiError := &githubclient.APIError{}
	if errors.As(err, &apiError) && apiError.StatusCode == http.StatusConflict && strings.EqualFold(strings.TrimSpace(apiError.Message), "Git Repository is empty.") {
		return true
	}
	return strings.Contains(err.Error(), "GitHub returned no commits")
}

func (r *ScheduleReconciler) discoverScheduledWorkflows(ctx context.Context, project *actionsv1alpha1.Project, installation *githubclient.InstallationClient, repository githubclient.Repository, revision string) ([]scheduledWorkflow, error) {
	contents, err := installation.ListDirectory(ctx, repository.Owner.Login, repository.Name, project.Spec.EffectiveWorkflowDirectory(), revision)
	if err != nil {
		apiError := &githubclient.APIError{}
		if errors.As(err, &apiError) && apiError.StatusCode == http.StatusNotFound && apiError.Message == "Not Found" {
			return nil, nil
		}
		return nil, err
	}
	workflowPaths := make([]string, 0, len(contents))
	for _, content := range contents {
		if content.Type == "file" {
			extension := filepath.Ext(content.Path)
			if extension == ".yaml" || extension == ".yml" {
				workflowPaths = append(workflowPaths, content.Path)
			}
		}
	}
	if len(workflowPaths) > maxScheduledWorkflows {
		return nil, permanentScheduleRepositoryError(fmt.Errorf("repository %s/%s contains %d workflow files; scheduled discovery supports at most %d", repository.Owner.Login, repository.Name, len(workflowPaths), maxScheduledWorkflows))
	}
	result := make([]scheduledWorkflow, 0, len(workflowPaths))
	for _, workflowPath := range workflowPaths {
		data, err := installation.GetFile(ctx, repository.Owner.Login, repository.Name, workflowPath, revision)
		if err != nil {
			return nil, err
		}
		definition, err := workflow.Parse(data)
		if err != nil {
			r.Logger.Warn("skipping invalid scheduled workflow", "repository", repository.Owner.Login+"/"+repository.Name, "path", workflowPath, "error", err)
			continue
		}
		filter, found := definition.On.Events["schedule"]
		if !found {
			continue
		}
		item := scheduledWorkflow{Path: workflowPath, Triggers: make([]scheduledTrigger, 0, len(filter.Schedules))}
		for _, configuredSchedule := range filter.Schedules {
			parsed, err := workflow.ParseCron(configuredSchedule.Cron)
			if err != nil {
				return nil, permanentScheduleRepositoryError(fmt.Errorf("parse validated schedule %q: %w", configuredSchedule.Cron, err))
			}
			item.Triggers = append(item.Triggers, scheduledTrigger{Expression: configuredSchedule.Cron, Schedule: parsed})
		}
		result = append(result, item)
	}
	return result, nil
}

func (r *ScheduleReconciler) createWorkflowRun(ctx context.Context, project *actionsv1alpha1.Project, repository githubclient.Repository, workflowPath, schedule, revision string, scheduledAt time.Time) (bool, error) {
	identity := strings.Join([]string{string(project.UID), fmt.Sprint(repository.ID), workflowPath, schedule, scheduledAt.Format(time.RFC3339)}, "\x00")
	digest := sha256.Sum256([]byte(identity))
	desired := &actionsv1alpha1.WorkflowRun{
		ObjectMeta: metav1.ObjectMeta{
			Name: "schedule-" + hex.EncodeToString(digest[:10]), Namespace: project.Namespace,
			Finalizers: []string{workflowRunScheduleFinalizer},
		},
		Spec: actionsv1alpha1.WorkflowRunSpec{
			ProjectRef:              corev1.LocalObjectReference{Name: project.Name},
			TTLSecondsAfterFinished: r.WorkflowRunTTLSecondsAfterFinished,
			Source: actionsv1alpha1.WorkflowRunSource{Type: actionsv1alpha1.SourceTypeGitHub, GitHub: &actionsv1alpha1.GitHubWorkflowRunSource{
				Actor:      "open-actions",
				Repository: actionsv1alpha1.GitHubRepository{ID: repository.ID, Owner: repository.Owner.Login, Name: repository.Name},
				Event:      actionsv1alpha1.GitHubEvent{Name: actionsv1alpha1.GitHubEventNameSchedule, Schedule: schedule},
				Revision:   actionsv1alpha1.GitRevision{SHA: revision, Ref: "refs/heads/" + repository.DefaultBranch},
			}},
			WorkflowPath: workflowPath,
		},
	}
	if err := r.Create(ctx, desired); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return false, err
		}
		existing := &actionsv1alpha1.WorkflowRun{}
		if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(desired), existing); err != nil {
			return false, err
		}
		if !apiequality.Semantic.DeepEqual(existing.Spec, desired.Spec) {
			return false, apierrors.NewConflict(actionsv1alpha1.GroupVersion.WithResource("workflowruns").GroupResource(), existing.Name, fmt.Errorf("existing WorkflowRun does not match scheduled run"))
		}
		return false, nil
	}
	return true, nil
}

func (r *ScheduleReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *ScheduleReconciler) nextMinute() time.Duration {
	now := r.now().UTC()
	return now.Truncate(time.Minute).Add(time.Minute).Sub(now)
}

func (r *ScheduleReconciler) scheduleRequeue(processedMinute time.Time) ctrl.Result {
	now := r.now().UTC()
	if now.Truncate(time.Minute).After(processedMinute) {
		return ctrl.Result{Requeue: true}
	}
	return ctrl.Result{RequeueAfter: now.Truncate(time.Minute).Add(time.Minute).Sub(now)}
}

func (r *ScheduleReconciler) scheduleFailureRequeue(processedMinute time.Time) ctrl.Result {
	now := r.now().UTC()
	if now.Truncate(time.Minute).After(processedMinute) {
		return ctrl.Result{Requeue: true}
	}
	remaining := now.Truncate(time.Minute).Add(time.Minute).Sub(now)
	retryAfter := min(scheduleFailureRetry, remaining/2)
	if retryAfter <= 0 {
		return ctrl.Result{Requeue: true}
	}
	return ctrl.Result{RequeueAfter: retryAfter}
}

func (r *ScheduleReconciler) SetupWithManager(manager ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(manager).Named("workflow-schedule").For(&actionsv1alpha1.Project{}).Complete(r)
}
