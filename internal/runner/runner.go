package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/kelos-dev/open-actions/internal/cache"
	"github.com/kelos-dev/open-actions/internal/eventsnapshot"
	"github.com/kelos-dev/open-actions/internal/expression"
	"github.com/kelos-dev/open-actions/internal/workflow"
	"github.com/kelos-dev/open-actions/internal/workflowcontext"
	"github.com/kelos-dev/open-actions/internal/workflowenv"
)

const (
	minimumPlanVersion       = 1
	PlanVersion              = 11
	ContainerName            = "runner"
	RunnerNameEnvVar         = "RUNNER_NAME"
	GitHubTokenEnvVar        = "OPEN_ACTIONS_GITHUB_TOKEN"
	ActionTokenEnvVar        = "OPEN_ACTIONS_ACTION_TOKEN"
	ArtifactTokenEnvVar      = "ACTIONS_RUNTIME_TOKEN"
	ArtifactResultsURLEnvVar = "ACTIONS_RESULTS_URL"
	CleanupTimeout           = 5 * time.Minute
	actionsRunnerDebugName   = "ACTIONS_RUNNER_DEBUG"
	actionsStepDebugName     = "ACTIONS_STEP_DEBUG"
)

const runnerLogMarker = "open_actions_runner"

type Plan struct {
	Version                int               `json:"version"`
	CacheMode              string            `json:"cacheMode,omitempty"`
	Run                    Run               `json:"run"`
	Repository             Repository        `json:"repository"`
	Event                  Event             `json:"event"`
	Revision               Revision          `json:"revision"`
	Inputs                 map[string]any    `json:"inputs,omitempty"`
	WorkflowName           string            `json:"workflowName"`
	WorkflowPath           string            `json:"workflowPath,omitempty"`
	JobID                  string            `json:"jobID"`
	Matrix                 map[string]any    `json:"matrix,omitempty"`
	Strategy               map[string]any    `json:"strategy,omitempty"`
	Needs                  Needs             `json:"-"`
	Env                    map[string]string `json:"env,omitempty"`
	Outputs                map[string]string `json:"outputs,omitempty"`
	IDTokenWrite           bool              `json:"idTokenWrite,omitempty"`
	GitHubTokenPermissions map[string]string `json:"githubTokenPermissions"`
	TimeoutSeconds         int64             `json:"timeoutSeconds,omitempty"`
	CleanupTimeoutSeconds  int64             `json:"cleanupTimeoutSeconds,omitempty"`
	Steps                  []Step            `json:"steps"`
	eventPath              string
	eventPayload           map[string]any
}

type Run struct {
	ID              int64  `json:"id"`
	Number          int64  `json:"number"`
	Attempt         int32  `json:"attempt"`
	Actor           string `json:"actor"`
	TriggeringActor string `json:"triggeringActor,omitempty"`
	URL             string `json:"url,omitempty"`
	QueryURL        string `json:"queryURL,omitempty"`
}

type Repository struct {
	ID                 int64  `json:"id"`
	Owner              string `json:"owner"`
	Name               string `json:"name"`
	ServerURL          string `json:"serverURL"`
	APIURL             string `json:"apiURL"`
	ActionCloneBaseURL string `json:"actionCloneBaseURL"`
}

type Event struct {
	Name        string            `json:"name"`
	Action      string            `json:"action,omitempty"`
	DeliveryID  string            `json:"deliveryID,omitempty"`
	Schedule    string            `json:"schedule,omitempty"`
	PullRequest *PullRequest      `json:"pullRequest,omitempty"`
	WorkflowRun *WorkflowRunEvent `json:"workflowRun,omitempty"`
	Issue       *IssueEvent       `json:"issue,omitempty"`
	Comment     *CommentEvent     `json:"comment,omitempty"`
	Review      *ReviewEvent      `json:"review,omitempty"`
}

type PullRequest struct {
	Number         int64           `json:"number"`
	Body           string          `json:"body"`
	HTMLURL        string          `json:"htmlURL"`
	HeadRepository EventRepository `json:"headRepository"`
	HeadRef        string          `json:"headRef"`
	HeadSHA        string          `json:"headSHA"`
	BaseRef        string          `json:"baseRef"`
}

type WorkflowRunEvent struct {
	Conclusion string `json:"conclusion,omitempty"`
	HeadSHA    string `json:"headSHA"`
}

type IssueEvent struct {
	Number int64  `json:"number"`
	Body   string `json:"body"`
}

type CommentEvent struct {
	Body string `json:"body"`
}

type ReviewEvent struct {
	Body string `json:"body"`
}

type EventRepository struct {
	ID    int64  `json:"id"`
	Owner string `json:"owner"`
	Name  string `json:"name"`
}

type Revision struct {
	SHA          string `json:"sha"`
	HeadSHA      string `json:"headSHA,omitempty"`
	BaseSHA      string `json:"baseSHA,omitempty"`
	MergeBaseSHA string `json:"mergeBaseSHA,omitempty"`
	Ref          string `json:"ref"`
	RefName      string `json:"refName"`
	HeadRef      string `json:"headRef,omitempty"`
	BaseRef      string `json:"baseRef,omitempty"`
}

type Step struct {
	ID               string            `json:"id,omitempty"`
	Name             string            `json:"name,omitempty"`
	Uses             string            `json:"uses,omitempty"`
	Run              string            `json:"run,omitempty"`
	WorkingDirectory string            `json:"workingDirectory,omitempty"`
	With             map[string]string `json:"with,omitempty"`
	Env              map[string]string `json:"env,omitempty"`
	If               string            `json:"if,omitempty"`
	ContinueOnError  any               `json:"continueOnError,omitempty"`
}

type ExecutorConfig struct {
	Logger        *slog.Logger
	RunnerName    string
	GitHubToken   string
	ActionToken   string
	ArtifactToken string
	OIDCURL       string
	OIDCToken     string
	Secrets       map[string]string
	Variables     map[string]string
	Environment   []string
	Stdout        io.Writer
	Stderr        io.Writer
}

type Executor struct {
	logger      *slog.Logger
	runnerName  string
	githubToken string
	actionToken string
	oidcURL     string
	oidcToken   string
	oidcClient  *http.Client
	retryDelay  func(int) time.Duration
	secrets     map[string]string
	variables   map[string]string
	environment []string
	stdout      io.Writer
	stderr      io.Writer
	masker      *outputMasker
	commands    *workflowCommandState
	commandID   atomic.Uint64
}

type executionState struct {
	plan               *Plan
	workspace          string
	temporaryDirectory string
	environment        []string
	contextEnvironment map[string]string
	githubToken        string
	secrets            map[string]string
	variables          map[string]string
	resolver           *actionResolver
	composites         []string
	posts              []*actionInvocation
	stepOutputs        map[string]map[string]any
	jobStatus          expression.Status
	resolvedContent    int
	contexts           *executionContexts
}

type executionContexts struct {
	job            context.Context
	cleanupTimeout time.Duration
	cleanup        context.Context
	cancelCleanup  context.CancelFunc
}

func newExecutionContexts(job context.Context, cleanupTimeout time.Duration) *executionContexts {
	return &executionContexts{job: job, cleanupTimeout: cleanupTimeout}
}

func (c *executionContexts) command() context.Context {
	if c.job.Err() == nil {
		return c.job
	}
	if c.cleanup == nil {
		c.cleanup, c.cancelCleanup = context.WithTimeout(context.WithoutCancel(c.job), c.cleanupTimeout)
	}
	return c.cleanup
}

func (c *executionContexts) close() {
	if c.cancelCleanup != nil {
		c.cancelCleanup()
	}
}

func (s *executionState) commandContext(ctx context.Context) context.Context {
	if s.contexts != nil {
		return s.contexts.command()
	}
	if ctx.Err() == nil {
		return ctx
	}
	return context.WithoutCancel(ctx)
}

func NewExecutor(config ExecutorConfig) (*Executor, error) {
	if config.Logger == nil || config.RunnerName == "" || config.GitHubToken == "" || config.Environment == nil || config.Stdout == nil || config.Stderr == nil {
		return nil, errors.New("runner executor configuration is incomplete")
	}
	masker := newOutputMasker()
	if config.OIDCURL != "" || config.OIDCToken != "" {
		u, err := url.Parse(config.OIDCURL)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || config.OIDCToken == "" {
			return nil, errors.New("invalid OIDC request configuration")
		}
		masker.addSecret(config.OIDCToken)
	}
	addCredentialMasks(masker, config.GitHubToken)
	if config.ActionToken != "" {
		addCredentialMasks(masker, config.ActionToken)
	}
	if config.ArtifactToken != "" {
		addCredentialMasks(masker, config.ArtifactToken)
	}
	return &Executor{
		logger:      config.Logger.With(runnerLogMarker, true),
		runnerName:  config.RunnerName,
		githubToken: config.GitHubToken,
		actionToken: config.ActionToken,
		oidcURL:     config.OIDCURL,
		oidcToken:   config.OIDCToken,
		oidcClient:  &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		retryDelay:  actionDownloadRetryDelay,
		secrets:     cloneStringMap(config.Secrets),
		variables:   cloneStringMap(config.Variables),
		environment: append([]string(nil), config.Environment...),
		stdout:      config.Stdout,
		stderr:      config.Stderr,
		masker:      masker,
		commands:    newWorkflowCommandState(stepDebugEnabled(config.Secrets, config.Variables)),
	}, nil
}

func cloneStringMap(values map[string]string) map[string]string {
	if len(values) == 0 {
		return nil
	}
	result := make(map[string]string, len(values))
	for name, value := range values {
		result[name] = value
	}
	return result
}

func addCredentialMasks(masker *outputMasker, token string) {
	masker.addSecret(token)
	masker.addSecret("x-access-token:" + token)
}

func LoadPlan(path string) (*Plan, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read job plan: %w", err)
	}
	return DecodePlan(data)
}

// DecodePlan validates and decodes an immutable job plan.
func DecodePlan(data []byte) (*Plan, error) {
	plan := &Plan{}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(plan); err != nil {
		return nil, fmt.Errorf("decode job plan: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return nil, errors.New("decode job plan: trailing JSON value")
	}
	if plan.Version < minimumPlanVersion || plan.Version > PlanVersion {
		return nil, fmt.Errorf("unsupported job plan version %d", plan.Version)
	}
	if plan.Repository.ID < 1 || plan.Repository.Owner == "" || plan.Repository.Name == "" || plan.Repository.ServerURL == "" || plan.Repository.APIURL == "" || plan.Repository.ActionCloneBaseURL == "" || plan.Event.Name == "" || !validEventDeliveryID(plan.Event) || !validInputValues(plan.Inputs) || plan.Revision.SHA == "" || plan.Revision.Ref == "" || plan.Revision.RefName == "" || plan.WorkflowName == "" || plan.JobID == "" || len(plan.Steps) == 0 {
		return nil, errors.New("job plan is incomplete")
	}
	if plan.Version >= 5 && plan.Event.Name == "pull_request" {
		hasIntegrationRevision := plan.Revision.BaseSHA != "" || plan.Revision.MergeBaseSHA != ""
		invalidHeadSHA := plan.Revision.HeadSHA != "" && !validGitSHA(plan.Revision.HeadSHA)
		incompleteIntegrationRevision := hasIntegrationRevision && (!validGitSHA(plan.Revision.HeadSHA) || !validGitSHA(plan.Revision.BaseSHA) || !validGitSHA(plan.Revision.MergeBaseSHA))
		if !validGitSHA(plan.Revision.SHA) || invalidHeadSHA || incompleteIntegrationRevision {
			return nil, errors.New("job plan pull request revision is incomplete")
		}
	}
	const maxDurationSeconds = int64((1<<63 - 1) / time.Second)
	if plan.Version >= 6 && (plan.TimeoutSeconds < 1 || plan.TimeoutSeconds > maxDurationSeconds || plan.CleanupTimeoutSeconds < 1 || plan.CleanupTimeoutSeconds > maxDurationSeconds) {
		return nil, errors.New("job plan timeout configuration is incomplete")
	}
	if plan.Version >= 7 && (plan.Run.ID < 1 || plan.Run.Number < 1 || plan.Run.Attempt < 1 || plan.Run.Actor == "") {
		return nil, errors.New("job plan run identity is incomplete")
	}
	if plan.CacheMode != "" && !cache.ValidMode(plan.CacheMode) {
		return nil, errors.New("job plan cache mode is invalid")
	}
	if plan.IDTokenWrite && plan.Version < 11 {
		return nil, errors.New("id-token requires job plan version 11 or later")
	}
	if plan.Version >= 8 && !validGitHubTokenPermissions(plan.GitHubTokenPermissions) {
		return nil, errors.New("job plan GitHub token permissions are incomplete")
	}
	if plan.Version >= 9 && (plan.WorkflowPath == "" || (plan.Matrix != nil) != (plan.Strategy != nil)) {
		return nil, errors.New("job plan expression context is incomplete")
	}
	return plan, nil
}

func validGitHubTokenPermissions(permissions map[string]string) bool {
	if permissions == nil {
		return false
	}
	for name, level := range permissions {
		switch name {
		case "actions", "checks", "contents", "issues", "packages", "pull_requests", "statuses":
		default:
			return false
		}
		if level != "read" && level != "write" {
			return false
		}
	}
	return true
}

func LoadEventSnapshot(plan *Plan, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read GitHub event snapshot: %w", err)
	}
	payload, err := eventsnapshot.Decode(data)
	if err != nil {
		return err
	}
	plan.eventPath = path
	plan.eventPayload = payload
	return nil
}

func validGitSHA(value string) bool {
	if len(value) != 40 {
		return false
	}
	for _, character := range value {
		if character < '0' || character > '9' && character < 'a' || character > 'f' {
			return false
		}
	}
	return true
}

func validInputValues(inputs map[string]any) bool {
	for _, value := range inputs {
		switch value.(type) {
		case string, bool, float64:
		default:
			return false
		}
	}
	return true
}

func validEventDeliveryID(event Event) bool {
	synthetic := event.Name == "workflow_dispatch" || event.Name == "schedule" || event.Name == "workflow_call"
	return synthetic == (event.DeliveryID == "")
}

func (e *Executor) Execute(ctx context.Context, plan *Plan, workspace string) error {
	_, err := e.ExecuteResult(ctx, plan, workspace)
	return err
}

func (e *Executor) ExecuteResult(ctx context.Context, plan *Plan, workspace string) (Result, error) {
	jobContext := ctx
	cancel := func() {}
	if plan.TimeoutSeconds > 0 {
		jobContext, cancel = context.WithTimeout(ctx, time.Duration(plan.TimeoutSeconds)*time.Second)
	}
	defer cancel()
	cleanupTimeout := CleanupTimeout
	if plan.CleanupTimeoutSeconds > 0 {
		cleanupTimeout = time.Duration(plan.CleanupTimeoutSeconds) * time.Second
	}
	result, err := e.executePlan(jobContext, plan, workspace, cleanupTimeout)
	if err != nil && result.Version >= 2 && jobContext.Err() != nil {
		result.Conclusion = executionConclusion(jobContext, err)
	}
	if err == nil {
		return result, nil
	}
	return result, errors.New(e.masker.mask(err.Error()))
}

func (e *Executor) executePlan(ctx context.Context, plan *Plan, workspace string, cleanupTimeout time.Duration) (Result, error) {
	resultVersion := resultVersionForPlan(plan.Version)
	emptyResult := Result{Version: resultVersion, Conclusion: failureConclusion(resultVersion)}
	if err := e.registerJobSecretMasks(plan); err != nil {
		return emptyResult, err
	}
	contexts := newExecutionContexts(ctx, cleanupTimeout)
	defer contexts.close()
	if err := os.MkdirAll(workspace, 0o755); err != nil {
		return emptyResult, fmt.Errorf("create workspace: %w", err)
	}
	temporaryDirectory, err := os.MkdirTemp("", "open-actions-runner-")
	if err != nil {
		return emptyResult, fmt.Errorf("create runner temporary directory: %w", err)
	}
	defer os.RemoveAll(temporaryDirectory)
	for _, directory := range []string{"actions", "commands", "tool-cache", "temp"} {
		if err := os.MkdirAll(filepath.Join(temporaryDirectory, directory), 0o755); err != nil {
			return emptyResult, fmt.Errorf("create runner directory: %w", err)
		}
	}
	eventPath := plan.eventPath
	if eventPath == "" {
		eventPath = filepath.Join(temporaryDirectory, "event.json")
		eventDocument, err := githubEventDocument(plan)
		if err != nil {
			return emptyResult, err
		}
		if err := os.WriteFile(eventPath, eventDocument, 0o600); err != nil {
			return emptyResult, fmt.Errorf("create event file: %w", err)
		}
	}

	environment := append([]string(nil), e.environment...)
	for _, name := range []string{"RUNNER_DEBUG", RunnerNameEnvVar, "RUNNER_ENVIRONMENT", idTokenURL, idTokenCredential} {
		environment = unsetEnvironment(environment, name)
	}
	environment = append(environment,
		"CI=true",
		"GITHUB_ACTIONS=true",
		"GITHUB_API_URL="+strings.TrimSuffix(plan.Repository.APIURL, "/"),
		"GITHUB_ACTOR="+plan.Run.Actor,
		"GITHUB_BASE_REF="+planPullRequestRefs(plan).base,
		"GITHUB_EVENT_ACTION="+plan.Event.Action,
		"GITHUB_EVENT_NAME="+plan.Event.Name,
		"GITHUB_EVENT_PATH="+eventPath,
		"GITHUB_GRAPHQL_URL="+workflowcontext.GraphQLURL(plan.Repository.APIURL),
		"GITHUB_HEAD_REF="+planPullRequestRefs(plan).head,
		"GITHUB_JOB="+plan.JobID,
		"GITHUB_REF="+plan.Revision.Ref,
		"GITHUB_REF_NAME="+plan.Revision.RefName,
		"GITHUB_REF_TYPE="+workflowcontext.RefType(plan.Revision.Ref),
		"GITHUB_REPOSITORY="+plan.Repository.Owner+"/"+plan.Repository.Name,
		"GITHUB_REPOSITORY_ID="+strconv.FormatInt(plan.Repository.ID, 10),
		"GITHUB_REPOSITORY_OWNER="+plan.Repository.Owner,
		"GITHUB_RUN_ATTEMPT="+strconv.FormatInt(int64(plan.Run.Attempt), 10),
		"GITHUB_RUN_ID="+strconv.FormatInt(plan.Run.ID, 10),
		"GITHUB_RUN_NUMBER="+strconv.FormatInt(plan.Run.Number, 10),
		"GITHUB_SERVER_URL="+strings.TrimSuffix(plan.Repository.ServerURL, "/"),
		"GITHUB_SHA="+plan.Revision.SHA,
		"GITHUB_TRIGGERING_ACTOR="+triggeringActor(plan.Run),
		"GITHUB_WORKFLOW="+plan.WorkflowName,
		"GITHUB_WORKFLOW_REF="+workflowcontext.WorkflowRef(plan.Repository.Owner+"/"+plan.Repository.Name, plan.WorkflowPath, plan.Revision.Ref),
		"GITHUB_WORKFLOW_SHA="+plan.Revision.SHA,
		"GITHUB_WORKSPACE="+workspace,
		"OPEN_ACTIONS_RUN_QUERY_URL="+plan.Run.QueryURL,
		"OPEN_ACTIONS_RUN_URL="+plan.Run.URL,
		"RUNNER_ARCH="+runnerArchitecture(),
		RunnerNameEnvVar+"="+e.runnerName,
		"RUNNER_ENVIRONMENT=self-hosted",
		"RUNNER_OS=Linux",
		"RUNNER_TEMP="+filepath.Join(temporaryDirectory, "temp"),
		"RUNNER_TOOL_CACHE="+filepath.Join(temporaryDirectory, "tool-cache"),
	)
	if plan.IDTokenWrite {
		var closeOIDC func()
		environment, closeOIDC, err = e.startOIDC(environment)
		if err != nil {
			return emptyResult, fmt.Errorf("start OIDC token service: %w", err)
		}
		defer closeOIDC()
	}
	if stepDebugEnabled(e.secrets, e.variables) {
		environment = append(environment, "RUNNER_DEBUG=1")
	}
	jobEnvironment, err := resolveJobEnvironment(plan.Env, plan, environment, e.githubToken, e.secrets, e.variables)
	if err != nil {
		return emptyResult, fmt.Errorf("resolve job environment: %w", err)
	}
	jobContentBytes, err := resolvedMapBytes("evaluated job environment", jobEnvironment)
	if err != nil {
		return emptyResult, err
	}
	if jobContentBytes > workflow.MaxJobContentBytes {
		return emptyResult, fmt.Errorf("evaluated job configuration exceeds %d bytes", workflow.MaxJobContentBytes)
	}
	environment = appendEnvironment(environment, jobEnvironment)
	state := &executionState{
		plan:               plan,
		workspace:          workspace,
		temporaryDirectory: temporaryDirectory,
		environment:        environment,
		contextEnvironment: cloneStringMap(jobEnvironment),
		githubToken:        e.githubToken,
		secrets:            e.secrets,
		variables:          e.variables,
		resolver:           newActionResolver(e.logger, plan.Repository.ActionCloneBaseURL, filepath.Join(temporaryDirectory, "actions"), environment, actionTokenForClone(plan, e.actionToken), e.retryDelay, e.executeCommand),
		stepOutputs:        map[string]map[string]any{},
		jobStatus:          workflowStepStatus(false, false),
		resolvedContent:    jobContentBytes,
		contexts:           contexts,
	}
	if err := state.resolver.prepareAll(contexts.command(), plan.Steps); err != nil {
		return emptyResult, fmt.Errorf("prepare job actions: %w", err)
	}

	failed := false
	var executionErrors error
	for index, rawStep := range plan.Steps {
		status := workflowStepStatus(failed, ctx.Err() != nil)
		state.jobStatus = status
		runStep, err := workflowStepCondition(rawStep.If, rawStep.Env, status, state)
		if err != nil {
			executionErrors = errors.Join(executionErrors, fmt.Errorf("step %d condition: %w", index+1, err))
			failed = true
			continue
		}
		if !runStep {
			name := e.stepDisplayName(rawStep.Name, rawStep.Uses, rawStep.Run)
			e.logger.Info("skipping workflow step", "job", plan.JobID, "step", index+1, "name", name)
			if rawStep.ID != "" {
				e.recordWorkflowStep(state, rawStep.ID, nil, "skipped", "skipped")
			}
			continue
		}
		stepEnvironment, err := resolveWorkflowStepEnvironment(rawStep, state)
		if err != nil {
			executionErrors = errors.Join(executionErrors, fmt.Errorf("step %d resolve env: %w", index+1, err))
			failed = true
			continue
		}
		step, err := resolveWorkflowStep(rawStep, stepEnvironment, state)
		if err != nil {
			executionErrors = errors.Join(executionErrors, fmt.Errorf("step %d: %w", index+1, err))
			failed = true
			continue
		}
		continueOnError, _ := step.ContinueOnError.(bool)
		stepBytes, err := resolvedStepBytes(step)
		if err != nil {
			executionErrors = errors.Join(executionErrors, fmt.Errorf("step %d: %w", index+1, err))
			failed = true
			continue
		}
		if state.resolvedContent+stepBytes > workflow.MaxJobContentBytes {
			executionErrors = errors.Join(executionErrors, fmt.Errorf("step %d: evaluated job configuration exceeds %d bytes", index+1, workflow.MaxJobContentBytes))
			failed = true
			continue
		}
		state.resolvedContent += stepBytes
		name := e.stepDisplayName(step.Name, rawStep.Uses, rawStep.Run)
		e.logger.Info("starting workflow step", "job", plan.JobID, "step", index+1, "name", name)
		var outputs map[string]string
		var stepError error
		cancelledBeforeCommand := ctx.Err() != nil
		stepContext := contexts.command()
		if step.Uses == "" {
			outputs, stepError = e.runScript(stepContext, state, step)
		} else {
			outputs, stepError = e.executeAction(stepContext, state, step, cancelledBeforeCommand)
		}
		if stepError != nil {
			stepError = fmt.Errorf("step %d (%s): %w", index+1, name, stepError)
			cancelledDuringCommand := !cancelledBeforeCommand && ctx.Err() != nil
			if cancelledDuringCommand {
				if rawStep.ID != "" {
					e.recordWorkflowStep(state, rawStep.ID, outputs, "cancelled", "cancelled")
				}
				executionErrors = errors.Join(executionErrors, stepError)
				e.logger.Info("cancelled workflow step", "job", plan.JobID, "step", index+1, "name", name)
			} else if continueOnError {
				if rawStep.ID != "" {
					e.recordWorkflowStep(state, rawStep.ID, outputs, "failure", "success")
				}
				e.logger.Warn("workflow step failed with continue-on-error", "job", plan.JobID, "step", index+1, "name", name, "outcome", "failure", "conclusion", "success", "error", e.masker.mask(stepError.Error()))
				e.logger.Info("completed workflow step", "job", plan.JobID, "step", index+1, "name", name)
			} else {
				if rawStep.ID != "" {
					e.recordWorkflowStep(state, rawStep.ID, outputs, "failure", "failure")
				}
				executionErrors = errors.Join(executionErrors, stepError)
				failed = true
				e.logger.Info("failed workflow step", "job", plan.JobID, "step", index+1, "name", name)
			}
			continue
		}
		if rawStep.ID != "" {
			e.recordWorkflowStep(state, rawStep.ID, outputs, "success", "success")
		}
		e.logger.Info("completed workflow step", "job", plan.JobID, "step", index+1, "name", name)
	}
	if ctx.Err() != nil {
		executionErrors = errors.Join(executionErrors, ctx.Err())
	}
	status := workflowStepStatus(failed, ctx.Err() != nil)
	state.jobStatus = status
	postError := e.runPostActions(contexts.command(), state, status)
	if postError != nil {
		state.jobStatus = workflowStepStatus(true, ctx.Err() != nil)
	}
	outputs, outputError := e.resolveJobOutputs(state)
	executionError := errors.Join(executionErrors, postError, outputError)
	result, resultError := newResult(outputs, executionConclusion(ctx, executionError), resultVersionForPlan(plan.Version))
	return result, errors.Join(executionError, resultError)
}

var maskCommandPattern = regexp.MustCompile(`(?i)(::|##\[)add-mask`)
var commandValuePattern = regexp.MustCompile(`(?i)(::|##\[)(set-output|save-state|set-env|add-path|add-matcher|remove-matcher)|\bGITHUB_(OUTPUT|STATE|ENV|PATH|STEP_SUMMARY)\b`)

func (e *Executor) stepDisplayName(name, uses, rawRun string) string {
	if strings.TrimSpace(name) != "" {
		return e.masker.mask(name)
	}
	source := uses
	if source == "" {
		source = rawRun
	}
	source = strings.TrimLeft(source, " \t\r\n")
	if end := strings.IndexAny(source, "\r\n"); end >= 0 {
		source = source[:end]
	}
	if source == "" {
		return "Run"
	}
	// Headings are logged before the script can register masks or write private command values.
	if uses == "" && (maskCommandPattern.MatchString(rawRun) || commandValuePattern.MatchString(source)) {
		return "Run ***"
	}
	runes := []rune(e.masker.mask("Run " + source))
	if len(runes) > workflow.MaxStepNameLength {
		return string(runes[:workflow.MaxStepNameLength-1]) + "…"
	}
	return string(runes)
}

func resultVersionForPlan(planVersion int) int {
	if planVersion >= 6 {
		return 2
	}
	return 1
}

func executionConclusion(ctx context.Context, executionError error) ResultConclusion {
	if ctx.Err() != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return ResultConclusionTimedOut
		}
		return ResultConclusionCancelled
	}
	if executionError != nil {
		return ResultConclusionFailure
	}
	return ResultConclusionSuccess
}

func workflowStepStatus(failed, cancelled bool) expression.Status {
	return expression.Status{Success: !failed && !cancelled, Failure: failed, Cancelled: cancelled}
}

func githubEventDocument(plan *Plan) ([]byte, error) {
	if plan.eventPayload != nil {
		data, err := json.Marshal(plan.eventPayload)
		if err != nil {
			return nil, fmt.Errorf("create event file: %w", err)
		}
		return append(data, '\n'), nil
	}
	repository := map[string]any{
		"id":        plan.Repository.ID,
		"name":      plan.Repository.Name,
		"full_name": plan.Repository.Owner + "/" + plan.Repository.Name,
		"owner":     map[string]string{"login": plan.Repository.Owner},
	}
	document := map[string]any{"repository": repository}
	if plan.Event.Action != "" {
		document["action"] = plan.Event.Action
	}
	if len(plan.Inputs) > 0 {
		document["inputs"] = eventInputValues(plan.Inputs)
	}
	if plan.Event.Schedule != "" {
		document["schedule"] = plan.Event.Schedule
	}
	switch plan.Event.Name {
	case "push":
		document["after"] = plan.Revision.SHA
		document["ref"] = plan.Revision.Ref
	case "pull_request", "pull_request_target":
		if pullRequest := githubPullRequestEvent(plan); pullRequest != nil {
			document["pull_request"] = pullRequest
		}
	case "merge_group":
		document["merge_group"] = map[string]string{
			"head_sha": plan.Revision.SHA,
			"head_ref": plan.Revision.Ref,
		}
	case "workflow_run":
		if plan.Event.WorkflowRun != nil {
			document["workflow_run"] = map[string]any{"conclusion": plan.Event.WorkflowRun.Conclusion, "head_sha": plan.Event.WorkflowRun.HeadSHA}
		}
	case "issues":
		addIssueEvent(document, plan.Event)
	case "issue_comment":
		addIssueEvent(document, plan.Event)
		addCommentEvent(document, plan.Event)
	case "pull_request_review_comment":
		if pullRequest := githubPullRequestEvent(plan); pullRequest != nil {
			document["pull_request"] = pullRequest
		}
		addCommentEvent(document, plan.Event)
	case "pull_request_review":
		if pullRequest := githubPullRequestEvent(plan); pullRequest != nil {
			document["pull_request"] = pullRequest
		}
		if plan.Event.Review != nil {
			document["review"] = map[string]any{"body": plan.Event.Review.Body}
		}
	case "release":
		document["release"] = map[string]any{"tag_name": plan.Revision.RefName}
	case "workflow_dispatch", "schedule", "workflow_call":
	default:
		return nil, fmt.Errorf("create event file: unsupported event %q", plan.Event.Name)
	}
	data, err := json.Marshal(document)
	if err != nil {
		return nil, fmt.Errorf("create event file: %w", err)
	}
	return append(data, '\n'), nil
}

func addIssueEvent(document map[string]any, event Event) {
	if event.Issue != nil {
		document["issue"] = map[string]any{"number": event.Issue.Number, "body": event.Issue.Body}
	}
}

func addCommentEvent(document map[string]any, event Event) {
	if event.Comment != nil {
		document["comment"] = map[string]any{"body": event.Comment.Body}
	}
}

func githubPullRequestEvent(plan *Plan) map[string]any {
	if plan.Event.PullRequest == nil {
		if plan.Event.Name == "pull_request" {
			return map[string]any{
				"merge_commit_sha": plan.Revision.SHA,
				"head":             map[string]any{"ref": plan.Revision.HeadRef},
				"base":             map[string]any{"ref": plan.Revision.BaseRef},
			}
		}
		return nil
	}
	base := map[string]any{"ref": plan.Event.PullRequest.BaseRef}
	if plan.Event.Name == "pull_request_target" {
		base["sha"] = plan.Revision.SHA
	} else if plan.Event.Name == "pull_request" && plan.Revision.BaseSHA != "" {
		base["sha"] = plan.Revision.BaseSHA
	}
	pullRequest := map[string]any{
		"number": plan.Event.PullRequest.Number, "body": plan.Event.PullRequest.Body, "html_url": plan.Event.PullRequest.HTMLURL,
		"merge_ref": fmt.Sprintf("refs/pull/%d/merge", plan.Event.PullRequest.Number),
		"head": map[string]any{
			"ref": plan.Event.PullRequest.HeadRef,
			"sha": plan.Event.PullRequest.HeadSHA,
			"repo": map[string]any{
				"id":        plan.Event.PullRequest.HeadRepository.ID,
				"name":      plan.Event.PullRequest.HeadRepository.Name,
				"full_name": plan.Event.PullRequest.HeadRepository.Owner + "/" + plan.Event.PullRequest.HeadRepository.Name,
				"owner":     map[string]any{"login": plan.Event.PullRequest.HeadRepository.Owner},
			},
		},
		"base": base,
	}
	if plan.Event.Name == "pull_request" {
		pullRequest["merge_commit_sha"] = plan.Revision.SHA
	}
	return pullRequest
}

func eventInputValues(inputs map[string]any) map[string]string {
	values := make(map[string]string, len(inputs))
	for name, value := range inputs {
		values[name] = fmt.Sprint(value)
	}
	return values
}

type pullRequestRefs struct {
	head string
	base string
}

func planPullRequestRefs(plan *Plan) pullRequestRefs {
	if plan.Event.Name == "pull_request_target" && plan.Event.PullRequest != nil {
		return pullRequestRefs{head: plan.Event.PullRequest.HeadRef, base: plan.Event.PullRequest.BaseRef}
	}
	return pullRequestRefs{head: plan.Revision.HeadRef, base: plan.Revision.BaseRef}
}

func (e *Executor) runPostActions(ctx context.Context, state *executionState, status expression.Status) error {
	var result error
	step := len(state.plan.Steps) + 1
	for index := len(state.posts) - 1; index >= 0; index-- {
		invocation := state.posts[index]
		run, conditionError := actionLifecycleCondition(invocation.definition.Runs.PostIf, invocation, state, status, actionPostConditionAvailability)
		if conditionError == nil && !run {
			e.logger.Info("skipping post action", "job", state.plan.JobID, "step", step, "action", invocation.step.Uses)
			step++
			continue
		}
		e.logger.Info("starting post action", "job", state.plan.JobID, "step", step, "action", invocation.step.Uses)
		var err error
		if conditionError != nil {
			err = fmt.Errorf("evaluate post-if: %w", conditionError)
		} else {
			err = e.runJavaScriptHook(ctx, invocation, "post", invocation.definition.Runs.Post, state)
		}
		if err != nil {
			result = errors.Join(result, fmt.Errorf("post action %s: %w", invocation.step.Uses, err))
			status.Success = false
			status.Failure = true
			message := "failed post action"
			if ctx.Err() != nil {
				message = "cancelled post action"
			}
			e.logger.Info(message, "job", state.plan.JobID, "step", step, "action", invocation.step.Uses)
		} else {
			e.logger.Info("completed post action", "job", state.plan.JobID, "step", step, "action", invocation.step.Uses)
		}
		step++
	}
	return result
}

func (e *Executor) runScript(ctx context.Context, state *executionState, step Step) (map[string]string, error) {
	directory, err := withinDirectory(state.workspace, step.WorkingDirectory)
	if err != nil {
		return nil, err
	}
	files, err := newCommandFiles(filepath.Join(state.temporaryDirectory, "commands"), fmt.Sprintf("%d-step", e.commandID.Add(1)))
	if err != nil {
		return nil, err
	}
	environment := appendEnvironment(append([]string(nil), state.environment...), step.Env)
	environment = files.environmentVariables(environment)
	executionError := e.executeCommandWithFiles(ctx, "/usr/bin/env", []string{"bash", "-e", "-o", "pipefail", "-c", step.Run}, directory, environment, &files, state.workspace)
	updates, commandError := files.read()
	if commandError != nil {
		return nil, errors.Join(executionError, commandError)
	}
	applyEnvironmentUpdates(&state.environment, updates)
	applyContextEnvironmentUpdates(&state.contextEnvironment, updates)
	e.logCommandNames("workflow step output", updates.outputs)
	return updates.outputs, executionError
}

func (e *Executor) recordWorkflowStep(state *executionState, id string, outputs map[string]string, outcome, conclusion string) {
	values := make(map[string]any, len(outputs))
	for name, value := range outputs {
		if e.masker.contains(value) {
			values[name] = expression.Secret(value)
		} else {
			values[name] = value
		}
	}
	state.stepOutputs[id] = map[string]any{"outputs": values, "outcome": outcome, "conclusion": conclusion}
}

func (e *Executor) resolveJobOutputs(state *executionState) (map[string]string, error) {
	if len(state.plan.Outputs) == 0 {
		return nil, nil
	}
	context := workflowExpressionContext(state, state.contextEnvironment, runnerJobOutputAvailability, nil)
	outputs := make(map[string]string, len(state.plan.Outputs))
	for name, input := range state.plan.Outputs {
		program, err := expression.Parse(input)
		if err != nil {
			return nil, fmt.Errorf("job output %q: %w", name, err)
		}
		resolved, err := program.Evaluate(context)
		if err != nil {
			return nil, fmt.Errorf("job output %q: %w", name, err)
		}
		value, err := resolved.String()
		if err != nil {
			return nil, fmt.Errorf("job output %q: %w", name, err)
		}
		if resolved.Secret || e.masker.contains(value) {
			e.logger.Warn("skipping secret-derived job output", "job", state.plan.JobID, "name", name)
			continue
		}
		outputs[name] = value
	}
	return outputs, nil
}

func (e *Executor) executeCommand(ctx context.Context, name string, args []string, directory string, environment []string) error {
	return e.executeCommandWithFiles(ctx, name, args, directory, environment, nil, directory)
}

func (e *Executor) executeCommandWithFiles(ctx context.Context, name string, args []string, directory string, environment []string, files *commandFiles, workspace string) error {
	stdout := e.commands.writer(e.masker, e.masker.writer(e.stdout), files, workspace)
	stderr := e.commands.writer(e.masker, e.masker.writer(e.stderr), files, workspace)
	err := execute(ctx, name, args, directory, environment, stdout, stderr)
	return errors.Join(err, stdout.flush(), stderr.flush())
}

func (e *Executor) logCommandNames(message string, values map[string]string) {
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		e.logger.Info(message, "name", name)
	}
}

func execute(ctx context.Context, name string, args []string, directory string, environment []string, stdout, stderr io.Writer) error {
	command := exec.CommandContext(ctx, name, args...)
	command.Dir = directory
	command.Env = environment
	command.Stdout = stdout
	command.Stderr = stderr
	if err := command.Run(); err != nil {
		return fmt.Errorf("execute %s: %w", name, err)
	}
	return nil
}

func withinDirectory(root, relative string) (string, error) {
	if relative == "" {
		return root, nil
	}
	if filepath.IsAbs(relative) {
		return "", fmt.Errorf("path %q must be relative", relative)
	}
	clean := filepath.Clean(relative)
	if clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q leaves its root directory", relative)
	}
	return filepath.Join(root, clean), nil
}

func appendEnvironment(environment []string, values map[string]string) []string {
	for name, value := range values {
		if workflowenv.IsRunnerOwned(name) {
			continue
		}
		environment = setEnvironment(environment, name, value)
	}
	return environment
}

func setEnvironment(environment []string, name, value string) []string {
	prefix := name + "="
	result := make([]string, 0, len(environment)+1)
	for _, entry := range environment {
		if !strings.HasPrefix(entry, prefix) {
			result = append(result, entry)
		}
	}
	return append(result, prefix+value)
}

func unsetEnvironment(environment []string, name string) []string {
	prefix := name + "="
	result := make([]string, 0, len(environment))
	for _, entry := range environment {
		if !strings.HasPrefix(entry, prefix) {
			result = append(result, entry)
		}
	}
	return result
}

func environmentValue(environment []string, name string) string {
	prefix := name + "="
	for index := len(environment) - 1; index >= 0; index-- {
		if strings.HasPrefix(environment[index], prefix) {
			return strings.TrimPrefix(environment[index], prefix)
		}
	}
	return ""
}

func stepDebugEnabled(secrets, variables map[string]string) bool {
	value, found := stringMapValue(secrets, actionsStepDebugName)
	if !found {
		value, found = stringMapValue(variables, actionsStepDebugName)
	}
	if !found {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(value), "true")
}

func runnerArchitecture() string {
	switch runtime.GOARCH {
	case "amd64":
		return "X64"
	case "arm64":
		return "ARM64"
	case "386":
		return "X86"
	case "arm":
		return "ARM"
	default:
		return runtime.GOARCH
	}
}
