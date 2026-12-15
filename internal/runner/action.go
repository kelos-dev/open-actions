package runner

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/kelos-dev/open-actions/internal/actionref"
	workflowexpression "github.com/kelos-dev/open-actions/internal/expression"
	"github.com/kelos-dev/open-actions/internal/gitrepository"
	"gopkg.in/yaml.v3"
)

type actionDefinition struct {
	Inputs  map[string]actionInput  `yaml:"inputs"`
	Outputs map[string]actionOutput `yaml:"outputs"`
	Runs    actionRuns              `yaml:"runs"`
}

type actionInput struct {
	Default any `yaml:"default"`
}

type actionOutput struct {
	Value any `yaml:"value"`
}

type actionRuns struct {
	Using  string          `yaml:"using"`
	Pre    string          `yaml:"pre"`
	PreIf  string          `yaml:"pre-if"`
	Main   string          `yaml:"main"`
	Post   string          `yaml:"post"`
	PostIf string          `yaml:"post-if"`
	Steps  []compositeStep `yaml:"steps"`
}

type actionResolver struct {
	logger        *slog.Logger
	cloneBaseURL  string
	directory     string
	environment   []string
	actionToken   string
	retryDelay    func(int) time.Duration
	execute       func(context.Context, string, []string, string, []string) error
	repositories  map[string]string
	actions       map[string]preparedAction
	nextDirectory int
}

type preparedAction struct {
	reference  actionref.Reference
	directory  string
	definition actionDefinition
}

type actionInvocation struct {
	step       Step
	reference  actionref.Reference
	directory  string
	definition actionDefinition
	executable string
	inputs     map[string]string
	state      map[string]string
	outputs    map[string]string
}

func newActionResolver(logger *slog.Logger, cloneBaseURL, directory string, environment []string, actionToken string, retryDelay func(int) time.Duration, executeCommand func(context.Context, string, []string, string, []string) error) *actionResolver {
	return &actionResolver{
		logger:       logger,
		cloneBaseURL: strings.TrimSuffix(cloneBaseURL, "/"),
		directory:    directory,
		environment:  environment,
		actionToken:  actionToken,
		retryDelay:   retryDelay,
		execute:      executeCommand,
		repositories: map[string]string{},
		actions:      map[string]preparedAction{},
	}
}

func (r *actionResolver) prepareAll(ctx context.Context, steps []Step) error {
	preparedDepths := map[string]int{}
	stack := map[string]bool{}
	for _, step := range steps {
		if step.Uses == "" {
			continue
		}
		if _, err := r.prepareAction(ctx, step.Uses, preparedDepths, stack); err != nil {
			return fmt.Errorf("prepare action %s: %w", step.Uses, err)
		}
	}
	return nil
}

func (r *actionResolver) prepareAction(ctx context.Context, uses string, preparedDepths map[string]int, stack map[string]bool) (int, error) {
	// Checkout and earlier steps can create or replace workspace actions.
	if strings.HasPrefix(uses, "./") {
		return 0, nil
	}
	action, err := r.resolve(ctx, uses)
	if err != nil {
		return 0, err
	}
	key := actionKey(action.reference)
	if stack[key] {
		return 0, fmt.Errorf("composite action cycle detected at %s", uses)
	}
	if depth, found := preparedDepths[key]; found {
		return depth, nil
	}
	if action.definition.Runs.Using != "composite" {
		preparedDepths[key] = 0
		return 0, nil
	}
	stack[key] = true
	defer delete(stack, key)
	depth := 1
	for _, step := range action.definition.Runs.Steps {
		if step.Uses == "" {
			continue
		}
		nestedDepth, err := r.prepareAction(ctx, step.Uses, preparedDepths, stack)
		if err != nil {
			return 0, err
		}
		depth = max(depth, nestedDepth+1)
		if depth > maxCompositeDepth {
			return 0, fmt.Errorf("composite action nesting exceeds %d levels", maxCompositeDepth)
		}
	}
	preparedDepths[key] = depth
	return depth, nil
}

func (r *actionResolver) resolve(ctx context.Context, uses string) (preparedAction, error) {
	reference, err := actionref.Parse(uses)
	if err != nil {
		return preparedAction{}, err
	}
	key := actionKey(reference)
	if action, found := r.actions[key]; found {
		return action, nil
	}
	var actionDirectory string
	workspace := environmentValue(r.environment, "GITHUB_WORKSPACE")
	if reference.Local {
		actionDirectory, err = workspacePath(workspace, filepath.Join(workspace, reference.Path))
	} else {
		actionDirectory, err = r.externalDirectory(ctx, reference)
	}
	if err != nil {
		return preparedAction{}, fmt.Errorf("resolve action %s: %w", uses, err)
	}
	var definition actionDefinition
	if reference.Local {
		root, errOpen := os.OpenRoot(workspace)
		if errOpen != nil {
			return preparedAction{}, fmt.Errorf("open workspace for action %s: %w", uses, errOpen)
		}
		defer root.Close()
		definition, err = loadActionDefinition(reference.Path, root.ReadFile)
	} else {
		definition, err = loadActionDefinition(actionDirectory, os.ReadFile)
	}
	if err != nil {
		return preparedAction{}, fmt.Errorf("load action %s: %w", uses, err)
	}
	switch definition.Runs.Using {
	case "node20", "node24":
		if reference.Local {
			if definition.Runs.Pre != "" {
				r.logger.Warn("Skipping unsupported local action pre hook", "action", uses)
			}
			definition.Runs.Pre, definition.Runs.PreIf = "", ""
		}
		if definition.Runs.Main == "" {
			return preparedAction{}, fmt.Errorf("action %s does not define runs.main", uses)
		}
		for _, condition := range []struct {
			field, input string
			availability workflowexpression.Availability
		}{
			{"pre-if", definition.Runs.PreIf, actionPreConditionAvailability},
			{"post-if", definition.Runs.PostIf, actionPostConditionAvailability},
		} {
			if strings.TrimSpace(condition.input) == "" {
				continue
			}
			program, err := workflowexpression.ParseCondition(condition.input)
			if err == nil {
				err = program.Validate(condition.availability)
			}
			if err != nil {
				return preparedAction{}, fmt.Errorf("action %s runs.%s: %w", uses, condition.field, err)
			}
		}
	case "composite":
	default:
		return preparedAction{}, fmt.Errorf("action %s uses unsupported runtime %q", uses, definition.Runs.Using)
	}
	action := preparedAction{reference: reference, directory: actionDirectory, definition: definition}
	if !reference.Local {
		r.actions[key] = action
	}
	return action, nil
}

func workspacePath(workspace, path string) (string, error) {
	root, err := filepath.EvalSymlinks(workspace)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(root, resolved)
	if err != nil || !filepath.IsLocal(rel) {
		return "", fmt.Errorf("path %q leaves the workspace", path)
	}
	return resolved, nil
}

func (r *actionResolver) externalDirectory(ctx context.Context, reference actionref.Reference) (string, error) {
	repositoryKey := reference.Owner + "/" + reference.Repository + "@" + reference.Ref
	repositoryDirectory, found := r.repositories[repositoryKey]
	if !found {
		r.nextDirectory++
		repositoryDirectory = filepath.Join(r.directory, strconv.Itoa(r.nextDirectory))
		if err := r.download(ctx, reference, repositoryDirectory); err != nil {
			if cleanupErr := os.RemoveAll(repositoryDirectory); cleanupErr != nil {
				return "", errors.Join(err, fmt.Errorf("clean failed action download: %w", cleanupErr))
			}
			return "", err
		}
		r.repositories[repositoryKey] = repositoryDirectory
	}
	return withinDirectory(repositoryDirectory, reference.Path)
}

func (r *actionResolver) invocation(ctx context.Context, step Step, plan *Plan, token string, status *workflowexpression.Status) (*actionInvocation, error) {
	action, err := r.resolve(ctx, step.Uses)
	if err != nil {
		return nil, err
	}
	inputs, err := actionInputsForAction(action.definition.Inputs, step.With, plan, r.environment, token, action, status)
	if err != nil {
		return nil, fmt.Errorf("configure action %s: %w", step.Uses, err)
	}
	return &actionInvocation{
		step:       step,
		reference:  action.reference,
		directory:  action.directory,
		definition: action.definition,
		inputs:     inputs,
		state:      map[string]string{},
		outputs:    map[string]string{},
	}, nil
}

func actionTokenForClone(plan *Plan, actionToken string) string {
	serverURL, serverError := url.Parse(plan.Repository.ServerURL)
	cloneURL, cloneError := url.Parse(plan.Repository.ActionCloneBaseURL)
	if serverError != nil || cloneError != nil || !strings.EqualFold(serverURL.Scheme, cloneURL.Scheme) || !strings.EqualFold(serverURL.Host, cloneURL.Host) {
		return ""
	}
	return actionToken
}

// ActionTokenRequired reports whether a job can download actions from the GitHub
// server. Local composites can reference external actions at runtime.
func ActionTokenRequired(plan *Plan) bool {
	for _, step := range plan.Steps {
		if step.Uses != "" {
			return actionTokenForClone(plan, "required") != ""
		}
	}
	return false
}

func (r *actionResolver) download(ctx context.Context, reference actionref.Reference, directory string) error {
	remoteURL := r.cloneBaseURL + "/" + url.PathEscape(reference.Owner) + "/" + url.PathEscape(reference.Repository)
	environment := actionDownloadEnvironment(r.environment, remoteURL, r.actionToken)
	commands := []struct {
		arguments []string
		attempts  int
	}{
		{[]string{"init", "--quiet", directory}, 1},
		{[]string{"-C", directory, "remote", "add", "origin", remoteURL}, 1},
		{[]string{"-C", directory, "fetch", "--quiet", "--depth=1", "origin", reference.Ref}, 4},
		{[]string{"-C", directory, "checkout", "--quiet", "--detach", "FETCH_HEAD"}, 1},
	}
	for _, command := range commands {
		var err error
		for attempt := 1; attempt <= command.attempts; attempt++ {
			if err = ctx.Err(); err != nil {
				break
			}
			err = r.execute(ctx, "git", command.arguments, r.directory, environment)
			if ctx.Err() != nil {
				err = ctx.Err()
				break
			}
			if err == nil || attempt == command.attempts {
				break
			}
			// A newly issued installation token may not have reached every GitHub
			// replica. Retry the fetch with the same token while it propagates.
			delay := r.retryDelay(attempt)
			r.logger.Warn("Retrying action download", "action", reference.Owner+"/"+reference.Repository+"@"+reference.Ref, "attempt", attempt+1, "retry_after", delay)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
		if err != nil {
			return fmt.Errorf("download action %s/%s@%s: %w", reference.Owner, reference.Repository, reference.Ref, err)
		}
	}
	return nil
}

func actionDownloadRetryDelay(attempt int) time.Duration {
	return time.Second<<(attempt-1) + time.Duration(rand.Int64N(int64(time.Second)))
}

func actionDownloadEnvironment(environment []string, remoteURL, token string) []string {
	environment = setEnvironment(environment, "GIT_TERMINAL_PROMPT", "0")
	if token == "" {
		return environment
	}
	credential := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + token))
	environment = setEnvironment(environment, "GIT_CONFIG_COUNT", "1")
	environment = setEnvironment(environment, "GIT_CONFIG_KEY_0", "http."+remoteURL+"/.extraHeader")
	return setEnvironment(environment, "GIT_CONFIG_VALUE_0", "AUTHORIZATION: basic "+credential)
}

func findExecutable(name string, environment []string) (string, error) {
	for _, directory := range filepath.SplitList(environmentValue(environment, "PATH")) {
		if directory == "" {
			directory = "."
		}
		path := filepath.Join(directory, name)
		info, err := os.Stat(path)
		if err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return filepath.Abs(path)
		}
	}
	return "", fmt.Errorf("executable %q was not found in PATH", name)
}

func loadActionDefinition(directory string, readFile func(string) ([]byte, error)) (actionDefinition, error) {
	var err error
	var data []byte
	for _, name := range []string{"action.yml", "action.yaml"} {
		data, err = readFile(filepath.Join(directory, name))
		if err == nil {
			break
		}
		if !os.IsNotExist(err) {
			return actionDefinition{}, err
		}
	}
	if err != nil {
		return actionDefinition{}, fmt.Errorf("find action.yml or action.yaml: %w", err)
	}
	definition := actionDefinition{}
	if err := yaml.Unmarshal(data, &definition); err != nil {
		return actionDefinition{}, fmt.Errorf("decode action metadata: %w", err)
	}
	for name, input := range definition.Inputs {
		if input.Default == nil {
			continue
		}
		value, err := inputString(input.Default)
		if err != nil {
			return actionDefinition{}, fmt.Errorf("input %q default: %w", name, err)
		}
		if err := validateActionDefaultExpression(value); err != nil {
			return actionDefinition{}, fmt.Errorf("input %q default: %w", name, err)
		}
	}
	for name, output := range definition.Outputs {
		if output.Value == nil {
			continue
		}
		value, err := inputString(output.Value)
		if err != nil {
			return actionDefinition{}, fmt.Errorf("output %q value: %w", name, err)
		}
		if err := validateActionExpression(value, compositeOutputAvailability); err != nil {
			return actionDefinition{}, fmt.Errorf("output %q value: %w", name, err)
		}
	}
	if definition.Runs.Using == "composite" {
		if err := validateComposite(definition); err != nil {
			return actionDefinition{}, err
		}
	}
	return definition, nil
}

func actionInputs(definitions map[string]actionInput, supplied map[string]string, plan *Plan, environment []string, token string) (map[string]string, error) {
	return actionInputsWithContext(definitions, supplied, plan, environment, token, "", "", "", nil)
}

func actionInputsForAction(definitions map[string]actionInput, supplied map[string]string, plan *Plan, environment []string, token string, action preparedAction, status *workflowexpression.Status) (map[string]string, error) {
	actionPath := ""
	if action.reference.Local || action.definition.Runs.Using == "composite" {
		actionPath = action.directory
	}
	return actionInputsWithContext(definitions, supplied, plan, environment, token, actionPath, action.reference.FullRepository(), action.reference.Ref, status)
}

func actionInputsWithContext(definitions map[string]actionInput, supplied map[string]string, plan *Plan, environment []string, token, actionPath, actionRepository, actionRef string, status *workflowexpression.Status) (map[string]string, error) {
	result := make(map[string]string, len(definitions)+len(supplied))
	definitionNames := make(map[string]string, len(definitions))
	for name := range definitions {
		canonicalName := strings.ToLower(name)
		if existing, found := definitionNames[canonicalName]; found && existing != name {
			return nil, fmt.Errorf("action defines input names %q and %q that differ only by case", existing, name)
		}
		definitionNames[canonicalName] = name
	}
	suppliedNames := make(map[string]string, len(supplied))
	for name, value := range supplied {
		canonicalName := strings.ToLower(name)
		if existing, found := suppliedNames[canonicalName]; found && existing != name {
			return nil, fmt.Errorf("workflow supplies input names %q and %q that differ only by case", existing, name)
		}
		suppliedNames[canonicalName] = name
		result[canonicalName] = value
	}
	for name, definition := range definitions {
		canonicalName := strings.ToLower(name)
		if _, found := suppliedNames[canonicalName]; found {
			continue
		}
		if definition.Default != nil {
			value, err := inputString(definition.Default)
			if err != nil {
				return nil, fmt.Errorf("input %q default: %w", name, err)
			}
			resolved, err := resolveActionDefault(value, plan, environment, token, actionPath, actionRepository, actionRef, status)
			if err != nil {
				return nil, fmt.Errorf("input %q default: %w", name, err)
			}
			result[canonicalName] = resolved
		}
	}
	return result, nil
}

func inputString(value any) (string, error) {
	switch typed := value.(type) {
	case string:
		return typed, nil
	case bool, int, int64, uint64, float64:
		return fmt.Sprint(typed), nil
	default:
		return "", fmt.Errorf("value must be a scalar")
	}
}

func resolveActionDefault(value string, plan *Plan, environment []string, token, actionPath, actionRepository, actionRef string, status *workflowexpression.Status) (string, error) {
	return resolveActionDefaultExpression(value, plan, environment, token, actionPath, actionRepository, actionRef, status)
}

func (e *Executor) runJavaScriptHook(ctx context.Context, invocation *actionInvocation, hook, entrypoint string, state *executionState) error {
	if entrypoint == "" {
		return nil
	}
	if hook == "pre" {
		// Pre-hook status checks describe the job before workflow steps execute.
		status := workflowStepStatus(false, false)
		run, err := actionLifecycleCondition(invocation.definition.Runs.PreIf, invocation, state, status, actionPreConditionAvailability)
		if err != nil {
			return fmt.Errorf("evaluate pre-if: %w", err)
		}
		if !run {
			return nil
		}
	}
	entrypointPath, err := withinDirectory(invocation.directory, entrypoint)
	if err != nil {
		return err
	}
	if invocation.reference.Local {
		entrypointPath, err = workspacePath(state.workspace, entrypointPath)
		if err != nil {
			return fmt.Errorf("resolve %s entrypoint for %s: %w", hook, invocation.step.Uses, err)
		}
	}
	if _, err := os.Stat(entrypointPath); err != nil {
		return fmt.Errorf("find %s entrypoint: %w", hook, err)
	}
	files, err := newCommandFiles(filepath.Join(state.temporaryDirectory, "commands"), fmt.Sprintf("%d-%s", e.commandID.Add(1), hook))
	if err != nil {
		return err
	}
	actionEnvironment := append([]string(nil), state.environment...)
	actionEnvironment = appendEnvironment(actionEnvironment, invocation.step.Env)
	actionEnvironment = setEnvironment(actionEnvironment, "GITHUB_ACTION_PATH", invocation.directory)
	actionEnvironment = setEnvironment(actionEnvironment, "GITHUB_ACTION_REPOSITORY", invocation.reference.FullRepository())
	actionEnvironment = files.environmentVariables(actionEnvironment)
	for name, value := range invocation.inputs {
		actionEnvironment = setEnvironment(actionEnvironment, "INPUT_"+strings.ToUpper(strings.ReplaceAll(name, " ", "_")), value)
	}
	if hook == "post" {
		for name, value := range invocation.state {
			actionEnvironment = setEnvironment(actionEnvironment, "STATE_"+name, value)
		}
	}
	executionError := e.executeCommandWithFiles(ctx, invocation.executable, []string{entrypointPath}, state.workspace, actionEnvironment, &files, state.workspace)
	updates, commandError := files.read()
	if commandError != nil {
		return errors.Join(executionError, commandError)
	}
	applyEnvironmentUpdates(&state.environment, updates)
	applyContextEnvironmentUpdates(&state.contextEnvironment, updates)
	for name, value := range updates.state {
		invocation.state[name] = value
	}
	if hook == "main" {
		for name, value := range updates.outputs {
			invocation.outputs[name] = value
		}
	}
	return executionError
}

func (e *Executor) executeAction(ctx context.Context, state *executionState, step Step, cancelled bool) (map[string]string, error) {
	invocation, err := state.resolver.invocation(ctx, step, state.plan, e.githubToken, &state.jobStatus)
	if err != nil {
		return nil, err
	}
	integrationDirectory, integrate, err := configurePullRequestCheckout(invocation, state.plan, state.workspace)
	if err != nil {
		return nil, err
	}
	e.logCommandNames("workflow step input", invocation.inputs)
	var outputs map[string]string
	switch invocation.definition.Runs.Using {
	case "node20", "node24":
		executable, err := actionRuntimeExecutable(invocation.definition.Runs.Using, e.environment)
		if err != nil {
			return nil, fmt.Errorf("action %s: %w", step.Uses, err)
		}
		invocation.executable = executable
		if invocation.definition.Runs.Post != "" {
			state.posts = append(state.posts, invocation)
		}
		if err := e.runJavaScriptHook(ctx, invocation, "pre", invocation.definition.Runs.Pre, state); err != nil {
			return nil, err
		}
		if err := e.runJavaScriptHook(ctx, invocation, "main", invocation.definition.Runs.Main, state); err != nil {
			return invocation.outputs, err
		}
		if integrate {
			gitRepository, err := gitrepository.NewClient(state.plan.Repository.ServerURL)
			if err != nil {
				return invocation.outputs, err
			}
			if err := gitRepository.IntegrateCheckout(ctx, integrationDirectory, state.plan.Repository.Owner, state.plan.Repository.Name, e.githubToken, state.plan.Revision.SHA, gitrepository.Revision{
				BaseSHA: state.plan.Revision.BaseSHA, HeadSHA: state.plan.Revision.HeadSHA, MergeBaseSHA: state.plan.Revision.MergeBaseSHA,
			}); err != nil {
				return invocation.outputs, fmt.Errorf("construct pull request checkout: %w", err)
			}
		}
		outputs = invocation.outputs
	case "composite":
		if len(state.composites) >= maxCompositeDepth {
			return nil, fmt.Errorf("composite action nesting exceeds %d levels", maxCompositeDepth)
		}
		for _, directory := range state.composites {
			if directory == invocation.directory {
				return nil, fmt.Errorf("composite action cycle detected at %s", step.Uses)
			}
		}
		state.composites = append(state.composites, invocation.directory)
		defer func() { state.composites = state.composites[:len(state.composites)-1] }()
		outputs, err = e.runComposite(ctx, state, invocation, cancelled)
	default:
		return nil, fmt.Errorf("action %s uses unsupported runtime %q", step.Uses, invocation.definition.Runs.Using)
	}
	if err != nil {
		return outputs, err
	}
	e.logCommandNames("workflow step output", outputs)
	return outputs, nil
}

func configurePullRequestCheckout(invocation *actionInvocation, plan *Plan, workspace string) (string, bool, error) {
	if plan.Event.Name != "pull_request" || plan.Revision.BaseSHA == "" || plan.Revision.MergeBaseSHA == "" || plan.Revision.HeadSHA == "" ||
		!isCheckoutAction(invocation.reference) {
		return "", false, nil
	}
	repository := strings.TrimSpace(invocation.inputs["repository"])
	currentRepository := plan.Repository.Owner + "/" + plan.Repository.Name
	ref := strings.TrimSpace(invocation.inputs["ref"])
	if (repository != "" && !strings.EqualFold(repository, currentRepository)) || (ref != "" && ref != plan.Revision.SHA) {
		return "", false, nil
	}
	directory := workspace
	if path := strings.TrimSpace(invocation.inputs["path"]); path != "" {
		var err error
		directory, err = withinDirectory(workspace, filepath.FromSlash(path))
		if err != nil {
			return "", false, fmt.Errorf("resolve pull request checkout path: %w", err)
		}
	}
	invocation.inputs["ref"] = plan.Revision.HeadSHA
	return directory, true, nil
}

func isCheckoutAction(reference actionref.Reference) bool {
	return strings.EqualFold(reference.Repository, "checkout")
}

func actionRuntimeExecutable(runtime string, environment []string) (string, error) {
	executable := "node"
	if runtime == "node24" {
		executable = "node24"
	}
	path, err := findExecutable(executable, environment)
	if err == nil {
		return path, nil
	}
	return "", fmt.Errorf("%s action runtime is unavailable: executable %q was not found in PATH", runtime, executable)
}
