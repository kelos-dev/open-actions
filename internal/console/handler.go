package console

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	"github.com/kelos-dev/open-actions/internal/eventsnapshot"
	githubclient "github.com/kelos-dev/open-actions/internal/github"
	"github.com/kelos-dev/open-actions/internal/joblog"
	"github.com/kelos-dev/open-actions/internal/projectvalue"
	"github.com/kelos-dev/open-actions/internal/workflow"
	"github.com/kelos-dev/open-actions/internal/workflowrun"
	"github.com/kelos-dev/open-actions/internal/workflowsnapshot"
	"github.com/kelos-dev/open-actions/internal/workflowstatus"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	sessionCookieName   = "open_actions_console_session"
	sessionLifetime     = 7 * 24 * time.Hour
	streamHeartbeat     = 15 * time.Second
	logBatchInterval    = 50 * time.Millisecond
	logBatchEntryLimit  = 200
	logBatchByteLimit   = 64 << 10
	maxLogLineBytes     = 256 << 10
	truncatedLogMarker  = " … [log line truncated]"
	mainPageRunLimit    = 100
	secretRequestSize   = 3*projectvalue.MaxValueBytes + (8 << 10)
	adminRequestSize    = 8 << 10
	dispatchRequestSize = 12*65_535 + (16 << 10)
	maxRerunAttempt     = int32(2147483647)
	maxDispatchInputs   = 25
	maxDispatchPayload  = 65_535

	anonymousCookieName = "open_actions_console_anonymous"
)

var errLogsUnavailable = errors.New("logs are no longer available")
var errLogsNotReady = errors.New("runner logs are not available yet; use --follow")

var (
	dispatchInputNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]{0,99}$`)
	repositoryOwnerPattern   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)
	repositoryNamePattern    = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	invalidGitRefCharacter   = regexp.MustCompile(`[\x00-\x20\x7f~^:?*\[\\]`)
)

type secretCountLimitError struct {
	name string
}

func (e *secretCountLimitError) Error() string {
	return fmt.Sprintf("Secret %q already contains %d values", e.name, projectvalue.MaxSecretCount)
}

// Config contains required Console dependencies.
type Config struct {
	Client                             client.Client
	WorkflowRuns                       RecentWorkflowRuns
	Logs                               LogSource
	Repositories                       RepositoryResolver
	Token                              string
	AllowAnonymousWorkflowRuns         bool
	WorkflowRunTTLSecondsAfterFinished *int32
	SecureCookie                       bool
	Logger                             *slog.Logger
}

// Handler serves workflow information and authenticated Console administration.
type Handler struct {
	client                             client.Client
	workflowRuns                       RecentWorkflowRuns
	logs                               LogSource
	repositories                       RepositoryResolver
	tokenDigest                        [sha256.Size]byte
	sessionValue                       string
	csrfToken                          string
	allowAnonymousWorkflowRuns         bool
	workflowRunTTLSecondsAfterFinished *int32
	secureCookie                       bool
	logger                             *slog.Logger
	loginPage                          *template.Template
	mainPage                           *template.Template
	projectsPage                       *template.Template
	runnersPage                        *template.Template
	projectPage                        *template.Template
	dispatchPage                       *template.Template
	runPage                            *template.Template
	logPage                            *template.Template
}

type loginRequest struct {
	Token string `json:"token"`
}

type mainPageData struct {
	WorkflowRunList
	Filter           WorkflowRunFilter
	RepositoryFilter string
	Filtered         bool
	Limit            int
	Durations        durationsResponse
	DurationsURL     string
}

type projectsPageData struct {
	Projects []projectListItem
}

type projectListItem struct {
	URL          string
	Name         string
	Namespace    string
	Installation int64
	Status       string
	StatusClass  string
	SecretName   string
}

type projectPageData struct {
	Name              string
	Namespace         string
	SecretsURL        string
	VariablesURL      string
	Installation      int64
	Status            string
	StatusClass       string
	StatusMessage     string
	WorkflowDirectory string
	SecretName        string
	SecretNames       []string
	SecretMissing     bool
	ConfigMapName     string
	Variables         []projectVariable
	VariablesMissing  bool
	CanManageValues   bool
	LoginURL          string
	CSRFToken         string
}

type dispatchPageData struct {
	Projects           []dispatchProjectOption
	SelectedProject    string
	RepositoryOwner    string
	RepositoryName     string
	RefType            string
	RefName            string
	Revision           string
	WorkflowPath       string
	Inputs             []dispatchInputPageData
	InputsFromWorkflow bool
	InputsFromSnapshot bool
	CSRFToken          string
	RequestID          string
}

func (d dispatchPageData) SelectionKey() string {
	selection := []string{d.SelectedProject, d.RepositoryOwner, d.RepositoryName, d.RefType, d.RefName, d.Revision, d.WorkflowPath}
	encoded, _ := json.Marshal(selection)
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:])
}

type dispatchProjectOption struct {
	Value    string
	Label    string
	Selected bool
}

type dispatchInputPageData struct {
	Name        string
	Description string
	Type        string
	Options     []string
	Value       string
	Default     string
	HasDefault  bool
	Required    bool
	Included    bool
}

type runPageData struct {
	runNavigation
	RunURL          string
	ApproveURL      string
	CancelURL       string
	Rerun           rerunPageData
	LoginURL        string
	CSRFToken       string
	CanApprove      bool
	CanCancel       bool
	WorkflowFile    string
	HasWorkflowFile bool
	ValidationError string
	Revision        string
	ShortRevision   string
	RefName         string
	Status          string
	StatusClass     string
	Started         string
	Duration        executionDuration
	DispatchURL     string
	Jobs            []jobPageData
	Durations       durationsResponse
	DurationsURL    string
}

type runIdentityResponse struct {
	ID        string `json:"id"`
	Number    string `json:"number"`
	Attempt   string `json:"attempt"`
	Actor     string `json:"actor"`
	URL       string `json:"url,omitempty"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

type newerRunResponse struct {
	Newer       bool                 `json:"newer"`
	Current     runIdentityResponse  `json:"current"`
	Superseding *runIdentityResponse `json:"superseding,omitempty"`
}

type jobPageData struct {
	Name        string
	ID          string
	DisplayName string
	Runner      string
	Status      string
	StatusClass string
	URL         string
	Duration    executionDuration
	Selected    bool
	Rerun       *jobRerunPageData
}

type rerunPageData struct {
	URL       string
	LoginURL  string
	CSRFToken string
	CanRerun  bool
	HasFailed bool
}

type jobRerunPageData struct {
	Run         rerunPageData
	Name        string
	DisplayName string
}

type effectiveWorkflowJob struct {
	run *actionsv1alpha1.WorkflowRun
	job actionsv1alpha1.WorkflowJob
}

type logPageData struct {
	runNavigation
	JobID           string
	Rerun           rerunPageData
	JobRerun        *jobRerunPageData
	ShortRevision   string
	Status          string
	JobName         string
	JobResourceName string
	Runner          string
	Duration        executionDuration
	RunURL          string
	StreamURL       string
	Jobs            []jobPageData
	Durations       durationsResponse
	DurationsURL    string
}

type logRead struct {
	entry *logEntry
	err   error
}

// New creates a Console handler.
func New(config Config) (*Handler, error) {
	if config.Client == nil || config.WorkflowRuns == nil || config.Logs == nil || config.Repositories == nil {
		return nil, errors.New("Console clients are required")
	}
	if strings.TrimSpace(config.Token) == "" {
		return nil, errors.New("Console token is required")
	}
	if config.Logger == nil {
		return nil, errors.New("Console logger is required")
	}
	if config.WorkflowRunTTLSecondsAfterFinished != nil && *config.WorkflowRunTTLSecondsAfterFinished < 0 {
		return nil, errors.New("Console WorkflowRun TTL must not be negative")
	}
	loginPage, err := template.New("login").Parse(loginPageTemplate)
	if err != nil {
		return nil, err
	}
	mainPage, err := template.New("main").Parse(mainPageTemplate)
	if err != nil {
		return nil, err
	}
	projectsPage, err := template.New("projects").Parse(projectsPageTemplate)
	if err != nil {
		return nil, err
	}
	runnersPage, err := template.New("runners").Parse(runnersPageTemplate)
	if err != nil {
		return nil, err
	}
	projectPage, err := template.New("project").Parse(projectPageTemplate)
	if err != nil {
		return nil, err
	}
	dispatchPage, err := template.New("dispatch").Parse(dispatchPageTemplate)
	if err != nil {
		return nil, err
	}
	runPage, err := template.New("run").Parse(runPageTemplate)
	if err != nil {
		return nil, err
	}
	logPage, err := template.New("logs").Parse(logPageTemplate)
	if err != nil {
		return nil, err
	}
	tokenDigest := sha256.Sum256([]byte(config.Token))
	var workflowRunTTLSecondsAfterFinished *int32
	if config.WorkflowRunTTLSecondsAfterFinished != nil {
		value := *config.WorkflowRunTTLSecondsAfterFinished
		workflowRunTTLSecondsAfterFinished = &value
	}
	return &Handler{
		client: config.Client, workflowRuns: config.WorkflowRuns, logs: config.Logs, repositories: config.Repositories, tokenDigest: tokenDigest,
		sessionValue: sessionValue(config.Token), csrfToken: csrfValue(config.Token),
		allowAnonymousWorkflowRuns:         config.AllowAnonymousWorkflowRuns,
		workflowRunTTLSecondsAfterFinished: workflowRunTTLSecondsAfterFinished,
		secureCookie:                       config.SecureCookie, logger: config.Logger,
		loginPage: loginPage, mainPage: mainPage, projectsPage: projectsPage, runnersPage: runnersPage, projectPage: projectPage, dispatchPage: dispatchPage, runPage: runPage, logPage: logPage,
	}, nil
}

// ServeHTTP routes public views, workflow actions, and authenticated administration requests.
func (h *Handler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Referrer-Policy", "no-referrer")
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	if request.URL.Path == "/login" {
		h.serveLoginPage(writer, request)
		return
	}
	if request.URL.Path == "/api/login" {
		h.login(writer, request)
		return
	}
	parts := splitPath(request.URL.Path)
	if request.URL.Path == "/dispatch" {
		if !h.allowAnonymousWorkflowRuns && !h.authenticated(request) {
			h.redirectToLogin(writer, request)
			return
		}
		switch request.Method {
		case http.MethodGet:
			h.workflowDispatchPage(writer, request)
		case http.MethodPost:
			h.submitWorkflowDispatch(writer, request)
		default:
			writer.Header().Set("Allow", http.MethodGet+", "+http.MethodPost)
			http.Error(writer, "method not allowed", http.StatusMethodNotAllowed)
		}
		return
	}
	if request.Method == http.MethodPost && len(parts) == 4 && parts[0] == "runs" && parts[3] == "cancel" {
		next := "/runs/" + url.PathEscape(parts[1]) + "/" + url.PathEscape(parts[2])
		if !h.authenticated(request) {
			http.Redirect(writer, request, "/login?next="+url.QueryEscape(next), http.StatusFound)
			return
		}
		h.cancelWorkflow(writer, request, parts[1], parts[2])
		return
	}
	if request.Method == http.MethodPost && len(parts) == 4 && parts[0] == "runs" && parts[3] == "approve" {
		next := "/runs/" + url.PathEscape(parts[1]) + "/" + url.PathEscape(parts[2])
		if !h.authenticated(request) {
			http.Redirect(writer, request, "/login?next="+url.QueryEscape(next), http.StatusFound)
			return
		}
		h.approveWorkflow(writer, request, parts[1], parts[2])
		return
	}
	if request.Method == http.MethodPost && len(parts) == 4 && parts[0] == "runs" && parts[3] == "rerun" {
		next := "/runs/" + url.PathEscape(parts[1]) + "/" + url.PathEscape(parts[2])
		if !h.allowAnonymousWorkflowRuns && !h.authenticated(request) {
			http.Redirect(writer, request, "/login?next="+url.QueryEscape(next), http.StatusFound)
			return
		}
		h.rerunWorkflow(writer, request, parts[1], parts[2])
		return
	}
	if request.Method == http.MethodPost && len(parts) == 4 && parts[0] == "projects" && (parts[3] == "secrets" || parts[3] == "variables") {
		if !h.authenticated(request) {
			next := "/projects/" + url.PathEscape(parts[1]) + "/" + url.PathEscape(parts[2])
			http.Redirect(writer, request, "/login?next="+url.QueryEscape(next), http.StatusFound)
			return
		}
		if parts[3] == "secrets" {
			h.updateProjectSecret(writer, request, parts[1], parts[2])
		} else {
			h.updateProjectVariable(writer, request, parts[1], parts[2])
		}
		return
	}
	if request.Method != http.MethodGet {
		writer.Header().Set("Allow", http.MethodGet)
		http.Error(writer, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if request.URL.Path == "/" {
		h.main(writer, request)
		return
	}
	if request.URL.Path == "/durations" {
		h.runListDurations(writer, request)
		return
	}
	if request.URL.Path == "/runners" {
		h.runners(writer, request)
		return
	}
	if request.URL.Path == "/projects" {
		h.projects(writer, request)
		return
	}
	if len(parts) == 6 && parts[0] == "api" && parts[1] == "v1" && parts[2] == "runs" && parts[5] == "newer" {
		run, err := h.resolveRun(request.Context(), parts[3], parts[4])
		if err != nil {
			h.writeResolutionError(writer, request, err)
			return
		}
		h.newerRun(writer, request, run)
		return
	}
	if len(parts) == 3 && parts[0] == "projects" {
		h.projectDetails(writer, request, parts[1], parts[2])
		return
	}
	if len(parts) < 3 || parts[0] != "runs" {
		http.NotFound(writer, request)
		return
	}
	run, err := h.resolveRun(request.Context(), parts[1], parts[2])
	if err != nil {
		h.writeResolutionError(writer, request, err)
		return
	}
	switch {
	case len(parts) == 3:
		h.runDetails(writer, request, run)
	case len(parts) == 4 && parts[3] == "durations":
		h.runDurations(writer, request, run)
	case len(parts) == 5 && parts[3] == "jobs":
		h.jobLogs(writer, request, run, parts[4])
	case len(parts) == 6 && parts[3] == "jobs" && parts[5] == "logs":
		h.downloadJobLogs(writer, request, run, parts[4])
	case len(parts) == 6 && parts[3] == "jobs" && parts[5] == "stream":
		h.streamJobLogs(writer, request, run, parts[4])
	default:
		http.NotFound(writer, request)
	}
}

func (h *Handler) redirectToLogin(writer http.ResponseWriter, request *http.Request) {
	http.Redirect(writer, request, "/login?next="+url.QueryEscape(request.URL.RequestURI()), http.StatusFound)
}

func (h *Handler) newerRun(writer http.ResponseWriter, request *http.Request, run *actionsv1alpha1.WorkflowRun) {
	if run.Status.Identity == nil {
		http.Error(writer, "WorkflowRun identity is not available", http.StatusServiceUnavailable)
		return
	}
	runs := &actionsv1alpha1.WorkflowRunList{}
	if err := h.client.List(request.Context(), runs, client.InNamespace(run.Namespace)); err != nil {
		h.writeResolutionError(writer, request, fmt.Errorf("list workflow runs: %w", err))
		return
	}
	var superseding *actionsv1alpha1.WorkflowRun
	for index := range runs.Items {
		candidate := &runs.Items[index]
		if !matchingRunRevisionAndWorkflow(run, candidate) || !newerRunIdentity(candidate.Status.Identity, run.Status.Identity) {
			continue
		}
		if superseding == nil || newerRunIdentity(candidate.Status.Identity, superseding.Status.Identity) {
			superseding = candidate
		}
	}
	response := newerRunResponse{Current: workflowRunIdentityResponse(run)}
	if superseding != nil {
		identity := workflowRunIdentityResponse(superseding)
		response.Newer = true
		response.Superseding = &identity
	}
	writer.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(writer).Encode(response); err != nil {
		h.logger.Error("failed to encode newer workflow run response", "error", err)
	}
}

func matchingRunRevisionAndWorkflow(current, candidate *actionsv1alpha1.WorkflowRun) bool {
	if candidate.Status.Identity == nil || current.Spec.ProjectRef != candidate.Spec.ProjectRef || current.Spec.WorkflowPath != candidate.Spec.WorkflowPath {
		return false
	}
	currentSource := current.Spec.Source.GitHub
	candidateSource := candidate.Spec.Source.GitHub
	return currentSource != nil && candidateSource != nil &&
		currentSource.Repository.ID == candidateSource.Repository.ID &&
		currentSource.Revision.SHA == candidateSource.Revision.SHA
}

func newerRunIdentity(candidate, current *actionsv1alpha1.WorkflowRunIdentityStatus) bool {
	return candidate != nil && current != nil &&
		(candidate.ID > current.ID || candidate.ID == current.ID && candidate.Attempt > current.Attempt)
}

func workflowRunIdentityResponse(run *actionsv1alpha1.WorkflowRun) runIdentityResponse {
	identity := run.Status.Identity
	actor := "open-actions"
	if source := run.Spec.Source.GitHub; source != nil && source.Actor != "" {
		actor = source.Actor
	}
	return runIdentityResponse{
		ID: strconv.FormatInt(identity.ID, 10), Number: strconv.FormatInt(identity.Number, 10),
		Attempt: strconv.FormatInt(int64(identity.Attempt), 10), Actor: actor, URL: identity.URL,
		Namespace: run.Namespace, Name: run.Name,
	}
}

func (h *Handler) resolveRun(ctx context.Context, namespace, name string) (*actionsv1alpha1.WorkflowRun, error) {
	run := &actionsv1alpha1.WorkflowRun{}
	if err := h.client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, run); err != nil {
		return nil, err
	}
	if run.Spec.Source.Type != actionsv1alpha1.SourceTypeGitHub || run.Spec.Source.GitHub == nil {
		return nil, errors.New("workflow source is not supported by the Console")
	}
	return run, nil
}

func (h *Handler) serveLoginPage(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		writer.Header().Set("Allow", http.MethodGet)
		http.Error(writer, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if h.authenticated(request) {
		next := safeNext(request.URL.Query().Get("next"))
		if next == "" {
			next = "/projects"
		}
		http.Redirect(writer, request, next, http.StatusFound)
		return
	}
	h.writeHTML(writer, h.loginPage, nil)
}

func (h *Handler) login(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		writer.Header().Set("Allow", http.MethodPost)
		http.Error(writer, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var submitted loginRequest
	decoder := json.NewDecoder(io.LimitReader(request.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&submitted); err != nil || !h.validToken(submitted.Token) {
		http.Error(writer, "invalid token", http.StatusUnauthorized)
		return
	}
	http.SetCookie(writer, &http.Cookie{
		Name: sessionCookieName, Value: h.sessionValue, Path: "/", MaxAge: int(sessionLifetime.Seconds()),
		HttpOnly: true, Secure: h.secureCookie, SameSite: http.SameSiteLaxMode,
	})
	writer.Header().Set("Content-Type", "application/json")
	_, _ = writer.Write([]byte(`{"authenticated":true}`))
}

func (h *Handler) authenticated(request *http.Request) bool {
	if authorization := request.Header.Get("Authorization"); strings.HasPrefix(authorization, "Bearer ") {
		return h.validToken(strings.TrimPrefix(authorization, "Bearer "))
	}
	cookie, err := request.Cookie(sessionCookieName)
	return err == nil && hmac.Equal([]byte(cookie.Value), []byte(h.sessionValue))
}

func (h *Handler) validToken(token string) bool {
	digest := sha256.Sum256([]byte(token))
	return hmac.Equal(digest[:], h.tokenDigest[:])
}

func (h *Handler) validCSRF(token string) bool {
	return hmac.Equal([]byte(token), []byte(h.csrfToken))
}

func (h *Handler) workflowActionCSRF(writer http.ResponseWriter, request *http.Request) string {
	if h.authenticated(request) {
		return h.csrfToken
	}
	cookie, err := request.Cookie(anonymousCookieName)
	if err != nil || cookie.Value == "" {
		cookie = &http.Cookie{
			Name: anonymousCookieName, Value: rand.Text(), Path: "/", MaxAge: int(sessionLifetime.Seconds()),
			HttpOnly: true, Secure: h.secureCookie, SameSite: http.SameSiteLaxMode,
		}
		http.SetCookie(writer, cookie)
	}
	return h.anonymousCSRFValue(cookie.Value)
}

func (h *Handler) anonymousCSRFValue(cookieValue string) string {
	mac := hmac.New(sha256.New, h.tokenDigest[:])
	_, _ = mac.Write([]byte("open-actions/console/anonymous/csrf\x00" + cookieValue))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func (h *Handler) validWorkflowActionCSRF(request *http.Request) bool {
	token := request.PostForm.Get("csrf")
	if h.authenticated(request) {
		return h.validCSRF(token)
	}
	if !h.allowAnonymousWorkflowRuns || http.NewCrossOriginProtection().Check(request) != nil {
		return false
	}
	cookie, err := request.Cookie(anonymousCookieName)
	return err == nil && cookie.Value != "" && hmac.Equal([]byte(token), []byte(h.anonymousCSRFValue(cookie.Value)))
}

func (h *Handler) main(writer http.ResponseWriter, request *http.Request) {
	if !h.workflowRuns.Synced() {
		http.Error(writer, "Console run index is not ready", http.StatusServiceUnavailable)
		return
	}
	query := request.URL.Query()
	filter := WorkflowRunFilter{
		Project: query.Get("project"), WorkflowPath: query.Get("workflow"),
		Status: query.Get("status"), Ref: query.Get("ref"), Event: query.Get("event"),
	}
	if repository := request.URL.Query().Get("repository"); repository != "" {
		id, err := strconv.ParseInt(repository, 10, 64)
		if err != nil || id <= 0 {
			http.Error(writer, "invalid repository ID", http.StatusBadRequest)
			return
		}
		filter.RepositoryID = id
	}
	h.writeHTML(writer, h.mainPage, h.loadMainPageData(filter))
}

func (h *Handler) loadMainPageData(filter WorkflowRunFilter) mainPageData {
	list := h.workflowRuns.List(filter, mainPageRunLimit)
	runs := list.Runs
	repositoryFilter := ""
	if filter.RepositoryID != 0 {
		repositoryFilter = strconv.FormatInt(filter.RepositoryID, 10)
	}
	query := url.Values{}
	for _, run := range runs {
		query.Add("run", namespacedValue(run.Namespace, run.Name))
	}
	return mainPageData{WorkflowRunList: list, Filter: filter, RepositoryFilter: repositoryFilter, Filtered: filter != (WorkflowRunFilter{}), Limit: mainPageRunLimit, Durations: workflowRunListDurations(runs), DurationsURL: "/durations?" + query.Encode()}
}

func (h *Handler) projects(writer http.ResponseWriter, request *http.Request) {
	projects := &actionsv1alpha1.ProjectList{}
	if err := h.client.List(request.Context(), projects); err != nil {
		h.writeResolutionError(writer, request, fmt.Errorf("load Projects: %w", err))
		return
	}
	sort.Slice(projects.Items, func(left, right int) bool {
		if projects.Items[left].Namespace == projects.Items[right].Namespace {
			return projects.Items[left].Name < projects.Items[right].Name
		}
		return projects.Items[left].Namespace < projects.Items[right].Namespace
	})
	data := projectsPageData{Projects: make([]projectListItem, 0, len(projects.Items))}
	for index := range projects.Items {
		project := &projects.Items[index]
		status, statusClass, _ := projectConfigurationStatus(project)
		item := projectListItem{
			URL:  "/projects/" + url.PathEscape(project.Namespace) + "/" + url.PathEscape(project.Name),
			Name: project.Name, Namespace: project.Namespace, Status: status, StatusClass: statusClass,
		}
		if project.Spec.Source.GitHub != nil {
			item.Installation = project.Spec.Source.GitHub.InstallationID
		}
		if project.Spec.Secrets != nil {
			item.SecretName = project.Spec.Secrets.SecretRef.Name
		}
		data.Projects = append(data.Projects, item)
	}
	h.writeHTML(writer, h.projectsPage, data)
}

type runnerListItem struct {
	Name      string
	Namespace string
	Project   string
	Health    string
	Capacity  string
	Job       string
}

func (h *Handler) runners(writer http.ResponseWriter, request *http.Request) {
	var runners actionsv1alpha1.RunnerList
	if err := h.client.List(request.Context(), &runners); err != nil {
		h.writeResolutionError(writer, request, fmt.Errorf("load Runners: %w", err))
		return
	}
	sort.Slice(runners.Items, func(i, j int) bool {
		if runners.Items[i].Namespace == runners.Items[j].Namespace {
			return runners.Items[i].Name < runners.Items[j].Name
		}
		return runners.Items[i].Namespace < runners.Items[j].Namespace
	})
	items := make([]runnerListItem, 0, len(runners.Items))
	for i := range runners.Items {
		runner := &runners.Items[i]
		item := runnerListItem{
			Name: runner.Name, Namespace: runner.Namespace, Project: runner.Spec.ProjectRef.Name,
			Health:   runnerConditionLabel(runner, actionsv1alpha1.RunnerConditionReady, "Ready", "Not ready"),
			Capacity: runnerConditionLabel(runner, actionsv1alpha1.RunnerConditionBusy, "Busy", "Idle"),
		}
		if runner.Status.WorkflowJobRef != nil {
			item.Job = runner.Status.WorkflowJobRef.Name
		}
		items = append(items, item)
	}
	h.writeHTML(writer, h.runnersPage, items)
}

func runnerConditionLabel(runner *actionsv1alpha1.Runner, kind, yes, no string) string {
	condition := meta.FindStatusCondition(runner.Status.Conditions, kind)
	if condition != nil && condition.ObservedGeneration == runner.Generation {
		switch condition.Status {
		case metav1.ConditionTrue:
			return yes
		case metav1.ConditionFalse:
			return no
		}
	}
	return "Unknown"
}

func (h *Handler) projectDetails(writer http.ResponseWriter, request *http.Request, namespace, name string) {
	project := &actionsv1alpha1.Project{}
	if err := h.client.Get(request.Context(), types.NamespacedName{Namespace: namespace, Name: name}, project); err != nil {
		h.writeResolutionError(writer, request, err)
		return
	}
	status, statusClass, statusMessage := projectConfigurationStatus(project)
	data := projectPageData{
		Name: project.Name, Namespace: project.Namespace, Status: status, StatusClass: statusClass, StatusMessage: statusMessage,
		SecretsURL:        "/projects/" + url.PathEscape(project.Namespace) + "/" + url.PathEscape(project.Name) + "/secrets",
		VariablesURL:      "/projects/" + url.PathEscape(project.Namespace) + "/" + url.PathEscape(project.Name) + "/variables",
		WorkflowDirectory: project.Spec.WorkflowDirectory,
		CanManageValues:   h.authenticated(request),
	}
	if project.Spec.Source.GitHub != nil {
		data.Installation = project.Spec.Source.GitHub.InstallationID
	}
	if data.WorkflowDirectory == "" {
		data.WorkflowDirectory = ".open-actions/workflows"
	}
	if data.CanManageValues {
		data.CSRFToken = h.csrfToken
	} else {
		data.LoginURL = "/login?next=" + url.QueryEscape(request.URL.RequestURI())
	}
	if project.Spec.Secrets != nil {
		data.SecretName = project.Spec.Secrets.SecretRef.Name
		secret := &corev1.Secret{}
		err := h.client.Get(request.Context(), types.NamespacedName{Namespace: project.Namespace, Name: data.SecretName}, secret)
		if err != nil && !apierrors.IsNotFound(err) {
			h.writeResolutionError(writer, request, fmt.Errorf("load Project %q Secret %q: %w", project.Name, data.SecretName, err))
			return
		}
		data.SecretMissing = apierrors.IsNotFound(err)
		data.SecretNames = sortedSecretDataNames(secret.Data)
	}
	if project.Spec.Variables != nil {
		data.ConfigMapName = project.Spec.Variables.ConfigMapRef.Name
		configMap := &corev1.ConfigMap{}
		err := h.client.Get(request.Context(), types.NamespacedName{Namespace: project.Namespace, Name: data.ConfigMapName}, configMap)
		if err != nil && !apierrors.IsNotFound(err) {
			h.writeResolutionError(writer, request, fmt.Errorf("load Project %q ConfigMap %q: %w", project.Name, data.ConfigMapName, err))
			return
		}
		data.VariablesMissing = apierrors.IsNotFound(err)
		for name, value := range configMap.Data {
			data.Variables = append(data.Variables, projectVariable{Name: name, Value: value})
		}
		sort.Slice(data.Variables, func(i, j int) bool { return data.Variables[i].Name < data.Variables[j].Name })
	}
	h.writeHTML(writer, h.projectPage, data)
}

func (h *Handler) workflowDispatchPage(writer http.ResponseWriter, request *http.Request) {
	query := request.URL.Query()
	if source := query.Get("source"); source != "" {
		if _, _, valid := splitNamespacedValue(source); !valid {
			http.Error(writer, "invalid workflow dispatch source", http.StatusBadRequest)
			return
		}
	}
	data, err := h.loadDispatchPageData(request.Context(), query)
	if err != nil {
		h.writeResolutionError(writer, request, err)
		return
	}
	data.CSRFToken = h.workflowActionCSRF(writer, request)
	data.RequestID, err = newDispatchRequestID()
	if err != nil {
		h.writeResolutionError(writer, request, fmt.Errorf("create workflow dispatch request ID: %w", err))
		return
	}
	h.writeHTML(writer, h.dispatchPage, data)
}

func (h *Handler) loadDispatchPageData(ctx context.Context, query url.Values) (dispatchPageData, error) {
	projects := &actionsv1alpha1.ProjectList{}
	if err := h.client.List(ctx, projects); err != nil {
		return dispatchPageData{}, fmt.Errorf("load Projects for workflow dispatch: %w", err)
	}
	sort.Slice(projects.Items, func(left, right int) bool {
		if projects.Items[left].Namespace == projects.Items[right].Namespace {
			return projects.Items[left].Name < projects.Items[right].Name
		}
		return projects.Items[left].Namespace < projects.Items[right].Namespace
	})
	data := dispatchPageData{SelectedProject: query.Get("project"), RefType: "branch"}
	if source := query.Get("source"); source != "" {
		namespace, name, valid := splitNamespacedValue(source)
		if !valid {
			return dispatchPageData{}, errors.New("workflow dispatch source run is invalid")
		}
		run, err := h.resolveRun(ctx, namespace, name)
		if err != nil {
			return dispatchPageData{}, fmt.Errorf("load workflow dispatch source WorkflowRun %q: %w", source, err)
		}
		githubSource := run.Spec.Source.GitHub
		data.SelectedProject = namespacedValue(run.Namespace, run.Spec.ProjectRef.Name)
		data.RepositoryOwner = githubSource.Repository.Owner
		data.RepositoryName = githubSource.Repository.Name
		data.WorkflowPath = run.Spec.WorkflowPath
		switch {
		case strings.HasPrefix(githubSource.Revision.Ref, "refs/heads/"):
			data.RefName = strings.TrimPrefix(githubSource.Revision.Ref, "refs/heads/")
		case strings.HasPrefix(githubSource.Revision.Ref, "refs/tags/"):
			data.RefType = "tag"
			data.RefName = strings.TrimPrefix(githubSource.Revision.Ref, "refs/tags/")
		}
		workflowFile, available, err := h.loadWorkflowFile(ctx, run)
		if err != nil {
			return dispatchPageData{}, err
		}
		if available {
			definition, err := workflow.Parse([]byte(workflowFile))
			if err != nil {
				return dispatchPageData{}, fmt.Errorf("parse workflow file for WorkflowRun %q: %w", run.Name, err)
			}
			if trigger, found := definition.On.Events[string(actionsv1alpha1.GitHubEventNameWorkflowDispatch)]; found {
				data.InputsFromWorkflow = true
				data.InputsFromSnapshot = true
				data.Inputs = declaredDispatchInputs(trigger.Inputs, githubSource.Event.Inputs)
				// The new run uses the latest commit, so inputs the source run omitted must keep that commit's defaults
				// rather than the snapshot's.
				includeOnlySuppliedInputs(data.Inputs, githubSource.Event.Inputs)
			}
		}
	}
	for index := range projects.Items {
		project := &projects.Items[index]
		if project.Spec.Source.Type != actionsv1alpha1.SourceTypeGitHub || project.Spec.Source.GitHub == nil {
			continue
		}
		configured := meta.FindStatusCondition(project.Status.Conditions, actionsv1alpha1.ProjectConditionConfigured)
		if configured == nil || configured.Status != metav1.ConditionTrue || configured.ObservedGeneration != project.Generation {
			continue
		}
		value := namespacedValue(project.Namespace, project.Name)
		data.Projects = append(data.Projects, dispatchProjectOption{Value: value, Label: value, Selected: value == data.SelectedProject})
	}
	selected := false
	for _, project := range data.Projects {
		if project.Selected {
			selected = true
			break
		}
	}
	if !selected && len(data.Projects) > 0 {
		data.SelectedProject = data.Projects[0].Value
		data.Projects[0].Selected = true
	}
	return data, nil
}

func declaredDispatchInputs(definitions map[string]workflow.WorkflowInput, supplied map[string]string) []dispatchInputPageData {
	names := make([]string, 0, len(definitions))
	for name := range definitions {
		names = append(names, name)
	}
	sort.Strings(names)
	inputs := make([]dispatchInputPageData, 0, len(names))
	for _, name := range names {
		definition := definitions[name]
		inputType := definition.Type
		if inputType == "" {
			inputType = "string"
		}
		defaultValue, hasDefault := definition.DefaultValue()
		value, included := supplied[name]
		if !included {
			value, included = defaultValue, hasDefault
		}
		if !included {
			switch inputType {
			case "boolean":
				value = "false"
			case "choice":
				value = definition.Options[0]
			}
		}
		inputs = append(inputs, dispatchInputPageData{
			Name: name, Description: definition.Description, Type: inputType, Options: definition.Options,
			Default: defaultValue, HasDefault: hasDefault,
			Value: value, Required: definition.Required, Included: included || definition.Required,
		})
	}
	return inputs
}

func includeOnlySuppliedInputs(inputs []dispatchInputPageData, supplied map[string]string) {
	for index := range inputs {
		input := &inputs[index]
		_, included := supplied[input.Name]
		input.Included = input.Required || included
	}
}

func (h *Handler) submitWorkflowDispatch(writer http.ResponseWriter, request *http.Request) {
	request.Body = http.MaxBytesReader(writer, request.Body, dispatchRequestSize)
	if err := request.ParseForm(); err != nil {
		http.Error(writer, "invalid workflow dispatch", http.StatusBadRequest)
		return
	}
	if !h.validWorkflowActionCSRF(request) {
		http.Error(writer, "invalid CSRF token", http.StatusForbidden)
		return
	}
	action := request.PostForm.Get("action")
	if action != "" && action != "load" {
		http.Error(writer, "invalid workflow dispatch action", http.StatusBadRequest)
		return
	}
	requestID := request.PostForm.Get("request-id")
	if !validDispatchRequestID(requestID) {
		http.Error(writer, "invalid workflow dispatch request ID", http.StatusBadRequest)
		return
	}
	namespace, projectName, valid := splitNamespacedValue(request.PostForm.Get("project"))
	if !valid {
		http.Error(writer, "invalid Project", http.StatusBadRequest)
		return
	}
	project := &actionsv1alpha1.Project{}
	if err := h.client.Get(request.Context(), types.NamespacedName{Namespace: namespace, Name: projectName}, project); err != nil {
		h.writeResolutionError(writer, request, fmt.Errorf("load Project %q: %w", namespacedValue(namespace, projectName), err))
		return
	}
	configured := meta.FindStatusCondition(project.Status.Conditions, actionsv1alpha1.ProjectConditionConfigured)
	if configured == nil || configured.Status != metav1.ConditionTrue || configured.ObservedGeneration != project.Generation {
		http.Error(writer, fmt.Sprintf("Project %q is not configured", project.Name), http.StatusConflict)
		return
	}
	if project.Spec.Source.Type != actionsv1alpha1.SourceTypeGitHub || project.Spec.Source.GitHub == nil {
		http.Error(writer, fmt.Sprintf("Project %q source is not supported", project.Name), http.StatusConflict)
		return
	}
	repositoryOwner := strings.TrimSpace(request.PostForm.Get("repository-owner"))
	if len(repositoryOwner) > 100 || !repositoryOwnerPattern.MatchString(repositoryOwner) {
		http.Error(writer, "invalid GitHub repository owner", http.StatusBadRequest)
		return
	}
	repositoryName := strings.TrimSpace(request.PostForm.Get("repository-name"))
	if len(repositoryName) > 100 || repositoryName == "." || repositoryName == ".." || !repositoryNamePattern.MatchString(repositoryName) {
		http.Error(writer, "invalid GitHub repository name", http.StatusBadRequest)
		return
	}
	refType := request.PostForm.Get("ref-type")
	if refType != "branch" && refType != "tag" {
		http.Error(writer, "invalid Git ref type", http.StatusBadRequest)
		return
	}
	refName := strings.TrimSpace(request.PostForm.Get("ref-name"))
	if refName != "" && !validGitRef(dispatchRef(refType, refName)) {
		http.Error(writer, "invalid Git ref", http.StatusBadRequest)
		return
	}
	revision := strings.TrimSpace(request.PostForm.Get("revision"))
	if revision != "" && !validGitSHA(revision) {
		http.Error(writer, "revision must be a full lowercase Git SHA", http.StatusBadRequest)
		return
	}
	workflowPath := strings.TrimSpace(request.PostForm.Get("workflow-path"))
	if !validWorkflowPath(workflowPath) {
		http.Error(writer, "invalid workflow path", http.StatusBadRequest)
		return
	}
	data := dispatchPageData{
		SelectedProject: namespacedValue(namespace, projectName), RepositoryOwner: repositoryOwner, RepositoryName: repositoryName,
		RefType: refType, RefName: refName, Revision: revision, WorkflowPath: workflowPath,
		CSRFToken: request.PostForm.Get("csrf"), RequestID: requestID,
	}
	sameSelection := request.PostForm.Get("loaded-selection") == data.SelectionKey()
	if action != "load" && !sameSelection {
		http.Error(writer, "load the selected workflow before running it", http.StatusConflict)
		return
	}
	repository, defaultBranch, err := h.repositories.Resolve(request.Context(), project, repositoryOwner, repositoryName)
	if err != nil {
		var apiError *githubclient.APIError
		if errors.As(err, &apiError) && (apiError.StatusCode == http.StatusNotFound || apiError.StatusCode == http.StatusUnprocessableEntity) {
			h.logger.Warn("Unable to access workflow dispatch repository", "project", project.Name, "repository", repositoryOwner+"/"+repositoryName, "error", err)
			http.Error(writer, fmt.Sprintf("GitHub repository %q is not accessible to Project %q", repositoryOwner+"/"+repositoryName, project.Name), http.StatusBadRequest)
			return
		}
		h.writeResolutionError(writer, request, fmt.Errorf("resolve workflow dispatch repository %s/%s: %w", repositoryOwner, repositoryName, err))
		return
	}
	if data.RefName == "" {
		data.RefType, data.RefName = "branch", defaultBranch
	}
	ref := dispatchRef(data.RefType, data.RefName)
	// Like GitHub, a dispatch without a pinned commit runs the ref's head when the run is created.
	revisionFromRef := revision == ""
	if revisionFromRef {
		revision, err = h.repositories.ResolveRevision(request.Context(), project, repository.Owner, repository.Name, ref)
		if err != nil {
			var apiError *githubclient.APIError
			if errors.As(err, &apiError) && (apiError.StatusCode == http.StatusNotFound || apiError.StatusCode == http.StatusUnprocessableEntity) {
				http.Error(writer, fmt.Sprintf("%s %q in repository %s/%s is not accessible to Project %q", data.RefType, data.RefName, repository.Owner, repository.Name, project.Name), http.StatusBadRequest)
				return
			}
			h.writeResolutionError(writer, request, fmt.Errorf("resolve %s %q for Project %q: %w", data.RefType, data.RefName, project.Name, err))
			return
		}
	}
	workflowFile, err := h.repositories.GetWorkflowFile(request.Context(), project, repository.Owner, repository.Name, workflowPath, revision)
	if err != nil {
		var apiError *githubclient.APIError
		if errors.As(err, &apiError) && (apiError.StatusCode == http.StatusNotFound || apiError.StatusCode == http.StatusUnprocessableEntity) {
			http.Error(writer, fmt.Sprintf("workflow %q at revision %q in repository %s/%s is not accessible to Project %q", workflowPath, revision, repository.Owner, repository.Name, project.Name), http.StatusBadRequest)
			return
		}
		h.writeResolutionError(writer, request, fmt.Errorf("load workflow %q for Project %q: %w", workflowPath, project.Name, err))
		return
	}
	definition, err := workflow.Parse(workflowFile)
	if err != nil {
		http.Error(writer, fmt.Sprintf("parse workflow %q: %v", workflowPath, err), http.StatusBadRequest)
		return
	}
	trigger, found := definition.On.Events[string(actionsv1alpha1.GitHubEventNameWorkflowDispatch)]
	if !found {
		http.Error(writer, fmt.Sprintf("workflow %q does not declare workflow_dispatch", workflowPath), http.StatusBadRequest)
		return
	}
	var inputs map[string]string
	if action != "load" || sameSelection {
		inputs, err = dispatchInputs(request.PostForm["input-name"], request.PostForm["input-value"])
		if err != nil {
			http.Error(writer, err.Error(), http.StatusBadRequest)
			return
		}
	}
	if action == "load" {
		page, err := h.loadDispatchPageData(request.Context(), url.Values{"project": {data.SelectedProject}})
		if err != nil {
			h.writeResolutionError(writer, request, err)
			return
		}
		data.Projects = page.Projects
		data.InputsFromWorkflow = true
		data.Inputs = declaredDispatchInputs(trigger.Inputs, inputs)
		if sameSelection {
			includeOnlySuppliedInputs(data.Inputs, inputs)
		}
		h.writeHTML(writer, h.dispatchPage, data)
		return
	}
	if _, _, err := workflow.Match(definition.On, workflow.Event{Name: string(actionsv1alpha1.GitHubEventNameWorkflowDispatch), Inputs: inputs}); err != nil {
		http.Error(writer, fmt.Sprintf("invalid inputs for workflow %q: %v", workflowPath, err), http.StatusBadRequest)
		return
	}
	desired := &actionsv1alpha1.WorkflowRun{
		ObjectMeta: metav1.ObjectMeta{Name: "dispatch-" + requestID, Namespace: project.Namespace},
		Spec: actionsv1alpha1.WorkflowRunSpec{
			ProjectRef:              corev1.LocalObjectReference{Name: project.Name},
			TTLSecondsAfterFinished: h.workflowRunTTLSecondsAfterFinished,
			Source: actionsv1alpha1.WorkflowRunSource{Type: actionsv1alpha1.SourceTypeGitHub, GitHub: &actionsv1alpha1.GitHubWorkflowRunSource{
				Repository: repository,
				Event:      actionsv1alpha1.GitHubEvent{Name: actionsv1alpha1.GitHubEventNameWorkflowDispatch, Inputs: inputs},
				Revision:   actionsv1alpha1.GitRevision{SHA: revision, Ref: ref},
			}},
			WorkflowPath: workflowPath,
		},
	}
	if err := h.client.Create(request.Context(), desired); err != nil {
		if apierrors.IsAlreadyExists(err) {
			existing := &actionsv1alpha1.WorkflowRun{}
			if getErr := h.client.Get(request.Context(), client.ObjectKeyFromObject(desired), existing); getErr != nil {
				h.writeResolutionError(writer, request, fmt.Errorf("load existing WorkflowRun %q: %w", desired.Name, getErr))
				return
			}
			if matchingWorkflowDispatch(existing, desired, revisionFromRef) {
				http.Redirect(writer, request, runPath(existing), http.StatusSeeOther)
				return
			}
			http.Error(writer, fmt.Sprintf("WorkflowRun %q already exists with different parameters", desired.Name), http.StatusConflict)
			return
		}
		if apierrors.IsInvalid(err) {
			http.Error(writer, "invalid workflow dispatch: "+err.Error(), http.StatusBadRequest)
			return
		}
		h.writeResolutionError(writer, request, fmt.Errorf("create WorkflowRun %q: %w", desired.Name, err))
		return
	}
	h.logger.Info("Created workflow dispatch", "namespace", desired.Namespace, "workflow_run", desired.Name, "project", project.Name, "repository", repositoryOwner+"/"+repositoryName, "workflow", workflowPath)
	http.Redirect(writer, request, runPath(desired), http.StatusSeeOther)
}

func newDispatchRequestID() (string, error) {
	data := make([]byte, 10)
	if _, err := rand.Read(data); err != nil {
		return "", err
	}
	return hex.EncodeToString(data), nil
}

func validDispatchRequestID(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == 10 && value == strings.ToLower(value)
}

func dispatchInputs(names, values []string) (map[string]string, error) {
	if len(names) != len(values) {
		return nil, errors.New("workflow input names and values do not match")
	}
	if len(names) > maxDispatchInputs {
		return nil, fmt.Errorf("workflow dispatch accepts at most %d inputs", maxDispatchInputs)
	}
	inputs := make(map[string]string, len(names))
	canonicalNames := make(map[string]struct{}, len(names))
	totalLength := 0
	for index, name := range names {
		name = strings.TrimSpace(name)
		if !dispatchInputNamePattern.MatchString(name) {
			return nil, fmt.Errorf("invalid workflow input name %q", name)
		}
		canonicalName := strings.ToLower(name)
		if _, found := canonicalNames[canonicalName]; found {
			return nil, fmt.Errorf("workflow input name %q is duplicated", name)
		}
		canonicalNames[canonicalName] = struct{}{}
		value := values[index]
		if !utf8.ValidString(value) {
			return nil, fmt.Errorf("workflow input %q must be valid UTF-8", name)
		}
		if utf8.RuneCountInString(value) > maxDispatchPayload {
			return nil, fmt.Errorf("workflow input %q exceeds %d characters", name, maxDispatchPayload)
		}
		totalLength += utf8.RuneCountInString(name) + utf8.RuneCountInString(value)
		inputs[name] = value
	}
	if totalLength > maxDispatchPayload {
		return nil, fmt.Errorf("workflow input names and values exceed %d characters", maxDispatchPayload)
	}
	if len(inputs) == 0 {
		return nil, nil
	}
	return inputs, nil
}

// matchingWorkflowDispatch reports whether an existing run was created by the same dispatch form. When the form
// did not pin a commit, a resubmission matches regardless of where the ref has moved since the run was created.
func matchingWorkflowDispatch(existing, desired *actionsv1alpha1.WorkflowRun, revisionFromRef bool) bool {
	existingSpec := existing.Spec.DeepCopy()
	desiredSpec := desired.Spec.DeepCopy()
	existingSpec.CancelRequested = false
	desiredSpec.CancelRequested = false
	existingSpec.TTLSecondsAfterFinished = nil
	desiredSpec.TTLSecondsAfterFinished = nil
	if revisionFromRef && existingSpec.Source.GitHub != nil {
		existingSpec.Source.GitHub.Revision.SHA = desiredSpec.Source.GitHub.Revision.SHA
	}
	return apiequality.Semantic.DeepEqual(existingSpec, desiredSpec)
}

func dispatchRef(refType, refName string) string {
	if refType == "tag" {
		return "refs/tags/" + refName
	}
	return "refs/heads/" + refName
}

func validGitSHA(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == 20 && value == strings.ToLower(value)
}

func validGitRef(value string) bool {
	return utf8.RuneCountInString(value) <= 1024 && (strings.HasPrefix(value, "refs/heads/") || strings.HasPrefix(value, "refs/tags/")) &&
		len(strings.TrimPrefix(strings.TrimPrefix(value, "refs/heads/"), "refs/tags/")) > 0 &&
		!invalidGitRefCharacter.MatchString(value) && !strings.Contains(value, "//") && !strings.Contains(value, "..") &&
		!strings.Contains(value, "/.") && !strings.Contains(value, ".lock/") && !strings.HasSuffix(value, "/") &&
		!strings.HasSuffix(value, ".") && !strings.HasSuffix(value, ".lock") && !strings.Contains(value, "@{")
}

func validWorkflowPath(value string) bool {
	return utf8.RuneCountInString(value) <= 512 && (strings.HasSuffix(value, ".yaml") || strings.HasSuffix(value, ".yml")) &&
		!strings.HasPrefix(value, "/") && !strings.HasPrefix(value, "./") && !strings.HasPrefix(value, "../") &&
		!strings.Contains(value, "//") && !strings.Contains(value, "/./") && !strings.Contains(value, "/../")
}

func namespacedValue(namespace, name string) string {
	return namespace + "/" + name
}

func splitNamespacedValue(value string) (string, string, bool) {
	parts := strings.Split(value, "/")
	if len(parts) != 2 || len(validation.IsDNS1123Label(parts[0])) > 0 || len(validation.IsDNS1123Subdomain(parts[1])) > 0 {
		return "", "", false
	}
	return parts[0], parts[1], true
}

func (h *Handler) updateProjectSecret(writer http.ResponseWriter, request *http.Request, namespace, name string) {
	request.Body = http.MaxBytesReader(writer, request.Body, secretRequestSize)
	if err := request.ParseForm(); err != nil {
		http.Error(writer, "invalid secret update", http.StatusBadRequest)
		return
	}
	if !h.validCSRF(request.PostForm.Get("csrf")) {
		http.Error(writer, "invalid CSRF token", http.StatusForbidden)
		return
	}
	project := &actionsv1alpha1.Project{}
	if err := h.client.Get(request.Context(), types.NamespacedName{Namespace: namespace, Name: name}, project); err != nil {
		h.writeResolutionError(writer, request, err)
		return
	}
	if project.Spec.Secrets == nil {
		http.Error(writer, fmt.Sprintf("Project %q does not reference a workflow Secret", project.Name), http.StatusConflict)
		return
	}
	action := request.PostForm.Get("action")
	if action != "set" && action != "delete" {
		http.Error(writer, "invalid secret action", http.StatusBadRequest)
		return
	}
	secretName := strings.TrimSpace(request.PostForm.Get("name"))
	if action == "set" {
		secretName = strings.ToUpper(secretName)
		if err := projectvalue.ValidateName(secretName); err != nil {
			http.Error(writer, "invalid secret name: "+err.Error(), http.StatusBadRequest)
			return
		}
	} else if validationErrors := validation.IsConfigMapKey(secretName); len(validationErrors) > 0 {
		http.Error(writer, "invalid Secret key", http.StatusBadRequest)
		return
	}
	value := request.PostForm.Get("value")
	if action == "set" && (len(value) > projectvalue.MaxValueBytes || !utf8.ValidString(value)) {
		http.Error(writer, fmt.Sprintf("secret value must be valid UTF-8 and no more than %d bytes", projectvalue.MaxValueBytes), http.StatusBadRequest)
		return
	}
	key := types.NamespacedName{Namespace: project.Namespace, Name: project.Spec.Secrets.SecretRef.Name}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		secret := &corev1.Secret{}
		err := h.client.Get(request.Context(), key, secret)
		if apierrors.IsNotFound(err) {
			if action == "delete" {
				return nil
			}
			return h.client.Create(request.Context(), &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
				Type:       corev1.SecretTypeOpaque, Data: map[string][]byte{secretName: []byte(value)},
			})
		}
		if err != nil {
			return err
		}
		if secret.Data == nil {
			secret.Data = map[string][]byte{}
		}
		if action == "delete" {
			delete(secret.Data, secretName)
		} else {
			if _, found := secret.Data[secretName]; !found && len(secret.Data) >= projectvalue.MaxSecretCount {
				return &secretCountLimitError{name: secret.Name}
			}
			secret.Data[secretName] = []byte(value)
		}
		return h.client.Update(request.Context(), secret)
	})
	if err != nil {
		var limit *secretCountLimitError
		if errors.As(err, &limit) {
			http.Error(writer, limit.Error(), http.StatusConflict)
			return
		}
		h.writeResolutionError(writer, request, fmt.Errorf("update Project %q Secret %q: %w", project.Name, key.Name, err))
		return
	}
	h.logger.Info("Updated Project secret", "namespace", project.Namespace, "project", project.Name, "secret", key.Name, "key", secretName, "action", action)
	http.Redirect(writer, request, "/projects/"+url.PathEscape(project.Namespace)+"/"+url.PathEscape(project.Name), http.StatusSeeOther)
}

func projectConfigurationStatus(project *actionsv1alpha1.Project) (string, string, string) {
	configured := meta.FindStatusCondition(project.Status.Conditions, actionsv1alpha1.ProjectConditionConfigured)
	if configured == nil || configured.ObservedGeneration != project.Generation {
		return "Pending", "queued", "Configuration has not been observed."
	}
	if configured.Status == metav1.ConditionTrue {
		return "Configured", "succeeded", configured.Message
	}
	return "Unconfigured", "failed", configured.Message
}

func sortedSecretDataNames(data map[string][]byte) []string {
	names := make([]string, 0, len(data))
	for name := range data {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (h *Handler) runDetails(writer http.ResponseWriter, request *http.Request, run *actionsv1alpha1.WorkflowRun) {
	data, err := h.loadRunPageData(request.Context(), run)
	if err != nil {
		h.writeResolutionError(writer, request, err)
		return
	}
	if planned := meta.FindStatusCondition(run.Status.Conditions, actionsv1alpha1.WorkflowRunConditionPlanned); planned != nil && planned.Status == metav1.ConditionFalse &&
		(planned.Reason == "WorkflowInvalid" || planned.Reason == "TriggerInvalid") {
		data.ValidationError = planned.Message
	}
	data.WorkflowFile, data.HasWorkflowFile, err = h.loadWorkflowFile(request.Context(), run)
	if err != nil {
		h.writeResolutionError(writer, request, err)
		return
	}
	authenticated := h.authenticated(request)
	if workflowrun.AwaitingApproval(run) && !workflowrun.Terminal(run) && !run.Spec.CancelRequested {
		data.ApproveURL = runPath(run) + "/approve"
		if authenticated {
			data.CanApprove = true
			data.CSRFToken = h.csrfToken
		} else {
			data.LoginURL = "/login?next=" + url.QueryEscape(runPath(run))
		}
	}
	if !workflowrun.Terminal(run) && !run.Spec.CancelRequested {
		data.CancelURL = runPath(run) + "/cancel"
		if authenticated {
			data.CanCancel = true
			data.CSRFToken = h.csrfToken
		} else {
			data.LoginURL = "/login?next=" + url.QueryEscape(runPath(run))
		}
	}
	data.Rerun, _ = h.loadRerunPageData(writer, request, run, runPath(run))
	h.writeHTML(writer, h.runPage, data)
}

func (h *Handler) loadRerunPageData(writer http.ResponseWriter, request *http.Request, run *actionsv1alpha1.WorkflowRun, returnPath string) (rerunPageData, *actionsv1alpha1.WorkflowRun) {
	_, latest, err := h.workflowRunLineage(request.Context(), run)
	if err != nil {
		h.logger.Warn("Unable to load WorkflowRun lineage", "namespace", run.Namespace, "workflow_run", run.Name, "error", err)
		return rerunPageData{}, nil
	}
	if !workflowrun.Terminal(latest) || latest.Spec.Rerun != nil && latest.Spec.Rerun.Attempt >= maxRerunAttempt {
		return rerunPageData{}, nil
	}
	data := rerunPageData{URL: runPath(run) + "/rerun", HasFailed: workflowrun.Failed(latest)}
	if h.authenticated(request) || h.allowAnonymousWorkflowRuns {
		data.CanRerun = true
		data.CSRFToken = h.workflowActionCSRF(writer, request)
	} else {
		data.LoginURL = "/login?next=" + url.QueryEscape(returnPath)
	}
	return data, latest
}

func (h *Handler) approveWorkflow(writer http.ResponseWriter, request *http.Request, namespace, name string) {
	request.Body = http.MaxBytesReader(writer, request.Body, adminRequestSize)
	if err := request.ParseForm(); err != nil {
		http.Error(writer, "invalid approval request", http.StatusBadRequest)
		return
	}
	if !h.validCSRF(request.PostForm.Get("csrf")) {
		http.Error(writer, "invalid CSRF token", http.StatusForbidden)
		return
	}
	alreadyApproved := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		alreadyApproved = false
		run, err := h.resolveRun(request.Context(), namespace, name)
		if err != nil {
			return err
		}
		if !workflowrun.RequiresApproval(run) {
			return &workflowApprovalConflictError{message: fmt.Sprintf("WorkflowRun %q does not require approval", name)}
		}
		if workflowrun.Terminal(run) || run.Spec.CancelRequested {
			return &workflowApprovalConflictError{message: fmt.Sprintf("WorkflowRun %q can no longer be approved", name)}
		}
		if !workflowrun.AwaitingApproval(run) {
			alreadyApproved = true
			return nil
		}
		workflowrun.Approve(run)
		return h.client.Update(request.Context(), run)
	})
	if err != nil {
		var conflict *workflowApprovalConflictError
		if errors.As(err, &conflict) {
			http.Error(writer, conflict.Error(), http.StatusConflict)
			return
		}
		h.writeResolutionError(writer, request, fmt.Errorf("approve WorkflowRun %q: %w", name, err))
		return
	}
	if !alreadyApproved {
		h.logger.Info("approved pull request workflow run", "namespace", namespace, "workflow_run", name)
	}
	http.Redirect(writer, request, "/runs/"+url.PathEscape(namespace)+"/"+url.PathEscape(name), http.StatusSeeOther)
}

type workflowApprovalConflictError struct {
	message string
}

func (e *workflowApprovalConflictError) Error() string {
	return e.message
}

func (h *Handler) cancelWorkflow(writer http.ResponseWriter, request *http.Request, namespace, name string) {
	request.Body = http.MaxBytesReader(writer, request.Body, adminRequestSize)
	if err := request.ParseForm(); err != nil {
		http.Error(writer, "invalid cancellation request", http.StatusBadRequest)
		return
	}
	if !h.validCSRF(request.PostForm.Get("csrf")) {
		http.Error(writer, "invalid CSRF token", http.StatusForbidden)
		return
	}
	alreadyRequested := false
	completed := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		alreadyRequested = false
		completed = false
		run, err := h.resolveRun(request.Context(), namespace, name)
		if err != nil {
			return err
		}
		if run.Spec.CancelRequested {
			alreadyRequested = true
			return nil
		}
		if workflowrun.Terminal(run) {
			completed = true
			return nil
		}
		run.Spec.CancelRequested = true
		return h.client.Update(request.Context(), run)
	})
	if err != nil {
		h.writeResolutionError(writer, request, fmt.Errorf("request cancellation for WorkflowRun %q: %w", name, err))
		return
	}
	if completed {
		http.Error(writer, fmt.Sprintf("WorkflowRun %q is already complete", name), http.StatusConflict)
		return
	}
	if !alreadyRequested {
		h.logger.Info("Requested WorkflowRun cancellation", "namespace", namespace, "workflow_run", name)
	}
	http.Redirect(writer, request, "/runs/"+url.PathEscape(namespace)+"/"+url.PathEscape(name), http.StatusSeeOther)
}

func (h *Handler) rerunWorkflow(writer http.ResponseWriter, request *http.Request, namespace, name string) {
	request.Body = http.MaxBytesReader(writer, request.Body, adminRequestSize)
	if err := request.ParseForm(); err != nil {
		http.Error(writer, "invalid rerun request", http.StatusBadRequest)
		return
	}
	if !h.validWorkflowActionCSRF(request) {
		http.Error(writer, "invalid CSRF token", http.StatusForbidden)
		return
	}
	selection := request.PostForm.Get("jobs")
	if selection != "all" && selection != "failed" && selection != "selected" {
		http.Error(writer, "invalid rerun job selection", http.StatusBadRequest)
		return
	}
	if selection == "selected" && request.PostForm.Get("job") == "" {
		http.Error(writer, "a WorkflowJob name is required", http.StatusBadRequest)
		return
	}
	run, err := h.resolveRun(request.Context(), namespace, name)
	if err != nil {
		h.writeResolutionError(writer, request, err)
		return
	}
	root, latest, err := h.workflowRunLineage(request.Context(), run)
	if err != nil {
		h.writeResolutionError(writer, request, err)
		return
	}
	if !workflowrun.Terminal(latest) {
		http.Error(writer, "the latest workflow attempt is not complete", http.StatusConflict)
		return
	}
	attempt := int32(2)
	if latest.Spec.Rerun != nil {
		if latest.Spec.Rerun.Attempt == maxRerunAttempt {
			http.Error(writer, "workflow rerun attempt limit reached", http.StatusConflict)
			return
		}
		attempt = latest.Spec.Rerun.Attempt + 1
	}
	var jobIDs []string
	if selection == "failed" {
		if !workflowrun.Failed(latest) {
			http.Error(writer, "the latest workflow attempt did not fail because of a job", http.StatusConflict)
			return
		}
		jobs := &actionsv1alpha1.WorkflowJobList{}
		if err := h.client.List(request.Context(), jobs, client.InNamespace(latest.Namespace), client.MatchingLabels{actionsv1alpha1.LabelWorkflowRunUID: string(latest.UID)}); err != nil {
			h.writeResolutionError(writer, request, fmt.Errorf("load WorkflowJobs for WorkflowRun %q: %w", latest.Name, err))
			return
		}
		jobIDs, err = workflowrun.FailedJobIDs(latest, jobs.Items)
		if err != nil {
			http.Error(writer, err.Error(), http.StatusConflict)
			return
		}
	} else if selection == "selected" {
		job, err := h.workflowJob(request.Context(), run, request.PostForm.Get("job"))
		if err != nil {
			h.writeResolutionError(writer, request, err)
			return
		}
		jobIDs, err = h.selectedJobRerunIDs(request.Context(), latest, job)
		if err != nil {
			var conflict *workflowRerunConflictError
			if errors.As(err, &conflict) {
				http.Error(writer, conflict.Error(), http.StatusConflict)
				return
			}
			h.writeResolutionError(writer, request, err)
			return
		}
	}
	desired := workflowrun.NewRerun(root, latest, attempt, jobIDs)
	if desired.Annotations[eventsnapshot.Annotation] != "" {
		if err := h.protectRerunEventSnapshot(request.Context(), root, desired.Name); err != nil {
			h.writeResolutionError(writer, request, fmt.Errorf("protect event snapshot for WorkflowRun %q rerun: %w", root.Name, err))
			return
		}
	}
	if err := h.client.Create(request.Context(), desired); err != nil {
		if apierrors.IsAlreadyExists(err) {
			http.Error(writer, "another workflow rerun was requested", http.StatusConflict)
			return
		}
		recovered := false
		persisted := &actionsv1alpha1.WorkflowRun{}
		getErr := h.client.Get(request.Context(), client.ObjectKeyFromObject(desired), persisted)
		switch {
		case getErr == nil && matchingConsoleRerun(persisted, desired):
			desired = persisted
			recovered = true
		case apierrors.IsNotFound(getErr):
			if desired.Annotations[eventsnapshot.Annotation] != "" {
				err = errors.Join(err, h.releaseRerunEventSnapshotProtection(request.Context(), root, desired.Name))
			}
		case getErr != nil:
			err = errors.Join(err, fmt.Errorf("check rerun WorkflowRun %q after create error: %w", desired.Name, getErr))
		default:
			err = errors.Join(err, fmt.Errorf("WorkflowRun %q does not match the requested rerun", persisted.Name))
		}
		if !recovered {
			h.writeResolutionError(writer, request, fmt.Errorf("create rerun WorkflowRun %q for WorkflowRun %q: %w", desired.Name, latest.Name, err))
			return
		}
	}
	h.logger.Info("Created WorkflowRun rerun", "namespace", desired.Namespace, "workflow_run", desired.Name, "previous_run", latest.Name, "attempt", attempt, "jobs", selection, "selected_jobs", len(jobIDs))
	http.Redirect(writer, request, runPath(desired), http.StatusSeeOther)
}

func (h *Handler) selectedJobRerunIDs(ctx context.Context, run *actionsv1alpha1.WorkflowRun, selected *actionsv1alpha1.WorkflowJob) ([]string, error) {
	effective, err := h.effectiveWorkflowJobs(ctx, run, true)
	if err != nil {
		return nil, err
	}
	jobs := make([]actionsv1alpha1.WorkflowJob, 0, len(effective))
	found := false
	for _, item := range effective {
		jobs = append(jobs, item.job)
		if item.job.Name == selected.Name && item.job.UID == selected.UID && metav1.IsControlledBy(&item.job, item.run) {
			found = true
		}
	}
	if !found {
		return nil, &workflowRerunConflictError{message: fmt.Sprintf("WorkflowJob %q is not retained in the latest WorkflowRun %q", selected.Name, run.Name)}
	}
	return workflowrun.JobAndDependentIDs(jobs, selected.Spec.JobID), nil
}

type workflowRerunConflictError struct {
	message string
}

func (e *workflowRerunConflictError) Error() string {
	return e.message
}

func matchingConsoleRerun(existing, desired *actionsv1alpha1.WorkflowRun) bool {
	return apiequality.Semantic.DeepEqual(existing.Spec, desired.Spec) &&
		existing.Labels[actionsv1alpha1.LabelWorkflowRunRootUID] == desired.Labels[actionsv1alpha1.LabelWorkflowRunRootUID] &&
		existing.Annotations[eventsnapshot.Annotation] == desired.Annotations[eventsnapshot.Annotation]
}

func (h *Handler) protectRerunEventSnapshot(ctx context.Context, root *actionsv1alpha1.WorkflowRun, rerunName string) error {
	if !root.DeletionTimestamp.IsZero() {
		return fmt.Errorf("WorkflowRun %q is being deleted", root.Name)
	}
	secret := &corev1.Secret{}
	name := root.Annotations[eventsnapshot.Annotation]
	if err := h.client.Get(ctx, client.ObjectKey{Namespace: root.Namespace, Name: name}, secret); err != nil {
		return err
	}
	data, found := secret.Data[eventsnapshot.DataKey]
	if !secret.DeletionTimestamp.IsZero() || !workflowRunOwnsEventSnapshot(secret, root.Name, root.UID) || secret.Immutable == nil || !*secret.Immutable || !found {
		return fmt.Errorf("GitHub event snapshot Secret %q is invalid for WorkflowRun %q", name, root.Name)
	}
	if _, err := eventsnapshot.Decode(data); err != nil {
		return fmt.Errorf("GitHub event snapshot Secret %q is invalid for WorkflowRun %q: %w", name, root.Name, err)
	}
	if target := root.Annotations[eventsnapshot.RerunTargetAnnotation]; target != "" && target != rerunName {
		return fmt.Errorf("WorkflowRun %q is already creating rerun %q", root.Name, target)
	}
	if controllerutil.ContainsFinalizer(root, eventsnapshot.RerunProtectionFinalizer) && root.Annotations[eventsnapshot.RerunTargetAnnotation] == rerunName {
		return nil
	}
	if root.Annotations == nil {
		root.Annotations = map[string]string{}
	}
	root.Annotations[eventsnapshot.RerunTargetAnnotation] = rerunName
	root.Annotations[eventsnapshot.RerunDeadlineAnnotation] = time.Now().UTC().Add(time.Minute).Format(time.RFC3339Nano)
	controllerutil.AddFinalizer(root, eventsnapshot.RerunProtectionFinalizer)
	return h.client.Update(ctx, root)
}

func (h *Handler) releaseRerunEventSnapshotProtection(ctx context.Context, root *actionsv1alpha1.WorkflowRun, rerunName string) error {
	if root.Annotations[eventsnapshot.RerunTargetAnnotation] != rerunName {
		return nil
	}
	delete(root.Annotations, eventsnapshot.RerunTargetAnnotation)
	delete(root.Annotations, eventsnapshot.RerunDeadlineAnnotation)
	controllerutil.RemoveFinalizer(root, eventsnapshot.RerunProtectionFinalizer)
	return h.client.Update(ctx, root)
}

func workflowRunOwnsEventSnapshot(secret *corev1.Secret, name string, uid types.UID) bool {
	for _, owner := range secret.OwnerReferences {
		if owner.APIVersion == actionsv1alpha1.GroupVersion.String() && owner.Kind == "WorkflowRun" && owner.Name == name && owner.UID == uid {
			return true
		}
	}
	return false
}

func (h *Handler) workflowRunLineage(ctx context.Context, run *actionsv1alpha1.WorkflowRun) (*actionsv1alpha1.WorkflowRun, *actionsv1alpha1.WorkflowRun, error) {
	root := run
	if run.Spec.Rerun != nil {
		root = &actionsv1alpha1.WorkflowRun{}
		key := types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.Rerun.OriginalRunRef.Name}
		if err := h.client.Get(ctx, key, root); err != nil {
			return nil, nil, fmt.Errorf("load original WorkflowRun %q for WorkflowRun %q: %w", key.Name, run.Name, err)
		}
		if root.UID != run.Spec.Rerun.OriginalRunRef.UID || root.Spec.Rerun != nil {
			return nil, nil, fmt.Errorf("WorkflowRun %q does not have a valid original WorkflowRun", run.Name)
		}
	}
	runs := &actionsv1alpha1.WorkflowRunList{}
	if err := h.client.List(ctx, runs, client.InNamespace(root.Namespace), client.MatchingLabels{actionsv1alpha1.LabelWorkflowRunRootUID: string(root.UID)}); err != nil {
		return nil, nil, fmt.Errorf("load rerun attempts for WorkflowRun %q: %w", root.Name, err)
	}
	if run.Spec.Rerun != nil {
		found := false
		for index := range runs.Items {
			found = runs.Items[index].UID == run.UID
			if found {
				break
			}
		}
		if !found {
			runs.Items = append(runs.Items, *run.DeepCopy())
		}
	}
	latest, err := workflowrun.LatestAttempt(root, runs.Items)
	if err != nil {
		return nil, nil, fmt.Errorf("resolve rerun attempts for WorkflowRun %q: %w", root.Name, err)
	}
	return root, latest, nil
}

func (h *Handler) loadRunPageData(ctx context.Context, run *actionsv1alpha1.WorkflowRun) (runPageData, error) {
	jobs, err := h.effectiveWorkflowJobs(ctx, run, false)
	if err != nil {
		return runPageData{}, err
	}
	data := runPageData{
		RunURL:        runPath(run),
		runNavigation: workflowRunNavigation(run),
		Revision:      run.Spec.Source.GitHub.Revision.SHA,
		ShortRevision: shortRevision(run.Spec.Source.GitHub.Revision.SHA),
		RefName:       shortRef(run.Spec.Source.GitHub.Revision.Ref),
		Status:        workflowstatus.Run(run),
		Durations:     workflowRunDurations(run, jobs, time.Now()),
		DurationsURL:  runPath(run) + "/durations",
	}
	if ref := run.Spec.Source.GitHub.Revision.Ref; strings.HasPrefix(ref, "refs/heads/") || strings.HasPrefix(ref, "refs/tags/") {
		data.DispatchURL = "/dispatch?source=" + url.QueryEscape(namespacedValue(run.Namespace, run.Name))
	}
	data.StatusClass = statusClass(data.Status)
	if run.Status.StartTime != nil {
		data.Started = run.Status.StartTime.UTC().Format(time.RFC3339)
	}
	data.Duration = data.Durations.Values[runPath(run)]
	for index := range jobs {
		job := &jobs[index].job
		item := jobPageData{Name: job.Name, ID: job.Spec.JobID, DisplayName: job.Spec.DisplayName, Status: workflowstatus.Job(job), URL: runPath(run) + "/jobs/" + url.PathEscape(job.Name)}
		if item.DisplayName == "" {
			item.DisplayName = item.ID
		}
		item.StatusClass = statusClass(item.Status)
		if job.Status.RunnerRef != nil {
			item.Runner = job.Status.RunnerRef.Name
		}
		item.Duration = data.Durations.Values[job.Name]
		data.Jobs = append(data.Jobs, item)
	}
	return data, nil
}

func (h *Handler) effectiveWorkflowJobs(ctx context.Context, run *actionsv1alpha1.WorkflowRun, requireComplete bool) ([]effectiveWorkflowJob, error) {
	effectiveByID := make(map[string]effectiveWorkflowJob)
	history := &workflowrun.JobHistory{}
	visited := map[types.UID]struct{}{run.UID: {}}
	current := run
	var rootRef actionsv1alpha1.WorkflowRunReference
	if run.Spec.Rerun != nil {
		rootRef = run.Spec.Rerun.OriginalRunRef
	}

	for {
		jobs := &actionsv1alpha1.WorkflowJobList{}
		if err := h.client.List(ctx, jobs, client.InNamespace(current.Namespace), client.MatchingLabels{actionsv1alpha1.LabelWorkflowRunUID: string(current.UID)}); err != nil {
			return nil, fmt.Errorf("load WorkflowJobs for WorkflowRun %q: %w", current.Name, err)
		}
		if requireComplete && (current.Status.Jobs == nil || int32(len(jobs.Items)) != current.Status.Jobs.Total) {
			return nil, &workflowRerunConflictError{message: fmt.Sprintf("WorkflowRun %q does not have its complete WorkflowJob history", current.Name)}
		}
		for _, job := range history.Add(current, jobs.Items) {
			effectiveByID[job.Spec.JobID] = effectiveWorkflowJob{run: current, job: job}
		}

		if current.Spec.Rerun == nil || len(current.Spec.Rerun.JobIDs) == 0 {
			break
		}

		ref := current.Spec.Rerun.PreviousRunRef
		previous := &actionsv1alpha1.WorkflowRun{}
		if err := h.client.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: ref.Name}, previous); err != nil {
			if apierrors.IsNotFound(err) {
				break
			}
			return nil, fmt.Errorf("load previous WorkflowRun %q for WorkflowRun %q: %w", ref.Name, run.Name, err)
		}
		if previous.UID != ref.UID {
			break
		}
		if _, found := visited[previous.UID]; found {
			break
		}
		visited[previous.UID] = struct{}{}
		if previous.Spec.ProjectRef != run.Spec.ProjectRef || previous.Spec.WorkflowPath != run.Spec.WorkflowPath || !apiequality.Semantic.DeepEqual(previous.Spec.Source, run.Spec.Source) {
			break
		}
		if previous.Spec.Rerun == nil {
			if previous.Name != rootRef.Name || previous.UID != rootRef.UID {
				break
			}
		} else if previous.Spec.Rerun.OriginalRunRef != rootRef {
			break
		}
		current = previous
	}
	if requireComplete && current.Spec.Rerun != nil && len(current.Spec.Rerun.JobIDs) > 0 {
		return nil, &workflowRerunConflictError{message: fmt.Sprintf("WorkflowRun %q does not have its complete WorkflowRun history", run.Name)}
	}

	jobs := make([]effectiveWorkflowJob, 0, len(effectiveByID))
	for _, job := range effectiveByID {
		jobs = append(jobs, job)
	}
	sort.Slice(jobs, func(left, right int) bool { return jobs[left].job.Spec.JobID < jobs[right].job.Spec.JobID })
	return jobs, nil
}

func (h *Handler) loadWorkflowFile(ctx context.Context, run *actionsv1alpha1.WorkflowRun) (string, bool, error) {
	name := run.Annotations[actionsv1alpha1.AnnotationWorkflowFile]
	if name == "" {
		return "", false, nil
	}
	configMap := &corev1.ConfigMap{}
	if err := h.client.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: name}, configMap); err != nil {
		if apierrors.IsNotFound(err) {
			h.logger.Warn("Workflow file snapshot is unavailable", "namespace", run.Namespace, "workflow_run", run.Name, "config_map", name)
			return "", false, nil
		}
		return "", false, fmt.Errorf("load workflow file ConfigMap %q for WorkflowRun %q: %w", name, run.Name, err)
	}
	if err := workflowsnapshot.Validate(configMap, run); err != nil {
		return "", false, err
	}
	return configMap.Data[workflowsnapshot.DataKey], true, nil
}

func (h *Handler) jobLogs(writer http.ResponseWriter, request *http.Request, run *actionsv1alpha1.WorkflowRun, jobName string) {
	job, err := h.workflowJob(request.Context(), run, jobName)
	if err != nil {
		h.writeResolutionError(writer, request, err)
		return
	}
	runData, err := h.loadRunPageData(request.Context(), run)
	if err != nil {
		h.writeResolutionError(writer, request, err)
		return
	}
	path := runPath(run)
	jobStatus := workflowstatus.Job(job)
	displayName := job.Spec.DisplayName
	if displayName == "" {
		displayName = job.Spec.JobID
	}
	for index := range runData.Jobs {
		runData.Jobs[index].Selected = runData.Jobs[index].ID == job.Spec.JobID
	}
	runnerName := "Waiting for a runner"
	if job.Status.RunnerRef != nil {
		runnerName = job.Status.RunnerRef.Name
	}
	data := logPageData{
		runNavigation: runData.runNavigation, JobID: job.Spec.JobID,
		ShortRevision: runData.ShortRevision, Status: jobStatus,
		JobName: displayName, JobResourceName: job.Name, Runner: runnerName, Duration: runData.Durations.Values[job.Name], Durations: runData.Durations,
		RunURL: path, StreamURL: path + "/jobs/" + url.PathEscape(job.Name) + "/stream", Jobs: runData.Jobs,
		DurationsURL: runData.DurationsURL,
	}
	var latest *actionsv1alpha1.WorkflowRun
	data.Rerun, latest = h.loadRerunPageData(writer, request, run, path+"/jobs/"+url.PathEscape(job.Name))
	if latest != nil {
		jobs, err := h.effectiveWorkflowJobs(request.Context(), latest, false)
		if err != nil {
			h.logger.Warn("Unable to load WorkflowJobs for rerun actions", "namespace", latest.Namespace, "workflow_run", latest.Name, "error", err)
		} else {
			retained := make(map[string]bool, len(jobs))
			for _, item := range jobs {
				retained[item.job.Name] = metav1.IsControlledBy(&item.job, item.run)
			}
			for index := range data.Jobs {
				item := &data.Jobs[index]
				if retained[item.Name] {
					item.Rerun = &jobRerunPageData{Run: data.Rerun, Name: item.Name, DisplayName: item.DisplayName}
					if item.Selected {
						data.JobRerun = item.Rerun
					}
				}
			}
		}
	}
	h.writeHTML(writer, h.logPage, data)
}

func (h *Handler) downloadJobLogs(writer http.ResponseWriter, request *http.Request, run *actionsv1alpha1.WorkflowRun, jobName string) {
	job, err := h.workflowJob(request.Context(), run, jobName)
	if err != nil {
		h.writeResolutionError(writer, request, err)
		return
	}
	follow := request.URL.Query().Get("follow") == "true"
	writer.Header().Set("Content-Type", joblog.DownloadContentType)
	writer.Header().Set("X-Accel-Buffering", "no")
	encoder := json.NewEncoder(writer)
	send := func(record joblog.DownloadRecord) error {
		if err := encoder.Encode(record); err != nil {
			return err
		}
		if flusher, ok := writer.(http.Flusher); ok {
			flusher.Flush()
		}
		return nil
	}
	heartbeat := func() { _ = send(joblog.DownloadRecord{}) }
	if follow {
		heartbeat()
	}
	stream, err := h.openJobLogs(request.Context(), job, follow, heartbeat)
	if err != nil {
		if request.Context().Err() != nil {
			return
		}
		message := h.logStreamError(job, err)
		if follow {
			_ = send(joblog.DownloadRecord{Error: message})
		} else {
			status := http.StatusBadGateway
			if errors.Is(err, errLogsNotReady) {
				status = http.StatusConflict
			}
			writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
			http.Error(writer, message, status)
		}
		return
	}
	defer stream.Close()
	ctx, cancel := context.WithCancel(request.Context())
	defer cancel()
	reads := readDownload(ctx, joblog.WithoutTimestamps(stream))
	ticker := time.NewTicker(streamHeartbeat)
	defer ticker.Stop()
	for {
		select {
		case read := <-reads:
			if len(read.data) > 0 {
				if err := send(joblog.DownloadRecord{Data: read.data}); err != nil {
					return
				}
			}
			if read.err != nil {
				if read.err == io.EOF {
					_ = send(joblog.DownloadRecord{End: true})
				} else if ctx.Err() == nil {
					_ = send(joblog.DownloadRecord{Error: h.logStreamError(job, read.err)})
				}
				return
			}
		case <-ticker.C:
			if err := send(joblog.DownloadRecord{}); err != nil {
				return
			}
		case <-ctx.Done():
			return
		}
	}
}

type downloadRead struct {
	data []byte
	err  error
}

func readDownload(ctx context.Context, source io.Reader) <-chan downloadRead {
	reads := make(chan downloadRead)
	go func() {
		for {
			data := make([]byte, 32<<10)
			n, err := source.Read(data)
			select {
			case reads <- downloadRead{data: data[:n], err: err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return reads
}

func (h *Handler) logStreamError(job *actionsv1alpha1.WorkflowJob, err error) string {
	h.logger.Warn("Runner log stream failed", "namespace", job.Namespace, "workflow_job", job.Name, "error", err)
	switch {
	case errors.Is(err, errArchiveIncomplete):
		return "Runner log archive is incomplete or expired."
	case errors.Is(err, errLogsNotReady):
		return fmt.Sprintf("Runner logs for WorkflowJob %q are not available yet; use --follow", job.Name)
	case errors.Is(err, errLogsUnavailable):
		return "Runner logs are no longer available."
	default:
		return "Runner logs are unavailable. Try again later."
	}
}

func (h *Handler) streamJobLogs(writer http.ResponseWriter, request *http.Request, run *actionsv1alpha1.WorkflowRun, jobName string) {
	job, err := h.workflowJob(request.Context(), run, jobName)
	if err != nil {
		h.writeResolutionError(writer, request, err)
		return
	}
	lastLogID, err := parseLastEventID(request.Header.Get("Last-Event-ID"))
	if err != nil {
		http.Error(writer, "invalid Last-Event-ID", http.StatusBadRequest)
		return
	}
	flusher, ok := writer.(http.Flusher)
	if !ok {
		http.Error(writer, "streaming is unsupported", http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", "text/event-stream")
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("X-Accel-Buffering", "no")
	writeEvent(writer, flusher, "status", "Waiting for runner logs...")
	stream, err := h.openJobLogs(request.Context(), job, true, func() { writeSSEComment(writer, flusher, "keepalive") })
	if err != nil {
		writeEvent(writer, flusher, "error", h.logStreamError(job, err))
		return
	}
	defer stream.Close()
	reads := readLogStream(request.Context(), stream)
	heartbeat := time.NewTicker(streamHeartbeat)
	defer heartbeat.Stop()
	batchTicker := time.NewTicker(logBatchInterval)
	defer batchTicker.Stop()
	// Archived output preserves event IDs across replay. Pod-log IDs are
	// positions in the retained file and can shift when kubelet rotates it.
	var logID uint64
	batch := make([]byte, 0, logBatchByteLimit+1)
	batchEntries := 0
	var batchLastLogID uint64
	flushBatch := func() {
		if batchEntries == 0 {
			return
		}
		batch = append(batch, ']')
		writeLogEvent(writer, flusher, batchLastLogID, batch)
		batch = batch[:0]
		batchEntries = 0
	}
	for {
		select {
		case result, ok := <-reads:
			if !ok {
				flushBatch()
				return
			}
			if result.entry != nil {
				logID++
				if logID > lastLogID {
					encoded, _ := json.Marshal(result.entry)
					entryBytes := len(encoded) + 1
					if batchEntries > 0 && len(batch)+entryBytes > logBatchByteLimit {
						flushBatch()
					}
					if batchEntries == 0 {
						batch = append(batch, '[')
					} else {
						batch = append(batch, ',')
					}
					batch = append(batch, encoded...)
					batchEntries++
					batchLastLogID = logID
					if batchEntries == logBatchEntryLimit || len(batch) >= logBatchByteLimit {
						flushBatch()
					}
				}
			}
			if result.err == nil {
				continue
			}
			flushBatch()
			if result.err == io.EOF {
				writeEvent(writer, flusher, "end", "Log stream ended.")
			} else if request.Context().Err() == nil {
				writeEvent(writer, flusher, "error", h.logStreamError(job, result.err))
			}
			return
		case <-batchTicker.C:
			flushBatch()
		case <-heartbeat.C:
			flushBatch()
			writeSSEComment(writer, flusher, "keepalive")
		case <-request.Context().Done():
			return
		}
	}
}

func parseLastEventID(value string) (uint64, error) {
	if value == "" {
		return 0, nil
	}
	return strconv.ParseUint(value, 10, 64)
}

func readLogStream(ctx context.Context, stream io.Reader) <-chan logRead {
	results := make(chan logRead)
	go func() {
		defer close(results)
		reader := bufio.NewReaderSize(stream, maxLogLineBytes+1)
		parser := &actionLogParser{}
		send := func(result logRead) bool {
			select {
			case results <- result:
				return true
			case <-ctx.Done():
				return false
			}
		}
		for {
			line, err := reader.ReadSlice('\n')
			if errors.Is(err, bufio.ErrBufferFull) {
				line = line[:maxLogLineBytes]
				text := strings.ToValidUTF8(string(line), "�")
				timestamp, content := splitLogTimestamp(strings.TrimSuffix(text, "\r"))
				entry := logEntry{Kind: "output", Text: content, Time: timestamp}
				entry.Text, entry.Parts = parser.ansi.format(entry.Text)
				parser.ansi.reset()
				entry.Text += truncatedLogMarker
				if entry.Parts != nil {
					entry.Parts = append(entry.Parts, logTextPart{Text: truncatedLogMarker})
				}
				if !send(logRead{entry: &entry}) {
					return
				}
				err = discardLogLine(reader)
				if err != nil {
					send(logRead{err: err})
					return
				}
				continue
			}
			text := strings.TrimSuffix(string(line), "\n")
			result := logRead{err: err}
			if text != "" || err == nil {
				if entry, visible := parser.parse(text); visible {
					result.entry = &entry
				}
			}
			if !send(result) {
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return results
}

func discardLogLine(reader *bufio.Reader) error {
	for {
		_, err := reader.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return err
	}
}

func (h *Handler) workflowJob(ctx context.Context, run *actionsv1alpha1.WorkflowRun, name string) (*actionsv1alpha1.WorkflowJob, error) {
	job := &actionsv1alpha1.WorkflowJob{}
	if err := h.client.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: name}, job); err != nil {
		return nil, err
	}
	if job.Labels[actionsv1alpha1.LabelWorkflowRunUID] == string(run.UID) && metav1.IsControlledBy(job, run) {
		return job, nil
	}
	if run.Spec.Rerun != nil && len(run.Spec.Rerun.JobIDs) > 0 {
		jobs, err := h.effectiveWorkflowJobs(ctx, run, false)
		if err != nil {
			return nil, err
		}
		for index := range jobs {
			candidate := &jobs[index]
			if candidate.job.Name == job.Name && candidate.job.UID == job.UID && metav1.IsControlledBy(&candidate.job, candidate.run) {
				return job, nil
			}
		}
	}
	return nil, fmt.Errorf("WorkflowJob %q does not belong to WorkflowRun %q", job.Name, run.Name)
}

func (h *Handler) openJobLogs(ctx context.Context, job *actionsv1alpha1.WorkflowJob, follow bool, heartbeat func()) (io.ReadCloser, error) {
	if job.Annotations[joblog.ArchiveAnnotation] == "true" {
		source, ok := h.logs.(interface {
			StreamArchive(context.Context, string, bool, func(context.Context) (bool, error)) (io.ReadCloser, error)
		})
		if !ok {
			return nil, fmt.Errorf("archived logs for WorkflowJob %q are not configured", job.Name)
		}
		var cancellationDeadline time.Time
		return source.StreamArchive(ctx, string(job.UID), follow, func(ctx context.Context) (bool, error) {
			current := &actionsv1alpha1.WorkflowJob{}
			if err := h.client.Get(ctx, client.ObjectKeyFromObject(job), current); err != nil {
				return false, err
			}
			if !workflowstatus.JobTerminal(current) {
				return false, nil
			}
			if current.Status.Result != actionsv1alpha1.WorkflowJobResultCancelled {
				return true, nil
			}
			// Cancellation publishes the result before the runner finishes cleanup.
			if cancellationDeadline.IsZero() {
				cancelledAt := time.Now()
				if current.Status.CompletionTime != nil {
					cancelledAt = current.Status.CompletionTime.Time
				}
				cancellationDeadline = cancelledAt.Add(cancelledArchiveWait)
			}
			if time.Now().After(cancellationDeadline) {
				return true, nil
			}
			selector := labels.Set{actionsv1alpha1.LabelWorkflowJobUID: string(current.UID)}.String()
			pods, err := h.logs.ListPods(ctx, current.Namespace, selector)
			if err != nil {
				return false, err
			}
			for index := range pods.Items {
				if runnerPodActive(&pods.Items[index]) {
					return false, nil
				}
			}
			return true, nil
		})
	}
	pod, err := h.waitForPod(ctx, job, follow, heartbeat)
	current := &actionsv1alpha1.WorkflowJob{}
	if getErr := h.client.Get(ctx, client.ObjectKeyFromObject(job), current); getErr != nil {
		return nil, getErr
	}
	if current.Annotations[joblog.ArchiveAnnotation] == "true" {
		return h.openJobLogs(ctx, current, follow, heartbeat)
	}
	if err != nil {
		return nil, err
	}
	return h.logs.Stream(ctx, pod.Namespace, pod.Name, follow)
}

func (h *Handler) waitForPod(ctx context.Context, job *actionsv1alpha1.WorkflowJob, follow bool, heartbeat func()) (*corev1.Pod, error) {
	poll := time.NewTicker(time.Second)
	defer poll.Stop()
	heartbeatTicker := time.NewTicker(streamHeartbeat)
	defer heartbeatTicker.Stop()
	selector := labels.Set{actionsv1alpha1.LabelWorkflowJobUID: string(job.UID)}.String()
	for {
		pods, err := h.logs.ListPods(ctx, job.Namespace, selector)
		if err != nil {
			return nil, err
		}
		if len(pods.Items) > 0 {
			sort.Slice(pods.Items, func(left, right int) bool {
				return pods.Items[left].CreationTimestamp.Before(&pods.Items[right].CreationTimestamp)
			})
			return &pods.Items[0], nil
		}
		current := &actionsv1alpha1.WorkflowJob{}
		if err := h.client.Get(ctx, client.ObjectKeyFromObject(job), current); err != nil {
			return nil, err
		}
		if workflowstatus.JobTerminal(current) {
			return nil, errLogsUnavailable
		}
		if !follow {
			return nil, fmt.Errorf("%w for WorkflowJob %q", errLogsNotReady, job.Name)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-poll.C:
		case <-heartbeatTicker.C:
			heartbeat()
		}
	}
}

func statusClass(status string) string {
	if status == "Cancelling" {
		return "running"
	}
	if status == "Awaiting approval" {
		return "queued"
	}
	if status == "Timed out" {
		return "failed"
	}
	return strings.ToLower(status)
}

func shortRevision(revision string) string {
	if len(revision) <= 7 {
		return revision
	}
	return revision[:7]
}

func shortRef(ref string) string {
	for _, prefix := range []string{"refs/heads/", "refs/tags/"} {
		if value, found := strings.CutPrefix(ref, prefix); found {
			return value
		}
	}
	return ref
}

func (h *Handler) writeHTML(writer http.ResponseWriter, page *template.Template, data any) {
	writer.Header().Set("Content-Type", "text/html; charset=utf-8")
	writer.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; form-action 'self'")
	if err := page.Execute(writer, data); err != nil {
		h.logger.Error("failed to render Console page", "error", err)
	}
}

func (h *Handler) writeResolutionError(writer http.ResponseWriter, request *http.Request, err error) {
	h.logger.Warn("Console request failed", "path", request.URL.Path, "error", err)
	if client.IgnoreNotFound(err) == nil {
		http.NotFound(writer, request)
		return
	}
	http.Error(writer, "Console request failed", http.StatusServiceUnavailable)
}

func runPath(run *actionsv1alpha1.WorkflowRun) string {
	return "/runs/" + url.PathEscape(run.Namespace) + "/" + url.PathEscape(run.Name)
}

func splitPath(value string) []string {
	trimmed := strings.Trim(value, "/")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "/")
}

func safeNext(value string) string {
	parsed, err := url.Parse(value)
	if err != nil || parsed.IsAbs() || parsed.Host != "" {
		return ""
	}
	dispatchPath := parsed.Path == "/dispatch"
	projectPath := parsed.Path == "/projects" || strings.HasPrefix(parsed.Path, "/projects/")
	runPath := strings.HasPrefix(parsed.Path, "/runs/")
	if !dispatchPath && !projectPath && !runPath {
		return ""
	}
	return value
}

func sessionValue(token string) string {
	mac := hmac.New(sha256.New, []byte(token))
	_, _ = mac.Write([]byte("open-actions/console/session"))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func csrfValue(token string) string {
	mac := hmac.New(sha256.New, []byte(token))
	_, _ = mac.Write([]byte("open-actions/console/csrf"))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func writeEvent(writer io.Writer, flusher http.Flusher, event string, value any) {
	encoded, _ := json.Marshal(value)
	_, _ = fmt.Fprintf(writer, "event: %s\ndata: %s\n\n", event, encoded)
	flusher.Flush()
}

func writeLogEvent(writer io.Writer, flusher http.Flusher, id uint64, encoded []byte) {
	_, _ = fmt.Fprintf(writer, "id: %d\nevent: log\ndata: ", id)
	_, _ = writer.Write(encoded)
	_, _ = io.WriteString(writer, "\n\n")
	flusher.Flush()
}

func writeSSEComment(writer io.Writer, flusher http.Flusher, value string) {
	_, _ = fmt.Fprintf(writer, ": %s\n\n", value)
	flusher.Flush()
}
