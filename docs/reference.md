# Open Actions API reference

This document describes the externally visible Open Actions interfaces:
Kubernetes resources, command-line configuration, supported workflow syntax,
and the webhook endpoint. See the [project README](../README.md) for an overview
and installation instructions.

## Command-line configuration

The `open-actions` CLI uses the active kubeconfig context for Kubernetes-backed
commands. For `open-actions run`, `--kubeconfig` selects another kubeconfig
file, `--context` selects a context, and `--namespace` overrides the context's
namespace.

`open-actions install` defaults to creating the `open-actions-system` namespace
if needed. `open-actions install --namespace NAME` selects an existing namespace,
sets `namespaceScoped=true`, and skips namespace creation. Provide the same
flag on upgrades. The platform must supply the [CRDs](../README.md#install-in-one-existing-namespace)
in advance for this mode.

`open-actions run list` lists WorkflowRuns in one namespace. Pass
`--all-namespaces` to list them cluster-wide. `open-actions run view RUN` shows
the selected run and its WorkflowJobs. `open-actions run logs RUN` prints the
runner logs for the job selected by `--job`; the selector accepts either a
workflow-local job ID or a WorkflowJob resource name, with an exact resource
name taking precedence. The selector is optional for single-job runs. Pass
`--follow` to continue streaming output while the job runs. For archived jobs,
the CLI reads logs through the run's Console URL. Use `--console-url` to select
another reachable Console origin, including a local port-forward. The Console
must be available to read archived logs. If no Console URL is configured, the
CLI reads retained Pod logs and warns that rotation may have truncated their
history. Jobs without log archiving also use the Kubernetes Pod logs API.
CLI output omits timestamps for both archived and Pod logs.

```console
open-actions run list --namespace team-ci
open-actions run view ci-abc123 --namespace team-ci
open-actions run logs ci-abc123 --job build --follow --namespace team-ci
```

The CLI discovers resources with the permissions of the selected kubeconfig
user. Log downloads through the Console follow its public read-access policy;
they do not forward Kubernetes credentials or use the Console administrator
token.

### Controller and Console

The controller and Console watch all namespaces by default. With
`namespaceScoped=true`, Helm passes `--watch-namespace=<release namespace>`
to both components and grants them Roles and RoleBindings in that namespace.
This limits Project installation ownership checks, workflow discovery, and
Console access to the selected namespace. Leader election uses a Lease there.
Use separate GitHub App installations for independent control planes.

`controller.eventsEnabled` defaults to `true`. Set it to `false` to pass
`--events-enabled=false` to the controller and omit the `create` and `patch`
permissions for Events in the core and `events.k8s.io` API groups from the
Role or ClusterRole. This disables Kubernetes warning and leader election
Events. Lease-based leader election, status conditions, logs, GitHub webhooks,
and workflow triggers are unaffected.

`controller.githubWebhookEnabled` defaults to `true`. Set it to `false` to
omit the GitHub webhook Service and pass `--webhook-bind-address=0`. This
disables the listener and delivery processing, including queued deliveries.
Project configuration then skips the webhook secret lookup. The full Project
schema still requires a `webhookSecretRef` selector. Schedules, Console dispatch,
and reruns remain available.

`--github-api-url` defaults to `https://api.github.com/` and may include a
GitHub Enterprise API path such as `/api/v3`. `--github-server-url` defaults to
`https://github.com` and supplies `github.server_url`. `--action-clone-base-url`
defaults to the GitHub server URL and is used only to fetch external action
repositories. Set it explicitly when actions are hosted on another server. The
controller's optional `--console-url` sets the direct target link on GitHub
commit statuses for push, pull request, and merge-group runs and supplies
workflow run and stale-query URLs to job contexts. By default, Open Actions
publishes one commit-status context per expanded WorkflowJob, linking to the
corresponding job in the Console. This is narrower than GitHub Actions' check
suite and per-job check-run model, and does not populate a pull request's Checks
tab. This compatibility gap is tracked in
[issue #162](https://github.com/kelos-dev/open-actions/issues/162).
In the default mode, validation failures publish a separate status linking to
the run in the Console only when they occur before any jobs are created. See
[GitHub commit status reporting](#github-commit-status-reporting) for other modes.

GitHub statuses are reported asynchronously. Slow status requests and
reporting retries do not delay dependency readiness or workflow cancellation.
WorkflowRun deletion still waits for the final GitHub report to succeed or for
reporting to be judged permanently unavailable. GitHub statuses can lag behind
the workflow's Kubernetes status. Workflow discovery and runner credential
creation still require GitHub API access and remain subject to its rate limits.

The status reporter records attempted reports in Kubernetes before sending them
to GitHub. After initial recovery, normal status transitions do not read
GitHub status history. Retries check reports that may have reached GitHub before
their result was recorded, including after a controller restart. Validation
recovery remembers when no recoverable validation status exists for the
reporting owner.

Recovery reads GitHub's
[commit-status history](https://docs.github.com/en/rest/commits/statuses#list-commit-statuses-for-a-reference)
in pages of 100 and stops once the latest entry for every needed context is
found. Missing contexts require reading the remaining history. GitHub App bot
identities are cached for five minutes per App and private key, and concurrent
lookups share a request. Failed identity lookups are not cached.

The controller reuses successful merge-base comparisons for up to 24 hours
within the same Project, installation, repository, and pair of base and head
commit SHAs. Concurrent requests for the same comparison share one lookup.
The process keeps up to 1,024 comparisons in memory.

Workflow files read at a full commit SHA through an active cached control-plane
installation client are reused by webhook discovery and workflow planning.
The file cache is local to the process and holds at most 512 files and 16 MiB of
file contents, evicting the least recently used files. Within the same
installation client and repository, directory listings at a full commit SHA
allow unchanged or renamed files to reuse contents by blob SHA across paths
and commits. Without a matching directory listing, reads are cached by path
and commit SHA. Mappings from paths and commits to blobs have a separate
512-entry limit and also evict the least recently used entries. A token refresh, local
revocation, or unauthorized response prevents that installation client from
reusing cached files. Branches, tags, and other revision expressions are fetched
from GitHub on each file read, and failed fetches are not cached.

The controller flag `--workers` sets the maximum number of concurrent
reconciliations **per controller**. It defaults to four and must be a positive
integer. Set `controller.workers` to configure it through Helm.
Within each Project, only one Runner at a time can claim work from a queue
that includes a matching matrix job. Workers can start and observe assigned
jobs concurrently. WorkflowRun workers reconcile different
repositories concurrently within a Project. GitHub status workers can
report different commits concurrently and serialize reports for the same
repository, commit, and workflow path. The Helm deployment enables leader
election and runs one controller replica by default. When GitHub webhooks are
enabled, every ready replica accepts deliveries. One elected replica
reconciles Kubernetes resources. If it
fails, reconciliation resumes after a standby acquires the lease. Enable
`--leader-elect` when running multiple controllers outside the chart.

The Console also defaults to one replica. Set `controller.replicas` and
`console.replicas` to two or more for failover. Console replicas share an
authentication Secret, so authenticated requests can reach any ready Pod. For replicated
components the chart permits one voluntary eviction at a time. The scheduler
spreads replicas across eligible nodes with a maximum skew of one. Node failover
requires replicas on separate healthy nodes and an available Kubernetes API.

`--max-job-timeout` is the controller's upper bound for workflow job execution
and defaults to `6h`. It must be a positive whole number of minutes. The Helm
chart configures it through `controller.maxJobTimeout`.
The Console serves HTTP on `--bind-address` (default
`:8080`) and uses `--github-api-url` to resolve repositories for manual
dispatches. It serves its read-only views without authentication. Anyone who can
reach the Console can read Project and workflow metadata, the exact workflow
file retained after it is fetched and validated for a run, and runner logs. The
required `--token-file` authenticates workflow dispatches, cancellation,
fork pull request approval, reruns, and Project secret and variable management.
Reruns and manual dispatch can optionally allow anonymous access as described
below. Set `--secure-cookie` when the Console is served through HTTPS. The Helm chart
configures the administrator token and cookie security from its configured
Secret and `console.publicURL`.

The controller and Console both accept
`--workflow-run-ttl-seconds-after-finished` as the default
`spec.ttlSecondsAfterFinished` for the WorkflowRuns they create. Omit the flag
to retain those runs indefinitely. The Helm chart passes
`controller.workflowRunTTLSecondsAfterFinished` to both components.

The Console landing page lists up to 100 WorkflowRuns across watched namespaces,
newest first, and links to each run's details and jobs. Project, repository,
workflow, status, branch/ref, and event filters are saved in the page URL and
combined before the 100-run limit.
Selecting a dropdown filter updates the list and dependent choices immediately,
without reloading the page or moving keyboard focus. Branch/ref applies when you
press Enter or leave the field. The URL follows the applied filters, and browser
Back and Forward restore previous selections. Without JavaScript, choose
**Apply** to submit the filters.
The choices come from all retained runs; repository choices follow the selected
Project, and workflow choices follow the selected Project and repository.
Status, branch/ref, and event choices come from runs in the selected Project,
repository, and workflow, independently of the other three filters. Changing
one of these filters does not clear the others, and changing scope preserves
them. Selected values remain available when no retained runs match.
Branch/ref accepts an exact full Git ref, with searchable suggestions labeled
as branches or tags (for example, `refs/heads/main` and `refs/tags/main` remain
separate choices). Pull request runs match their head branch rather than the
synthetic merge ref. Event URL values use GitHub event names such as
`pull_request`; status URL values use lowercase labels with underscores, such
as `awaiting_approval` and `timed_out`.
Repositories are selected by their GitHub ID, so a repository rename retains
its history. Workflows are selected by their exact repository-relative path,
so workflows with the same display name remain distinct. With all repositories
selected, a workflow path matches that path across repositories.
Run rows include the full repository name, namespace and Project, workflow
path, run number, and rerun attempt when greater than one. Runs awaiting identity
allocation show their resource name. Run and job pages link back to the scoped
run lists and include the same context in their browser titles. Job IDs are
shown alongside differing job display names, including in the log sidebar.

A run page renders the immutable workflow file snapshot retained by the
controller with that WorkflowRun. Runs whose workflow file has not yet been
fetched and validated report that the file is unavailable. The Console presents
runner output as line-oriented GitHub Actions
logs. It supports `group` and `endgroup`, debug and annotation commands, command lines,
escaped command data and properties, and `stop-commands` markers. It also shows
action input and output names without persisting their values. Workflow step
headings, including post actions, show running, succeeded, failed, cancelled,
and skipped states; succeeded and skipped steps collapse
automatically, while failed and cancelled steps remain expanded. ANSI SGR
foreground and background colors,
including standard, bright, 256-color, and RGB values, are rendered along with
bold, dim, italic, underline, and strike-through text. Other CSI control
sequences are discarded. Log lines larger than 256 KiB are truncated so a
workflow cannot retain unbounded Console memory. Lines longer than 4,096
characters initially render as previews; users can expand and collapse the
complete retained line in place.

Set a step's `name` to choose its log heading. If the name is missing or
blank, the runner uses `Run` followed by the `uses` reference or the first
nonblank line of `run`. Generated headings keep expressions like
`${{ env.MESSAGE }}` unevaluated and are limited to 256 characters after
masking. To keep command values out of logs, the runner shows `Run ***`
when the script contains a literal `add-mask` command or the first line
mentions a command file such as `GITHUB_OUTPUT` or a command such as
`set-output` or `save-state`. See the [discussion of step label privacy](https://github.com/kelos-dev/open-actions/pull/230).
For stored workflow log records with a blank name, the Console shows `step N`.

With the artifact service enabled, runners archive masked output during job
execution. The Console reads both live and completed output from that service,
so kubelet log rotation and runner Pod deletion do not remove archived output.
Reconnects replay the same ordered output and preserve log event IDs. An
incomplete or expired archive reports an error instead of substituting Pod logs.
See [Runner log retention](#runner-log-retention) for limits and configuration.

The workflow run list, run summary, job list, log header, and log sidebar show
execution durations in hours, minutes, and seconds. Job durations start when
the runner container starts; workflow run durations start when the first job's
runner container starts. Active durations update every second; the Console
checks for status changes every five seconds and fixes durations at the recorded
completion time. Status labels and icons for displayed runs update automatically.
On active run and job pages, status changes also refresh the job list, runner
assignment, and available actions without interrupting logs or resetting log
controls and expanded steps. Status updates on run and job pages wait while
keyboard focus or selected text is inside the area being refreshed, then resume
on the next poll after the interaction ends. Runs and jobs without execution
timestamps show a dash, including queued runs and skipped jobs.
The run list keeps updating durations for its displayed runs even when newer
runs arrive.
Step headings, including composite steps and post actions, show elapsed time
from their start and end log timestamps. Running step durations update every
second and remain visible when the step is collapsed or timestamps are hidden.
Skipped steps and steps with missing timestamps show a dash; a step without an
end timestamp also shows a dash once the log stream ends.

After signing in with the Console administrator token, an administrator can
gracefully cancel an active workflow attempt. The Console sets that
WorkflowRun's `spec.cancelRequested` field, after which ordinary jobs stop while
cancellation-aware reporting and cleanup jobs may finish. A requested run is
shown as `Cancelling` until it reaches a terminal result. Cancellation requests
are idempotent and are unavailable for completed attempts.

An approval-required fork pull request run also presents an **Approve
workflow** action. Approval updates its policy snapshot only from
`approved: false` to `approved: true`; the controller validates the current
pull request head before creating jobs. Approval is unavailable after
cancellation or completion.

An administrator can also rerun all jobs from the latest completed attempt in
a workflow lineage. When the attempt failed because one or more jobs failed,
the administrator can instead rerun the failed expanded job IDs, matrix
combinations cancelled by fail-fast, and their transitive dependents.
The run summary and job log views show a **Re-run jobs** menu when the latest
completed attempt failed because of a job, with **Re-run failed jobs** and
**Re-run all jobs** options. Otherwise, completed attempts show
**Re-run all jobs** directly.
In the job log view, a sync icon beside each retained job in the sidebar
reruns that job; on small screens, the selected job's icon is beside its title.
This reruns the selected job and its transitive dependents,
including when the selected job succeeded, matching
[GitHub's job rerun behavior](https://docs.github.com/en/rest/actions/workflow-runs#re-run-a-job-from-a-workflow-run).
For a matrix job, only the selected combination and its dependents are rerun.
The Console rejects the request if the job has been superseded or the job
history needed to select its dependents is incomplete.
Jobs in the new attempt reuse the latest results and outputs of prerequisites
that completed in earlier attempts instead of executing those prerequisites
again. This includes jobs whose matrix or configuration depends on `needs`.
An individually selected matrix job retains its matrix values and strategy
index from its earlier attempt. If a prerequisite and all combinations of a
dependent matrix are selected, the matrix expands using that prerequisite's
outputs from the new attempt. A deferred job skipped before its matrix could
expand can also expand after its rerun prerequisites succeed. Superseded matrix
combinations are excluded from the effective job history. Selective reruns
require retained prerequisite WorkflowJobs and, for individually selected matrix
jobs, their plan ConfigMaps; missing history during planning causes `RerunInvalid`.
If required execution state is lost after planning, the rerun completes with
`ExecutionStateLost` once its active Kubernetes Jobs and Pods finish. The attempt
remains in rerun history, so the next rerun uses the next attempt number.
A selective rerun's Console page shows those retained jobs alongside the
jobs executed by the current attempt, and their log links remain available as
long as the earlier WorkflowJobs and runner logs are retained.
The Console creates a new immutable WorkflowRun attempt with the same project,
source, workflow path, and retention setting, clears any prior cancellation
request, preserves the original signed GitHub event snapshot, and redirects to
the new run. Rerun actions are unavailable while the latest attempt is still
active. The Helm chart grants the Console `create` and `update` access to
WorkflowRuns across the namespaces it displays.
GitHub commit statuses do not provide a rerun action; request reruns from the
Console. GitHub UI and CLI reruns for Open Actions reports are unsupported and
tracked in [issue #160](https://github.com/kelos-dev/open-actions/issues/160).

By default, an administrator can use **Run workflow** to create a `workflow_dispatch`
WorkflowRun in any configured Project namespace. The form accepts a repository,
workflow path, branch or tag, optional commit SHA, and declared workflow inputs.
An empty branch or tag selects the repository's default branch. As in GitHub, an
empty commit SHA runs the latest commit on the selected branch or tag: the
Console resolves it when loading the workflow and again when creating the run,
and the WorkflowRun records the resolved commit. Enter a full commit SHA to pin
the run to that commit instead.
Choose **Load workflow** to read the workflow at the selected commit and display its
declared inputs, descriptions, defaults, and choices, including for workflows
with no previous runs. Required fields have an asterisk; optional fields are
labeled. After loading, each input shows its declared default separately from the
editable value, including empty strings, `false`, and `0`, or **No default** when none is
declared. Unchecking **Include this input** omits an optional input so the
workflow's default applies when defined.
Changing the Project, repository, branch or tag, commit,
or workflow path requires loading the workflow again before running it.
Reloading the same selection preserves supplied input values and which optional
inputs are included.
The Console authenticates through the selected Project's GitHub App installation
using repository metadata and contents read permissions, and records the
repository ID and canonical owner and name returned by GitHub. It verifies that
the selected workflow declares `workflow_dispatch` and validates the supplied
inputs before creating a WorkflowRun. Omitted defaults are applied by the
controller.
Starting from an existing branch- or tag-backed run prepopulates its Project,
repository, workflow, branch or tag, and the typed inputs declared by the run's
immutable workflow file snapshot. The commit SHA is left empty, so the new run
uses the latest commit on that branch or tag, and its inputs are validated
against the workflow at that commit. Only the inputs that the source run
supplied, plus required inputs, are included, so omitted optional inputs use
the defaults declared at the latest commit. Until **Load workflow** is selected,
default captions prompt you to load the current defaults. Choose **Load workflow**
to display the declarations at the latest commit instead of the snapshot. If that
snapshot is unavailable, choose **Load workflow** to fetch the declarations and defaults
from GitHub; the source run's input values must be entered again. Each form
instance carries a request ID, so resubmitting the same dispatch is idempotent
and redirects to the existing run. Without a pinned commit, the redirect also
applies after the branch or tag moves, provided the workflow at its latest
commit still accepts the dispatch; otherwise the resubmission is rejected
without creating another run.

Set `--allow-anonymous-workflow-runs=true`, or Helm value
`console.allowAnonymousWorkflowRuns=true`, to let anyone who can reach the
Console manually dispatch workflows and rerun all jobs, failed jobs, or an
individual job with its dependents without signing in. The default is `false`,
and the option applies across Console namespaces. Omitting the Helm value also
disables anonymous runs, including upgrades that reuse saved release values.
For manual dispatch, visitors can
choose the Project, repository, workflow path, revision, branch or tag, and
inputs using the same form and validation as administrators. They can select
repositories accessible to the chosen Project's GitHub App installation,
across all configured Project namespaces. Reruns preserve the source, inputs,
actor, and fork pull request policy of the existing run; they cannot grant
approval or select a different revision.

Anonymous workflow forms require a browser cookie and a matching CSRF token,
and requests identified as cross-origin are rejected. Cancellation, fork pull
request approval, and Project secret and variable management still require
administrator authentication, and `--token-file` remains required with this
option enabled.
Enable this option only when everyone with Console access is trusted to
execute the available workflows with the Project's configured credentials.
Workflows can consume runner capacity, deploy, or publish; anonymous dispatch
also lets visitors choose different revisions and inputs. There is no
anonymous-specific rate limit. This is an opt-in Open Actions extension to
GitHub's [rerun](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/re-run-workflows-and-jobs)
and [manual dispatch](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/manually-run-a-workflow)
permission models, which require repository write permission. This authorization
exception is tracked in [issue #175](https://github.com/kelos-dev/open-actions/issues/175).

The **Runners** page (`/runners`) is available without signing in. It lists
runners across watched namespaces with their Project, health (Ready or Not ready),
capacity (Busy or Idle), and assigned WorkflowJob. Search by runner name,
namespace, or Project and combine the search with Project, health, and capacity
filters. The Project dropdown lists projects referenced by runners as
`namespace/name`.
The filters stay applied as runners change. A missing, unknown, or
out-of-date condition appears as **Unknown**. The list refreshes automatically
every five seconds while the page is visible. Updates wait while a link in the
list has focus or text in the list is selected.

The Projects page lists Project configuration across watched namespaces. A Project
detail page lists workflow secret names without exposing their values, and
workflow variable names and values. These views are available without signing
in. An administrator can sign in with the Console token to add, replace, and
delete shared Project secrets and variables in any watched namespace. Configure
`spec.secrets.secretRef` or `spec.variables.configMapRef` on the Project first;
adding the first value creates the referenced Secret or ConfigMap if it is
missing. Repository-specific overrides remain configured through
`spec.repositories` and their referenced Kubernetes resources.

The Console stores names in uppercase and enforces the Project value naming,
size, and count limits described below. Variable values are editable, including
multiline and empty values. The Console normalizes submitted CRLF line endings
to LF before checking the variable size limit and storing the value. Existing
secret values are never returned to the browser. Updates require administrator
authentication and a matching CSRF token.
The Helm chart grants the Console `get`, `create`, and `update` access to
Secrets and ConfigMaps in the watched namespaces. Console edits target only
the value sources referenced by the selected Project in its namespace. The Console also
reads each Project's GitHub App private key when resolving repositories for
manual dispatches. Direct Kubernetes clients and external controllers can manage
the same resources.

The runner accepts `::command::` and bracket-form `##[command]` syntax, with
the property delimiters and escape rules defined for each form. It consumes
mask, output, state, and problem matcher commands instead of exposing their raw
protocol lines. Stdout `set-env` and `add-path` commands are ignored because
step output is not a trusted environment update channel; actions must write to
`GITHUB_ENV` and `GITHUB_PATH` instead. Problem matcher files may contain
single-line or ordered multiline regular-expression patterns; matching output
is emitted as a Console annotation. Matchers remain active until another
matcher with the same owner replaces them or `remove-matcher` removes them. A
matcher that encounters a regular-expression runtime error is disabled with a
warning and does not fail the workflow step.

Each URL requires an absolute `http` or `https` URL with a host and an optional
clean path prefix. User information, queries, fragments, escaped paths, and `.`
or `..` path segments are rejected. The API URL is normalized with a trailing
slash, while the server and clone base URLs are normalized without one.
The controller image must provide Git with support for
`merge-tree --write-tree` so it can construct pull request integration
revisions.

The controller reuses installation tokens for workflow discovery, planning,
and GitHub status reporting until five minutes before their GitHub expiration.
Job tokens remain unique to each job. When GitHub returns a rate-limit response,
the controller pauses requests for the affected installation until
`X-RateLimit-Reset` permits another attempt. A secondary limit with
`Retry-After` pauses GitHub requests across installations so work from another
Project cannot continue the same burst.

```console
open-actions-controller \
  --github-api-url=https://github.example/api/v3 \
  --github-server-url=https://github.example \
  --action-clone-base-url=https://github.example \
  --max-job-timeout=6h \
  --console-url=https://actions.example \
  --artifact-service-url=http://open-actions-artifacts.open-actions-system.svc \
  --artifact-signing-key-file=/var/run/secrets/open-actions-artifacts/signing-key

open-actions-artifact-server \
  --public-url=http://open-actions-artifacts.open-actions-system.svc \
  --storage-directory=/var/lib/open-actions/artifacts \
  --signing-key-file=/var/run/secrets/open-actions-artifacts/signing-key \
  --log-read-key-file=/var/run/secrets/open-actions-logs/read-key

open-actions-console \
  --github-api-url=https://github.example/api/v3 \
  --token-file=/var/run/secrets/open-actions-console/token \
  --log-service-url=http://open-actions-artifacts.open-actions-system.svc \
  --log-read-key-file=/var/run/secrets/open-actions-logs/read-key \
  --secure-cookie
```

### Metrics

The controller serves Prometheus metrics from `--metrics-bind-address`, which
defaults to `:8082`. In addition to controller-runtime metrics, it exposes these
duration histograms:

| Metric | Interval | Labels |
| --- | --- | --- |
| `open_actions_workflow_run_duration_seconds` | First runner container start to WorkflowRun completion | `namespace`, `project`, `conclusion` |
| `open_actions_workflow_job_queue_duration_seconds` | WorkflowJob readiness to Runner assignment | `namespace`, `project` |
| `open_actions_workflow_job_startup_duration_seconds` | Runner assignment to runner container start | `namespace`, `project` |
| `open_actions_workflow_job_execution_duration_seconds` | Runner container start to WorkflowJob completion | `namespace`, `project`, `conclusion` |
| `open_actions_webhook_request_duration_seconds` | GitHub webhook HTTP request handling | `event`, `result` |
| `open_actions_webhook_delivery_duration_seconds` | Queued delivery creation to asynchronous workflow discovery completion | `namespace`, `project`, `event`, `result` |

The `open_actions_github_api_requests_total` counter tracks outbound GitHub
REST API attempts by the controller. Labels are `operation`, `method`, and
`status_code` (HTTP response code, or `0` when no response arrived). Each page
and retry counts separately. Cache hits and requests deferred locally by rate
limits do not count. The counter excludes Git traffic, the Console, and code
running in jobs.

| Traffic | `operation` values |
| --- | --- |
| Commit statuses | `create_commit_status`, `list_commit_statuses` |
| App identity and tokens | `get_app`, `create_installation_token`, `revoke_installation_token` |
| Repositories and files | `list_repositories`, `get_repository`, `list_directory`, `get_file` |
| Revisions | `resolve_revision`, `resolve_merge_base` |

Use this Prometheus query to compare requests per second by operation.

```promql
sum by (operation) (rate(open_actions_github_api_requests_total[5m]))
```

Run and job conclusions are `success`, `failure`, `cancelled`, or `timed_out`.
Webhook request results are `accepted`, `ignored`, `rejected`, or `error`, and
delivery results are `completed` or `failed`. Unknown or unsupported event names
use the bounded `unknown` label value.

A WorkflowJob becomes ready after its dependencies, condition, and concurrency
group permit Runner assignment. Dependency-free jobs without those gates begin
queuing after both the WorkflowJob exists and its WorkflowRun is planned. Queue
duration excludes time waiting on the dependency graph, but includes
`strategy.max-parallel` throttling and time waiting for a matching Runner.

Run, startup, and execution duration observations require their corresponding
start and completion timestamps. Runs and jobs that finish without starting are
omitted from those histograms. Webhook delivery duration covers the asynchronous
work that can create zero or more WorkflowRuns; it does not include the execution
time of those runs.

## Kubernetes API

Open Actions exposes the namespaced `Project`, `Runner`, `RunnerSet`,
`WorkflowRun`, and `WorkflowJob` resources in `actions.kelos.dev/v1alpha1`. The full CRD
schemas define their fields and validation. The [minimal CRDs](../config/crds/)
preserve unknown fields and omit schema defaults and validation, including
the field immutability rules described below. Example manifests are available
under [`config/samples`](../config/samples).

### Runner execution API upgrade

This release makes a breaking change to the alpha Runner execution API. Update
Runner and RunnerSet manifests before upgrading, then reapply them immediately
after the upgrade. Existing resources are not converted automatically. Move
`spec.execution.image`, `spec.execution.env`, and
`spec.execution.imagePullPolicy` under `spec.execution.runner`. Move the former
runner-container `spec.execution.resources` to
`spec.execution.runner.resources`.
`spec.execution.resources` now means the resource budget for the whole workflow
Pod. Suspend incoming workflows during the migration so stale Runners do not
receive assignments. On Kubernetes 1.29, validation of the new required fields
can prevent stale Runners from recording `Ready=False`; the controller still
refuses to claim jobs, so reapply the resources instead of waiting for the
condition.

### Commit status reporting upgrade

This alpha release does not migrate WorkflowRuns created with the
`actions.kelos.dev/github-check` finalizer. Before upgrading, delete retained
WorkflowRuns and wait for their deletion to complete under the existing
controller. If a WorkflowRun is already stuck in `Terminating` after the
upgrade, confirm that its execution workloads have finished, then use
`kubectl edit workflowrun` to remove only the
`actions.kelos.dev/github-check` entry from `metadata.finalizers`. Preserve any
other finalizers on the object.

All references resolve within the resource's namespace. A `Project` selects its
integration through the discriminated `spec.source` union. The supported
variant is `type: GitHub`, with GitHub App configuration under `source.github`.
The project defaults `spec.workflowDirectory` to `.open-actions/workflows`. Its
source type and GitHub App and installation IDs are immutable. Only one project
per controller scope may claim an installation. The earliest-created project
retains the claim, and later duplicates remain unconfigured until the owner is deleted.
A `WorkflowRun` records provider-specific event data under its own immutable
`spec.source` union.

### GitHub commit status reporting

Set `spec.source.github.statusReporting.mode` on the Project to choose which
commit statuses to publish for pushes, ordinary pull requests, and merge groups.
For example, to publish a single context for a workflow with many matrix jobs,
include this setting alongside the GitHub App configuration.

```yaml
spec:
  source:
    type: GitHub
    github:
      statusReporting:
        mode: Workflow
```

| Mode | GitHub commit statuses |
| --- | --- |
| `Job` (default) | One context per expanded job, plus a separate context for validation failures before job creation. |
| `Workflow` | One context per workflow path, including validation failures. The Console link opens the run. |
| `Disabled` | No job, workflow, or validation reports. Execution and Console visibility are unchanged. |

Each attempt uses the Project setting when the controller allocates its run
identity. `WorkflowRun.status.source.github.statusReportingMode` records that
choice, with an absent value meaning `Job`. In `Job` mode, GitHub status writes
scale with the number of matrix combinations. In `Workflow` mode a typical run
publishes one pending and one final status regardless of matrix size. A run
that has already finished when first reported sends only its final status.

Changing modes leaves existing attempts in their selected mode. Update required
status checks in branch protection when switching modes, since a required
context that is no longer published can block merges.

In `Workflow` mode, the context is `Open Actions / <workflow path>`, for example
`Open Actions / .open-actions/workflows/ci.yaml`. The shortening and case rules
below apply to the path. The status is `pending` while the run is unfinished.
The final report follows the run's `Succeeded` condition. A successful run
reports `success`, including when jobs were skipped or their failures tolerated.
Cancellation, superseded revisions, and timeouts report `error`. Other failures
report `failure`, including a rerun that loses required job history during
planning after its identity was allocated. A rerun rejected before identity
allocation publishes no status. The accepted state and digest are recorded in
`WorkflowRun.status.source.github.commitStatus`.

In `Job` mode, each WorkflowJob records its GitHub commit status under
`status.source.github.commitStatus`. For push, ordinary pull request, and
merge-group runs, job contexts use
`Open Actions / <workflow name> / <job display name>` and include the job ID when
it differs from the display name. An omitted workflow name is represented by
the raw repository-relative workflow path. Matrix contexts use
`spec.matrix.logicalJobID` for this component rather than the index-derived
expanded JobID. For example, the `build` combination with `node: 18` and
`os: ubuntu` uses
`Open Actions / CI / Build (node=18, os=ubuntu) / build`.
When matrix values are too long to include in the display name, their sorted
description is replaced by a deterministic digest. Each job status targets its
job's Console output when the Console URL is configured. Workflow and job names
must produce unique contexts, ignoring case, among workflow files that can
report the same commit because the commit-status API does not provide GitHub
Actions' separate check suites. Otherwise their statuses share a context and
can overwrite each other. The controller reports this collision only through a
`GitHubStatusContextCollision` Warning Event on the WorkflowRun. Disabling
Kubernetes Events removes this warning.

In `Job` mode, if validation fails before any jobs are created, the WorkflowRun
publishes a `failure` status with description
`Workflow validation failed` and context
`Open Actions validation / <workflow path>`.
Successful planning clears an existing failure under the same context and
commit, provided the failure was published by the same GitHub App. The clearing
status is `success` with description `Workflow validation passed`. Healthy
workflows do not otherwise publish validation statuses. Do not configure this
validation context as a required status check: healthy commits may never receive
it, leaving merges blocked. The status targets the run's Console page, where
validation errors are available.
`WorkflowRun.status.source.github.validationStatus` records the last accepted
validation report's state and digest; job results remain on WorkflowJobs.
This report uses the same push, pull request,
and merge-group event restrictions as job reports. The context is shortened
and case-disambiguated using the workflow path under the rules below.

Commit-status contexts longer than 100 Unicode characters are shortened with a
deterministic digest suffix. Job contexts whose workflow path or logical job ID
(`spec.matrix.logicalJobID` for matrix jobs, otherwise `spec.jobID`) contains
uppercase characters also receive this suffix so case-distinct contexts remain
distinct under GitHub's case-insensitive matching. The suffix is ` / `
followed by the first 16 lowercase hexadecimal characters of the SHA-256 digest
of the full unshortened context. When shortening is required, the controller
retains the first 81 Unicode characters before that suffix. Repositories whose
required context is shortened or case-disambiguated must configure branch
protection with the resulting context.

GitHub's [native checks](https://docs.github.com/en/pull-requests/reference/status-checks#check-statuses-and-conclusions)
distinguish queued and running jobs. Open Actions uses the
[commit-status API](https://docs.github.com/en/rest/commits/statuses) to
report both phases as `pending` with the description `Pending`. Starting a job
does not publish another status. The Console shows which jobs are running.
[Issue #162](https://github.com/kelos-dev/open-actions/issues/162) tracks native
check support.

With per-job reporting, each matrix combination normally produces two writes,
one pending and one final. A job that has already finished when first reported
needs only the final write.

Final states are `success`, `failure`, or `error`. Descriptions use `Successful`,
`Failing`, `Timed out`, `Cancelled`, or `Skipped`. Completed jobs with recorded
start and completion times include their execution duration, such as
`Successful in 22s`, `Successful in 3m 2s`, `Failing after 8m 23s`, or
`Cancelled after 22s`. Durations omit fractional seconds and zero-valued units.
A duration shorter than one second is `0s`. Skipped jobs and jobs without a
valid execution duration report only the status text. Reruns use the same
description format.

The newest matching WorkflowRun in each mode owns its contexts, so reports
from older executions cannot replace its statuses. A later execution for the
same event and ref, or the same pull request, supersedes its earlier execution.

Scheduled and manually repeated triggers do not publish commit statuses because
stable-revision recurring workflows could consume GitHub's per-commit,
per-context status quota; those runs remain visible in the Console.
A GitHub-facing model for scheduled and manually repeated triggers is tracked in
[issue #161](https://github.com/kelos-dev/open-actions/issues/161).

For locally integrated pull requests,
`spec.source.github.revision.sha` identifies the deterministic integration
commit used for execution. `baseSHA`, `headSHA`, and `mergeBaseSHA` pin its two
parents and merge base; `headSHA` is also used for status reporting. Pull request
runs without these integration inputs use the remote revision identified by
`sha`. `status.identity` records the stable numeric run ID, per-workflow run
number, attempt, and configured Console URL before jobs are planned. The
immutable `spec.source.github.actor` records the source actor. Set
`spec.cancelRequested` to gracefully cancel ordinary jobs while
allowing cancellation-aware reporting and cleanup jobs to finish. Deleting a
WorkflowRun force-cancels and removes its child resources. A Runner's
`spec.projectRef` is immutable, and changes to `spec.execution` apply only to
Kubernetes Jobs created afterward. `spec.execution.resources` sets CPU, memory,
and huge page requests and limits for the workflow Pod as a whole. Requests
cannot exceed their corresponding limits. During native Job validation,
Kubernetes also requires huge page requests to equal their limits and be
accompanied by a CPU or memory request or limit. Kubernetes applies this shared
budget ahead of container-level CPU and memory values while still allowing
container-level resources for allocation within the Pod. A Pod-level request
must be at least the aggregate request of the Pod's containers, and each
container limit must not exceed the corresponding Pod limit. Pod-level resources
require Kubernetes 1.34 or newer and the `PodLevelResources` feature gate enabled
on the control plane and every node. The field is optional, so clusters at the
general 1.29 minimum remain supported when it is omitted. When it is configured,
the controller uses a strict dry-run to verify that the API server accepts and
preserves the field before creating the native Job. Unsupported fields set the
Runner `Ready=False` with reason `PodLevelResourcesUnsupported`; resource values
rejected by Kubernetes use `PodLevelResourcesInvalid`. The assigned WorkflowJob
fails immediately with the same reason, and the Runner does not accept another
job until its spec changes. After upgrading the cluster or enabling the feature
gate, change the Runner spec, such as `spec.execution`, or the RunnerSet template
to trigger validation again. A node with the feature gate disabled rejects the
workflow Pod.
`spec.execution.runner.env` accepts up to 100
Kubernetes container environment variables with literal values or Kubernetes
`valueFrom` sources. The variables are inherited by every workflow process on
that Runner, but are not added to the workflow `env` expression context.
Secret-backed values are exposed to every assigned workflow, including fork
pull requests regardless of `spec.source.github.forkPullRequests.sendSecrets`.
Controller-defined variables take precedence over configured entries with the
same name. `spec.execution.runner.imagePullPolicy` controls
when Kubernetes pulls the runner image and accepts `Always`, `IfNotPresent`, or
`Never`; omitting it uses Kubernetes defaulting. `spec.execution.imagePullSecrets`
accepts up to 32 unique Secret references in the Runner's namespace that
Kubernetes uses when pulling the runner image and the optional Docker image.
`spec.execution.terminationGracePeriodSeconds` sets how long Kubernetes waits
for a workflow Pod's containers to stop after termination is requested. Omitting
it leaves the generated Pod field unset so Kubernetes applies its 30-second
default; zero requests immediate shutdown. A RunnerSet maintains homogeneous
Runners from `spec.template.spec`; its template project reference is immutable.
A `WorkflowJob` spec is immutable, and `status.runnerRef` identifies
its one-time Runner assignment. `spec.needs` records direct workflow
dependencies, `spec.if` records its scheduling condition, and
`spec.concurrency` records the unevaluated job concurrency policy.
`status.concurrency` contains the evaluated group and cancellation decision
after dependencies and the job condition settle. WorkflowRun uses the same
`status.concurrency` shape for its evaluated workflow-level policy.
`WorkflowRun.status.concurrencyGroup` remains available as a deprecated group
key fallback. For matrix jobs, `spec.matrix.jobIndex` and
`spec.matrix.jobTotal` expose the values used by the `strategy` context.
`spec.timeoutSeconds` records the effective execution timeout, and
`status.result` contains `success`, `failure`, `skipped`, or `cancelled` after
completion. After execution, `status.outputs` contains the non-secret outputs
declared by that workflow job. The controller copies these values from the
completed runner Pod before removing job credentials and releasing the Runner,
so they do not depend on Pod log retention.
`spec.continueOnError` records the resolved job-level `continue-on-error`
Boolean and defaults to `false`. A tolerated failure keeps `status.result` set
to `failure` and preserves its outputs. In `Job` mode its GitHub status also
reports failure. The failure counts toward `WorkflowRun.status.jobs.failed`,
but satisfies dependencies and does not fail the workflow or trigger matrix
fail-fast. The persisted decision is reused across controller restarts.
`WorkflowRun.status.jobs.timedOut` counts jobs whose `Succeeded` condition has
reason `JobTimedOut`; those jobs retain `failure` as their `status.result` for
dependency evaluation.

### Fork pull request policy

`spec.source.github.forkPullRequests` controls ordinary `pull_request`
workflows whose code comes from a fork. Dependabot pull requests use this
policy even when their head repository is the base repository. The policy does
not apply to `pull_request_target`, which continues to load and execute the
trusted base-branch workflow.

```yaml
spec:
  source:
    type: GitHub
    github:
      forkPullRequests:
        enabled: true
        requireApproval: true
        sendWriteTokens: false
        sendSecrets: false
```

Omitting `forkPullRequests`, `enabled`, or `requireApproval` uses the secure
defaults shown above. The fields correspond to GitHub's fork workflow settings
as follows:

| Project field | GitHub repository setting | Behavior |
| --- | --- | --- |
| `enabled` | **Run workflows from fork pull requests** | Creates ordinary fork `pull_request` runs when true. |
| `requireApproval` | **Require approval for fork pull request workflows** | Creates the run but no WorkflowJobs until an authenticated Console user approves it. Open Actions applies this requirement to every fork run rather than evaluating contributor history. |
| `sendWriteTokens` | **Send write tokens to workflows from pull requests** | Preserves requested write permissions when true; otherwise requested writes are reduced to reads. |
| `sendSecrets` | **Send secrets and variables to workflows from pull requests** | Makes shared Project and repository secrets available when true. Variables are non-sensitive and remain available independently of this setting. |

GitHub exposes the four settings for private repositories and exposes
contributor-based approval policies for public repositories. Because a Project
may cover both and Open Actions does not query contributor trust, the Project
policy is explicit and applies consistently to every repository in the
installation. Keep the defaults for GitHub-compatible public-fork credential
boundaries. For a private repository, copy the equivalent repository settings
into this policy; enable secrets or write tokens only when fork code is within
the installation's trust boundary. See GitHub's
[repository Actions settings](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/enabling-features-for-your-repository/managing-github-actions-settings-for-a-repository)
for the corresponding controls.

Dependabot runs honor `enabled` and `requireApproval`, but always use read-only
tokens and withhold Project secrets. Setting `sendWriteTokens` or `sendSecrets`
does not relax GitHub's Dependabot credential boundary.

The effective policy is copied to the immutable
`WorkflowRun.spec.forkPullRequest` snapshot when the webhook is processed, so a
later Project update cannot grant more access to an existing run. An approval
authorizes only that run's signed head SHA. Immediately before planning jobs,
the controller resolves `refs/pull/<number>/head`; if it no longer matches, the
run finishes as cancelled with reason `RevisionSuperseded`. A newer
`synchronize` delivery creates its own run and approval decision, and completes
older approval-pending runs for the same pull request as `RevisionSuperseded`.

### Project secrets and variables

A Project defines shared defaults through `spec.secrets.secretRef` and
`spec.variables.configMapRef`. These values are shared by every repository in
the Project's GitHub App installation, which belongs to an organization or a
personal account. The values come from Kubernetes; Open Actions does not read
GitHub organization secrets or variables or model their repository-access
policies. Add `spec.repositories` entries to provide secrets or variables for
individual repositories. Each entry's `name` is a unique lowercase
`owner/repository` name, matched without regard to case
against the WorkflowRun's source repository. Up to 1,000 repository entries are
supported; each must specify `secrets`, `variables`, or both. A repository entry
configures values, without restricting which repositories can run workflows.

Repository values override shared Project values with the same name, including
when the repository value is empty. Other shared Project values remain available.
Repositories without an entry receive only shared Project defaults. Project
and repository sources are optional independently. This precedence follows
GitHub's [secret precedence](https://docs.github.com/en/actions/reference/security/secrets#naming-your-secrets)
and [variable precedence](https://docs.github.com/en/actions/reference/workflows-and-actions/variables#configuration-variable-precedence).

Every Secret and ConfigMap reference is local to the Project's namespace.
Each key becomes a name in the corresponding
`secrets` or `vars` workflow context. Keys must use the canonical uppercase
GitHub representation: letters, digits, and `_`, without a leading digit or
the reserved `GITHUB_` prefix. Each referenced Secret supports up to 100 secrets
and each ConfigMap supports up to 500 variables. Individual values are limited
to 48 KiB, Secret values must be valid UTF-8, and variable ConfigMaps must not
contain `binaryData`.

```yaml
spec:
  secrets:
    secretRef:
      name: project-secrets
  variables:
    configMapRef:
      name: project-variables
  repositories:
    - name: acme/example
      secrets:
        secretRef:
          name: example-secrets
      variables:
        configMapRef:
          name: example-variables
```

The Project remains unconfigured while any shared or repository-specific object
is missing or its contents violate these constraints. This affects every
repository in the installation: once the Project is marked unconfigured,
webhook deliveries are rejected, scheduled runs are not created, and runners
cannot start jobs. Consider this shared impact when delegating management of
repository Secrets and ConfigMaps.

Variables needed for workflow concurrency, job names, or runner labels are read
during planning; job conditions and job concurrency read them when dependencies
settle. Job and step expressions remain
unresolved in the immutable plan. Planning and execution both apply repository
overrides. Kubernetes mounts the selected Secrets and ConfigMaps into
runner-only, read-only volumes when a job Pod starts, and the runner reads
a consistent snapshot at startup. Rotations apply to new jobs. The Docker
sidecar does not mount these volumes, and workflow commands do not receive the
internal files as ambient environment variables.

See the [Project value source sample](../config/samples/actions_v1alpha1_project-values.yaml)
for a complete Project manifest.

The Console's Project secret editor manages the shared Project Secret.
Manage repository Secrets and variable ConfigMaps through Kubernetes.

Secret values never enter job-plan ConfigMaps, custom-resource specs or status,
controller logs, or Console records. The runner marks values derived from the
`secrets` context as sensitive. Before executing the job, it registers Project
secrets referenced by the job's expressions for masking, including references
in skipped steps and unevaluated branches. Static names such as `secrets.NAME`
and `secrets['NAME']` select individual values. Dynamic indexing, `secrets.*`,
and whole-context reads such as `toJSON(secrets)` register all Project secrets.
Registered secrets remain masked throughout the job in raw, standard and
unpadded Base64, JSON-string, percent-encoded, XML-escaped, and common
shell-escaped forms. Unreferenced Project secrets do not mask workflow logs or
suppress job outputs unless the job uses dynamic indexing or whole-context
access. Runner credentials are always masked, and `::add-mask::` registers
additional values for the rest of the job. This follows GitHub's
[job-scoped secret redaction](https://docs.github.com/en/actions/concepts/security/secrets#automatically-redacted-secrets).
Secrets named `ACTIONS_STEP_DEBUG` or
`ACTIONS_RUNNER_DEBUG` are exempt from masking, matched without regard to case,
to match GitHub's debug-secret whitelist; their values can therefore appear in
logs and outputs. Project variables are non-sensitive and are not masked.
Missing names in either context evaluate to an empty string.

For fork pull request runs, shared Project and repository Secrets are mounted only
when the run's policy snapshot has `sendSecrets: true`. Variables from both
scopes remain available.
The job-scoped GitHub App installation token is available as both
`github.token` and `secrets.GITHUB_TOKEN`. It is not added to the step
environment unless the workflow assigns one of those expressions to an
environment variable or action input. Token permission selection is described
separately from Project value sources.

`ACTIONS_STEP_DEBUG` is a special Project secret or variable. A value of
`true`, after trimming surrounding whitespace and matched without regard to
case, enables the runner debug indicator for new jobs. The Secret value takes
precedence when the name exists in both sources. Other values leave the
indicator disabled. The runner retains `debug` workflow-command output only
when this setting is enabled, and the Console displays retained debug output
with the other step logs.

### Job token permissions

Open Actions accepts `permissions` at the workflow and job levels for
`actions`, `checks`, `contents`, `issues`, `packages`, `pull-requests`, and
`statuses`. Each accepts `read`, `write`, or `none`. Write access includes
read access. The additional [`id-token` permission](#openid-connect-for-workflow-jobs)
accepts only `write` or `none`. `read-all`, `write-all`, and `{}` are also supported. A permission
map sets every omitted permission to `none`. For `{}`, Open Actions explicitly
requests only GitHub's repository Metadata read permission instead of omitting
the token permission restriction.

When a job omits `permissions`, it inherits the workflow-level value. When
both levels omit it, the default is `contents: read`. A job-level value replaces
the workflow-level value rather than merging with it:

```yaml
permissions:
  contents: read

jobs:
  label:
    permissions:
      issues: write
    runs-on: ubuntu-latest
    steps:
      - run: gh issue edit 42 --add-label triage
        env:
          GH_TOKEN: ${{ github.token }}
```

The `label` job receives only `issues: write`; it does not inherit
`contents: read`. Release API operations use the `contents` permission, so
there is no separate `releases` permission.
Open Actions rejects unsupported permission names.

Immediately before creating a job Pod, the controller requests a GitHub App
installation token selected to the Project repository and narrowed to the
effective permissions. A request that exceeds the permissions granted to the
configured App immediately fails the WorkflowJob before the Pod starts and
reports the requested permission set. For fork pull request runs whose policy
snapshot has `sendWriteTokens: false`, requested writes are reduced to reads;
`pull_request_target` keeps the permissions declared by its trusted base
workflow.

The controller stores the job token in an owned Kubernetes Secret. Jobs that
use actions with the configured GitHub server as their clone source receive a
separate action-download token; script-only jobs do not request one. The
controller revokes the tokens after the job finishes and then deletes the
Secret. [GitHub App installation tokens](https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/authenticating-as-a-github-app-installation)
expire one hour after creation. Scheduling time and execution time both consume
that fixed lifetime. The controller calculates the native Job startup deadline
from the earliest installation-token expiry with a five-minute reserve, so a
late-scheduled Pod fails instead of waiting for that credential to expire. The
tokens are not refreshed during execution, so scheduling plus execution can
still outlive them.

### OpenID Connect for workflow jobs

Grant `id-token: write` to the job that needs a short-lived identity.
This permission is independent of GitHub App permissions. It accepts
`write` or `none` and follows the same inheritance and replacement rules.
`write-all` includes it. `read-all` and the default permissions omit it.
Fork policies that withhold write access also withhold identity tokens.

```yaml
jobs:
  deploy:
    runs-on: ubuntu-latest
    permissions:
      contents: read
      id-token: write
    steps:
      - uses: actions/checkout@v4
      - uses: google-github-actions/auth@v2
        with:
          workload_identity_provider: projects/123/locations/global/workloadIdentityPools/ci/providers/open-actions
```

The issuer is disabled by default. Jobs granted `id-token: write`, including
through `write-all`, fail before Pod creation if the issuer is disabled.
Before enabling it, create a Secret in the controller namespace with a
`signing-key` entry containing a dedicated PEM-encoded RSA private key
of at least 2048 bits. All controller replicas must use the same key.
Configure the chart with values such as the following.

```yaml
controller:
  oidc:
    issuer: https://oidc.example.org
    signingKeySecretName: open-actions-oidc
    audiences:
      - https://iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/ci/providers/open-actions
```

For manual installations set `--oidc-issuer`, `--oidc-signing-key-file`
and `--oidc-audience` (repeat once per audience) together. Use an HTTPS origin
without a path. Keep `controller.githubWebhookEnabled` enabled because OIDC
shares the webhook listener. Route the following paths to the `open-actions-webhook`
Service on port 80 behind TLS termination.

- Cloud providers need read access to `/.well-known/openid-configuration`
  and `/oidc/jwks`.
- Runner Pods need access to `/oidc/token`. Restrict this route to your
  runners and keep authorization headers and responses out of proxy logs.

Configure your [cloud identity provider](https://cloud.google.com/iam/docs/workload-identity-federation-with-deployment-pipelines)
to trust this installation's issuer. Match the exact audience and restrict
access by `project_uid`, numeric `repository_id` (a string), `event_name`,
`workflow_ref`, `job` and `ref`. For example, a release policy could require
a `push` to `refs/heads/main` and the workflow reference
`acme/example/.github/workflows/release.yml@refs/heads/main` in addition to
the Project and repository IDs. Any Project can request an allowed audience.
Treat principals who can create or modify workflow runs, jobs, plans, Pods,
or their credentials in a trusted namespace as part of that trust boundary.

Tokens use RS256 and expire after five minutes. The subject is
`repo:OWNER/REPOSITORY:ref:REF` or `repo:OWNER/REPOSITORY:pull_request`
for pull request and pull request target events. Claims also include
`job_uid`, `repository`, `repository_owner`, `ref_type`, `sha`, `workflow`, `workflow_sha`,
`run_id`, `run_number`, `run_attempt`, `head_ref`, `base_ref`, `actor`
and `runner_environment`. The `project_uid`, `job_uid` and `job` claims are
Open Actions extensions.

Open Actions omits `actor_id`, `check_run_id`, `repository_owner_id`,
`repository_visibility` and `repo_property_*`. Job deployment environments
and reusable workflow calls are unsupported, so tokens also omit
`environment`, `job_workflow_ref` and `job_workflow_sha`. Use `workflow_ref`
and `workflow_sha` for the directly executed workflow. These differences
from [GitHub's OIDC claims](https://docs.github.com/en/actions/reference/security/oidc)
are tracked in [issue #31](https://github.com/kelos-dev/open-actions/issues/31).

The issuer publishes one key. Replacing it and restarting the controllers
invalidates active request credentials and can disrupt token verification
while consumers refresh their public keys.

The runner provides the [GitHub Actions OIDC request variables](https://docs.github.com/en/actions/reference/security/oidc)
`ACTIONS_ID_TOKEN_REQUEST_URL` and `ACTIONS_ID_TOKEN_REQUEST_TOKEN` through
a job-local loopback service. Use the Actions toolkit or send an authenticated
GET with a URL-encoded `&audience=...`. Omitting the audience selects the
repository owner's URL, which must also be on the allowlist. The controller
checks the job identity, permission and running container on each request.
The runner masks the request credential and returned tokens and suppresses
job outputs containing them. Keep credentials out of artifacts and caches.

### Job token workflow triggers

Open Actions uses the Project's GitHub App as its built-in job-token identity.
Reserve that App for Open Actions and use a different App or a personal access
token for unrelated automation that should trigger workflows. GitHub webhook
payloads identify the App actor, but not the individual token used. Consequently,
tokens issued separately for the same App are subject to the same suppression.
Token-level attribution for shared Apps remains tracked in
[#114](https://github.com/kelos-dev/open-actions/issues/114).

After authenticating a webhook, Open Actions checks the triggering sender
against the authenticated Project App identity before discovering workflows.
Events from that App, including issue comments, pushes, labels, releases, and
reviews, do not create WorkflowRuns. Events from other Apps and users continue
to match workflows normally. For edited or deleted comments, the triggering
sender determines suppression, not the original comment author. If the App
identity cannot be resolved, delivery processing retries without creating runs.

For the Project App's `pull_request` events, `opened`, `synchronize`, and
`reopened` can create ordinary pull request runs with
`WorkflowRun.spec.approval.approved: false`. An authenticated Console
administrator must approve the pinned head revision before jobs are planned.
The approval requirement cannot be added or removed after creation, and an
approval cannot be revoked. A newer pull request revision supersedes a pending
approval; the current head is also checked before planning an approved run.
Reruns preserve the approval decision. This approval gate does not change
permissions or secret access; fork and Dependabot credential policies still
apply independently. Other App-generated pull request activities, including
the derived `pull_request_target` trigger, are suppressed.

Manual `workflow_dispatch` runs through the Console or Kubernetes API,
schedules, and reusable workflow calls remain eligible to run. For
`workflow_run` notifications sent by the Project App, only native runs whose
`workflow_run.event` is `workflow_dispatch` or `repository_dispatch` remain
eligible. Notifications for other or missing originating events are suppressed
to prevent native GitHub workflows from feeding job-token mutations back into
Open Actions. This includes native pull request runs and native `workflow_run`
chains, whose notifications do not establish approval or the original trigger.
Human and unrelated App notifications remain eligible.

The GitHub webhook/API dispatch paths, including
`repository_dispatch`, are not supported by Open Actions. See the supported
trigger declarations below and
[#114](https://github.com/kelos-dev/open-actions/issues/114) for the remaining
token compatibility work.

These rules follow GitHub's
[native token trigger policy](https://docs.github.com/en/actions/concepts/security/github_token#when-github_token-triggers-workflow-runs)
within Open Actions. GitHub itself treats this token as an ordinary custom App
token, so this suppression does not prevent native GitHub Actions workflows
from running in response to it.

### GitHub Packages registry authentication

The Open Actions job token is a custom GitHub App installation token. GitHub's
[package registry authentication documentation](https://docs.github.com/en/packages/learn-github-packages/about-permissions-for-github-packages#about-scopes-and-permissions-for-package-registries)
supports a classic personal access token and the `GITHUB_TOKEN` issued inside
GitHub Actions, but not custom GitHub App installation tokens. Consequently,
requesting `packages: read` or `packages: write` narrows the App token for
GitHub API requests but does not allow `github.token` or
`secrets.GITHUB_TOKEN` to authenticate to a GitHub Packages registry such as
`ghcr.io`. This compatibility limitation is tracked in
[#147](https://github.com/kelos-dev/open-actions/issues/147).

To pull a private package, store a classic personal access token with
`read:packages` in a Project Secret. To publish a package, use
`write:packages`. The account that owns the token must have access to the
package, and the token must be authorized for SSO when the organization
requires it. Store the account name as a Project variable and pass the
credential explicitly to the registry action:

```yaml
permissions:
  contents: read

jobs:
  publish:
    runs-on: ubuntu-latest
    steps:
      - uses: docker/login-action@v3
        with:
          registry: ghcr.io
          username: ${{ vars.GHCR_USERNAME }}
          password: ${{ secrets.GHCR_TOKEN }}
```

Use a non-reserved Project Secret name such as `GHCR_TOKEN`; Project Secret
names cannot use the `GITHUB_` prefix. The workflow `permissions` map does not
restrict a personal access token, and Open Actions cannot revoke it when the
job finishes, so grant only the necessary scopes and do not expose it to
untrusted workflows or fork pull requests.

### Local actions

Use a [workspace-relative path](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#jobsjob_idstepsuses)
in a workflow or composite step. Populate the workspace first. For example:

```yaml
steps:
  - uses: actions/checkout@v4
  - uses: ./.github/actions/build
```

The runner reads `action.yml` or, if absent, `action.yaml` when the step runs.
It never checks out a local action automatically. Paths start at
`GITHUB_WORKSPACE`, even in nested composites. Use `./` for the workspace root.
An action directory or script cannot resolve outside the workspace.
Local actions support composite, Node 20 and Node 24 runtimes, including
JavaScript post hooks. For [local `runs.pre` hooks](https://docs.github.com/en/actions/reference/workflows-and-actions/metadata-syntax#runspre),
the runner warns, skips the hook and its condition, and continues with `runs.main`.
Only run local actions from trusted revisions in jobs with secrets or write access.

### External actions

External action repositories on the configured GitHub server are downloaded
with a short-lived token granting Contents read access. Ordinarily the token
covers repositories granted to the Project's GitHub App installation, so the
App must be installed on each private action repository used by a workflow.
When a fork pull request policy withholds secrets, the token is restricted to
the base repository; private actions from other repositories are unavailable
to that run. The token is used only for the exact action repository URL and is
not placed in workflow expressions, action inputs, or workflow step
environments. Runner and workflow processes share a container security
boundary, so every workflow receiving an installation-wide action token must
be trusted to read every repository granted to it. Limit the installation to
repositories within that trust boundary. No GitHub credential is sent when
`--action-clone-base-url` has a different scheme or host from
`--github-server-url`, and jobs using such a clone endpoint do not request an
action-download token.

Before the first workflow step runs, the runner recursively resolves and
downloads external actions reachable through the job and external composites,
including actions on steps whose `if` condition evaluates to false.
An unavailable action therefore fails preparation even when its step would be
skipped. This keeps action download authentication out of workflow inputs and
the step environment. Local composites can also reference external actions,
so jobs using only local actions also request an action-download token when
the clone origin matches. External actions first encountered inside a local
composite are resolved when the nested step runs.

Failed action fetches are attempted up to four times with the same credentials.
The runner waits 1, 2, and 4 seconds before retries, each with up to one additional
second of random delay. This allows newly issued GitHub App tokens time to
propagate and tolerates brief network failures. Retries are logged and stop when
the job is canceled or its timeout expires. If all attempts fail, the action download fails.

For pull request events, Open Actions applies its merge checkout integration to
`actions/checkout` and compatible forks whose repository is named `checkout`.
An action with that repository name must implement the `actions/checkout`
contract; other actions named `checkout` are unsupported.

`spec.rerun` identifies a repeated attempt. `originalRunRef` anchors the
attempt lineage, `previousRunRef` names the immediately preceding completed
attempt, and `attempt` starts at 2. Both references include the WorkflowRun UID
to reject names that were deleted and recreated. `jobIDs` is an optional set of
expanded WorkflowJob IDs; the selected jobs reuse the latest available results
and outputs of prerequisites from
earlier attempts. Omitting `jobIDs` reruns every job. The rerun fields are
immutable.
The controller also requires the project, source, workflow path, lineage, and
attempt number to match the previous run before it executes a rerun. Workflows
with jobs whose planning depends on `needs` require a full rerun with `jobIDs`
omitted because their final configuration and expanded IDs do not exist until
dependencies finish.

### Runner images

Runner labels are canonical lowercase ASCII in Kubernetes resources. Workflow
`runs-on` labels use the same representation. Each Runner is one reusable
execution slot and accepts one queued `WorkflowJob` from its `spec.projectRef`
whose `runs-on` labels are all present in `spec.labels`.

The standard `ghcr.io/kelos-dev/open-actions-runner` image is currently based
on Ubuntu 24.04. Administrators identify this maintained profile by adding
`ubuntu-latest` to the Runner or RunnerSet `spec.labels`; workflows select it
by setting `runs-on` to `ubuntu-latest`. Open Actions publishes one standard
Ubuntu runner image per release rather than separate images for Ubuntu
versions. The image provides this supported command and native-build baseline:

| Capability | Commands or files |
| --- | --- |
| Shell and source operations | `bash`, `curl`, `git`, and `make` |
| Go builds | `go` and the compiler and headers required by cgo |
| Action runtimes | `node`, `node24`, `npm`, and `npx` |
| Docker client | `docker` |
| C and C++ builds | `cc`, `gcc`, `g++`, `ld`, and the Ubuntu libc development headers provided by `build-essential` |
| JSON processing | `jq` |
| GitHub API and releases | `gh` 2.98.0 |
| Kubernetes API | `kubectl` 1.35.8 |
| Cryptography and random data | `openssl` |
| TCP and UDP probes | `nc` from `netcat-openbsd` |

The native compiler and headers support cgo, including `go test -race` after
`actions/setup-go`. The image contract guarantees the listed command names and
capabilities, not exact Ubuntu package patch versions.

The runner image is versioned and published with Open Actions rather than on an
independent schedule. Patch releases may update tool patch versions and Ubuntu
packages for fixes, but keep the commands in the table. Removing a command,
changing the Ubuntu release, or upgrading a tool across a compatibility
boundary is a user-facing release-note item. Pin the image to the controller's
Open Actions release tag, or to an OCI digest when the exact filesystem must be
immutable. `main` and `latest` are moving tags. Workflows that require another
tool version should install it in user-writable storage or use a custom runner
image. In particular, select a `kubectl` version compatible with the target
cluster according to the Kubernetes
[version-skew policy](https://kubernetes.io/releases/version-skew-policy/).

The image runs as numeric user and group `65532:65532` under the restricted
workflow Pod security context. Its entrypoint uses Tini to reap orphaned child
processes and forward termination signals to the runner. It remains intentionally
different from a GitHub-hosted Ubuntu virtual machine, where GitHub documents
[passwordless `sudo`](https://docs.github.com/en/actions/reference/runners/github-hosted-runners#administrative-privileges).
The workflow container has no `sudo` access and cannot install Debian packages
or modify system paths at runtime. It does not provide the full GitHub-hosted
software inventory, a system service manager, or VM-level kernel access. The
Pod does not receive a Kubernetes service-account token, so the included
`kubectl` requires credentials supplied explicitly to the workflow. Docker
commands require `spec.execution.docker`; that option adds a privileged sidecar
as described below but does not grant root privileges to workflow steps.

A custom runner image can add other tools by extending the standard image:

```dockerfile
ARG OPEN_ACTIONS_RUNNER_IMAGE=ghcr.io/kelos-dev/open-actions-runner:latest
FROM ${OPEN_ACTIONS_RUNNER_IMAGE}

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends rsync \
    && rm -rf /var/lib/apt/lists/*
USER 65532:65532
```

Build and publish the example with the base image pinned to the controller's
release:

```console
docker build \
  --file examples/runner/Dockerfile \
  --build-arg 'OPEN_ACTIONS_RUNNER_IMAGE=ghcr.io/kelos-dev/open-actions-runner:<release-tag>' \
  --tag registry.example/custom-runner:latest \
  .
docker push registry.example/custom-runner:latest
```

Set `spec.execution.runner.image` on a Runner or
`spec.template.spec.execution.runner.image` on a RunnerSet to the published address.
Using the same Open Actions release for the controller and base runner keeps
their job-plan versions compatible. Preserve the inherited entrypoint and
numeric non-root user. The complete example Dockerfile is available at
[`examples/runner/Dockerfile`](../examples/runner/Dockerfile).

A RunnerSet creates and owns homogeneous Runner resources from
`spec.template.spec`. `spec.replicas` defaults to one and may be zero. Template
changes update non-terminating managed Runners and affect only WorkflowJobs
created or assigned afterward according to the corresponding Runner field's
contract. Scaling down removes idle Runners before busy Runners. A busy Runner
selected for removal stops accepting assignments, finishes its current
WorkflowJob, and then terminates. `status.replicas`, `readyReplicas`,
`busyReplicas`, `idleReplicas`, and `terminatingReplicas` summarize the managed
Runners. The scale subresource supports `kubectl scale` and compatible scaling
controllers. See the [RunnerSet sample](../config/samples/actions_v1alpha1_runnerset.yaml)
for a complete manifest.

### Docker execution

`spec.execution.docker` enables a job-scoped Docker daemon. Its required
`image` field identifies a Docker-in-Docker image whose entrypoint accepts
`dockerd` as its first argument and that provides the `docker` CLI used by the
startup probe. `env` configures environment variables on the Docker daemon
container; the controller's `DOCKER_HOST` and `DOCKER_TLS_CERTDIR` values take
precedence. `resources` uses the same requests and limits schema as the runner
container. When an `ephemeral-storage` limit is present, the controller also
applies it as the Docker data volume's size limit.

Use `spec.execution.resources` for a CPU and memory budget shared by the runner,
Docker daemon, and workflow containers. Keep `spec.execution.runner.resources` and
`spec.execution.docker.resources` when individual container allocation is also
needed. Docker `ephemeral-storage` remains container-level because Kubernetes
does not support it in a Pod-level resource budget.

The shared budget is optional and requires Kubernetes 1.34 or newer with
`PodLevelResources` enabled:

```yaml
spec:
  execution:
    resources:
      requests:
        cpu: "2"
        memory: 4Gi
      limits:
        cpu: "4"
        memory: 8Gi
    runner:
      image: ghcr.io/kelos-dev/open-actions-runner:latest
    docker:
      image: docker:29.7.2-dind
```

The controller runs the daemon as a privileged Kubernetes native sidecar and
connects the runner through a private Unix socket exposed as `DOCKER_HOST`.
The daemon, socket, and image data exist only for one WorkflowJob. The runner
and daemon share the workspace and Pod network, allowing kind's Docker node
containers and loopback API-server endpoint to work from workflow steps. The
sidecar does not receive the job plan or authentication Secret volume, and the
Pod does not mount the node's Docker socket or a Kubernetes service-account
token.

A custom runner image used with `spec.execution.docker` must provide a
compatible `docker` executable on `PATH`. The runner remains non-root; action
options that invoke `sudo`, such as `helm/kind-action`'s local-registry and
cloud-provider setup, are not supported by the standard runner image.

Docker execution is disabled when `spec.execution.docker` is omitted. Enabling
it changes the WorkflowJob Pod's security posture because the daemon sidecar is
privileged. Use dedicated or sandboxed nodes when workflows are not fully
trusted. See
[`config/samples/actions_v1alpha1_docker_runner.yaml`](../config/samples/actions_v1alpha1_docker_runner.yaml)
for a Docker-enabled Runner.

A job strategy may define scalar matrix axes, `include` and `exclude`
transformations, an optional positive `max-parallel`, and an optional Boolean
`fail-fast`. An axis may be an array or an expression that evaluates to an
array. The complete `matrix` value may also be an expression that evaluates to
a mapping of axes and transformations. `include` and `exclude` may be literal
arrays of scalar mappings or expressions that produce those arrays. Exclusions
partially match and remove Cartesian-product combinations. Includes are applied
in declaration order: compatible entries augment base combinations and
incompatible entries add standalone combinations. Include-only matrices are
supported.

Matrix expressions may use `github`, `open_actions`, `needs`, `vars`, and
`inputs`. Job names, runner labels, timeout, and `continue-on-error` expressions
may also use `needs`. When one of these planning expressions reads `needs`,
planning waits until every direct dependency is terminal and its outputs are
persisted. The controller then evaluates the job condition before the deferred fields. A
failed dependency without job tolerance, a skipped dependency, or a cancelled
dependency therefore skips the job under the default success condition; an
explicit status function such as `always()` can permit evaluation. Missing
outputs, invalid JSON, non-array axes, non-mapping complete matrices, non-scalar
final values, empty axes, and oversized results
finish the logical job with `JobPlanningFailed` rather than leaving it pending.

The controller creates one `WorkflowJob` per final combination in deterministic
order. Each child has a unique `spec.jobID`, while
`spec.matrix.logicalJobID`, `values`, `maxParallel`, and `failFast` preserve its
logical identity and strategy. Deferred job plans are immutable resources
owned by the WorkflowRun, so the same configuration and children are recovered
across controller restarts. `max-parallel` limits active children in that group
independently of the number of matching Runners.

`fail-fast` defaults to `true`. After a matrix child fails without job tolerance,
queued combinations in the same WorkflowRun and logical matrix job finish with
`MatrixFailFast`, and active combinations receive a cancellation request.
Cancellation stops the active command while still allowing eligible `cancelled()` and `always()` steps
and action post hooks to run. A fail-fast cancellation is terminal and does not
start another queued combination, including when `max-parallel` is set.
Independent jobs and other logical matrix jobs continue normally. Set
`fail-fast: false` to let every combination reach its normal terminal result.

### Job failure tolerance

`jobs.<id>.continue-on-error` accepts a Boolean literal or one whole expression
that returns a Boolean, and defaults to `false`. It is resolved independently
for each matrix child after its `needs`, `matrix`, and `strategy` contexts are
available. Non-Boolean results and expression errors fail job planning.

For example, [GitHub's experimental matrix pattern](https://docs.github.com/en/actions/how-tos/write-workflows/choose-what-workflows-do/run-job-variations#handling-failures)
allows only the version 9 job to fail:

```yaml
jobs:
  test:
    runs-on: ubuntu-latest
    continue-on-error: ${{ matrix.experimental }}
    strategy:
      fail-fast: true
      matrix:
        version: [6, 7, 8]
        experimental: [false]
        include:
          - version: 9
            experimental: true
    steps:
      - run: ./test-version ${{ matrix.version }}
```

A tolerated failure satisfies the default downstream success condition and
exposes `needs.<id>.result == 'success'` with its outputs. A logical matrix
job still fails if any child has an untolerated failure. When all jobs succeed,
are skipped, or have tolerated failures, the WorkflowRun succeeds. Each failed
job retains its failed execution result, completion details, and GitHub commit
status. These rules also apply to jobs without a matrix. Explicit cancellation
and execution timeout retain their terminal behavior regardless of tolerance.

### Job timeouts

`jobs.<id>.timeout-minutes` accepts a positive integer or an expression that
resolves to a positive whole number. It defaults to 360 minutes. The controller
caps both explicit and default values at `--max-job-timeout` and persists the
effective value in `WorkflowJob.spec.timeoutSeconds`.

The effective timeout starts when the runner container begins job execution;
time spent waiting for Kubernetes to schedule and start the Pod does not consume
it. The runner enforces the timeout and, when it expires, cancels the active
command before running eligible `cancelled()` and `always()` workflow and
composite steps and action post hooks. All timeout and cancellation cleanup has
an internal five-minute deadline.

The native Kubernetes Job has a separate startup deadline while it waits for
the runner container to start. The deadline is at most 24 hours and is also
capped using the earliest GitHub installation-token expiry with a five-minute
reserve. If the deadline expires, the WorkflowJob fails with reason
`JobStartFailed`.
After the runner starts, the controller replaces the startup deadline with an
execution deadline measured from the runner's start time. The native deadline
includes the five-minute cleanup allowance, so it remains a cluster-enforced
fallback for a runner that hangs during execution or cleanup.

A valid runner `success`, `failure`, or `timed_out` result is authoritative if
Kubernetes records a late `DeadlineExceeded` condition after the runner has
already finished. A native `DeadlineExceeded` condition takes precedence over
a `cancelled` runner result because Kubernetes stopped the Job at its hard
deadline.

The Runner's `spec.execution.terminationGracePeriodSeconds` controls the
workflow Pod's termination grace period when set; omitting it uses Kubernetes'
30-second default. If the native Job deadline expires or a cancellation deletes
the Job, the time available for cleanup is bounded by both the Pod's termination
grace period and the runner's five-minute cleanup deadline. A longer Pod grace
period does not extend the runner's cleanup deadline.

A timed-out WorkflowJob has `status.result: failure` and a false `Succeeded`
condition with reason `JobTimedOut`, while user cancellation has
`status.result: cancelled`. Per-job commit statuses report `error` for timeouts
and cancellations, `failure` for ordinary failures, and `success` for skipped
jobs. A WorkflowRun containing a timed-out job uses reason `JobTimedOut`,
ordinary workflow failures use `JobFailed`, and cancellations use
`JobCancelled`. When a run contains both timed-out and ordinarily failed jobs,
`JobTimedOut` takes precedence in its status description.

### Conditions

The resources expose these condition contracts:

| Resource | Condition | Status | Reasons |
| --- | --- | --- | --- |
| `Project` | `Configured` | `True` | `ConfigurationValid` |
| `Project` | `Configured` | `False` | `DuplicateInstallation`, `CredentialsUnavailable`, `InvalidCredentials`, `ProjectValuesUnavailable` |
| `Runner` | `Ready` | `True` | `Ready` |
| `Runner` | `Ready` | `False` | `ConfigurationInvalid`, `PodLevelResourcesInvalid`, `PodLevelResourcesUnsupported`, `ProjectUnavailable`, `ProjectNotConfigured` |
| `Runner` | `Busy` | `False` | `Idle` |
| `Runner` | `Busy` | `True` | `JobAssigned` |
| `RunnerSet` | `Ready` | `True` | `RunnersReady` |
| `RunnerSet` | `Ready` | `False` | `ReplicaCountMismatch`, `RunnersTerminating`, `RunnersNotReady` |
| `WorkflowRun` | `Approved` | `True` | `ApprovalGranted`, `ApprovalNotRequired` |
| `WorkflowRun` | `Approved` | `False` | `ApprovalRequired`, `RevisionSuperseded`, `JobCancelled` |
| `WorkflowRun` | `Planned` | `True` | `JobsPlanned` |
| `WorkflowRun` | `Planned` | `Unknown` | `ApprovalRequired`, `ApprovalValidationFailed`, `WaitingForConcurrency`, `WaitingForConcurrencyCancellation`, `ProjectUnavailable`, `CredentialsUnavailable`, `ProjectValuesUnavailable`, `GitHubAuthenticationFailed`, `WorkflowFetchFailed`, `ChildCreationFailed`, `ConcurrencyCheckFailed` |
| `WorkflowRun` | `Planned` | `False` | `ProjectUnavailable`, `WorkflowFetchFailed`, `WorkflowInvalid`, `TriggerInvalid`, `RerunInvalid`, `ChildCreationFailed`, `RevisionSuperseded`, `JobCancelled`, `ExecutionStateLost` |
| `WorkflowRun` | `Succeeded` | `Unknown` | `JobsWaiting`, `JobsQueued`, `JobsRunning` |
| `WorkflowRun` | `Succeeded` | `True` | `JobsSucceeded` |
| `WorkflowRun` | `Succeeded` | `False` | `ProjectUnavailable`, `WorkflowFetchFailed`, `WorkflowInvalid`, `TriggerInvalid`, `RerunInvalid`, `ChildCreationFailed`, `JobFailed`, `JobTimedOut`, `JobCancelled`, `RevisionSuperseded`, `ExecutionStateLost` |
| `WorkflowJob` | `Ready` | `Unknown` | `DependenciesPending`, `WaitingForConcurrency` |
| `WorkflowJob` | `Ready` | `True` | `ConditionPassed`, `ConcurrencyAcquired` |
| `WorkflowJob` | `Ready` | `False` | `ConditionFalse`, `ConditionEvaluationFailed`, `JobPlanningFailed`, `ConcurrencyEvaluationFailed`, `ConcurrencySuperseded`, `ConcurrencyCancelled`, `CancellationRequested`, `MatrixFailFast` |
| `WorkflowJob` | `ConcurrencyAcquired` | `Unknown` | `WaitingForConcurrency` |
| `WorkflowJob` | `ConcurrencyAcquired` | `True` | `ConcurrencyAcquired` |
| `WorkflowJob` | `ConcurrencyAcquired` | `False` | `ConcurrencySuperseded` |
| `WorkflowJob` | `Assigned` | `True` | `RunnerAssigned` |
| `WorkflowJob` | `Scheduled` | `True` | `PodScheduled` |
| `WorkflowJob` | `Scheduled` | `Unknown` | `PodPending` |
| `WorkflowJob` | `Scheduled` | `False` | `PodPending`, `ConditionFalse`, `ConditionEvaluationFailed`, `JobPlanningFailed`, `ConcurrencyEvaluationFailed`, `ConcurrencySuperseded`, `ConcurrencyCancelled`, `CancellationRequested`, `MatrixFailFast`, `ProjectRecreated` |
| `WorkflowJob` | `Succeeded` | `Unknown` | `JobPending`, `JobRunning` |
| `WorkflowJob` | `Succeeded` | `True` | `JobSucceeded` |
| `WorkflowJob` | `Succeeded` | `False` | `JobFailed`, `JobTimedOut`, `JobCancelled`, `JobResultInvalid`, `ConditionEvaluationFailed`, `JobPlanningFailed`, `ConcurrencyEvaluationFailed`, `PlanUnavailable`, `JobStartFailed`, `GitHubTokenPermissionsRejected`, `ExecutionStateLost`, `CancellationRequested`, `MatrixFailFast`, `ProjectRecreated`, `PodLevelResourcesInvalid`, `PodLevelResourcesUnsupported` |
| `WorkflowJob` | `CancellationRequested` | `True` | `CancellationRequested`, `ConditionEvaluationFailed`, `ConcurrencyCancelled`, `MatrixFailFast` |
| `WorkflowJob` | `CancellationRequested` | `False` | `ConditionPassed` |

`Project/Configured` covers local Secret and ConfigMap availability,
private-key parsing, Project value constraints, and installation uniqueness. It
does not assert remote GitHub App or installation availability. `Runner/Ready`
reports operational health independently of capacity; clients use
`Runner/Busy` to determine whether a Runner already has an assignment.

`WorkflowJob/Assigned` reports Runner assignment. `WorkflowJob/Scheduled` is true
only after the owned Pod reports `PodScheduled=True`, meaning Kubernetes has
scheduled it to a node. An assigned job initially reports `Scheduled=False`
with reason `PodPending`. Once the Pod exists, the condition reflects its
`PodScheduled` status and includes any scheduling failure details.
Assignment and node placement do not mean execution has started. The Console and
CLI show the job as queued until the runner container starts and
`status.startTime` is recorded. Queue and startup metrics use the assignment time
independently of Pod scheduling.

With Kubernetes Events enabled, the controller emits a Warning Event for a
Project, Runner, WorkflowRun, or WorkflowJob failure with the condition's reason
and message. Reconciliation of an unchanged condition does not emit another Event.

### Resource metadata

Child resources carry `actions.kelos.dev/project-uid`, `runner-uid`,
`runner-set-uid`, `workflow-run-uid`, and `workflow-job-uid` labels where
applicable. WorkflowRun
objects carry `actions.kelos.dev/workflow-run-root-uid`, which groups attempts
in the same rerun lineage. WorkflowRuns with GitHub status reporting enabled
also carry `actions.kelos.dev/project-uid` and the opaque, controller-owned
`actions.kelos.dev/github-status-key` label. The Project UID label anchors the
immutable reporting boundary. Within that namespace and Project identity, the
status key groups runs with the same reporting mode, repository, revision,
and repository-relative workflow path. Users must not set or modify either label
on a WorkflowRun. A Project-owned ConfigMap records the current reporter and
uses a short-lived lease to serialize GitHub status writes. When that run is
deleted, a surviving matching run can become the reporter. The controller
removes the record when the last matching WorkflowRun is deleted. The
`actions.kelos.dev/workflow-job` label contains the workflow job ID when it is a
valid Kubernetes label value, or the full SHA-256 digest encoded as lowercase
unpadded base32 otherwise. The original job ID, user-facing job display name,
and assigned runner name remain available through
`actions.kelos.dev/workflow-job-id`,
`actions.kelos.dev/workflow-job-display-name`, and
`actions.kelos.dev/runner-name` annotations. The workflow job display name is
the user-facing `jobs.<id>.name` value, or the job ID when no name is
configured. Queued jobs record their project name in the
`actions.kelos.dev/project-name` annotation so a recreated project can be
distinguished from the original object. Workflow jobs, their native Jobs, and
their Pods carry the
`actions.kelos.dev/runner-result-version` annotation. Its value identifies the
runner result format required to complete that job. Native Jobs also carry
`actions.kelos.dev/job-deadline`: `startup` means deadline expiry is reported
as `JobStartFailed`, while `execution` means it is reported as `JobTimedOut`.
WorkflowJobs configured for archived logs carry the controller-owned
`actions.kelos.dev/log-archive` annotation with value `"true"`. The Console and
CLI use it to select the archived log source. Users must not set or modify it.

Webhook-created WorkflowRuns use the workflow filename followed by a stable
20-character digest of the project, delivery replay, and workflow path.
WorkflowJobs and their native Jobs append the workflow job ID and a stable
16-character digest. Readable portions are truncated as needed to keep names
within the 63-character Kubernetes limit; retries of the same delivery reuse
the same names, while different signed payloads create distinct runs. The full
replay-and-path digest form is also recognized as an idempotency alias. Rerun
names contain their attempt number and a stable digest of the original
WorkflowRun UID.

Webhook-created WorkflowRuns carry an
`actions.kelos.dev/github-event-snapshot` annotation naming the immutable Secret
that holds the authenticated provider payload. The annotation is a bounded
reference; the payload is not embedded in the WorkflowRun or WorkflowJob API.
One snapshot is shared by all workflows selected from the delivery and by their
reruns. Kubernetes garbage collection removes it after the delivery record and
all referencing WorkflowRuns have been deleted.

After a workflow file is fetched and validated, its WorkflowRun carries an
`actions.kelos.dev/workflow-file` annotation naming the immutable ConfigMap that
holds the exact file in its `workflow.yaml` key. The ConfigMap is owned by the
WorkflowRun and is garbage-collected with it. The Console reports the workflow
file as unavailable when the annotation or ConfigMap is missing.

For valid workflows discovered from a locally integrated pull request, discovery
retains the selected workflow file before planning. Planning reads that snapshot
without downloading the same Git commits and reconstructing the integration
again. Planning retries also reuse an existing snapshot. A referenced snapshot
that has not yet been stored causes planning to retry; a snapshot with the wrong
owner, mutable contents, or no workflow file is rejected. Runs without a snapshot
reference fetch the pinned workflow and retain it during planning.

## Workflow API

The optional workflow `name` may contain at most 256 characters. When it is
empty, including when omitted, Open Actions uses the raw repository-relative
workflow file path as the display name and `github.workflow` value, matching
GitHub Actions.
Unsupported workflow fields and action reference forms are rejected during
planning. Unsupported action runtimes fail explicitly during execution.

### Workflow, job, and step environments

A top-level `env` map supplies defaults to every job in a workflow. A job-level
entry overrides a workflow entry with the same name, and a step-level entry
overrides both while that step executes. The effective environment is available
to run steps, external actions, and composite actions. Step fields and action
inputs that use the `env` context see the same effective values.

Entries in an `env` map cannot depend on other entries in that map. In a step
environment, an `env` expression sees only values inherited from the workflow
and job, not entries being defined for that step. Each workflow, job, or step
map may contain at most 100 entries. Names contain 1 to 256 characters and
values are scalar values of at most 65,536 bytes.

Open Actions supplies the following runner-owned names:

- Action identity: `GITHUB_ACTION_PATH`, `GITHUB_ACTION_REPOSITORY`.
- Workflow and repository identity: `GITHUB_ACTIONS`, `GITHUB_API_URL`,
  `GITHUB_ACTOR`, `GITHUB_BASE_REF`, `GITHUB_EVENT_ACTION`,
  `GITHUB_EVENT_NAME`, `GITHUB_EVENT_PATH`, `GITHUB_GRAPHQL_URL`,
  `GITHUB_HEAD_REF`, `GITHUB_JOB`, `GITHUB_REF`, `GITHUB_REF_NAME`,
  `GITHUB_REF_TYPE`, `GITHUB_REPOSITORY`, `GITHUB_REPOSITORY_ID`,
  `GITHUB_REPOSITORY_OWNER`, `GITHUB_RETENTION_DAYS`, `GITHUB_RUN_ATTEMPT`,
  `GITHUB_RUN_ID`, `GITHUB_RUN_NUMBER`, `GITHUB_SERVER_URL`, `GITHUB_SHA`,
  `GITHUB_TRIGGERING_ACTOR`, `GITHUB_WORKFLOW`, `GITHUB_WORKFLOW_REF`,
  `GITHUB_WORKFLOW_SHA`, `GITHUB_WORKSPACE`.
- Command files: `GITHUB_ENV`, `GITHUB_OUTPUT`, `GITHUB_PATH`, `GITHUB_STATE`,
  `GITHUB_STEP_SUMMARY`.
- Runner identity and paths: `RUNNER_ARCH`, `RUNNER_ENVIRONMENT`, `RUNNER_NAME`,
  `RUNNER_OS`, `RUNNER_TEMP`, `RUNNER_TOOL_CACHE`, and the conditional
  `RUNNER_DEBUG`.

Environment names are case-sensitive, matching GitHub Actions on Linux.
Workflow, job, step, and composite-action maps may assign runner-owned names,
but the runner-supplied value takes precedence in the process environment.
Assignments to the exact names through `GITHUB_ENV` are also ignored. A name
with different casing is a separate variable. `GITHUB_ENV` additionally cannot
set `NODE_OPTIONS` under any casing; a workflow or step `env` map may set it.

Other names with a `GITHUB_` or `RUNNER_` prefix are allowed. To pass the
job-scoped installation token under the conventional name, assign
`github.token` or `secrets.GITHUB_TOKEN` explicitly; the value remains secret
and is masked in output:

```yaml
env:
  GITHUB_TOKEN: ${{ github.token }}
```

Environment expressions remain unresolved in controller-visible job plans.
The runner resolves them when the job starts, so values derived from
`github.token` or `secrets` do not enter custom resources, plan ConfigMaps,
controller logs, or diagnostics and receive the masking behavior described
under Project secrets and variables.

### Expressions

Open Actions parses expression templates independently from YAML. A value made
up of one `${{ ... }}` expression keeps its boolean, number, null, or string
type. Expressions embedded in other text are converted to strings without
discarding the surrounding literal text. Missing object properties evaluate to
an empty string. Malformed delimiters, unknown functions, unavailable contexts,
and unsupported syntax fail explicitly.

The supported grammar includes null, boolean, number, and single-quoted string
literals; property and index access; object-filter wildcards; parentheses; `!`,
comparisons, `&&`, and `||`; and the `contains`, `startsWith`, `endsWith`,
`format`, `join`, `toJSON`, and `fromJSON` functions. Comparisons and string
conversions follow GitHub Actions coercion rules. `&&` and `||` return a selected
operand and short-circuit, which supports fallback expressions and the
conventional `condition && value || fallback` form. Conditions also support
`success`, `always`, `failure`, and `cancelled` where status is available. Each
expression is limited to 256 syntax nodes and 64 nesting levels. Function and
interpolated template output are limited to 100,000 bytes during evaluation.

Step expressions also support `hashFiles` with one or more glob patterns.
Patterns are evaluated against files in `github.workspace`; `*`, `**`, `?`,
character classes, multiline patterns, and ordered `!` exclusions are
supported. Directories and symlink targets outside the workspace are not
hashed. The function returns the SHA-256 digest of the matched file digests in
path order, or an empty string when no files match.

Contexts are restricted by expression site. A context that is not listed below
is rejected when the workflow or action metadata is loaded.

| Expression site | Contexts and functions |
| --- | --- |
| Workflow concurrency | `github`, `inputs`, `vars` |
| Workflow environment | `github`, `open_actions`, `secrets`, `inputs`, `vars` |
| Job condition | `github`, `open_actions`, `needs`, `vars`, `inputs`; status functions |
| Job matrix | `github`, `open_actions`, `needs`, `vars`, `inputs` |
| Job name, runner labels, timeout, `continue-on-error`, and concurrency | `github`, `open_actions`, `needs`, `strategy`, `matrix`, `vars`, `inputs` |
| Job environment | `github`, `open_actions`, `needs`, `strategy`, `matrix`, `vars`, `secrets`, `inputs` |
| Job outputs | `github`, `open_actions`, `needs`, `strategy`, `matrix`, `job`, `runner`, `env`, `vars`, `secrets`, `steps`, `inputs` |
| Workflow step name, run script, working directory, environment, inputs, and `continue-on-error` | `github`, `open_actions`, `needs`, `strategy`, `matrix`, `job`, `runner`, `env`, `vars`, `secrets`, `steps`, `inputs`; `hashFiles` |
| Workflow step condition | Step contexts except `secrets`; status functions and `hashFiles` |
| Action input default | `github`, `open_actions`, `strategy`, `matrix`, `job`, `runner`; `hashFiles` |
| Action `runs.pre-if` | Step contexts except `secrets` and `steps`; status functions and `hashFiles` |
| Action `runs.post-if` | Step contexts except `secrets`; status functions and `hashFiles` |
| Composite step name, run script, working directory, environment, inputs, and `continue-on-error` | `github`, `open_actions`, `inputs`, `strategy`, `matrix`, `steps`, `job`, `runner`, `env`; `hashFiles` |
| Composite step condition | Composite step contexts; status functions and `hashFiles` |
| Composite output | Composite step contexts without `hashFiles` |

JavaScript action `runs.pre-if` and `runs.post-if` conditions are evaluated
when their hooks are considered. Pre-hook status functions and `job.status`
use the job-start status, before any workflow steps have run. Post-hook status
functions and `job.status` use the current job status at cleanup time.
The resolved action step environment overrides job environment values;
variables exported through `GITHUB_ENV` are available to later hooks. Omitted
conditions default to `always()`. Explicit lifecycle conditions are evaluated
directly, without an implicit `success()` check. Status functions describe the
job status for the hook's phase rather than the individual action's result.
Invalid syntax or unavailable contexts fail action metadata validation.
Evaluation errors fail the hook; remaining post hooks still run according to
their conditions and the updated job status. These rules follow GitHub's
[action metadata reference](https://docs.github.com/en/actions/reference/workflows-and-actions/metadata-syntax#runspost-if).

`open_actions` is an Open Actions extension. It supplies `run_url` and
`run_query_url` at every site where the table lists it.

The `github` context supplies the following properties when their source is
available:

- Repository and revision: `repository`, `repository_id`, `repository_owner`,
  `repositoryUrl`, `sha`, `ref`, `ref_name`, `ref_type`, `head_ref`, and
  `base_ref`.
- Workflow and run: `workflow`, `workflow_ref`, `workflow_sha`, `run_id`,
  `run_number`, `run_attempt`, `actor`, `triggering_actor`, `job`, and
  `retention_days`.
- Event and endpoints: `event`, `event_name`, `event_path`, `server_url`,
  `api_url`, and `graphql_url`.
- Execution: `workspace`, `token`, and `secret_source`.
- Action metadata: `action_path`, `action_ref`, `action_repository`, and
  `action_status` for composite actions, with repository and ref also available
  while action input defaults are evaluated.

IDs and run counters in `github` are strings, `ref_protected` is Boolean when
available, and all other scalar properties are strings. `event` preserves the
JSON payload's Boolean, number, string, array, object, and null types. Webhook
payloads also supply `actor_id` and `repository_owner_id` when the corresponding
numeric ID is present. Synthetic events do not invent those IDs. Open Actions
does not currently supply `github.action`, `github.env`, `github.path`, or
`github.ref_protected` to expressions. The `GITHUB_ENV` and `GITHUB_PATH`
process variables still identify the current command files. Missing and
inapplicable properties evaluate to an empty string.

The `job` context supplies `status`, `workflow_ref`, `workflow_sha`,
`workflow_repository`, and `workflow_file_path`. `status` reflects the job's
current `success`, `failure`, or `cancelled` state. Job containers and services
are unsupported, so `job.container` and `job.services` are unavailable. Open
Actions uses [commit statuses](#github-commit-status-reporting) and does
not supply `job.check_run_id`.

For each expanded matrix job, `strategy` supplies numeric `job-index`,
`job-total`, and `max-parallel` values and Boolean `fail-fast`; `matrix`
contains the typed scalar values for that combination. Both contexts are empty
for a non-matrix job. `runner` supplies `name`, `os`, `arch`, `temp`,
`tool_cache`, and `environment` during job execution. When
`ACTIONS_STEP_DEBUG` enables the runner debug indicator, `runner.debug` has the
string value `1`; otherwise that property is absent.

Each completed or skipped identified step appears in `steps` with an `outputs`
mapping plus `outcome` and `conclusion`. The latter values are `success`,
`failure`, `cancelled`, or `skipped`; `continue-on-error` can make a failed
outcome have a successful conclusion. Composite actions receive the same shape
for their own identified steps. `needs` contains only direct dependencies and
supplies their `result` and persisted `outputs` mappings.

`inputs` preserves the declared input types: strings remain strings, Booleans
remain Boolean, and numeric values remain numbers. `vars`, `secrets`, and `env`
contain string values. The `env` context includes only values declared at the
workflow, job, current step, or current composite scope and values written to
`GITHUB_ENV` by completed commands. It does not expose inherited process
variables or runner default variables. Context and property lookup is
case-insensitive; environment variable names remain case-sensitive on Linux.

`runner.name` and `RUNNER_NAME` identify the assigned Runner resource.
`runner.environment` and `RUNNER_ENVIRONMENT` are `self-hosted`, because Open
Actions runners execute on user-managed infrastructure. The `RUNNER_DEBUG`
process variable follows `runner.debug`. Action metadata input defaults receive
the same runner context, including the expression used by
`actions/github-script`: `${{ runner.debug == '1' }}`.
Every action input default is syntax- and context-validated when the action
metadata loads, including defaults for supplied inputs and skipped steps.

Values derived from `github.token` or the `secrets` context are marked sensitive
through interpolation and function calls, and evaluation diagnostics do not
include resolved values. The runner maps interrupt and termination signals to
cancelled status, separately from failure and timeout, so eligible workflow and
composite cleanup steps can run during Pod termination. Those steps and action
post hooks share an internal five-minute cleanup deadline, while Kubernetes may
stop the Pod sooner when its termination grace period expires.

### Run identity and stale-run queries

Each first attempt receives a numeric `run_id` that is unique within the
namespace and Project name, and a one-based `run_number` for its repository and
workflow path. The counters persist independently of retained WorkflowRuns and
Project recreation. They are stored in namespace-scoped ConfigMaps whose names
start with `open-actions-run-sequence-`; preserve those ConfigMaps in backups
and while retaining WorkflowRuns to prevent reused IDs and numbers. A Console
rerun creates a new immutable WorkflowRun resource in the same lineage, reuses
both values, and increments only `run_attempt`. Ordinary
webhook deliveries, manual dispatches, schedules,
reusable-workflow calls, and concurrency replacements create new lineages and
therefore receive new IDs and numbers. Controller retries and restarts do not
increment an identity already recorded in `status.identity`.

Webhook runs use the signed payload's `sender.login` as `actor`. Direct
`workflow_dispatch` and `workflow_call` resources use
`spec.source.github.actor`; it defaults to `open-actions` when the caller does
not supply an identity. Scheduled runs use `open-actions`. Reruns preserve the
first attempt's actor, and `github.triggering_actor` matches `github.actor`.

The values are available during planning and runner execution:

| Expression | Default runner environment |
| --- | --- |
| `github.run_id` | `GITHUB_RUN_ID` |
| `github.run_number` | `GITHUB_RUN_NUMBER` |
| `github.run_attempt` | `GITHUB_RUN_ATTEMPT` |
| `github.actor` | `GITHUB_ACTOR` |
| `github.triggering_actor` | `GITHUB_TRIGGERING_ACTOR` |
| `open_actions.run_url` | `OPEN_ACTIONS_RUN_URL` |

`open_actions.run_url` links to the current attempt in the Open Actions Console. It
is empty when the controller has no `--console-url`. Open Actions does not
construct a `github.server_url/<owner>/<repository>/actions/runs/<run_id>` URL,
because that page identifies a GitHub Actions workflow run that does not exist.

When a Console URL is configured, `open_actions.run_query_url` and
`OPEN_ACTIONS_RUN_QUERY_URL` identify a read-only JSON endpoint for detecting a
newer Open Actions run of the same Project, repository, workflow path, and
revision SHA. The endpoint has the same read access as Console workflow pages.
Query it immediately before writing a shared external status:

```bash
response=$(curl --fail --silent --show-error "$OPEN_ACTIONS_RUN_QUERY_URL")
if [ "$(jq -r '.newer' <<<"$response")" = true ]; then
  echo "Skipping status update from a stale Open Actions run"
  exit 0
fi
```

The response contains `current` and, when `newer` is `true`, `superseding`
objects with string-valued `id`, `number`, and `attempt` fields plus `actor`,
`namespace`, `name`, and the Console `url`. A higher run ID supersedes the
current lineage; for the same ID, only a higher attempt supersedes it. The query
is live rather than captured in the job plan, so it detects concurrency
replacements and reruns that begin after the job starts.
The endpoint returns HTTP 503 until the current run identity is available.

GitHub's Actions REST endpoints under
`/repos/{owner}/{repo}/actions/runs`, including workflow-specific listings,
jobs, logs, cancellation, and rerun endpoints, contain only GitHub Actions
workflow-run records. They never contain Open Actions WorkflowRuns. GitHub's
commit-status endpoints can return reports from Open Actions, but the Console
query above is the supported stale-run contract.

### Step and job outputs

A workflow step `id` must start with a letter or `_`, may contain letters,
digits, `-`, and `_`, and is limited to 256 characters. IDs must be unique
within a job without regard to ASCII case. Run steps and external actions may
write single-line or heredoc-style multiline values to `GITHUB_OUTPUT`.
Each step's output command file is limited to 1 MiB. Repeated names use the last
value. Once the step finishes, later steps can read those values through
`steps.<id>.outputs.<name>`; missing and skipped-step outputs evaluate to an
empty string. After an identified step runs or is skipped,
`steps.<id>.outcome` and `steps.<id>.conclusion` are each `success`, `failure`,
`cancelled`, or `skipped`. `outcome` records the execution result before
`continue-on-error` is applied, while `conclusion` records the result afterward.

A run step or external action may set `continue-on-error` to a Boolean or to a
single expression that evaluates to a Boolean. When such a step exits
unsuccessfully and the resolved value is `true`, later steps continue under a
successful job status. The step remains observable as
`steps.<id>.outcome == 'failure'`, while
`steps.<id>.conclusion == 'success'`; outputs emitted before the failure remain
available. A false value preserves ordinary failure behavior. Cancellation
remains terminal and is never converted to success. Runner logs retain the
underlying error, and the Console shows a successful step conclusion with the
failure warning inside the step group. Action post hooks still run and can fail
the job independently.

`jobs.<id>.outputs` is evaluated after workflow steps and post actions finish,
including when a step failed. Output names use the same identifier syntax.
Values that are derived from an expression secret or contain a registered mask
are omitted from runner logs, the result document, and `WorkflowJob.status`.
The complete versioned job result, including its conclusion, is limited to 4
KiB and 100 outputs. Exceeding that bound fails the job without persisting a
partial result. A successful job finishes with reason `JobResultInvalid` when
its runner result is missing or malformed.

### Job dependencies and conditions

`jobs.<id>.needs` accepts one job ID or a list of IDs. Planning rejects missing
jobs, repeated dependencies, self-dependencies, and cycles. A WorkflowJob waits
until every direct dependency has a terminal result before its condition is
evaluated. Jobs without `needs` may run in parallel.

An omitted job `if` condition uses the default `success()` gate. Conditions
without an explicit status function also require successful ancestors.
`failure()` includes failures anywhere in the transitive dependency chain,
while the `needs` context contains only direct dependencies. Each direct entry
supplies `needs.<job>.result` as `success`, `failure`, `skipped`, or `cancelled`
and exposes persisted values through `needs.<job>.outputs`. Missing output
properties evaluate to an empty string. Outputs omitted as sensitive are not
present in this context.

The controller records one immutable, versioned dependency snapshot after all
direct dependencies finish and before the dependent job becomes runnable. The
same snapshot is used for the job environment, every workflow step expression,
and job outputs, and remains available across controller restarts. The encoded
snapshot is limited to 900,000 bytes; a snapshot that exceeds the limit fails
the dependent job with reason `PlanUnavailable`. Jobs cannot access entries
they did not name in `needs`.

A matrix dependency becomes terminal only after every expanded job finishes,
and its child results and outputs are aggregated under the logical job ID. A
false condition records the job as skipped without assigning a Runner.
`always()`, `failure()`, and `cancelled()` can allow report or cleanup jobs to
run after unsuccessful dependencies.

Outputs used by a dynamic matrix are read only from direct `needs` entries and
use persisted `WorkflowJob.status.outputs` values. A producer that omits a
referenced output supplies the normal empty missing-property value; functions
such as `fromJSON` then report that empty value as an evaluation error.
Output-derived matrices are deterministically re-evaluated from immutable
terminal outputs and the Project variable values captured during initial
planning. Changes to Project variables while a run is active do not alter its
matrix children during controller recovery.

Graceful cancellation sets `spec.cancelRequested`. Assigned jobs are cancelled
unless their job condition still evaluates to true, and unassigned jobs are
recorded as cancelled unless their condition permits cancellation-time work.
Deleting the WorkflowRun remains the force-cancellation path and does not wait
for graph cleanup jobs.

### Concurrency

Workflow and `jobs.<id>.concurrency` accept either a scalar group or a mapping
with `group` and `cancel-in-progress`. Groups are
case-insensitive, scoped by Project and repository, and shared by workflow runs
and jobs. At most one member executes while one pending member waits. A newly
admitted waiting member cancels and replaces the existing waiting member. When
`cancel-in-progress` is `true`, it also requests graceful cancellation of the
executing member. Cancelling an executing job does not cancel its WorkflowRun or
unrelated jobs. A replacement acquires the group only after the executing
member's active workload and cancellation-aware cleanup have stopped.

A workflow run cancelled while waiting for its group completes without acquiring
the group. All of its jobs are cancelled without Runner assignment, including
cancellation-aware jobs and jobs with deferred matrix expansion.

Workflow concurrency is acquired before any jobs in the run become ready. Job
concurrency is evaluated after direct dependencies reach terminal results and
the job condition passes, when `needs`, `strategy`, and `matrix` values are
known. The job concurrency gate precedes Runner assignment, including matrix
`max-parallel`. Matrix `fail-fast` and WorkflowRun cancellation can still cancel
a job while it waits. A job whose evaluated group matches its parent
WorkflowRun's group fails with reason `ConcurrencyEvaluationFailed` because the
run holds that group until all of its jobs finish. WorkflowRuns and WorkflowJobs
store their evaluated group and cancellation decision under `status.concurrency`
before entering the gate, so controller restarts resume the same acquisition or
replacement decision. Runs enter their evaluated group independently after
planning. Runs awaiting approval or still planning do not reserve a group or
block other runs from entering their groups. Group admission does not guarantee
WorkflowRun creation order.

At workflow scope, the `group` and `cancel-in-progress` expressions are
evaluated together during planning. Both may use `github`, `inputs`, and `vars`;
`secrets` and job-only contexts are unavailable. At job scope, both expressions
are evaluated after dependencies and the job condition settle. They may use
`github`, `needs`, `strategy`, `matrix`, `inputs`, and `vars`; `strategy` and
`matrix` are populated for matrix jobs. Secrets are unavailable at both scopes.

`cancel-in-progress` accepts a Boolean literal or one whole expression that
evaluates to a Boolean. A true result requests graceful cancellation of the
executing member. A false result leaves that member executing and makes the new
member wait while retaining the normal one-pending-member replacement behavior.
For example:

```yaml
concurrency:
  group: deploy-${{ github.ref_name }}
  cancel-in-progress: ${{ github.event_name == 'pull_request' && github.ref != 'refs/heads/main' }}

jobs:
  deploy:
    concurrency:
      group: deploy-${{ matrix.environment }}
      cancel-in-progress: ${{ needs.build.result == 'success' && matrix.environment != 'production' }}
```

Concurrency expressions reject unavailable contexts, non-Boolean
`cancel-in-progress` results, and empty evaluated groups. Missing event
properties evaluate to an empty string, which is invalid as the whole result of
`cancel-in-progress` but may be compared explicitly. Use
`github.head_ref || github.ref_name` for workflows that need a ref fallback.
Pull request and merge group target branches are available as
`github.base_ref`.

### Trigger matching

`push`, `pull_request`, and `pull_request_target` accept `paths` or `paths-
ignore` as a repository-root-relative glob pattern string or a list of
patterns. Numeric and Boolean scalars are converted to string patterns. The two
fields cannot be combined for the same event. `paths` runs the workflow when at
least one changed file matches; ordered `!` patterns exclude files, and later
positive patterns can include them again. At least one positive pattern is
required. `paths-ignore` skips the workflow only when every changed file is
ignored. Branch and path filters must both match. Tag pushes bypass path
filters.

```yaml
on:
  push:
    branches: [main]
    paths:
      - 'src/**'
      - '!src/docs/**'
  pull_request:
    paths-ignore:
      - 'docs/**'
```

Changed files come from a two-dot comparison of the signed before/after
revisions for existing branches, including force pushes. New branches compare
against the first parent of the earliest pushed commit, or the empty tree for
an initial root commit. Pull request events compare the pinned head against its
merge base with the pinned base revision; changes made only on the base branch
do not match. Added, modified, deleted, and both sides of renamed paths are
considered. An empty diff, including a branch deletion or a new branch without
pushed commits, does not match either path filter.

Path filtering examines the first 3,000 changed paths in Git diff order. Pushes
with more than 1,000 commits and diffs that exceed 30 seconds bypass path
filtering; branch and activity filters still apply. Other diff errors defer
discovery for retry rather than treating unknown changed files as an empty diff.
Filtered workflows create no `WorkflowRun` or success commit status. A required
status therefore remains pending unless it has already been reported.
These rules follow
[GitHub's path filtering and diff comparisons](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#onpushpull_requestpull_request_targetpathspaths-ignore).

Use `branches-ignore` to skip matching branches. For example,
`branches-ignore: [main, 'releases/**-alpha']` excludes `main` and
`releases/beta/3-alpha`. Patterns match the pushed branch for `push`, the
target branch for `pull_request`, `pull_request_target`, and `merge_group`,
and the triggering workflow's branch for `workflow_run`. Supply a pattern
or a non-empty list. To combine inclusions and exclusions, use `branches`
with ordered `!` patterns. The same event cannot specify both filters.

Push branch filters apply only to branch refs, and push tag filters apply only
to tag refs. Defining only one filter kind excludes the other ref kind. An
omitted `pull_request.types` filter matches GitHub's default `opened`,
`synchronize`, and `reopened` activities. Explicit empty `branches` and `types`
lists are invalid. Configured concurrency requires a non-empty group.

The supported trigger declarations are `push`, `pull_request`, `merge_group`,
`workflow_run`, `workflow_dispatch`, `issues`, `pull_request_target`,
`issue_comment`, `pull_request_review_comment`, `pull_request_review`,
`schedule`, `release`, and `workflow_call`. Activity `types` are validated for
each webhook-backed event. Webhook deliveries with unrecognized activity types
are accepted without being queued. `pull_request_target` uses the pull request's
trusted base-branch workflow and revision, including for fork pull requests;
ordinary `pull_request` workflows use a deterministic integration revision. This
differs from GitHub Actions, which loads native `pull_request_target` workflows
from the repository's default branch. Review and review-comment events discover
and execute workflows only from the trusted default branch, so a maintainer
action cannot execute a fork-controlled workflow definition. When enabled,
commit statuses are reported for `push`, ordinary `pull_request`, and `merge_group` runs.
Ordinary `pull_request` statuses are attached to the pull request head revision.
Other trigger types, including `pull_request_target`, review events, schedules,
and manual dispatches, are available in the Console without a commit status.

Ordinary fork and Dependabot pull requests follow the Project's fork pull
request policy. Their workflow definition comes from the pull request head and
their execution revision is the same deterministic base/head integration used
for same-repository pull requests. Approval, when required, gates job planning
and is tied to the signed head SHA.

For an ordinary open `pull_request`, `github.sha` identifies the locally
constructed integration commit. `github.event.pull_request.merge_commit_sha`
retains the value received from GitHub, while
`github.event.pull_request.base.sha` and `github.event.pull_request.head.sha`
identify its pinned parents. The default
checkout of the current repository with `actions/checkout` fetches the pinned
commits and reconstructs that integration commit in the workspace. Setting an
explicit `ref` other than the integration SHA, or checking out another
repository, leaves checkout behavior unchanged. The integration SHA is local to
Open Actions and cannot be fetched from the GitHub remote by SHA; workflows
that need it should use `actions/checkout` rather than fetching `github.sha`
directly. Steps that send `github.sha` to a GitHub API or another service that
requires a GitHub-hosted commit must use the appropriate
`github.event.pull_request.head.sha` or `github.event.pull_request.base.sha`
instead.

For `pull_request_target`, `spec.source.github.revision` always identifies the
trusted base-branch workflow and execution commit, and `revision.ref` must equal
`refs/heads/` followed by `event.pullRequest.baseRef`. The execution SHA is
pinned to the base commit from the signed webhook instead of resolving the
mutable branch during asynchronous delivery processing. Bounded untrusted
metadata is recorded separately under `event.pullRequest`: the pull request
number and body, HTML URL, head repository, head branch and SHA, and base branch.
The complete authenticated webhook payload is exposed through
`github.event.pull_request` without rewriting its base, head, repository,
number, URL, or merge fields. For this event,
`github.sha` and `github.event.pull_request.base.sha` are both the pinned trusted
base SHA; `github.event.pull_request.head.sha` remains the untrusted fork head.
Open Actions does not
automatically check out the head or merge ref, expand the runner token beyond
repository-scoped Contents read, or grant approval-gated secrets based on this
metadata.

#### Trusted fork checkout

Treat every value under `github.event.pull_request.head` and all content fetched
from `refs/pull/<number>/merge` as untrusted. Ordinary `pull_request` fork runs
use the integration checkout described above and the built-in approval gate.
Each `synchronize` delivery records its own immutable head SHA and creates a
distinct WorkflowRun. Open Actions does not infer approval from labels,
comments, or the existence of a pull request.

Current releases of `actions/checkout` refuse an explicit fork head or merge-ref
checkout from `pull_request_target` unless the trusted workflow sets
`allow-unsafe-pr-checkout: true`. Older commit-pinned releases may not contain
this guard. The opt-in only makes the checkout explicit; it does not make the
checked-out code trusted. Follow the
[GitHub `pull_request_target` security guidance](https://docs.github.com/en/actions/reference/security/securely-using-pull_request_target),
use an isolated runner, and do not expose secrets until an approval tied to the
current head SHA has passed. The ordinary fork policy does not authorize an
unsafe checkout in a `pull_request_target` workflow.

When an approved workflow must test the base repository's merge ref, disable
persisted credentials and verify the checked-out merge commit before executing
any pull-request-controlled command:

```yaml
- uses: actions/checkout@v4
  with:
    ref: refs/pull/${{ github.event.pull_request.number }}/merge
    fetch-depth: 2
    persist-credentials: false
    allow-unsafe-pr-checkout: true
- name: Verify approved pull request head
  env:
    EXPECTED_BASE_SHA: ${{ github.event.pull_request.base.sha }}
    EXPECTED_HEAD_SHA: ${{ github.event.pull_request.head.sha }}
  run: |
    set -euo pipefail
    read -r base_parent head_parent extra < <(git show --no-patch --format=%P HEAD)
    if [ "$base_parent" != "$EXPECTED_BASE_SHA" ] || [ "$head_parent" != "$EXPECTED_HEAD_SHA" ] || [ -n "${extra:-}" ]; then
      echo "::error::merge ref does not match the approved base and pull request head"
      exit 1
    fi
```

The verification step must precede builds, dependency installation, local
actions, or any other operation that can execute repository content. A missing
or superseded merge ref therefore fails before untrusted code runs. Prefer the
base repository's `refs/pull/<number>/merge` ref over cloning the fork directly.
The job token is scoped to the base repository and is not used to authenticate
downloads of actions from the fork repository.

`workflow_run` accepts `workflows`, `types`, and `branches` or `branches-ignore` filters and consumes
GitHub App `workflow_run` webhooks. It does not synthesize a GitHub
`workflow_run` delivery when an Open Actions run completes.

Webhook-backed runs expose the complete authenticated GitHub payload through
`github.event`. The exact signed bytes are stored in an immutable Secret and
mounted as `GITHUB_EVENT_PATH`, while expressions decode that same snapshot.
The payload remains outside CRD spec and status fields and job-plan ConfigMaps.
Controller logs and diagnostics identify the snapshot Secret without including
provider payload fields. Draft release activities are ignored.

Issue, comment, review, and pull request bodies contain at most 48,000
characters. Pull request HTML URLs contain at most 2,048 characters.
`workflow_run.conclusion` contains at most 64 lowercase letters or underscores,
and `workflow_run.head_sha` is a 40-character lowercase hexadecimal SHA. Release
tag names contain at most 1,014 characters so the `refs/tags/` revision ref
remains within its 1,024-character limit.

`workflow_dispatch` accepts up to 25 typed, bounded inputs. Initiate a manual
run by creating a `WorkflowRun` through the Kubernetes API with the selected
workflow path, pinned commit and branch or tag ref, initiating `actor`, and any
supplied inputs.
Use a deterministic `metadata.name` as the invocation's idempotency key; a
retry of the same request must reuse that name. `deliveryID` is reserved for
the `X-GitHub-Delivery` value on webhook-backed events. The controller verifies
that the workflow declares `workflow_dispatch`, validates the supplied inputs,
and applies defaults before planning jobs. See
[`config/samples/actions_v1alpha1_workflowrun-dispatch.yaml`](../config/samples/actions_v1alpha1_workflowrun-dispatch.yaml).
The authenticated Console **Run workflow** form creates the same resource and
can be prepopulated from a previous branch- or tag-backed run.

Supported input types are `string`, `boolean`, `number`, `choice`, and
`environment`; `choice` inputs require options. `workflow_call` declarations
accept `string`, `boolean`, and `number` inputs with required types and use the
same direct `WorkflowRun` initiation and validation path. Optional
`workflow_call` inputs without an explicit default resolve to `false`, `0`, or
an empty string according to their type. Input names must be unique ignoring
ASCII case, and input names and resolved values are limited to 65,535 characters
in total. The `inputs.<name>` expression preserves declared boolean and number
types, while `github.event.inputs.<name>` is always string-valued; number inputs
use the canonical parsed number representation in both planning and runner
expressions. Local job-level calls are described separately from trigger
parsing.

Schedules use five-field POSIX cron expressions in UTC with a minimum interval
of five minutes. The controller enumerates repositories available to each
configured GitHub App installation, reads workflows and the latest revision
from each default branch, and creates one deterministic `WorkflowRun` for each
matching workflow, cron expression, and minute. Reconciliation is idempotent,
and transient repository failures are retried during the current minute, but
missed minutes are not backfilled. Planning verifies that a scheduled
`WorkflowRun` names a valid cron expression declared by the selected workflow.

The controller evaluates cached schedules every minute. With webhooks enabled,
it lists repositories on startup and every 15 minutes at a Project-specific
offset. Default-branch pushes trigger a refresh of the affected repository
on the next schedule reconciliation. Repository and installation changes can
also trigger an earlier list refresh. If a webhook is missed, discovery of a
new schedule can be delayed until the next scan. With webhooks disabled,
the controller lists repositories every minute.

When a cached schedule is due, the controller resolves the current default
branch head for each due repository, even if the repository's
push timestamp is unchanged. It also looks up repository metadata if there was
no scan that minute. These checks prevent running a removed schedule from a
cached revision. Frequent schedules across many repositories can cost more
requests than the periodic scans save.

Scheduled WorkflowRuns retain an idempotency finalizer until their creation
minute ends. A TTL of zero or a manual deletion may therefore leave the run
terminating until that boundary, preventing the same scheduled invocation from
being created twice during its due minute.

Scheduled discovery supports at most 1,000 repositories per installation. An
installation above that limit fails the schedule reconciliation before any
repository is processed. A repository with more than 100 workflow files is
skipped for scheduled discovery while other repositories continue.

A repository without the configured workflow directory is accepted with zero
runs. For a deleted branch or tag, trigger matching uses the deleted ref, while
`github.sha` contains the current commit of the repository's default branch.

Webhook discovery handles each workflow file independently. For `push`,
`pull_request`, and `merge_group` events, a file that fails parsing or validation
still receives a WorkflowRun for the delivered event. For `pull_request`, this
is limited to the default activity types `opened`, `synchronize`, and `reopened`.
Other pull request activity types skip invalid files. Planning records
`Planned=False` and `Succeeded=False` with reason
`WorkflowInvalid` and the file path and validation error, without creating jobs.
Invalid files cannot supply trustworthy trigger filters, so their validation
runs are created even when their intended trigger cannot be determined. Valid
files still use their configured trigger filters. Invalid files do not prevent
other matching workflows from starting, including `pull_request_target`
workflows read from the trusted base revision. Fork runs retain their configured
approval requirement before planning. Authentication, repository access, and
delivery-wide resource limits still apply to discovery.

This follows GitHub's documented
[failed runs for invalid workflow files on new commits](https://docs.github.com/en/actions/how-tos/monitor-workflows/use-workflow-run-logs).
Other webhook events and scheduled discovery skip invalid files and continue
with valid matching workflows; they do not create validation runs for invalid
files.

### Validation limits

Workflow definitions must satisfy these limits:

- A delivery may contain at most 100 workflow files and 1,000 jobs across
  matching workflows.
- A workflow file may contain at most 1,000,000 bytes.
- A workflow may contain at most 1,000 jobs.
- A branch or tag filter may contain at most 256 patterns of at most 256
  characters each.
- A path filter may contain at most 256 patterns of at most 1,024 characters
  each. Empty strings, explicit empty lists, nulls, and non-scalar patterns are
  invalid.
- A `workflow_run` trigger may contain at most 100 workflow names of at most
  256 characters each.
- A workflow trigger may define at most 25 inputs. Input names contain at most
  100 characters, descriptions at most 1,024 characters, and choice inputs at
  most 100 options. Each option, default, or supplied value contains at most
  65,535 characters, and all input names and values together contain at most
  65,535 characters.
- A `schedule` trigger may contain at most 20 cron expressions, each at most
  256 characters.
- A matrix may define at most 100 axes. `include` and `exclude` may each contain
  at most 256 mappings. The resolved, transformed matrix may expand one logical
  job into at most 256 jobs, and a workflow may expand to at most 1,000 jobs in
  total. Limits are checked before children for that dynamic matrix are created.
- Matrix axis names contain at most 256 characters, and scalar matrix values
  contain at most 1,024 characters.
- A job may contain at most 100 steps and 100,000 bytes of aggregate planned
  content.
- A completed job result may contain at most 100 outputs and 4 KiB of encoded
  output metadata.
- A run script may contain at most 65,536 bytes.
- A step condition may contain at most 65,536 bytes.
- A step `continue-on-error` expression may contain at most 65,536 bytes.
- A job `continue-on-error` expression may contain at most 65,536 bytes.
- Each workflow, job, or step `env` map and each `with` map may contain at most
  100 entries.

Names, branch patterns, action references, paths, map keys, and values are also
bounded during workflow validation. Field and aggregate content limits are
reapplied after expression evaluation before a step executes.

### Workflow artifacts

Open Actions supports the Results Service protocol used by pinned
`actions/upload-artifact` majors 4 through 7 and
`actions/download-artifact` majors 4 through 8. Artifact operations without a
`github-token` are scoped to the current WorkflowRun attempt. Cross-repository
and cross-run downloads through GitHub's artifact REST API are not supported.

Each job receives `ACTIONS_RESULTS_URL` and an `ACTIONS_RUNTIME_TOKEN`. The
controller mints the token immediately before creating the native Job and sets
its lifetime to the enforced runner-start deadline, the job's effective capped
execution timeout, and the five-minute cleanup allowance. The token is held in
the job's owned authentication Secret and is removed after the job finishes.
The signed token remains valid until its expiry, including if the
authentication Secret is deleted.
Its scope includes the Project UID, GitHub repository ID, WorkflowRun lineage
and attempt, WorkflowRun UID, and WorkflowJob UID.
Jobs in one attempt may list and download artifacts finalized by other jobs in
that attempt; requests cannot use it to cross Projects, repositories, lineages,
or attempts. Anyone who can read a job authentication Secret can impersonate
that job until the token expires. Signed upload and
download URLs grant access only to one artifact and operation, expire with the
job credential, and do not contain the runtime token. Artifact bytes and
metadata live in the artifact service’s configured storage backend.
The chart exposes the service only through a cluster-internal `ClusterIP` and
uses HTTP inside the cluster. Treat the job network as trusted or apply network
policies that restrict access to the artifact service; do not expose that
Service externally without a TLS-terminating, access-controlled ingress.

Artifact names are immutable and unique within an attempt. A second upload
with the same name receives a conflict. `overwrite: true` uses the action's
delete-then-create behavior and assigns a new artifact ID. Concurrent matrix
jobs should therefore include a matrix value in each artifact name. Downloads
by name select that unique finalized artifact; omitted names and `pattern`
inputs can aggregate multiple finalized artifacts in a dependent job. Missing
names fail through the action's normal `ArtifactNotFound` behavior.
The `artifact-id` and `artifact-digest` outputs are supported. The
GitHub-shaped `artifact-url` output is informational only because Open Actions
does not provide GitHub's web or REST artifact-download route.

File globbing, hidden-file selection, and `if-no-files-found` behavior are
implemented by the pinned upload action. Archive creation and extraction are
implemented by the pinned upload and download actions. Before accepting a ZIP,
the service fully reads every entry and rejects absolute or parent-relative
paths, backslashes, duplicate or conflicting paths, links, non-regular entries,
invalid archives, and content over the configured limits. Raw uploads are
stored under the validated artifact name. The official uploader dereferences a
selected symbolic link before creating its archive; workflows must not select
a link whose target should not be published.

The default limits are 1 GiB for one uncompressed file, 2 GiB for one stored or
uncompressed artifact, 10 GiB of stored artifacts for one run attempt, and 500
artifacts created by one job. Limits are enforced while blocks are staged and
again when an archive is committed. Artifact IDs, sizes, and SHA-256 digests
are verified during idempotent finalization. The defaults retain artifacts for
7 days and cap `retention-days` at 30 days. Expired artifacts and unfinished
uploads older than one hour are removed on access and by an hourly idempotent
cleanup pass; cleanup resumes after artifact service restarts. Deleting a
WorkflowRun does not delete its artifacts before their artifact retention
expires.

#### Artifact storage

The default installation runs one artifact server with a 20 GiB
`ReadWriteOnce` claim. The StatefulSet retains the claim on deletion or scale
down. Artifact, cache, and archived log requests pause during Pod replacement.

For high availability, configure a private S3-compatible bucket and a prefix
dedicated to this installation, then set `artifacts.s3.replicas` to two or more.
S3 mode defaults to one replica. All ready artifact replicas accept reads and
writes through the same `open-actions-artifacts` Service. Uploads, cache
reservations, log chunks, and their metadata are shared through the bucket.
If a Pod exits, a request in flight can fail. Another replica can serve
acknowledged data and continue an upload using the same credentials and URLs.
Retrying an interrupted cache or artifact block on another replica takes over
its quota reservation. The hourly cleanup releases abandoned reservations that
are at least one hour old.
Availability depends on the bucket and its network endpoint.

Use a path-style endpoint with strongly consistent reads and listings. The
provider must enforce conditional creates (`If-None-Match: *`), updates
(`If-Match`), and deletes (`If-Match`). Replicas check these preconditions
at startup. Grant the artifact service access to list its prefix, read, write
and delete its objects, and abort incomplete multipart uploads. For a versioned
bucket, configure lifecycle rules for noncurrent versions. A lifecycle rule
that aborts incomplete multipart uploads also reclaims uploads interrupted by
Pod loss. Leave expiration of current objects to Open Actions.
[S3 conditional requests](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-requests.html)

Create the bucket and store its access key ID and secret access key in a
Kubernetes Secret in the release namespace. This example reads both values
from files.

```console
kubectl -n open-actions-system create secret generic open-actions-s3 \
  --from-file=access-key=./access-key --from-file=secret-key=./secret-key
```

Pass the following values to `open-actions install --values`, substituting your
endpoint, region, and bucket.

```yaml
artifacts:
  s3:
    enabled: true
    endpoint: https://s3.us-east-1.amazonaws.com
    region: us-east-1
    bucket: example-open-actions
    prefix: open-actions
    credentialsSecretName: open-actions-s3
    replicas: 2
```

S3 mode deploys `deployment/open-actions-artifacts`. Each Pod uses local
ephemeral storage while validating uploads. Allow space for each archive
being validated concurrently. The credentials Secret is mounted only in the
artifact Pods. Restart the Deployment after rotating its S3 credentials.

Switching backends starts serving the data in the selected backend. Existing
artifacts, caches, and logs on a PVC are not imported into the bucket.
Before switching, drain active jobs and downloads, save any retained output
you need, and scale the artifact workload to zero before applying the new
values. Keep the original volume and signing Secrets if you need to switch back.

The controller and artifact service share an artifact credential signing key.
By default, the chart generates that key in the
`open-actions-artifact-auth` Secret. Set `artifacts.signingKeySecretName` and
`artifacts.signingKeyKey` to use an externally managed key of at least 32 bytes.
Anyone who can read the key can mint artifact credentials. After rotating an
external key, restart the controller and artifact workloads. Tokens and signed URLs
issued with the previous key stop working.

In filesystem mode, set
`artifacts.persistence.existingClaim` to use a provisioned claim, or configure
its storage class, access modes, and size through the chart. The PVC must have
capacity for all retained attempts, not just the per-attempt limit. Disabling
artifact persistence uses an `emptyDir` and is intended only for disposable
test clusters because Pod replacement loses stored artifacts. Set
`artifacts.enabled=false` to omit the service and runtime credentials.

### Workflow caches

The artifact service also hosts the v2 Results Cache Service and v1 cache REST
protocol used by `actions/cache@v4`, `actions/setup-go@v5`, and
`actions/setup-node@v4`. Both protocols share cache entries, access rules, and
quotas. Clients using the
[Actions toolkit](https://github.com/actions/toolkit/blob/main/packages/cache/src/internal/config.ts)
select v1 on GitHub Enterprise Server even when `ACTIONS_CACHE_SERVICE_V2=true`;
no additional configuration is needed.
Other clients use v2 by default when they honor that environment variable.
Actions create and extract their own archives and run their own post-job save
hooks. The default runner image includes GNU tar and zstd; custom images must
provide the archive tools required by their actions. Cache entries are opaque
blobs, independent of artifact names, ZIP validation, and retention.

Each job receives `ACTIONS_CACHE_SERVICE_V2=true`, `ACTIONS_CACHE_URL`, `ACTIONS_RESULTS_URL`,
`ACTIONS_RUNTIME_TOKEN`, and its effective `ACTIONS_CACHE_MODE`. The runtime
credential authorizes cache operations for the job's Project UID, repository
ID, and Git refs. GitHub repository token `permissions` do not grant cache
access. The service enforces the signed cache permissions even if a workflow
changes those environment variables. Cache credentials and signed blob URLs
expire with the job credential described above; deleting its Secret does not
revoke an issued credential.

Workflow-level and job-level `cache-mode` accept `read`, `write` (read and
write), `write-only`, and `none`. A job-level declaration overrides the
workflow-level declaration. Without a declaration, `push`, `workflow_dispatch`,
and `schedule` runs have read/write access. Other supported events resolving to
the default branch have read-only access. An explicit write-capable mode can
allow those events to write caches; only use it when their inputs and code can
be trusted. Ordinary `pull_request` runs write to their merge ref
(`refs/pull/<number>/merge`), including runs from forks.

The controller uses the repository ID and default branch returned with each
job token to determine cache access. If the token response identifies the
repository but omits the default branch, the controller can reuse a lookup for
up to five minutes when the branch is already readable as the pushed branch or
the pull request base. Other incomplete responses require a repository lookup.
A repository ID mismatch prevents job startup.

Entries are immutable within their Project, repository, ref, key, and cache
version. A job searches its current ref first, then its pull-request base branch
when applicable, then the default branch. In each scope it searches the primary
key exactly, then by prefix, followed by each restore key in order, with exact
matches before prefix matches. Prefix matches select the most recently created
entry. Versions must match. Sibling branches and other pull requests cannot
read a pull request's merge-ref cache. Caches are shared across workflow files,
runs, and attempts within their authorized scopes and survive WorkflowRun
deletion. Never put secrets in a cache: pull-request jobs can read caches from
their base and default branches. These rules follow GitHub's
[dependency caching reference](https://docs.github.com/en/actions/reference/workflows-and-actions/dependency-caching).

Concurrent saves of the same ref, key, and version reserve one entry; competing
saves do not replace it. Uploaded entries become visible only after successful
finalization. Pending uploads expire after one hour. Finalized entries expire
after seven days without access by default. Capacity pressure evicts finalized
entries in least-recently-used order, within the repository quota or across
Projects for the service-wide quota. Pending uploads consume capacity and are
not evicted while being uploaded. Cleanup runs on lookup or reservation, at
startup, and hourly. Cache metadata and blobs use the selected artifact storage backend.
Cache eviction affects cache entries only.

The chart enables caching with `artifacts.cache.enabled=true`. Configure
`artifacts.cache.maxEntryBytes`, `maxRepositoryBytes`, and `maxTotalBytes` to set
per-entry, per-Project/repository, and service-wide byte limits. Each defaults to
10 GiB, and they must be ordered from smallest to largest. Set
`artifacts.cache.retentionDays` to change inactivity expiration. The standalone
server accepts corresponding `--cache-max-entry-bytes`,
`--cache-max-repository-bytes`, `--cache-max-total-bytes`, and
`--cache-retention-days` flags. Set `--cache-enabled=false` on both the
controller and service to disable caching outside Helm. Disabling
`artifacts.enabled` disables both services. In filesystem mode, size the PVC for retained
artifacts, caches, logs, and temporary upload space. In S3 mode, cache quotas
apply across all artifact replicas. Concurrent updates to different cache entries
can contend on the shared catalog, including when recording access for eviction.

BuildKit can use `--cache-from type=gha,version=2` and
`--cache-to type=gha,version=2,mode=max` with a Docker-capable Runner and a
Buildx driver supporting the `gha` backend. Use different `scope` values for
different images. The runner exports the runtime variables to shell steps.
Do not configure BuildKit's optional `ghtoken`/`repository` GitHub REST lookup
optimization: GitHub's REST API does not list Open Actions cache entries.
Cache export failures retain BuildKit's normal behavior; use `ignore-error=true`
if exports should be optional. Actions retain their own handling of misses,
service failures, `fail-on-cache-miss`, `lookup-only`, and `cache-hit` outputs.

GitHub REST cache management is not supported;
see [issue #41](https://github.com/kelos-dev/open-actions/issues/41).
The `cache-mode` inheritance rules for job calls to reusable workflows do not
apply because reusable-workflow job calls are not supported.

### Runner log retention

When the controller has `--artifact-service-url` configured, it enables log
archiving for jobs it starts. The runner uploads masked stdout, stderr, and
runner lifecycle records to that service in ordered chunks while also writing
to its container streams. Job-scoped artifact credentials authorize uploads;
the Console signs short-lived credentials that can read one job's archive.
Each WorkflowJob UID identifies its own archive, including rerun attempts.
Archiving uses the same secret masking and `::add-mask::` processing as container
output, following GitHub's
[log masking rules](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-commands#masking-a-value-in-a-log).

The service acknowledges chunks after syncing them to disk. Retrying an
identical chunk does not duplicate output. The runner uses a temporary spool
bounded to 4 MiB. While running, it sends at most one partial chunk per
one-second timer tick; full 256 KiB chunks can upload immediately. Smaller
remainders wait for the next tick or final flushing. A full spool pauses output
writes while uploads catch up,
with a 30-second limit on a wait without upload progress. Job timeout,
cancellation, or execution completion releases blocked output immediately.
If execution stops with a full spool, its buffered output continues uploading
within the retry and flush deadlines. Further output goes only to the container
streams, and the archive is marked incomplete because output was omitted.
The runner sends masked execution errors through the archive stream before
final flushing.
Setup failures, including incompatible job plans and missing input files, are
also archived. Failures before the uploader starts use one timestamped upload
bounded to 30 seconds and one chunk; oversized diagnostics are explicitly
truncated. Credential and loaded Project Secret values are masked.
Transient upload failures retry with backoff capped at five seconds, allowing
jobs to continue through artifact-service restarts. Each request has a
five-second timeout. Retries during execution are bounded by the job's execution
and cleanup deadline. Final flushing waits up to 30 seconds within that
deadline. Invalid or expired credentials, quota errors, spool
errors, or an exhausted deadline stop archiving
and are reported when the runner closes the archive. Container output and
subsequent steps, including cleanup, continue; an archive failure fails an
otherwise successful job after execution. Cancellation and timeout conclusions
remain intact. Abrupt runner or node loss can lose unacknowledged output.

Timed-out jobs remain readable in the Console even when their runner Pod has
been deleted. On graceful timeout, the runner attempts to flush the remaining
output and finalize the archive. If the Pod is forcibly terminated before
finalization, readers show all acknowledged output, including a final line without a newline, then report
that the archive is incomplete. If termination occurs before the first upload,
there is no archived output to recover.

Cancellation publishes a job's result before its runner finishes cleanup.
Followers continue waiting for cleanup output until the runner container stops,
or the five-minute cleanup allowance plus 30 seconds for flushing has elapsed
after cancellation. Snapshots return the output available while cleanup is
still running. If uploads stop without a final chunk, readers report that the
archive is incomplete.

`open-actions-artifact-server --log-retention-days` defaults to 7 and accepts
1 through 3650 days. Retention starts at the most recent upload and applies to
complete and incomplete archives. Expired output is unavailable immediately
and is removed on service startup and by hourly cleanup. `--max-log-bytes`
defaults to 1073741824 (1 GiB) of timestamped output per job.
`--max-log-chunks` defaults to 32768 chunk files per job and must be positive;
the completion record counts toward this limit. New chunks beyond either quota
are rejected with HTTP 413, while identical retries of stored chunks remain
valid. These limits are independent of artifact quotas and `retention-days`
inputs. The Helm values are `artifacts.logRetentionDays`,
`artifacts.maxLogBytes`, and `artifacts.maxLogChunks`.

Archives use the artifact service’s storage backend. With S3, each chunk
is an object in the bucket. With a PVC, size the volume for all retained
artifacts, caches, and logs, including encoded storage overhead. Each chunk uses
a separate file, so filesystem blocks and metadata consume capacity beyond `maxLogBytes`.
Steady low-volume output can create one chunk file per second, or about 21,600
files over six hours. Provision and monitor free filesystem inodes as well as
bytes (`df -i` and `df -h` on the mounted volume). Budget one inode per retained
chunk, plus job directories and artifact/cache files. For example, 300
ten-minute jobs per day retained for seven days can produce about 1.26 million
chunk files even when their output uses few bytes. The default `20Gi` PVC's
inode capacity depends on its filesystem and formatting; a byte-sized volume
alone does not ensure enough inodes. Exhausted inodes block log, artifact, and
cache writes and can cause job failures. Size inode capacity for the retained
job count and duration, or reduce retention; the per-job chunk cap does not
bound aggregate inode use across jobs. Increase `maxLogChunks` when supporting
longer jobs that need more per-second chunks.

Deleting a WorkflowRun removes its
Console log routes but leaves archive bytes until log retention expires.
`artifacts.enabled=false` disables archiving for jobs started afterward;
in filesystem mode, `artifacts.persistence.enabled=false` loses archives when the service Pod is
replaced. Existing jobs keep the log source selected when they were started.

For a manual installation, configure the Console with `--log-service-url` and
`--log-read-key-file` together. The Console and artifact server require the same
dedicated log-read key of at least 32 bytes; pass its path to the artifact server
with `--log-read-key-file` as well. The artifact server rejects a read key that
matches its artifact credential signing key. The Helm chart generates the
log-read key in `open-actions-log-read-auth`, mounts it in those two components,
and keeps the artifact signing key out of the Console's volumes. Configure an
external read-key Secret with `artifacts.logReadKeySecretName` and
`artifacts.logReadKeyKey`. Restart the Console and artifact workloads after rotating the read key. This rotation invalidates log-read
tokens without changing artifact credentials.

Archived logs have the same public read access as other Console logs; protect
the Console's ingress when workflow output is private. The CLI rejects login
redirects and unexpected response formats; use `--console-url` with a local
port-forward to access a Console behind browser-based authentication. Its HTTP
transport honors the standard proxy environment settings. Downloads carry
heartbeat records every 15 seconds while following queued or quiet jobs, and
completion and error records in the response body. The CLI emits only log
bytes, and reports an error if the completion record is missing. Gateways must
allow streaming responses with buffering disabled; `X-Accel-Buffering: no`
is sent by the Console.

When upgrading an installation, upgrade the artifact service and Console, then
update every Runner image to an archiving-capable runner binary before
upgrading the controller. A runner without archiving support cannot provide an
archive for a job that the controller starts with archiving enabled. Jobs
started without archiving continue reading retained Pod logs, whose history is
limited to the current kubelet log file, as documented by
[Kubernetes](https://kubernetes.io/docs/concepts/cluster-administration/logging/#log-rotation).

### Execution constraints

External actions must use the `node20`, `node24`, or composite runtime and be
available from the configured GitHub server. The default runner image pins Node
20.20.2 for `node20` actions and Node 24.19.0 for `node24` actions. Custom runner
images must provide the Node 20 executable as `node` and the Node 24 executable
as `node24` on `PATH`; execution fails before the first lifecycle hook when the
declared runtime is unavailable. They must also provide Git with support for
`merge-tree --write-tree` to run the default current-repository checkout for
ordinary pull requests. The controller and every runner that can execute its
plans must use Git versions that produce identical merge results; a mismatch
causes the runner's integration revision verification to fail. Composite
actions support Bash run steps and local or external action references. Composite
expressions cover inputs, step
outputs, selected GitHub and runner values, and environment variables.

Node, composite, and Bash steps can use Docker when assigned to a Runner with
`spec.execution.docker`. This capability supports tools such as kind but does
not add support for action metadata declaring `runs.using: docker`.

For webhook-backed events, `GITHUB_EVENT_PATH` contains the exact authenticated
GitHub payload, limited to 900,000 bytes, and `github.event` is decoded from the
same immutable snapshot. Synthetic `workflow_dispatch`, `schedule`, and
`workflow_call` runs use a bounded generated document containing their inputs,
schedule, repository identity, and supported event metadata.

When a WorkflowRun plans all its jobs together, the controller can store 2 to
16 job plans totaling up to 128 KiB in one immutable ConfigMap owned by the
WorkflowRun. Each runner mounts only its own plan as `job.json`. Single jobs,
larger groups and runs with deferred planning use one ConfigMap per job.
Runs that started creating individual plans keep that layout across upgrades.
Before downgrading to a controller that only reads individual plans, let runs
with shared plans finish. Such a controller cannot read those plans for
execution or OIDC authorization.

The controller emits job-plan version 11, and the runner accepts versions 1
through 11. When a release changes the job-plan version, update every Runner
`spec.execution.runner.image` to an image that accepts both the installed and
target controller versions before upgrading the controller. The received job-plan
version also determines the runner result version: plan versions 1 through 5
use result version 1, and plan versions 6 through 11 use result version 2. A
runner that accepts more than one plan version must emit the result version
assigned to that plan, not always the latest result version supported by the
runner binary. Integration
commit construction is part of this versioned contract; changing its merge
behavior or commit metadata requires a job-plan version transition.

Docker actions and service containers are not supported. Expressions outside the documented
fields and runtime contexts are rejected during planning or execution and are
never interpreted as literal values.
`WorkflowJob` resources are not retried or reassigned when a Runner is removed.
Completed native Jobs and runner Pods are retained with their WorkflowRun.
WorkflowRuns are retained indefinitely unless `spec.ttlSecondsAfterFinished` is
set. When that TTL expires, the WorkflowRun and its Jobs and Pods are deleted,
and their Console log routes become unavailable. Console reruns require the
original and latest WorkflowRuns to remain available. Selective reruns also
require the WorkflowJobs that provide the selected jobs' latest prerequisite
results and outputs. Archived logs follow the separate log retention policy.
For jobs started without archiving, kubelet log rotation and node retention
policies still limit available output.

## Webhook API

The webhook endpoint accepts only signed GitHub `POST` deliveries up to 900,000
bytes and requires exactly one configured project for the installation.
Supported deliveries return HTTP 202 with `{"accepted":true,"queued":true}`. Unsupported
event names return HTTP 202 with `{"accepted":true,"queued":false}`. For an
ordinary open pull request, the controller resolves the merge base and
constructs a deterministic integration commit from the base and head SHAs in
the signed webhook. It uses that commit to discover and plan workflows without
waiting for GitHub's mutable pull request merge ref. Ordinary fork pull
requests are accepted according to the Project's fork pull request policy;
conflicting pull requests without an integration revision are skipped.
Eligible `pull_request_target` workflows are discovered independently and load
only from the pull request's base branch in the base repository.
Invalid fork-controlled workflow definitions and fork candidate fan-out limit
violations skip the ordinary `pull_request` candidate without suppressing
independently discovered `pull_request_target` runs.

The endpoint queues `installation_repositories` additions and removals.
When the App subscribes to **Repository**, it also queues `repository`
events with action `created`, `deleted`, `edited`, `renamed`, or
`transferred`. These events refresh scheduled discovery and invalidate cached
default branches for the Project. They do not trigger workflows.

Queued deliveries are processed asynchronously.

Open Actions keeps a delivery record for 24 hours after processing
finishes to deduplicate retries of the same signed body, even when the delivery
ID changes. If discovery completes without starting any workflow runs, the
controller can remove the unused event Secret while keeping the delivery
record. Deliveries still pending when a controller takes over, or for which
run creation was attempted, retain their snapshots for the full replay
window. Snapshots shared by runs and reruns remain available as described in
[Resource metadata](#resource-metadata).
