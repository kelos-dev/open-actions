# Open Actions Helm Chart

Install or upgrade Open Actions with custom values:

```console
open-actions install --values values.yaml
```

By default the chart installs the controller, artifact service, Console, and the Open Actions CRDs.
CRDs carry the `helm.sh/resource-policy: keep` annotation so uninstalling the
release does not delete Open Actions resources.

When using Open Actions as a dependency, set values under `open-actions` in
the parent chart, for example `open-actions.imagePullSecrets`. The chart
accepts Helm's `global` object but ignores its contents.

Set `namespaceScoped=true` to use an existing release namespace with
platform-managed CRDs. The chart then omits CRDs, uses Roles and RoleBindings,
and scopes the controller and Console to that namespace. The CLI enables
this mode with `open-actions install --namespace NAME`. See the
[single-namespace installation guide](../../../../README.md#install-in-one-existing-namespace)
for minimal schemas and operation without GitHub webhooks.

The controller records Kubernetes Events by default. Set
`controller.eventsEnabled=false` to disable warning and leader election Events
and omit the `create` and `patch` permissions for Events in both the core and
`events.k8s.io` API groups from the Role or ClusterRole. Leader election still
uses a Lease. GitHub webhooks and workflow triggers are unaffected.

To pull the controller, artifact server, and Console images from private
registries, reference existing pull Secrets in the release namespace.

```yaml
imagePullSecrets:
  - name: registry-credentials
```

Configure runner Pods separately with `Runner.spec.execution.imagePullSecrets`.

The default Console URL supports access through `kubectl port-forward
service/open-actions-console 8080:80 --namespace open-actions-system`. Set
`console.publicURL` to the public HTTPS origin when exposing the Service. The
Console serves Project and workflow metadata, workflow variable values,
workflow file snapshots, and runner Pod logs without authentication, so expose
it only to the intended audience. The chart creates
and preserves an administrator token in the `open-actions-console-auth` Secret.
Retrieve the `token` key and enter it on the Console login page to manage
Project secrets and variables across watched namespaces and initiate manual
workflow runs.
The Console uses its own Deployment and ServiceAccount with read access to
workflow resources, create access to WorkflowRuns, and get, create, and update
access to Secrets and ConfigMaps across watched namespaces. It can read Secrets so it
can use each selected Project's GitHub App private key to resolve repository
identity before creating a manual run. Set
`console.enabled=false` to omit the Console. Set `console.secretName` to mount
an externally managed Secret from the release namespace instead;
`console.tokenKey` selects its token key.

Set `console.allowAnonymousWorkflowRuns=true` to allow anyone with Console
access to manually dispatch workflows and rerun all jobs, failed jobs, or an
individual job with its dependents from completed workflows. Visitors can choose
the repository, revision, and inputs for manual dispatch. The option defaults to
`false` and applies across
namespaces. Use it only for a trusted audience: workflows consume runner
capacity and may deploy or publish with configured credentials. Cancellation,
approval, and secret and variable management still require sign-in. See the
[Console reference](../../../../docs/reference.md#controller-and-console) for the
access policies and their differences from GitHub permissions.

To enable [job identity tokens](../../../../docs/reference.md#openid-connect-for-workflow-jobs),
set `controller.oidc.issuer`, `controller.oidc.signingKeySecretName`, and
`controller.oidc.audiences` together. The Secret must contain a dedicated RSA
private key in `signing-key`. Configure HTTPS routing and cloud trust before
running jobs with `id-token: write` or `write-all`.

Generated WorkflowRuns omit `spec.ttlSecondsAfterFinished` by default and are
retained indefinitely. Set `controller.workflowRunTTLSecondsAfterFinished` to
populate that field on new runs. For example, `604800` retains each new run for
seven days after completion; `0` makes a run eligible for deletion immediately
after completion. Changing the chart value does not alter existing runs.
Completed native Jobs and runner Pods are retained with their WorkflowRun so
their logs remain available. Deleting an expired WorkflowRun also deletes its
owned WorkflowJobs and execution resources.

The artifact service also provides workflow caching. `artifacts.cache.enabled`
defaults to `true`; set it to `false` to disable cache credentials and endpoints.
`artifacts.cache.maxEntryBytes`, `maxRepositoryBytes`, and `maxTotalBytes` each
default to 10 GiB and must be ordered by entry, repository, and total. Entries
expire after `artifacts.cache.retentionDays` days without access (default 7),
and finalized entries are evicted in least-recently-used order under capacity
pressure. These limits are separate from artifact quotas. In filesystem mode, size the PVC
for both services and temporary upload space. See the
[cache reference](../../../../docs/reference.md#workflow-caches) for supported
clients, scope rules, and configuration.

By default the internal artifact service runs as a one-replica
StatefulSet. Its volume claim template provisions persistent
storage for content and metadata and retains the claim when the StatefulSet is
deleted or scaled down. The StatefulSet replaces its only Pod sequentially;
its headless Service governs Pod identity, while workflow jobs use the separate
`open-actions-artifacts` ClusterIP Service. Controller rollouts do not interrupt
artifact traffic. The artifact service has no Kubernetes API access and does
not mount a service account token. Set
`artifacts.persistence.existingClaim` to mount a claim managed outside the
StatefulSet; that claim must be writable by the artifact Pod's supplemental
group `65532`. Size the volume for all artifacts and job logs retained across
Projects and attempts; `artifacts.maxRunBytes` is a per-attempt quota, not a volume-wide
quota. Storage administrators and principals that can mount or snapshot the
claim can read artifact content. Use storage-class encryption and access
controls appropriate for workflow output.

For high availability, set `artifacts.s3.enabled=true`, supply a bucket, endpoint,
and credentials Secret, and set `artifacts.s3.replicas` to two or more. Each
artifact Pod uses local scratch space and shares artifacts, caches, and
logs through the bucket. See the [storage requirements and cutover instructions](../../../../docs/reference.md#artifact-storage).

The controller signs job credentials for each job's effective execution timeout
plus startup and cleanup allowances, and the artifact service validates them
with a shared key. The chart generates the key in
`open-actions-artifact-auth` by default and reuses it across upgrades. Set
`artifacts.signingKeySecretName` to mount an externally managed Secret and
`artifacts.signingKeyKey` to select its key, which must contain at least 32
bytes. Readers of that key can mint artifact credentials. Restart the
controller and artifact workloads after rotating an
external key; credentials signed with the previous key stop working.

Runner logs are uploaded continuously after secret masking and stored on the
configured storage backend, independently of kubelet rotation. The Console reads archives
using a dedicated log-read key shared with the artifact server; the CLI
downloads them through the Console. The chart generates this key in
`open-actions-log-read-auth`. Configure `artifacts.logReadKeySecretName` and
`artifacts.logReadKeyKey` to supply an external key of at least 32 bytes. This
key must differ from the artifact signing key. The Console mounts only the
log-read key for log access. Restart the Console and artifact service when
rotating this key.
`artifacts.logRetentionDays` defaults to 7 days after the last upload, including
incomplete jobs, and `artifacts.maxLogBytes` defaults to 1 GiB per job.
`artifacts.maxLogChunks` caps each job at 32,768 chunks, including its
completion record. Account for encoded storage overhead and, in filesystem mode,
inode capacity across all retained jobs when sizing the volume. Steady output can
create one file per second; inode exhaustion blocks logs, artifacts, and caches
even when free bytes remain. Monitor both `df -i` and `df -h`. See
[runner log retention](../../../../docs/reference.md#runner-log-retention) for
failure behavior, manual configuration, and upgrade order.

In filesystem mode, `artifacts.persistence.enabled=false` replaces the claim with an `emptyDir`.
That setting is suitable for disposable test clusters only because an artifact
Pod replacement loses artifacts and archived logs. `artifacts.enabled=false`
omits the artifact Service and disables artifact runtime credentials and log
archiving for jobs.

Set each component's `resources.requests` and `resources.limits` in the values
file passed to `open-actions install`. Resource lists accept Kubernetes resource
names, including extended resources. Resource quantities must be strings; quote
integer values such as `cpu: "2"`:

```yaml
controller:
  resources:
    requests:
      cpu: 100m
      memory: 128Mi
    limits:
      cpu: "2"
      memory: 512Mi
```

## Values

| Value | Default | Description |
| --- | --- | --- |
| `namespaceScoped` | `false` | Use only the release namespace and externally managed CRDs |
| `imagePullSecrets` | `[]` | Pull Secret references for the controller, artifact server, and Console Pods |
| `controller.githubWebhookEnabled` | `true` | Run the GitHub webhook listener and delivery controller and create the webhook Service |
| `controller.eventsEnabled` | `true` | Record Kubernetes Events and grant the controller permission to create and patch them |
| `controller.replicas` | `1` | Controller replica count |
| `controller.image.repository` | `ghcr.io/kelos-dev/open-actions-controller` | Controller image repository |
| `controller.image.tag` | `latest` | Controller image tag |
| `controller.image.pullPolicy` | `IfNotPresent` | Kubernetes image pull policy |
| `controller.githubAPIURL` | `https://api.github.com/` | Base URL for the GitHub API |
| `controller.githubServerURL` | `https://github.com` | GitHub web-server URL exposed to workflows |
| `controller.actionCloneBaseURL` | `""` | Base URL used to clone external action repositories; defaults to `controller.githubServerURL` when empty |
| `controller.workers` | `4` | Maximum concurrent reconciliations per controller. Must be a positive integer. |
| `controller.maxJobTimeout` | `6h` | Maximum execution timeout available to workflow jobs, expressed in whole hours and minutes such as `1h30m`; longer `timeout-minutes` values are capped |
| `controller.workflowRunTTLSecondsAfterFinished` | `null` | Default `spec.ttlSecondsAfterFinished` for generated WorkflowRuns; `null` retains them indefinitely |
| `controller.resources` | CPU `50m`/`1`, memory `64Mi`/`256Mi` | Kubernetes resource requests and limits for the controller container |
| `artifacts.enabled` | `true` | Deploy the internal artifact service and issue job-scoped runtime credentials |
| `artifacts.image.repository` | `ghcr.io/kelos-dev/open-actions-artifact-server` | Artifact service image repository |
| `artifacts.image.tag` | `latest` | Artifact service image tag |
| `artifacts.image.pullPolicy` | `IfNotPresent` | Artifact service image pull policy |
| `artifacts.signingKeySecretName` | `""` | Existing credential signing Secret; the chart creates `open-actions-artifact-auth` when empty |
| `artifacts.signingKeyKey` | `signing-key` | Secret key containing at least 32 bytes of signing material |
| `artifacts.logReadKeySecretName` | `""` | Existing log-read signing Secret; the chart creates `open-actions-log-read-auth` when empty |
| `artifacts.logReadKeyKey` | `read-key` | Secret key containing at least 32 bytes of independent log-read signing material |
| `artifacts.defaultRetentionDays` | `7` | Retention used when an upload omits `retention-days` |
| `artifacts.maxRetentionDays` | `30` | Maximum accepted artifact retention and value exposed to upload actions |
| `artifacts.logRetentionDays` | `7` | Log retention in days after the last upload; applies to complete and incomplete jobs |
| `artifacts.maxLogBytes` | `1073741824` | Maximum timestamped log output bytes per job |
| `artifacts.maxLogChunks` | `32768` | Maximum archived chunk files per job, including the completion record |
| `artifacts.maxFileBytes` | `1073741824` | Maximum uncompressed size of one file |
| `artifacts.maxArtifactBytes` | `2147483648` | Maximum stored and total uncompressed size of one artifact |
| `artifacts.maxRunBytes` | `10737418240` | Maximum stored artifact bytes in one WorkflowRun attempt |
| `artifacts.cache.enabled` | `true` | Enable the v1 and v2 workflow cache service and job-scoped cache credentials |
| `artifacts.cache.maxEntryBytes` | `10737418240` | Maximum stored bytes in one cache entry |
| `artifacts.cache.maxRepositoryBytes` | `10737418240` | Maximum cache bytes per Project and repository; must be at least `artifacts.cache.maxEntryBytes` |
| `artifacts.cache.maxTotalBytes` | `10737418240` | Maximum cache bytes across all Projects; must be at least `artifacts.cache.maxRepositoryBytes` |
| `artifacts.cache.retentionDays` | `7` | Expire finalized cache entries after this many days without access |
| `artifacts.resources` | CPU `50m`/`1`, memory `64Mi`/`256Mi` | Kubernetes resource requests and limits for the artifact server container |
| `artifacts.s3.enabled` | `false` | Use an S3-compatible bucket for artifacts, caches, and archived logs |
| `artifacts.s3.replicas` | `1` | Artifact Deployment replicas in S3 mode |
| `artifacts.s3.endpoint` | `""` | Path-style S3 endpoint origin |
| `artifacts.s3.region` | `us-east-1` | Region used to sign S3 requests |
| `artifacts.s3.bucket` | `""` | Existing bucket |
| `artifacts.s3.prefix` | `open-actions` | Exclusive object key prefix for this installation |
| `artifacts.s3.credentialsSecretName` | `""` | Existing Secret with `access-key` and `secret-key` entries |
| `artifacts.persistence.enabled` | `true` | Use StatefulSet-managed persistent storage instead of an ephemeral `emptyDir` |
| `artifacts.persistence.existingClaim` | `""` | Existing claim to mount instead of creating one from the StatefulSet volume claim template |
| `artifacts.persistence.storageClass` | `null` | Storage class for the StatefulSet-managed claim; `null` uses the cluster default |
| `artifacts.persistence.accessModes` | `[ReadWriteOnce]` | Access modes for the StatefulSet-managed claim |
| `artifacts.persistence.size` | `20Gi` | Requested capacity for the StatefulSet-managed claim |
| `console.enabled` | `true` | Deploy the Open Actions Console; its ServiceAccount can read, create, and update every Secret and ConfigMap in the cluster |
| `console.allowAnonymousWorkflowRuns` | `false` | Allow anyone with Console access to manually dispatch and rerun workflows without signing in |
| `console.replicas` | `1` | Console replica count |
| `console.publicURL` | `http://localhost:8080` | Public Console URL used by GitHub commit-status links |
| `console.secretName` | `""` | Existing Console administrator Secret; the chart creates `open-actions-console-auth` when empty |
| `console.tokenKey` | `token` | Secret key containing the Console administrator token |
| `console.image.repository` | `ghcr.io/kelos-dev/open-actions-console` | Console image repository |
| `console.image.tag` | `latest` | Console image tag |
| `console.image.pullPolicy` | `IfNotPresent` | Console image pull policy |
| `console.resources` | CPU `50m`/`1`, memory `64Mi`/`256Mi` | Kubernetes resource requests and limits for the Console container |
| `console.service.type` | `ClusterIP` | Console Service type (`ClusterIP`, `NodePort`, or `LoadBalancer`) |
| `console.service.nodePort` | `null` | Fixed Console node port for a `NodePort` or `LoadBalancer` Service |
| `service.type` | `ClusterIP` | Webhook Service type (`ClusterIP`, `NodePort`, or `LoadBalancer`) |
| `service.nodePort` | `null` | Fixed webhook node port for a `NodePort` or `LoadBalancer` Service |
