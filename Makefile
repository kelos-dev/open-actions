REGISTRY ?= ghcr.io/kelos-dev
VERSION ?= latest
CONTROLLER_IMAGE ?= $(REGISTRY)/open-actions-controller:$(VERSION)
ARTIFACT_SERVER_IMAGE ?= $(REGISTRY)/open-actions-artifact-server:$(VERSION)
CONSOLE_IMAGE ?= $(REGISTRY)/open-actions-console:$(VERSION)
RUNNER_IMAGE ?= $(REGISTRY)/open-actions-runner:$(VERSION)
EXAMPLE_RUNNER_IMAGE ?= $(REGISTRY)/open-actions-runner-example:$(VERSION)
FIXTURE_IMAGE ?= $(REGISTRY)/open-actions-fixture:$(VERSION)
IMAGE_DIRS ?= cmd/open-actions-controller cmd/open-actions-artifact-server cmd/open-actions-console cmd/open-actions-runner
LOCAL_ARCH ?= $(shell go env GOARCH)
IMAGE_PLATFORMS ?= linux/$(LOCAL_ARCH)
IMAGE_ARCHES = $(shell echo "$(IMAGE_PLATFORMS)" | tr ',' '\n' | cut -d'/' -f2 | tr '\n' ' ')
PUSH ?= false
SOURCE_VERSION ?= $(VERSION)
TEST_PACKAGES ?= ./...
TEST_FLAGS ?=
E2E_PROCS ?= 1

LOCALBIN ?= $(shell pwd)/bin
GINKGO ?= $(LOCALBIN)/ginkgo

CONTROLLER_GEN_VERSION ?= v0.20.0
CONTROLLER_GEN := go run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION)
HELM_VERSION ?= v3.20.1
HELM := go run helm.sh/helm/v3/cmd/helm@$(HELM_VERSION)
CHART_DIR := internal/manifests/charts/open-actions
CHART_CRD_DIR := $(CHART_DIR)/files/crds
CHART_REGISTRY ?= oci://ghcr.io/kelos-dev/charts
RELEASE_PLATFORMS ?= linux/amd64 linux/arm64 darwin/amd64 darwin/arm64

.PHONY: test-oidc-conformance test-cache-conformance all build fmt generate manifests update verify verify-chart test image manifest release-binaries release-chart publish-chart test-e2e ginkgo

all: build

build: $(LOCALBIN)
	CGO_ENABLED=0 go build -trimpath -o $(LOCALBIN)/ ./$(or $(WHAT),cmd/...)

fmt:
	gofmt -w $$(find api cmd hack internal test -name '*.go' -type f)

generate:
	$(CONTROLLER_GEN) object paths=./api/...

manifests:
	mkdir -p $(CHART_CRD_DIR)
	rm -f $(CHART_CRD_DIR)/*.yaml
	$(CONTROLLER_GEN) crd paths=./api/... output:crd:artifacts:config=$(CHART_CRD_DIR)

update: fmt generate manifests
	go mod tidy

verify:
	@test -z "$$(gofmt -l $$(find api cmd hack internal test -name '*.go' -type f))"
	go mod tidy
	git diff --exit-code -- go.mod go.sum
	$(CONTROLLER_GEN) object paths=./api/...
	$(MAKE) manifests
	git diff --exit-code -- api/v1alpha1/zz_generated.deepcopy.go $(CHART_CRD_DIR)
	$(MAKE) verify-chart
	go vet ./...

verify-chart:
	$(HELM) lint $(CHART_DIR)
	@set -e; \
		rendered=$$(mktemp); \
		trap 'rm -f "$$rendered"' EXIT; \
		$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system >"$$rendered"; \
		test "$$(grep -c '^kind: CustomResourceDefinition$$' "$$rendered")" -eq 5; \
		$(HELM) template open-actions $(CHART_DIR) --namespace team-ci --values config/namespace-scoped.yaml >"$$rendered"; \
		if grep -E '^kind: (ClusterRole|ClusterRoleBinding|CustomResourceDefinition|Namespace)$$|^  name: open-actions-webhook$$' "$$rendered"; then \
			echo "Unexpected resource in namespace-scoped installation" >&2; \
			exit 1; \
		fi
	@set -e; \
		stage=$$(mktemp -d); \
		trap 'rm -rf "$$stage"' EXIT; \
		parent="$$stage/parent"; \
		mkdir -p "$$parent/charts"; \
		printf '%s\n' 'apiVersion: v2' 'name: parent' 'version: 0.1.0' \
			'dependencies:' '  - name: open-actions' '    version: "*"' >"$$parent/Chart.yaml"; \
		cp -R $(CHART_DIR) "$$parent/charts/"; \
		$(HELM) template parent "$$parent" >"$$stage/rendered"; \
		grep -q '^kind: ClusterRole$$' "$$stage/rendered"; \
		$(HELM) template parent "$$parent" --namespace team-ci --set global.imageRegistry=registry.example \
			--set open-actions.namespaceScoped=true --set 'open-actions.imagePullSecrets[0].name=registry-credentials' >"$$stage/rendered"; \
		grep -q '^kind: Role$$' "$$stage/rendered"; \
		grep -q '^ *- name: registry-credentials$$' "$$stage/rendered"; \
		if $(HELM) template parent "$$parent" --set open-actions.namespaceScope=true >/dev/null 2>&1; then \
			echo "Helm accepted an unknown Open Actions subchart value" >&2; \
			exit 1; \
		fi
	@if $(HELM) template open-actions $(CHART_DIR) --set global=invalid >/dev/null 2>&1; then \
		echo "Helm accepted a non-object global value" >&2; \
		exit 1; \
	fi
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --values config/e2e/values.yaml >/dev/null
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set-string controller.resources.requests.cpu=125m --set-string artifacts.resources.limits.memory=512Mi --set-string console.resources.limits.cpu=2 >/dev/null
	@if $(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set console.resources.limits.cpu=2 >/dev/null 2>&1; then \
		echo "Helm accepted a non-string container resource quantity" >&2; \
		exit 1; \
	fi
	$(HELM) template open-actions $(CHART_DIR) --namespace team-ci --set 'imagePullSecrets[0].name=registry-credentials' >/dev/null
	@if $(HELM) template open-actions $(CHART_DIR) --set 'imagePullSecrets[0].name=invalid/name' >/dev/null 2>&1; then \
		echo "Helm accepted an invalid image pull Secret name" >&2; \
		exit 1; \
	fi
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set console.publicURL=https://actions.example >/dev/null
	$(HELM) template open-actions $(CHART_DIR) --namespace team-ci --values config/namespace-scoped.yaml --set controller.eventsEnabled=false >/dev/null
	@if $(HELM) template open-actions $(CHART_DIR) --set-string controller.eventsEnabled=false >/dev/null 2>&1; then \
		echo "Helm accepted a non-boolean controller Event setting" >&2; \
		exit 1; \
	fi
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set console.allowAnonymousWorkflowRuns=true >/dev/null
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set console.allowAnonymousWorkflowRuns=null >/dev/null
	@if $(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set-string console.allowAnonymousWorkflowRuns=true >/dev/null 2>&1; then \
		echo "Helm accepted a non-boolean anonymous workflow run setting" >&2; \
		exit 1; \
	fi
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set controller.oidc.issuer=https://oidc.example --set controller.oidc.signingKeySecretName=issuer-key --set 'controller.oidc.audiences[0]=sts.example' >/dev/null
	@if $(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set controller.oidc.issuer=https://oidc.example >/dev/null 2>&1; then \
		echo "Helm accepted an incomplete OIDC configuration" >&2; \
		exit 1; \
	fi
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set controller.maxJobTimeout=1h30m >/dev/null
	@if $(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set controller.maxJobTimeout=90s >/dev/null 2>&1; then \
		echo "Helm accepted a maximum job timeout that is not a whole number of minutes" >&2; \
		exit 1; \
	fi
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set controller.workflowRunTTLSecondsAfterFinished=604800 >/dev/null
	@if $(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set controller.workflowRunTTLSecondsAfterFinished=-1 >/dev/null 2>&1; then \
		echo "Helm accepted a negative WorkflowRun TTL" >&2; \
		exit 1; \
	fi
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set console.secretName=open-actions-console-auth >/dev/null
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set console.enabled=false >/dev/null
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set artifacts.signingKeySecretName=open-actions-artifact-auth --set artifacts.logReadKeySecretName=open-actions-log-read-auth >/dev/null
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set artifacts.persistence.existingClaim=open-actions-artifacts >/dev/null
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set artifacts.s3.enabled=true --set artifacts.s3.endpoint=https://objects.example --set artifacts.s3.bucket=ci-artifacts --set artifacts.s3.credentialsSecretName=s3-access >/dev/null
	@if $(HELM) template open-actions $(CHART_DIR) --set artifacts.s3.enabled=true >/dev/null 2>&1; then \
		echo "Helm accepted S3 storage without endpoint, bucket and credentials" >&2; \
		exit 1; \
	fi
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set artifacts.persistence.enabled=false >/dev/null
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set artifacts.cache.enabled=false >/dev/null
	@if $(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set artifacts.cache.maxRepositoryBytes=1 >/dev/null 2>&1; then \
		echo "Helm accepted unordered cache limits" >&2; \
		exit 1; \
	fi
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set artifacts.enabled=false >/dev/null
	@if $(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set console.publicURL= >/dev/null 2>&1; then \
		echo "Helm accepted an enabled Console without a public URL" >&2; \
		exit 1; \
	fi
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set service.type=NodePort --set service.nodePort=30082 >/dev/null
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set service.type=LoadBalancer --set console.service.type=LoadBalancer >/dev/null
	$(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set service.type=LoadBalancer --set service.nodePort=30082 --set console.service.type=LoadBalancer --set console.service.nodePort=30083 >/dev/null
	@if $(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set service.type=ClusterIP --set service.nodePort=30082 >/dev/null 2>&1; then \
		echo "Helm accepted service.nodePort for a ClusterIP Service" >&2; \
		exit 1; \
	fi
	@if $(HELM) template open-actions $(CHART_DIR) --namespace open-actions-system --set console.service.type=ClusterIP --set console.service.nodePort=30083 >/dev/null 2>&1; then \
		echo "Helm accepted console.service.nodePort for a ClusterIP Service" >&2; \
		exit 1; \
	fi

test:
	CGO_ENABLED=$(if $(findstring -race,$(TEST_FLAGS)),1,$(shell go env CGO_ENABLED)) go test $(TEST_FLAGS) $(TEST_PACKAGES)

# Requires gh, Git, and Node.js.
test-oidc-conformance:
	$(MAKE) test TEST_PACKAGES=./internal/runner TEST_FLAGS='-tags=oidcconformance -run TestGoogleAuthOIDC -count=1 -v'

# Requires gh, Node.js, npm, Go, GNU tar, and a Docker daemon with Buildx for layer caching.
test-cache-conformance:
	$(MAKE) test TEST_PACKAGES=./internal/artifact TEST_FLAGS='-tags=cacheconformance -run TestCacheConformance -count=1 -timeout=15m -v'

image:
	@set -e; for dir in $(or $(WHAT),$(IMAGE_DIRS)); do \
		set --; \
		case "$${dir#./}" in \
			cmd/open-actions-controller) image="$(CONTROLLER_IMAGE)" ;; \
			cmd/open-actions-artifact-server) image="$(ARTIFACT_SERVER_IMAGE)" ;; \
			cmd/open-actions-console) image="$(CONSOLE_IMAGE)" ;; \
			cmd/open-actions-runner) image="$(RUNNER_IMAGE)" ;; \
			examples/runner) image="$(EXAMPLE_RUNNER_IMAGE)"; set -- --build-arg "OPEN_ACTIONS_RUNNER_IMAGE=$(RUNNER_IMAGE)" ;; \
			test/fixture/github) image="$(FIXTURE_IMAGE)" ;; \
			*) echo "unsupported image path: $$dir" >&2; exit 1 ;; \
		esac; \
		docker build "$$@" -f "$${dir#./}/Dockerfile" -t "$$image" .; \
		if [ "$(PUSH)" = true ]; then docker push "$$image"; fi; \
	done

manifest:
	@set -e; for dir in $(or $(WHAT),$(IMAGE_DIRS)); do \
		name=$$(basename "$$dir"); \
		sources=""; \
		for arch in $(IMAGE_ARCHES); do \
			sources="$$sources $(REGISTRY)/$$name:$(SOURCE_VERSION)-$$arch"; \
		done; \
		docker buildx imagetools create \
			-t "$(REGISTRY)/$$name:$(VERSION)" $$sources; \
	done

release-binaries: $(LOCALBIN)
	@set -e; artifacts=""; for platform in $(RELEASE_PLATFORMS); do \
		os=$${platform%/*}; \
		arch=$${platform#*/}; \
		GOOS=$$os GOARCH=$$arch $(MAKE) build WHAT=cmd/open-actions; \
		mv $(LOCALBIN)/open-actions "$(LOCALBIN)/open-actions-$$os-$$arch"; \
		artifacts="$$artifacts open-actions-$$os-$$arch"; \
	done; \
	cd $(LOCALBIN) && shasum -a 256 $$artifacts > checksums.txt

release-chart: $(LOCALBIN)
	@set -e; \
		chart_version=$(patsubst v%,%,$(VERSION)); \
		stage=$$(mktemp -d); \
		trap 'rm -rf "$$stage"' EXIT; \
		cp -R $(CHART_DIR) "$$stage/open-actions"; \
		test "$$(grep -c 'tag: latest' "$$stage/open-actions/values.yaml")" -eq 3; \
		perl -pi -e 's/tag: latest/tag: $(VERSION)/g' "$$stage/open-actions/values.yaml"; \
		test "$$(grep -c 'tag: $(VERSION)' "$$stage/open-actions/values.yaml")" -eq 3; \
		$(HELM) package "$$stage/open-actions" \
			--version "$$chart_version" \
			--app-version "$(VERSION)" \
			--destination $(LOCALBIN)

publish-chart: release-chart
	$(HELM) push "$(LOCALBIN)/open-actions-$(patsubst v%,%,$(VERSION)).tgz" $(CHART_REGISTRY)

test-e2e: ginkgo ## Run e2e tests against an installed control plane.
	$(GINKGO) -v --tags=e2e --timeout 30m --procs=$(E2E_PROCS) ./test/e2e/...

ginkgo: $(GINKGO)

$(GINKGO): $(LOCALBIN)
	test -s $(GINKGO) || GOBIN=$(LOCALBIN) go install github.com/onsi/ginkgo/v2/ginkgo

$(LOCALBIN):
	mkdir -p $(LOCALBIN)
