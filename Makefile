# Define the directory containing the charts
CHARTS_DIR := ./charts

# Define the registry and image tagging
REGISTRY     ?= ghcr.io/moirai-internal
TAG          ?= $(GIT_TAG)
ARCH         ?= linux/amd64
MANAGER_IMG  ?= $(REGISTRY)/ome-manager:$(TAG)
ALFRED_IMG   ?= $(REGISTRY)/alfred:$(TAG)

# Git version and commit information for build
version_pkg = sigs.k8s.io/ome/pkg/version
GIT_TAG ?= $(shell git describe --tags --dirty --always)
LD_FLAGS += -X '$(version_pkg).GitVersion=$(GIT_TAG)'
LD_FLAGS += -X '$(version_pkg).GitCommit=$(shell git rev-parse HEAD)'

# Get the currently used Golang install path (in GOPATH/bin, unless GOBIN is set)
ifeq (,$(shell go env GOBIN))
	GOBIN=$(shell go env GOPATH)/bin
else
	GOBIN=$(shell go env GOBIN)
endif

# Go command configurations
GO_CMD ?= go
GO_FMT ?= gofmt
# Use go.mod go version as a single source of truth for the Go version
GO_VERSION := $(shell awk '/^go /{print $$2}' go.mod|head -n1)

# Go build cache configuration
# Only use custom cache when CUSTOM_GO_CACHE is set to avoid conflicts with CI caching
ifdef CUSTOM_GO_CACHE
GOCACHE ?= $(shell pwd)/.cache/go-build
GOMODCACHE ?= $(shell pwd)/.cache/go-mod
export GOCACHE
export GOMODCACHE

# Ensure cache directories exist
$(shell mkdir -p $(GOCACHE) $(GOMODCACHE))
endif

# Determine Docker build command (use nerdctl if available)
DOCKER_BUILD_CMD ?= docker

# Check if nerdctl is available and use it if it exists
ifeq ($(shell command -v nerdctl 2> /dev/null),)
    # nerdctl not found, using docker (already set above)
else
    DOCKER_BUILD_CMD = nerdctl
endif

# Enable Docker BuildKit for cache mounts
export DOCKER_BUILDKIT=1

# CRD Options
CRD_OPTIONS ?= "crd:maxDescLen=0"

# Self-signed CA configuration
OME_ENABLE_SELF_SIGNED_CA ?= false

# Kubernetes version of the envtest control-plane assets (kube-apiserver, etcd).
# .envtest-k8s-version is the single source of truth for the test targets.
ENVTEST_K8S_VERSION ?= $(strip $(shell cat $(CURDIR)/.envtest-k8s-version))
ifeq ($(ENVTEST_K8S_VERSION),)
$(error cannot read .envtest-k8s-version)
endif
# .kueue-crd-version names the Kueue version that `make kueue-install` renders
# for the KIND suites that run Kueue in the cluster.
KUEUE_CRD_VERSION ?= $(strip $(shell cat $(CURDIR)/.kueue-crd-version))
ifeq ($(KUEUE_CRD_VERSION),)
$(error cannot read .kueue-crd-version)
endif

# Image configuration for success and error scenarios
SUCCESS_200_ISVC_IMG ?= success-200-isvc
ERROR_404_ISVC_IMG ?= error-404-isvc

# Local binary installation path
LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p $(LOCALBIN)

# CPU/Memory limits for controller-manager
OME_CONTROLLER_CPU_LIMIT ?= 100m
OME_CONTROLLER_MEMORY_LIMIT ?= 300Mi
$(shell perl -pi -e 's/cpu:.*/cpu: $(OME_CONTROLLER_CPU_LIMIT)/' config/default/manager_resources_patch.yaml)
$(shell perl -pi -e 's/memory:.*/memory: $(OME_CONTROLLER_MEMORY_LIMIT)/' config/default/manager_resources_patch.yaml)


# By default, wait for the OME controller pod to become ready
WAIT_FOR_CONTROLLER ?= true

.PHONY: all
all: test ## 🎯 Run all tests
	@echo "🎯 Running all tests..."

##@ General

# The help target prints out all targets with their descriptions organized
# beneath their categories. The categories are represented by '##@' and the
# target descriptions by '##'. The awk command is responsible for reading the
# entire set of makefiles included in this invocation, looking for lines of the
# file as xyz: ## something, and then pretty-format the target and help. Then,
# if there's a line with ##@ something, that gets pretty-printed as a category.
# More info on the usage of ANSI control characters for terminal formatting:
# https://en.wikipedia.org/wiki/ANSI_escape_code#SGR_parameters
# More info on the awk command:
# http://linuxcommand.org/lc3_adv_awk.php

##@ 📚 Documentation
.PHONY: help
help: ## 📖 Display this help
	@awk 'BEGIN {FS = ":.*##"; printf "\n📚 Usage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-25s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

.PHONY: docs-drift
docs-drift: ## 📚 Report Hugo pages that changed since website/ rewrote them
	@$(GO_CMD) run ./hack/docs-drift

.PHONY: generate-apiref
generate-apiref: genref ## 📚 Generate API reference documentation
	@echo "📚 Generating API reference documentation..."
	@cd $(PROJECT_DIR)/hack/genref/ && $(GENREF) -o $(PROJECT_DIR)/site/content/en/docs/reference
	@echo "✅ API reference documentation generated"

.PHONY: docs-examples
docs-examples: envtest ## 📚 Check the website's YAML examples against the CRDs
	@KUBEBUILDER_ASSETS="$(shell $(ENVTEST) use $(ENVTEST_K8S_VERSION) -p path)" \
		$(GO_CMD) run ./hack/docs-examples

include Makefile-deps.mk

##@ 🛠️  Development

.PHONY: manifests
manifests: controller-gen yq ## 📄 Generate WebhookConfiguration, ClusterRole and CustomResourceDefinition objects.
	@echo "\n📦 Kubernetes Manifest Generation Starting..."

	@echo "\n🔧 Step 1: Generating CRD manifests..."
	@$(CONTROLLER_GEN) $(CRD_OPTIONS) paths=./pkg/apis/ome/... output:crd:dir=config/crd/full
	@echo "✅ CRD manifests generated"

	@echo "\n🔑 Step 2: Generating RBAC manifests..."
	@$(CONTROLLER_GEN) rbac:roleName=ome-manager-role paths=./pkg/controller/... output:rbac:artifacts:config=config/rbac
	@echo "✅ RBAC manifests generated"

	@echo "\n📝 Step 3: Generating object boilerplate..."
	@$(CONTROLLER_GEN) object:headerFile="hack/boilerplate.go.txt" paths=./pkg/apis/ome/v1beta1
	@echo "✅ Object boilerplate generated"

	@echo "\n🔄 Step 4: Applying CRD fixes and modifications..."
	@echo "  • Fixing stored versions..."
	@perl -pi -e 's/storedVersions: null/storedVersions: []/g' config/crd/full/ome.io_inferenceservices.yaml
	@echo "  • Fixing conditions..."
	@perl -pi -e 's/conditions: null/conditions: []/g' config/crd/full/ome.io_inferenceservices.yaml
	@echo "  • Updating type definitions..."
	@perl -pi -e 's/Any/string/g' config/crd/full/ome.io_inferenceservices.yaml
	@echo "  • Updating framework properties..."
	@$(YQ) 'del(.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.*.properties.*.required)' -i config/crd/full/ome.io_inferenceservices.yaml
	@echo "  • Removing ephemeralContainers from every pod schema..."
	@# Pod templates may not carry ephemeral containers (the API server rejects
	@# them on create), so every embedded copy of the schema only adds size.
	@for crd in inferenceservices servingruntimes clusterservingruntimes inferencereplicas; do \
	  $(YQ) 'del(.. | .ephemeralContainers?)' -i config/crd/full/ome.io_$$crd.yaml; \
	done
	@echo "  • Updating probe configurations..."
	@$(YQ) 'del(.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.*.properties.*.properties.readinessProbe.properties.httpGet.required)' -i config/crd/full/ome.io_inferenceservices.yaml
	@$(YQ) 'del(.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.*.properties.*.properties.livenessProbe.properties.httpGet.required)' -i config/crd/full/ome.io_inferenceservices.yaml
	@$(YQ) 'del(.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.*.properties.*.properties.readinessProbe.properties.tcpSocket.required)' -i config/crd/full/ome.io_inferenceservices.yaml
	@$(YQ) 'del(.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.*.properties.*.properties.livenessProbe.properties.tcpSocket.required)' -i config/crd/full/ome.io_inferenceservices.yaml
	@$(YQ) 'del(.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.*.properties.containers.items.properties.livenessProbe.properties.httpGet.required)' -i config/crd/full/ome.io_inferenceservices.yaml
	@$(YQ) 'del(.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.*.properties.containers.items.properties.readinessProbe.properties.httpGet.required)' -i config/crd/full/ome.io_inferenceservices.yaml
	@echo "  • Relaxing InferenceReplica probe schemas..."
	@# InferenceReplica embeds PodTemplateSpec one level deeper than ISVC
	@# (spec.runners.items.template.spec.<podfield>), so the same OpenAPI
	@# strictness fixes the ISVC CRD needs are applied at the deeper path.
	@$(YQ) 'del(.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.runners.items.properties.template.properties.spec.properties.containers.items.properties.readinessProbe.properties.httpGet.required)' -i config/crd/full/ome.io_inferencereplicas.yaml
	@$(YQ) 'del(.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.runners.items.properties.template.properties.spec.properties.containers.items.properties.livenessProbe.properties.httpGet.required)' -i config/crd/full/ome.io_inferencereplicas.yaml
	@$(YQ) 'del(.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.runners.items.properties.template.properties.spec.properties.containers.items.properties.readinessProbe.properties.tcpSocket.required)' -i config/crd/full/ome.io_inferencereplicas.yaml
	@$(YQ) 'del(.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.runners.items.properties.template.properties.spec.properties.containers.items.properties.livenessProbe.properties.tcpSocket.required)' -i config/crd/full/ome.io_inferencereplicas.yaml
	@$(YQ) 'del(.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.runners.items.properties.template.properties.spec.properties.initContainers.items.properties.readinessProbe.properties.httpGet.required)' -i config/crd/full/ome.io_inferencereplicas.yaml
	@$(YQ) 'del(.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.runners.items.properties.template.properties.spec.properties.initContainers.items.properties.livenessProbe.properties.httpGet.required)' -i config/crd/full/ome.io_inferencereplicas.yaml
	@echo "  • Preserving Runner template metadata (annotations + labels)..."
	@# controller-gen renders PodTemplateSpec.metadata as a bare {type: object}
	@# with no properties. CRD pruning then silently drops every key under
	@# .spec.runners[].template.metadata on Update — including the per-Component
	@# annotations + labels the IR projector stamps from the parent ISVC. Without
	@# these properties, no-image-bump rollout triggers (annotation-only ISVC
	@# edits) never reach the pod template and the revision hash never flips.
	@$(YQ) '.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.runners.items.properties.template.properties.metadata.properties = {"annotations": {"type": "object", "additionalProperties": {"type": "string"}}, "labels": {"type": "object", "additionalProperties": {"type": "string"}}}' -i config/crd/full/ome.io_inferencereplicas.yaml
	@echo "  • Setting protocol defaults..."
	@$(YQ) '.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties | .. | select(has("protocol")) | path' config/crd/full/ome.io_inferenceservices.yaml -o j | jq -r '. | map(select(numbers)="["+tostring+"]") | join(".")' | awk '{print "."$$0".protocol.default"}' | xargs -n1 -I{} $(YQ) '{} = "TCP"' -i config/crd/full/ome.io_inferenceservices.yaml
	@$(YQ) '.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties | .. | select(has("protocol")) | path' config/crd/full/ome.io_clusterservingruntimes.yaml -o j | jq -r '. | map(select(numbers)="["+tostring+"]") | join(".")' | awk '{print "."$$0".protocol.default"}' | xargs -n1 -I{} $(YQ) '{} = "TCP"' -i config/crd/full/ome.io_clusterservingruntimes.yaml
	@$(YQ) '.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties | .. | select(has("protocol")) | path' config/crd/full/ome.io_servingruntimes.yaml -o j | jq -r '. | map(select(numbers)="["+tostring+"]") | join(".")' | awk '{print "."$$0".protocol.default"}' | xargs -n1 -I{} $(YQ) '{} = "TCP"' -i config/crd/full/ome.io_servingruntimes.yaml
	@$(YQ) '.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties | .. | select(has("protocol")) | path' config/crd/full/ome.io_inferencereplicas.yaml -o j | jq -r '. | map(select(numbers)="["+tostring+"]") | join(".")' | awk '{print "."$$0".protocol.default"}' | xargs -n1 -I{} $(YQ) '{} = "TCP"' -i config/crd/full/ome.io_inferencereplicas.yaml
	@echo "✅ CRD modifications complete"

	@echo "\n📋 Step 5: Generating minimal CRDs..."
	@./hack/minimal-crdgen.sh
	@echo "✅ Minimal CRDs generated"

	@echo "\n📁 Step 6: Rendering manifests into Helm charts..."
	@# The chart's CRD templates are generated, not copied: schema subtrees
	@# that repeat across the CRDs become shared partials in _schemas.tpl, so
	@# the Helm release record stays far below its 1 MiB Secret limit. The
	@# rendered CRDs equal config/crd/full; the ome-crd render test enforces it.
	@$(GO_CMD) run ./cmd/crd-gen helmchart --out charts/ome-crd/templates --partials _schemas.tpl --min-bytes 2048 config/crd/full/ome.io_*.yaml
	@$(GO_CMD) run ./cmd/crd-gen shippedschema --out pkg/controller/v1beta1/irstatus/crdskew/zz_generated.shipped_schema.json config/crd/full/ome.io_*.yaml
	@cp config/rbac/role.yaml charts/ome-resources/templates/ome-controller/rbac/role.yaml
	@# The policy CRD templates are Helm-gated (each feature installs
	@# CRD + controller + webhook together); the generator writes plain
	@# templates, so re-wrap after every run. The ome-crd render test fails
	@# loudly if this ever regresses.
	@f=charts/ome-crd/templates/ome.io_autoscalerpolicies.yaml; \
	if ! head -1 $$f | grep -q 'autoscalerPolicy.enabled'; then \
		{ echo '{{- if .Values.ome.autoscalerPolicy.enabled }}'; cat $$f; echo '{{- end }}'; } > $$f.tmp && mv $$f.tmp $$f; \
	fi
	@f=charts/ome-crd/templates/ome.io_rolloutpolicies.yaml; \
	if ! head -1 $$f | grep -q 'rolloutPolicy.enabled'; then \
		{ echo '{{- if .Values.ome.rolloutPolicy.enabled }}'; cat $$f; echo '{{- end }}'; } > $$f.tmp && mv $$f.tmp $$f; \
	fi
	@# ome-quota-manager can optionally install the one CRD it needs, for a
	@# standalone install with no ome-crd. Copied, not symlinked, because Helm
	@# does not follow symlinks out of the chart directory.
	@mkdir -p charts/ome-quota-manager/files && cp config/crd/full/ome.io_acceleratorquotas.yaml charts/ome-quota-manager/files/
	@echo "✅ Manifests copied to Helm charts"

	@echo "\n🎉 Manifest generation completed successfully!\n"

.PHONY: generate
generate: controller-gen ## 🔄 Generate code containing DeepCopy, DeepCopyInto, and DeepCopyObject method implementations and client-go libraries.
	@echo "\n📦 Code Generation Process Starting..."
	@echo "\n🔧 Step 1: Setting up Go environment..."
	@# Use an inline GOFLAGS export instead of `go env -w`, which writes
	@# to ~/.config/go/env. That path is read-only in many sandboxed
	@# code-agent environments and made this target fail with cryptic
	@# permission errors. Inline export is per-recipe and survives to the
	@# sub-scripts invoked below.
	@echo "✅ Go environment configured"

	@echo "\n🔄 Step 2: Generating Kubernetes client-go code..."
	@if ! GOFLAGS=-mod=mod hack/update-codegen.sh 2>generate.err; then \
		echo "❌ Error during code generation:"; \
		cat generate.err; \
		rm generate.err; \
		exit 1; \
	fi
	@rm -f generate.err
	@echo "✅ Client-go code generation complete"

	@echo "\n📝 Step 3: Generating OpenAPI specifications..."
	@if ! GOFLAGS=-mod=mod hack/update-openapigen.sh 2>openapi.err; then \
		echo "❌ Error during OpenAPI generation:"; \
		cat openapi.err; \
		rm openapi.err; \
		exit 1; \
	fi
	@rm -f openapi.err
	@echo "✅ OpenAPI generation complete"

	@echo "\n🎉 Code generation process completed successfully!\n"

.PHONY: generate-python-sdk
generate-python-sdk: generate ## 🔄 Generate OME python SDK.
	@echo "\n📋 Step 4: Generating Python SDK..."
	@if ! hack/python-sdk/client-gen.sh 2>pythonclientgen.err; then \
  		echo "❌ Error during Python SDK generation:"; \
		cat pythonclientgen.err; \
		rm pythonclientgen.err; \
		exit 1; \
	fi
	@rm -f pythonclientgen.err
	@echo "\n🎉 PythonSDK generation complete"

.PHONY: fmt
fmt: install-goimports ## 🧹 Run go fmt and goimports against code
	@echo "🧹 Formatting Go code..."
	@$(GO_CMD) fmt ./...
	@echo "🧹 Organizing imports in Go files..."
	@find . -name '*.go' -not -path '*/vendor/*' -not -path '*/.cache/*' -not -exec grep -q '// Code generated' {} \; -exec $(GOIMPORTS) -w {} +
	@echo "✅ Formatting complete"

.PHONY: vet
vet: ## 🔍 Run go vet against code
	@echo "🔍 Checking code with go vet..."
	@$(GO_CMD) vet -structtag=false -unsafeptr=false ./...
	@echo "✅ Vet checks passed"

ROLLOUTSPEC_DIR := hack/rolloutspec
ROLLOUTSPEC_OUT := $(ROLLOUTSPEC_DIR)/out
ROLLOUTSPEC_HISTORY_DIR := $(ROLLOUTSPEC_DIR)/history
MACHINE ?= instance
ROLLOUTSPEC_HISTORY_ARGS = $(foreach f,$(wildcard $(ROLLOUTSPEC_HISTORY_DIR)/$(MACHINE).yaml $(ROLLOUTSPEC_HISTORY_DIR)/$(MACHINE)-*.yaml),--history $(f))

.PHONY: rolloutspec-render
rolloutspec-render: ## 🗺️ Render a rollout state machine (MACHINE=instance) to grid JSON, Mermaid, markdown, and an HTML heatmap
	@echo "🗺️  Rendering rollout state machine $(MACHINE)..."
	@mkdir -p $(ROLLOUTSPEC_OUT)
	@$(GO_CMD) run ./$(ROLLOUTSPEC_DIR)/cmd/rolloutspec-grid --machine $(MACHINE) --format json \
		$(ROLLOUTSPEC_HISTORY_ARGS) \
		--out $(ROLLOUTSPEC_OUT)/$(MACHINE).grid.json
	@$(GO_CMD) run ./$(ROLLOUTSPEC_DIR)/cmd/rolloutspec-grid --machine $(MACHINE) --format mermaid --out $(ROLLOUTSPEC_OUT)/$(MACHINE).mmd
	@$(GO_CMD) run ./$(ROLLOUTSPEC_DIR)/cmd/rolloutspec-grid --machine $(MACHINE) --format markdown --out $(ROLLOUTSPEC_OUT)/$(MACHINE).md
	@python3 $(ROLLOUTSPEC_DIR)/heatmap.py --grid $(ROLLOUTSPEC_OUT)/$(MACHINE).grid.json --out $(ROLLOUTSPEC_OUT)/$(MACHINE).html
	@echo "✅ Wrote $(ROLLOUTSPEC_OUT)/$(MACHINE).grid.json, .mmd, .md, .html"

.PHONY: rolloutspec-check
rolloutspec-check: rolloutspec-render ## 🔎 Check a rollout state machine (MACHINE=instance) against its history sidecars and its tests
	@echo "🔎 Checking rollout state machine $(MACHINE)..."
	@python3 $(ROLLOUTSPEC_DIR)/check_history.py --grid $(ROLLOUTSPEC_OUT)/$(MACHINE).grid.json $(ROLLOUTSPEC_HISTORY_ARGS)
	@python3 $(ROLLOUTSPEC_DIR)/check_coverage.py --grid $(ROLLOUTSPEC_OUT)/$(MACHINE).grid.json --repo .
	@python3 $(ROLLOUTSPEC_DIR)/check_test_layout.py --repo .

# The packages whose tests are the rollout engine's behavior lock: the
# machine tables and their well-formedness, the replay goldens of the
# instance machine and of the InferenceService pass with their
# determinism and citation checks, the two drivers, the engine packages
# the decided-cell tests live in, and the adapter package holding the
# adapter-lane arrow tests. Fake-client only; no envtest or xet.
ROLLOUT_LOCK_PACKAGES := ./tests/rolloutspec/... ./pkg/controller/v1beta1/workload/... ./pkg/controller/v1beta1/inferencereplica/... ./pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay/...

# The scenario corpora: each replays thousands of scenario files and runs for
# an hour or more. In CI they run as shards.
ROLLOUT_LOCK_SCENARIO_PACKAGES := ./tests/rolloutspec/isvcreplay ./tests/rolloutspec/replay

.PHONY: rollout-behavior-lock
rollout-behavior-lock: rolloutspec-check ## 🔒 Rollout engine behavior lock: spec checker, replay goldens, decided-cell tests
	@echo "🔒 Running the rollout engine behavior lock..."
	@$(GO_CMD) test -count=1 -timeout $(GO_TEST_TIMEOUT) $(ROLLOUT_LOCK_PACKAGES)
	@echo "✅ Behavior lock holds: tables checked, goldens identical, decided cells covered"

# One go test call of the lock, as a CI shard runs it, so that no test binary
# nears GO_TEST_TIMEOUT. ROLLOUT_LOCK_SHARD_PACKAGES names the packages (every
# lock package when empty) less ROLLOUT_LOCK_SHARD_WITHOUT; ROLLOUT_LOCK_SHARD_RUN
# and ROLLOUT_LOCK_SHARD_SKIP are |-joined top-level test names to run or to
# leave out. A job may also set ROLLOUT_LOCK_SCENARIO_SHARD=k/n, which the
# tests that replay every scenario read to replay the k-th of n parts.
# .github/workflows/rollout-lock.yml holds the shards.
ROLLOUT_LOCK_SHARD_PACKAGES ?=
ROLLOUT_LOCK_SHARD_WITHOUT ?=
ROLLOUT_LOCK_SHARD_RUN ?=
ROLLOUT_LOCK_SHARD_SKIP ?=
rollout_lock_shard_packages = $(filter-out \
	$(if $(ROLLOUT_LOCK_SHARD_WITHOUT),$(shell $(GO_CMD) list $(ROLLOUT_LOCK_SHARD_WITHOUT))), \
	$(shell $(GO_CMD) list $(or $(ROLLOUT_LOCK_SHARD_PACKAGES),$(ROLLOUT_LOCK_PACKAGES))))
rollout_lock_shard_filters = $(if $(ROLLOUT_LOCK_SHARD_RUN),-run '^($(ROLLOUT_LOCK_SHARD_RUN))$$') \
	$(if $(ROLLOUT_LOCK_SHARD_SKIP),-skip '^($(ROLLOUT_LOCK_SHARD_SKIP))$$')

.PHONY: rollout-behavior-lock-shard
rollout-behavior-lock-shard: ## 🔒 One shard of the behavior lock, as a CI job runs it (ROLLOUT_LOCK_SHARD_* select it)
	@echo "🔒 Running a shard of the rollout engine behavior lock: $(rollout_lock_shard_packages) $(rollout_lock_shard_filters)"
	@$(GO_CMD) test -count=1 -timeout $(GO_TEST_TIMEOUT) $(rollout_lock_shard_filters) $(rollout_lock_shard_packages)
	@echo "✅ Behavior lock shard holds"

.PHONY: tidy
tidy: ## 📦 Run go mod tidy
	@echo "📦 Tidying Go modules..."
	@$(GO_CMD) mod tidy
	@echo "✅ Dependencies cleaned up"

.PHONY: clean-cache
clean-cache: ## 🧹 Clean Go build cache
	@echo "🧹 Cleaning Go build cache..."
ifdef CUSTOM_GO_CACHE
	@rm -rf .cache/go-build .cache/go-mod
endif
	@$(GO_CMD) clean -cache -modcache
	@echo "✅ Cache cleaned"

.PHONY: ci-lint
ci-lint: golangci-lint ## 🔎 Run golangci-lint against code.
	@echo "🔎 Running golangci-lint..."
	$(GOLANGCI_LINT) run --timeout 15m0s
	@echo "✅ Linting complete"

.PHONY: lint-fix
lint-fix: golangci-lint ## 🔧 Run golangci-lint against code and fix linting issues.
	@echo "🔧 Running golangci-lint with auto-fix..."
	$(GOLANGCI_LINT) run --fix --timeout 15m0s
	@echo "✅ Auto-fix complete"

.PHONY: helm-lint
helm-lint: helm yq ## ⎈ Lint all charts
	@echo "⎈ Linting Helm charts..."
	@for chart in $(CHARTS_DIR)/*/; do \
	  echo "🔍 Linting $$chart..."; \
	  if ! $(HELM) lint $$chart; then \
	    echo "❌ Error: Linting failed for $$chart" >&2; \
	    exit 1; \
	  fi \
	done
	@echo "🧪 Testing ome-crd chart contracts..."
	@HELM_BIN="$(HELM)" YQ_BIN="$(YQ)" bash $(CHARTS_DIR)/ome-crd/tests/render_test.sh
	@echo "🧪 Testing ome-scheduler chart contracts..."
	@HELM_BIN="$(HELM)" bash $(CHARTS_DIR)/ome-scheduler/tests/render_test.sh
	@echo "🧪 Testing ome-resources chart contracts..."
	@HELM_BIN="$(HELM)" bash $(CHARTS_DIR)/ome-resources/tests/render_test.sh
	@echo "🧪 Testing ome-quota-manager chart contracts..."
	@HELM_BIN="$(HELM)" bash $(CHARTS_DIR)/ome-quota-manager/tests/render_test.sh
	@echo "✅ Helm lint complete"

.PHONY: helm-doc
helm-doc: helm-docs ## 📚 Generate Helm chart documentation via helm-docs
	@echo "📚 Generating Helm documentation..."
	$(HELM_DOCS) --chart-search-root=charts --output-file=README.md
	@echo "✅ Documentation generated"

.PHONY: helm-version-update
helm-version-update: yq ## 🔄 Update Helm chart version
	@echo "🔄 Updating Helm chart versions..."
	@for chart in $(CHARTS_DIR)/*/; do \
		echo "📝 Updating $$chart..."; \
		$(YQ) e -i '.version = "$(GIT_TAG)"' "$${chart}/Chart.yaml"; \
		$(YQ) e -i '.appVersion = "$(GIT_TAG)"' "$${chart}/Chart.yaml"; \
	done
	@echo "✅ Version updates complete"

##@ 🛠️  Build

.PHONY: ome-manager
ome-manager: xet-build ## 🏗️  Build ome-manager binary.
	@echo "🏗️  Building ome-manager..."
	$(GO_BUILD_ENV) $(GO_CMD) build -ldflags="$(LD_FLAGS)" -o bin/manager ./cmd/manager
	@echo "✅ Build complete"

.PHONY: alfred
alfred: ## 🎩 Build alfred (GPU cluster caretaker) binary.
	@echo "🎩 Building alfred..."
	@mkdir -p bin
	$(GO_BUILD_ENV) CGO_ENABLED=0 $(GO_CMD) build -ldflags="$(LD_FLAGS)" -o bin/alfred ./cmd/alfred
	@echo "✅ Build complete"

.PHONY: model-agent
model-agent: xet-build ## 🤖 Build model-agent binary.
	@echo "🤖 Building model-agent..."
	$(GO_BUILD_ENV) $(GO_CMD) build -ldflags="$(LD_FLAGS)" -o bin/model-agent ./cmd/model-agent
	@echo "✅ Build complete"

.PHONY: ome-agent
ome-agent: xet-build ## 🔄 Build ome-agent binary.
	@echo "🔄 Building ome-agent..."
	$(GO_BUILD_ENV) $(GO_CMD) build -ldflags="$(LD_FLAGS)" -o bin/ome-agent ./cmd/ome-agent
	@echo "✅ Build complete"

.PHONY: kubectl-ome
kubectl-ome: ## 🔌 Build the kubectl-ome plugin binary.
	CGO_ENABLED=0 $(GO_CMD) build -ldflags="$(LD_FLAGS)" -o bin/kubectl-ome ./cmd/kubectl-ome

.PHONY: kubectl-ome-cross
kubectl-ome-cross: ## 🔌 Cross-compile kubectl-ome for all release platforms (CGO off).
	@for os in linux darwin windows; do \
	  for arch in amd64 arm64; do \
	    ext=""; [ "$$os" = "windows" ] && ext=".exe"; \
	    echo "building $$os/$$arch"; \
	    CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch $(GO_CMD) build -ldflags="$(LD_FLAGS)" \
	      -o bin/cross/kubectl-ome_$${os}_$${arch}$${ext} ./cmd/kubectl-ome || exit 1; \
	  done; \
	done

.PHONY: ome-status-preflight
ome-status-preflight: ## 🔍 Build the InferenceReplica status transition preflight (read-only checks plus the dry-run-by-default repair subcommand).
	@echo "🔍 Building ome-status-preflight..."
	@# No xet dependency: the command only reads the API, so it stays a pure-Go
	@# binary that builds anywhere without a Rust toolchain.
	CGO_ENABLED=0 $(GO_CMD) build -ldflags="$(LD_FLAGS)" -o bin/ome-status-preflight ./cmd/ome-status-preflight
	@echo "✅ Build complete"

.PHONY: run-ome-manager
run-ome-manager: manifests generate fmt vet ## Run ome-manager binary from local host against the configured Kubernetes cluster in ~/.kube/config or KUBECONFIG env.
	@echo "🏃‍♂️ Running ome-manager..."
	$(GO_BUILD_ENV) $(GO_CMD) run ./cmd/manager \
		--metrics-bind-address=:8080 --health-probe-addr=:8081 --webhook-port=9443 \
		--enable-inferencereplica-controller=true \
		--runtime-revision-retention=10 --runtime-revision-grace-period=24h --runtime-revision-resync=5m

.PHONY: run-model-agent
run-model-agent: fmt vet ## Run model-agent binary from local host against the configured Kubernetes cluster in ~/.kube/config or KUBECONFIG env.
	@echo "🏃‍♂️ Running model-agent..."
	$(GO_BUILD_ENV) $(GO_CMD) run ./cmd/model-agent/main.go

.PHONY: run-ome-agent-enigma
run-ome-agent-enigma: fmt vet ome-agent ## Run ome-agent binary from local host against the configured Kubernetes cluster in ~/.kube/config or KUBECONFIG env.
	@echo "🏃‍♂️ Running ome-agent enigma..."
	bin/ome-agent enigma -d -c config/ome-agent/ome-agent.yaml

.PHONY: run-ome-agent-hf-download
run-ome-agent-hf-download: fmt vet ome-agent ## Run ome-agent binary from local host against the configured Kubernetes cluster in ~/.kube/config or KUBECONFIG env.
	@echo "🏃‍♂️ Running ome-agent hf-download..."
	bin/ome-agent hf-download -d -c config/ome-agent/ome-agent.yaml


.PHONY: run-ome-agent-fine-tuned-adapter
run-ome-agent-fine-tuned-adapter: fmt vet ome-agent ## Run ome-agent binary from local host against the configured Kubernetes cluster in ~/.kube/config or KUBECONFIG env.
	@echo "🏃‍♂️ Running ome-agent fine-tuned-adapter..."
	bin/ome-agent fine-tuned-adapter -d -c config/ome-agent/ome-agent.yaml

.PHONY: run-ome-agent-replica
run-ome-agent-replica: fmt vet ome-agent ## Run ome-agent binary from local host against the configured Kubernetes cluster in ~/.kube/config or KUBECONFIG env.
	@echo "🏃‍♂️ Running ome-agent replica..."
	bin/ome-agent replica -d -c config/ome-agent/ome-agent.yaml

.PHONY: ome-image
ome-image: fmt vet ## Build ome-manager image.
	@echo "🚀 Building ome-manager image..."
	$(DOCKER_BUILD_CMD) build --platform=$(ARCH) \
		--build-arg VERSION=$(GIT_TAG) \
		--build-arg GIT_TAG=$(GIT_TAG) \
		--build-arg GIT_COMMIT=$(shell git rev-parse HEAD) \
		. -f dockerfiles/manager.Dockerfile -t $(MANAGER_IMG)
	@echo "✅ Image built"

.PHONY: ome-scheduler-image
ome-scheduler-image: ## Build ome-scheduler image.
	@echo "🚀 Building ome-scheduler image..."
	$(DOCKER_BUILD_CMD) build --platform=$(ARCH) \
		. -f dockerfiles/ome-scheduler.Dockerfile -t $(REGISTRY)/ome-scheduler:$(TAG)
	@echo "✅ Image built"

.PHONY: model-agent-image
model-agent-image: fmt vet ## Build model-agent image.
	@echo "🚀 Building model-agent image..."
	$(DOCKER_BUILD_CMD) build --platform=$(ARCH) \
		--build-arg VERSION=$(GIT_TAG) \
		--build-arg GIT_TAG=$(GIT_TAG) \
		--build-arg GIT_COMMIT=$(shell git rev-parse HEAD) \
		. -f dockerfiles/model-agent.Dockerfile -t $(REGISTRY)/model-agent:$(TAG)
	@echo "✅ Image built"

.PHONY: ome-agent-image
ome-agent-image: fmt vet xet-build ## Build ome-agent image.
	@echo "🚀 Building ome-agent image..."
	$(DOCKER_BUILD_CMD) build --platform=$(ARCH) \
		--build-arg VERSION=$(GIT_TAG) \
		--build-arg GIT_TAG=$(GIT_TAG) \
		--build-arg GIT_COMMIT=$(shell git rev-parse HEAD) \
		. -f dockerfiles/ome-agent.Dockerfile -t $(REGISTRY)/ome-agent:$(TAG)
	@echo "✅ Image built"

.PHONY: alfred-image
alfred-image: fmt vet ## Build alfred image.
	@echo "🎩 Building alfred image..."
	$(DOCKER_BUILD_CMD) build --platform=$(ARCH) \
		--build-arg VERSION=$(GIT_TAG) \
		--build-arg GIT_TAG=$(GIT_TAG) \
		--build-arg GIT_COMMIT=$(shell git rev-parse HEAD) \
		. -f dockerfiles/alfred.Dockerfile -t $(ALFRED_IMG)
	@echo "✅ Image built"

.PHONY: docker-buildx-setup
docker-buildx-setup: ## 🔧 Setup Docker buildx for multi-arch builds
	@echo "🔧 Setting up Docker buildx..."
	@docker buildx create --name ome-builder --use --platform=linux/amd64,linux/arm64 || docker buildx use ome-builder
	@docker buildx inspect --bootstrap
	@echo "✅ Docker buildx ready for multi-arch builds"

.PHONY: build-all-images
build-all-images: fmt vet ## 🚀 Build all images for current architecture
	@echo "🚀 Building all OME images for $(ARCH)..."
	@$(MAKE) ome-image
	@$(MAKE) model-agent-image
	@$(MAKE) ome-agent-image
	@echo "✅ All images built successfully"

.PHONY: build-all-images-multiarch
build-all-images-multiarch: fmt vet docker-buildx-setup ## 🌍 Build all images for multiple architectures
	@echo "🌍 Building all OME images for linux/amd64,linux/arm64..."
	$(DOCKER_BUILD_CMD) buildx build --platform=linux/amd64,linux/arm64 \
		--build-arg VERSION=$(GIT_TAG) \
		--build-arg GIT_TAG=$(GIT_TAG) \
		--build-arg GIT_COMMIT=$(shell git rev-parse HEAD) \
		. -f dockerfiles/manager.Dockerfile -t $(MANAGER_IMG) --push
	$(DOCKER_BUILD_CMD) buildx build --platform=linux/amd64,linux/arm64 \
		--build-arg VERSION=$(GIT_TAG) \
		--build-arg GIT_TAG=$(GIT_TAG) \
		--build-arg GIT_COMMIT=$(shell git rev-parse HEAD) \
		. -f dockerfiles/model-agent.Dockerfile -t $(REGISTRY)/model-agent:$(TAG) --push
	$(DOCKER_BUILD_CMD) buildx build --platform=linux/amd64,linux/arm64 \
		--build-arg VERSION=$(GIT_TAG) \
		--build-arg GIT_TAG=$(GIT_TAG) \
		--build-arg GIT_COMMIT=$(shell git rev-parse HEAD) \
		. -f dockerfiles/ome-agent.Dockerfile -t $(REGISTRY)/ome-agent:$(TAG) --push
	@echo "✅ All multi-arch images built and pushed"

.PHONY: telepresence
telepresence: ## 🌐 Setup telepresence
	@echo "🌐 Configuring Telepresence for local development..."
	@hack/telepresence-setup.sh
	@echo "✅ Telepresence ready - happy coding!"

##@ 🚀 Deployment

ifndef ignore-not-found
  ignore-not-found = false
endif

.PHONY: delete-webhooks
delete-webhooks: ## 🧹 Delete validation/mutation webhook configurations
	@echo "🧹 Deleting ValidatingWebhookConfigurations..."
	@$(YQ) eval 'select(.kind == "ValidatingWebhookConfiguration").metadata.name' config/webhook/manifests.yaml | \
		grep -v '^---$$' | \
		xargs -I{} sh -c 'if kubectl delete validatingwebhookconfigurations.admissionregistration.k8s.io {} 2>/dev/null; then echo "✅ Successfully deleted {}"; else echo "⚠️  Not found - {}"; fi'
	@echo "\n🧹 Deleting MutatingWebhookConfigurations..."
	@$(YQ) eval 'select(.kind == "MutatingWebhookConfiguration").metadata.name' config/webhook/manifests.yaml | \
		grep -v '^---$$' | \
		xargs -I{} sh -c 'if kubectl delete mutatingwebhookconfigurations.admissionregistration.k8s.io {} 2>/dev/null; then echo "✅ Successfully deleted {}"; else echo "⚠️  Not found - {}"; fi'
	@echo "\nWebhook cleanup completed with clear status!"

.PHONY: install
install: kustomize ## 🚀 Deploy controller in the configured Kubernetes cluster in ~/.kube/config or KUBECONFIG env.
	@echo "\n📦 OME Deployment Process Starting..."
	@echo "Current KUBECONFIG: $(KUBECONFIG)"
	@echo "## 💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥 ##"
	@echo "Are you really sure you want to completely re-install in [$(value KUBECONFIG)] environment ?"
	@echo "## 💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥 ##"
	@read -p "Press enter to continue" var

	@echo "\n🔧 Step 1: Configuring certificates..."
	@cd config/default && if [ ${OME_ENABLE_SELF_SIGNED_CA} != false ]; then \
		echo "  • Using self-signed CA"; \
		echo > ../certmanager/certificate.yaml; \
	else \
		echo "  • Using certmanager certificate"; \
		git checkout HEAD -- ../certmanager/certificate.yaml; \
	fi
	@echo "✅ Certificate configuration complete"

	@echo "\n🚀 Step 2: Renewing cert manager..."
	kubectl -n cert-manager rollout restart deployment cert-manager
	kubectl -n cert-manager rollout restart deployment cert-manager-webhook
	kubectl -n cert-manager rollout restart deployment cert-manager-cainjector

	@echo "\n🚀 Step 3: Deploying OME components..."
	@echo "  • Applying kustomize configuration..."
	kubectl apply --server-side --force-conflicts -k config/default

	@if [ ${OME_ENABLE_SELF_SIGNED_CA} != false ]; then \
		echo "  • Setting up self-signed CA..."; \
		./hack/self-signed-ca.sh; \
	fi

	@if [ ${WAIT_FOR_CONTROLLER} = true ]; then \
		echo "\n⏳ Step 4: Waiting for OME controller to be ready..."; \
		kubectl wait --for=condition=ready pod -l control-plane=ome-controller-manager -n ome --timeout=300s; \
	fi

	@echo "\n🔄 Step 5: Applying cluster resources..."
	kubectl apply --server-side --force-conflicts -k config/clusterresources

	@echo "\n🧹 Step 6: Cleanup..."
	@git checkout HEAD -- config/certmanager/certificate.yaml
	@echo "✅ Cleanup complete"

	@echo "\n🎉 OME deployment completed successfully!\n"

.PHONY: uninstall
uninstall: kustomize ## 🧹 Uninstall controller from the configured Kubernetes cluster in ~/.kube/config or KUBECONFIG env.
	@echo "Current KUBECONFIG: $(KUBECONFIG)"
	@echo "## 💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥 ##"
	@echo "Are you really sure you want to completely destroy [$(value KUBECONFIG)] environment ?"
	@echo "## 💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥💥 ##"
	@read -p "Press enter to continue" var
	kubectl delete --ignore-not-found=$(ignore-not-found) -k config/default
	kubectl delete --ignore-not-found=$(ignore-not-found) -k config/clusterresources
	@echo "✅ Controller uninstalled"

.PHONY: install-alfred
install-alfred: kustomize ## 🎩 Deploy alfred (GPU cluster caretaker) in the configured Kubernetes cluster for testing.
	@echo "\n🎩 Deploying alfred in recommend-only mode: $(ALFRED_IMG)"
	@echo "  • OME must already be installed — alfred reads its CRDs and runs in the ome namespace"
	@tmpdir=$$(mktemp -d); \
		trap 'rm -rf "$$tmpdir"' EXIT; \
		cp -R config/alfred/. "$$tmpdir"; \
		(cd "$$tmpdir" && $(KUSTOMIZE) edit set image ghcr.io/moirai-internal/alfred=$(ALFRED_IMG)) && \
		$(KUSTOMIZE) build "$$tmpdir" | kubectl apply --server-side --force-conflicts -f -
	@kubectl -n ome rollout status deployment/ome-alfred --timeout=180s
	@echo "\n✅ Alfred deployed. Tune it with 'kubectl -n ome edit configmap alfred-config' (hot-reloaded),"
	@echo "   and scrape its gauges with 'kubectl -n ome port-forward svc/ome-alfred-metrics 8080:8080'.\n"

.PHONY: uninstall-alfred
uninstall-alfred: kustomize ## 🧹 Remove alfred from the configured Kubernetes cluster.
	kubectl delete --ignore-not-found=$(ignore-not-found) -k config/alfred
	@echo "✅ Alfred uninstalled"

.PHONY: kustomize-validate
kustomize-validate: kustomize ## 🔍 Validate kustomize configuration without applying to cluster
	@echo "\n🔍 Validating kustomize configuration..."
	@cd config/default && $(KUSTOMIZE) build --load-restrictor=LoadRestrictionsNone . > /dev/null && echo "✅ Default configuration is valid" || (echo "❌ Error in default configuration" && exit 1)
	@cd config/clusterresources && $(KUSTOMIZE) build --load-restrictor=LoadRestrictionsNone . > /dev/null && echo "✅ Cluster resources configuration is valid" || (echo "❌ Error in cluster resources configuration" && exit 1)
	@cd config/alfred && $(KUSTOMIZE) build --load-restrictor=LoadRestrictionsNone . > /dev/null && echo "✅ Alfred configuration is valid" || (echo "❌ Error in alfred configuration" && exit 1)
	@echo "\n✅ Kustomize validation completed successfully!\n"

.PHONY: push-manager-image
push-manager-image: ome-image ## Push manager image to registry.
	@echo "🚀 Pushing manager image to registry..."
	$(DOCKER_BUILD_CMD) push $(MANAGER_IMG)
	@echo "✅ Image pushed"

.PHONY: push-model-agent-image
push-model-agent-image: model-agent-image ## Push model-agent image to registry.
	@echo "🚀 Pushing model-agent image to registry..."
	$(DOCKER_BUILD_CMD) push $(REGISTRY)/model-agent:$(TAG)
	@echo "✅ Image pushed"

.PHONY: push-ome-agent-image
push-ome-agent-image: ome-agent-image ## Push ome-agent image to registry.
	@echo "🚀 Pushing ome-agent image to registry..."
	$(DOCKER_BUILD_CMD) push $(REGISTRY)/ome-agent:$(TAG)
	@echo "✅ Image pushed"

.PHONY: push-alfred-image
push-alfred-image: alfred-image ## Push alfred image to registry.
	@echo "🚀 Pushing alfred image to registry..."
	$(DOCKER_BUILD_CMD) push $(ALFRED_IMG)
	@echo "✅ Image pushed"

.PHONY: patch-manager-dev
patch-manager-dev: push-manager-image ## Deploy manager image to dev cluster.
	@echo "🔄 Patching manager image to dev cluster..."
	echo "Patch manager image to dev: $(MANAGER_IMG)"
	./hack/patch_image_dev.sh $(MANAGER_IMG) manager
	@echo "✅ Patch complete"

.PHONY: patch-model-agent-dev
patch-model-agent-dev: push-model-agent-image ## Deploy model-agent image to dev cluster.
	@echo "🔄 Patching model-agent image to dev cluster..."
	echo "Patch model-agent image to dev: $(REGISTRY)/model-agent:$(TAG)"
	./hack/patch_image_dev.sh $(REGISTRY)/model-agent:$(TAG) model_agent
	@echo "✅ Patch complete"

.PHONY: deploy-helm
deploy-helm: manifests helm ## Deploy OME using Helm
	@echo "🚀 Deploying OME using Helm..."
	helm install ome-crd charts/ome-crd/ --wait --timeout 180s
	helm install ome charts/ome-resources/ --wait --timeout 180s
	@echo "✅ Deployment complete"

.PHONY: artifacts
artifacts: kustomize ## Generate artifacts for release.
	@echo "📦 Generating artifacts..."
	@mkdir -p artifacts
	$(KUSTOMIZE) build config/default -o artifacts/manifests.yaml
	$(KUSTOMIZE) build config/clusterresources -o artifacts/clusterresources.yaml
	@echo "✅ Artifacts generated"

##@ 🧪 Testing

# --- Configuration ---
GOTOOLCHAIN      ?= go1.26.0+auto # https://github.com/golang/go/issues/75031
XET_LIB_PATH     := $(shell pwd)/pkg/xet/target/release
EXCLUDE_PATTERNS := "pkg/testing/|pkg/testutils/|_generated\.go|zz_generated|pkg/apis/|pkg/openapi/|pkg/client/|pkg/modelconfig/examples/|pkg/hfutil/hub/samples/"
# Keep this floor moving toward the 85% coverage goal. Override it locally with
# `make coverage COVER_MIN=<percent>` when evaluating an incremental increase.
COVER_MIN        ?= 50

# Define test packages. The suites under tests/integration need the CRDs that
# `make dep-crds` vendors, so `make integration-test` runs them and the shards of
# `make test-packages` leave them out. The scheduler rollout package is a plain
# go test package that integration-test skips, so the shards keep it. The rollout
# behavior lock under tests/rolloutspec runs through `make rollout-behavior-lock`
# and its own workflow, so the shards leave it out too.
TEST_PACKAGES     := $(shell go list ./... | grep -v -E '(pkg/apis|pkg/testing|pkg/openapi|pkg/client)|/tests/integration/|/tests/rolloutspec($$|/)') \
	$(shell go list ./tests/integration/singlecluster/controller/scheduler_rollout)
CMD_PACKAGES      := $(shell go list ./cmd/...)
CMD_PACKAGES_NO_XET := $(shell go list ./cmd/... | grep -v './cmd/ome-agent')
PKG_PACKAGES      := $(shell go list ./pkg/... | grep -v -E '(pkg/testing|pkg/openapi|pkg/client|pkg/xet)')
INTERNAL_PACKAGES := $(shell go list ./internal/...)

# Every envtest suite boots its own control plane (etcd + kube-apiserver) next
# to its test binary, so package parallelism multiplies memory: the Go default,
# one test binary per CPU, stacks a control plane per core and starves or kills
# a shared CI agent. Bounded here; override per machine.
INTEGRATION_TEST_PARALLELISM ?= 4

# Centralized Environment
TEST_ENV = \
	KUBEBUILDER_ASSETS="$(shell $(ENVTEST) use $(ENVTEST_K8S_VERSION) -p path)" \
	LD_LIBRARY_PATH="$(XET_LIB_PATH):$$LD_LIBRARY_PATH" \
	DYLD_LIBRARY_PATH="$(XET_LIB_PATH):$$DYLD_LIBRARY_PATH" \
	GOTOOLCHAIN=$(GOTOOLCHAIN)

# The Go runtime samples heap allocations for its memory profile, and at every
# collection it walks one record for each sampled call path. A test binary
# gathers records for as long as it runs, and its collections slow down until
# most of its CPU goes to that walk. No unit test reads the profile, so the
# unit tests run their test binaries with the sampling off. `GO_TEST_GODEBUG=`
# gives the Go default back. A GODEBUG of the caller's environment is kept,
# and it wins where both name a setting.
GO_TEST_GODEBUG ?= memprofilerate=0
go_test_comma := ,
go_test_godebug = $(if $(strip $(GO_TEST_GODEBUG)),GODEBUG=$(strip $(GO_TEST_GODEBUG))$(if $(strip $(GODEBUG)),$(go_test_comma)$(strip $(GODEBUG))))

# --- Reusable Test Macro ---
# $(1): Package list variable
# $(2): Output suffix (e.g., cmd, pkg, internal)
# $(3): Optional suffix for filename (e.g., -no-xet)
# go test stops one package after 10 minutes unless told otherwise. The
# slowest package decides: the in-process rollout models of the
# InferenceService and workload packages run near an hour on a shared
# runner; this budget covers them with room to grow.
GO_TEST_TIMEOUT ?= 120m

define run_go_test
	@echo "🧪 Running $(2) tests $(3)..."
	@$(TEST_ENV) $(go_test_godebug) $(GO_CMD) test -timeout $(GO_TEST_TIMEOUT) $(1) \
		-coverprofile=coverage-$(2)$(3).out.tmp \
		--covermode=atomic
	@grep -v -E $(EXCLUDE_PATTERNS) coverage-$(2)$(3).out.tmp > coverage-$(2)$(3).out
	@rm coverage-$(2)$(3).out.tmp
	@echo "✅ $(2) tests passed $(3)"
endef

.PHONY: xet-build
xet-build: ## 🔧 Build XET library
	@echo "🔧 Building XET library..."
	@cd pkg/xet && $(MAKE) build
	@echo "✅ XET library built"

.PHONY: test
test: fmt vet manifests envtest xet-build ## 🧪 Run all tests with coverage
	@echo "\n🧪 Running comprehensive test suite (Toolchain: $(GOTOOLCHAIN))..."
	$(call run_go_test,$(CMD_PACKAGES),cmd)
	$(call run_go_test,$(PKG_PACKAGES),pkg)
	$(call run_go_test,$(INTERNAL_PACKAGES),internal)
	@echo "\n🎉 All tests completed successfully!"

# One shard of the test suite, for a CI machine that cannot hold the whole
# suite in one job: TEST_PACKAGES names the packages (default: everything
# `make test` runs), TEST_EXCLUDE drops the ones whose whole import path
# matches a regular expression, TEST_RUN keeps only the tests whose whole name
# matches one of its |-separated patterns, TEST_SKIP drops them, and
# TEST_SHARD names the profile, coverage-$(TEST_SHARD).out.
TEST_PACKAGES ?= $(CMD_PACKAGES) $(PKG_PACKAGES) $(INTERNAL_PACKAGES)
TEST_EXCLUDE  ?=
TEST_RUN      ?=
TEST_SKIP     ?=
TEST_SHARD    ?= shard
TEST_SHARD_PACKAGES = $(if $(TEST_EXCLUDE),$(shell printf '%s\n' $(TEST_PACKAGES) | grep -v -x -E '$(TEST_EXCLUDE)'),$(TEST_PACKAGES))
test_shard_filters = $(if $(TEST_RUN),-run '^($(TEST_RUN))$$') $(if $(TEST_SKIP),-skip '^($(TEST_SKIP))$$')
.PHONY: test-packages
test-packages: manifests envtest xet-build ## 🧪 Run one shard of the test suite
	$(call run_go_test,$(test_shard_filters) $(TEST_SHARD_PACKAGES),$(TEST_SHARD))

.PHONY: test-no-xet
test-no-xet: fmt vet manifests envtest ## 🧪 Run tests excluding ome-agent
	@echo "\n🧪 Running test suite (excluding ome-agent, Toolchain: $(GOTOOLCHAIN))..."
	$(call run_go_test,$(CMD_PACKAGES_NO_XET),cmd,-no-xet)
	$(call run_go_test,$(PKG_PACKAGES),pkg,-no-xet)
	$(call run_go_test,$(INTERNAL_PACKAGES),internal,-no-xet)
	@echo "\n🎉 All tests completed successfully (excluding ome-agent)!"

.PHONY: coverage cover-check
coverage: cover-check ## Show coverage summary and enforce threshold

cover-check: ## Enforce the minimum average coverage (COVER_MIN, currently 50)
	@bash hack/check-coverage.sh "$(COVER_MIN)"
DEP_CRDS_DIR := tests/integration/dep-crds

# Each <bundle>-crds target copies CRD YAMLs from the corresponding
# go.mod module into tests/integration/dep-crds/<bundle>/. The envtest
# suites point at these directories (framework.OptionalCRDBundle). The
# module-vendored bundles (lws, keda, gateway-api, scheduler-plugins,
# kueue) are gitignored and regenerated here — NOT committed; only the
# hand-vendored bundles (envoy-gateway, prometheus-operator, gke-slice)
# are tracked, with a SOURCE file. `make integration-test` runs dep-crds
# as a prerequisite, and CI runs `make dep-crds` to catch a module
# restructuring the copied paths after a go.mod bump.
#
# Pattern follows kueue/Makefile-deps.mk: locate via `go list -m
# -mod=readonly`, copy via `cp -f`, never write to GOPATH.

.PHONY: dep-crds
dep-crds: lws-crds keda-crds gateway-api-crds scheduler-plugins-crds kueue-crds ## 🧪 Vendor optional-CRD YAMLs from go.mod modules

.PHONY: lws-crds
lws-crds: ## Vendor sigs.k8s.io/lws CRDs (leaderworkerset.x-k8s.io)
	@mkdir -p $(DEP_CRDS_DIR)/lws
	@LWS_DIR=$$(go list -m -mod=readonly -f "{{.Dir}}" sigs.k8s.io/lws 2>/dev/null) ; \
	if [ -z "$$LWS_DIR" ]; then echo "sigs.k8s.io/lws not in go.mod; skipping lws-crds" >&2; exit 0; fi ; \
	cp -f "$$LWS_DIR/config/crd/bases/"*.yaml $(DEP_CRDS_DIR)/lws/ ; \
	echo "✅ Vendored LWS CRDs to $(DEP_CRDS_DIR)/lws/"

.PHONY: keda-crds
keda-crds: ## Vendor github.com/kedacore/keda CRDs (keda.sh — ScaledObject, ScaledJob, TriggerAuthentication, ClusterTriggerAuthentication)
	@mkdir -p $(DEP_CRDS_DIR)/keda
	@KEDA_DIR=$$(go list -m -mod=readonly -f "{{.Dir}}" github.com/kedacore/keda/v2 2>/dev/null) ; \
	if [ -z "$$KEDA_DIR" ]; then echo "github.com/kedacore/keda/v2 not in go.mod; skipping keda-crds" >&2; exit 0; fi ; \
	cp -f "$$KEDA_DIR/config/crd/bases/"*.yaml $(DEP_CRDS_DIR)/keda/ ; \
	echo "✅ Vendored KEDA CRDs to $(DEP_CRDS_DIR)/keda/"

.PHONY: gateway-api-crds
gateway-api-crds: ## Vendor sigs.k8s.io/gateway-api standard-channel CRDs (HTTPRoute)
	@mkdir -p $(DEP_CRDS_DIR)/gateway-api
	@GA_DIR=$$(go list -m -mod=readonly -f "{{.Dir}}" sigs.k8s.io/gateway-api 2>/dev/null) ; \
	if [ -z "$$GA_DIR" ]; then echo "sigs.k8s.io/gateway-api not in go.mod; skipping gateway-api-crds" >&2; exit 0; fi ; \
	cp -f "$$GA_DIR/config/crd/standard/gateway.networking.k8s.io_httproutes.yaml" $(DEP_CRDS_DIR)/gateway-api/ ; \
	echo "✅ Vendored Gateway API CRDs to $(DEP_CRDS_DIR)/gateway-api/"

.PHONY: scheduler-plugins-crds
scheduler-plugins-crds: ## Vendor sigs.k8s.io/scheduler-plugins CRDs (scheduling.x-k8s.io — PodGroup)
	@mkdir -p $(DEP_CRDS_DIR)/scheduler-plugins
	@SP_DIR=$$(go list -m -mod=readonly -f "{{.Dir}}" sigs.k8s.io/scheduler-plugins 2>/dev/null) ; \
	if [ -z "$$SP_DIR" ]; then echo "sigs.k8s.io/scheduler-plugins not in go.mod; skipping scheduler-plugins-crds" >&2; exit 0; fi ; \
	cp -f "$$SP_DIR/config/crd/bases/scheduling.x-k8s.io_podgroups.yaml" $(DEP_CRDS_DIR)/scheduler-plugins/ ; \
	echo "✅ Vendored scheduler-plugins CRDs to $(DEP_CRDS_DIR)/scheduler-plugins/"

.PHONY: kueue-crds
kueue-crds: ## Vendor sigs.k8s.io/kueue CRDs (kueue.x-k8s.io — ResourceFlavor, ClusterQueue, LocalQueue, Workload, …)
	@mkdir -p $(DEP_CRDS_DIR)/kueue
	@KUEUE_DIR=$$(go list -m -mod=readonly -f "{{.Dir}}" sigs.k8s.io/kueue 2>/dev/null) ; \
	if [ -z "$$KUEUE_DIR" ]; then echo "sigs.k8s.io/kueue not in go.mod; skipping kueue-crds" >&2; exit 0; fi ; \
	cp -f "$$KUEUE_DIR/config/components/crd/bases/"*.yaml $(DEP_CRDS_DIR)/kueue/ ; \
	echo "✅ Vendored Kueue CRDs to $(DEP_CRDS_DIR)/kueue/"

KUEUE_IMAGE_REPO ?= registry.k8s.io/kueue/kueue
# Namespaces carrying this label are the ONLY ones Kueue manages for pod-based
# integrations. Every OME-derived pod carries a queue-name label, so without
# this opt-in an installed Kueue would gate every pod in every suite. Mirrored
# by kueueManagedLabel in the multi-cluster KIND suite, which fails fast if the
# rendered manifest and the Go constant ever drift.
KUEUE_MANAGED_LABEL ?= ome.io/kueue-managed

# Shell snippet printing the extracted module source for KUEUE_CRD_VERSION.
# `go list` reports a path only for a module already extracted, so the download
# is what makes this work on a clean checkout; GOTOOLCHAIN=auto because a
# version ahead of the go.mod pin can declare a newer go directive.
KUEUE_MOD_DIR = GOTOOLCHAIN=auto go mod download sigs.k8s.io/kueue@$(KUEUE_CRD_VERSION) >/dev/null || true ; \
	go list -m -mod=mod -f "{{.Dir}}" sigs.k8s.io/kueue@$(KUEUE_CRD_VERSION) 2>/dev/null

.PHONY: kueue-install
kueue-install: kustomize ## Render the Kueue install manifest for the KIND suites (deployment + webhooks, not just CRDs)
	@# The KIND suites need Kueue RUNNING, not just its CRDs: pods are gated by
	@# its mutating webhook, so an in-cluster deployment is the only way to
	@# observe admission. Rendered here rather than in the test, so a suite
	@# reads a static file.
	@mkdir -p $(DEP_CRDS_DIR)/kueue-install
	@KUEUE_DIR=$$($(KUEUE_MOD_DIR)) ; \
	if [ -z "$$KUEUE_DIR" ]; then echo "cannot fetch sigs.k8s.io/kueue@$(KUEUE_CRD_VERSION); skipping kueue-install" >&2; exit 0; fi ; \
	$(KUSTOMIZE) build "$$KUEUE_DIR/config/default" \
		| sed -E "s#image: .*/kueue/kueue:.*#image: $(KUEUE_IMAGE_REPO):$(KUEUE_CRD_VERSION)#" \
		| sed -E "s#imagePullPolicy: Always#imagePullPolicy: IfNotPresent#" \
		| sed -E "s#^(    kind: Configuration)\$$#\\1\\n    managedJobsNamespaceSelector:\\n      matchLabels:\\n        $(KUEUE_MANAGED_LABEL): \"true\"#" \
		> $(DEP_CRDS_DIR)/kueue-install/kueue.yaml ; \
	echo "✅ Rendered Kueue $(KUEUE_CRD_VERSION) install manifest to $(DEP_CRDS_DIR)/kueue-install/"

.PHONY: test-kindutil-unit
test-kindutil-unit: ## 🧪 Run KIND framework tests that do not require Docker
	@GOTOOLCHAIN=$(GOTOOLCHAIN) $(GO_CMD) test ./tests/integration/kindutil \
		-run '^Test(DeployOME|ShouldApplyCRDs|ManagerOptions)' -count=1

.PHONY: integration-test
integration-test: fmt vet manifests envtest dep-crds xet-build test-kindutil-unit ## 🧪 Run integration tests
	@echo "🧪 Running integration tests..."
	@# xet-build is a prerequisite because the tests/ root suite builds
	@# cmd/ome-agent, which links the xet staticlib via cgo
	@# (-L pkg/xet/target/release); TEST_ENV puts that same path on
	@# LD_LIBRARY_PATH/DYLD_LIBRARY_PATH so the built binary also loads.
	@# Most test packages under tests/ are Ginkgo suites. Each Ginkgo
	@# package has a single TestXxx(t) entry that calls util.RunSuite
	@# which registers Gomega's fail handler with ginkgo.RunSpecs.
	@#
	@# Excluded packages:
	@#   - plain testing.T packages, NOT Ginkgo suites (they do not import
	@#     ginkgo, so its flags are unregistered): -ginkgo.trace below would
	@#     error with `flag provided but not defined: -ginkgo.trace` and fail
	@#     the binary before any test runs. tests/perf/* and the scheduler
	@#     rollout package are of this kind.
	@#   - any package whose directory name ends in _kind: such a suite needs
	@#     a real kubelet in a container runtime. The `_kind$$` filter below
	@#     drops it automatically instead of hanging the envtest run.
	@#   - tests/integration/kindutil: most of its tests need Docker. The ones
	@#     that do not run through test-kindutil-unit.
	@#   - tests/rolloutspec: the rollout behavior lock runs through its own
	@#     targets (rollout-behavior-lock, rollout-behavior-lock-shard).
	@#
	@# Verbosity policy: -ginkgo.v is OFF by default. With it on, Ginkgo
	@# flushes the per-spec GinkgoWriter for every passing spec, which
	@# turns the framework.SetupTestLogger output (controller-runtime
	@# logs at ErrorLevel) into a wall of red text on green runs.
	@# Without -ginkgo.v, passing specs collapse to "•" and Ginkgo still
	@# dumps the full GinkgoWriter on failures — so the failure trace
	@# you actually need is preserved via -ginkgo.trace.
	@# Set GINKGO_VERBOSE=1 to opt back in (or TEST_LOG_LEVEL=-1 for debug).
	@#
	@# Timeout: go test defaults to 10m PER PACKAGE. 20m gives headroom
	@# without masking a genuine deadlock — any real loop bug would
	@# still hang past 20m.
	@PKGS=$$(go list ./tests/... | grep -v -E '/kindutil($$|/)|_kind$$|/tests/perf/|/tests/rolloutspec($$|/)|/integration/multicluster$$|/controller/scheduler_rollout$$') ; \
		$(TEST_ENV) go test -v -p $(INTEGRATION_TEST_PARALLELISM) -timeout=20m $$PKGS $(if $(GINKGO_VERBOSE),-ginkgo.v) -ginkgo.trace
	@# The multicluster suite owns three envtest control planes. Run it after the
	@# package-parallel suites so periodic cross-apiserver assertions get a
	@# responsive API server rather than competing with every suite's startup.
	@# Exact package, NOT /...: a suite nested under it may need a container
	@# runtime and does not belong to this target.
	@$(TEST_ENV) go test -v -p $(INTEGRATION_TEST_PARALLELISM) -timeout=20m ./tests/integration/multicluster \
		$(if $(GINKGO_VERBOSE),-ginkgo.v) -ginkgo.trace
	@echo "✅ Integration tests passed"

.PHONY: test-kind
test-kind: xet-build dep-crds ## 🧪 Run KIND-backed integration tests (real kubelet — needs docker + kind locally)
	@echo "🧪 Running KIND-backed integration tests..."
	@PATH="$(LOCALBIN):$$PATH" command -v kind >/dev/null 2>&1 || { \
		echo "❌ kind is not installed. Install with: make kind (pins the version from hack/internal/tools/go.mod)"; \
		exit 1; \
	}
	@docker info >/dev/null 2>&1 || { \
		echo "❌ docker is not reachable. KIND tests need a running Docker daemon."; \
		exit 1; \
	}
	@# KIND_KEEP_CLUSTER=true keeps the cluster between runs for fast
	@# iteration. Set KIND_RECREATE=true to force a fresh cluster.
	@# GINKGO_FOCUS='regex' narrows to specific specs (e.g. 'PD per-Component').
	@# 90m timeout: 94 specs in the suite with per-spec timeouts up to
	@# kindLongTimeout=5m. Headroom for the long tail without masking a
	@# genuine deadlock.
	@PATH="$(LOCALBIN):$$PATH" \
		LD_LIBRARY_PATH="$(XET_LIB_PATH):$$LD_LIBRARY_PATH" \
		DYLD_LIBRARY_PATH="$(XET_LIB_PATH):$$DYLD_LIBRARY_PATH" \
		KIND_KEEP_CLUSTER=$${KIND_KEEP_CLUSTER:-true} \
		go test ./tests/integration/singlecluster/controller/omenative_coordination_kind/... \
		-v -timeout 90m $(if $(GINKGO_FOCUS),-ginkgo.focus '$(GINKGO_FOCUS)') -ginkgo.v
	@echo "✅ KIND integration tests passed"

.PHONY: test-kind-irmanaged
test-kind-irmanaged: xet-build dep-crds ## 🧪 Run KIND-backed IR-managed OMENative tests (real kubelet — needs docker + kind locally)
	@echo "🧪 Running KIND IR-managed OMENative tests..."
	@PATH="$(LOCALBIN):$$PATH" command -v kind >/dev/null 2>&1 || { \
		echo "❌ kind is not installed. Install with: make kind (pins the version from hack/internal/tools/go.mod)"; \
		exit 1; \
	}
	@docker info >/dev/null 2>&1 || { \
		echo "❌ docker is not reachable. KIND tests need a running Docker daemon."; \
		exit 1; \
	}
	@# Exercises the IR-managed path (the production default),
	@# which test-kind's omenative_coordination_kind suite deliberately disables. Uses
	@# its OWN cluster (ome-irmanaged-kind) with the inferencereplica
	@# controller registered + IR-managed enabled. On a resource-constrained
	@# host (e.g. an 8GB Colima VM) run `make test-kind-clean` first so this
	@# cluster doesn't contend with the coordination cluster.
	@PATH="$(LOCALBIN):$$PATH" \
		LD_LIBRARY_PATH="$(XET_LIB_PATH):$$LD_LIBRARY_PATH" \
		DYLD_LIBRARY_PATH="$(XET_LIB_PATH):$$DYLD_LIBRARY_PATH" \
		KIND_KEEP_CLUSTER=$${KIND_KEEP_CLUSTER:-true} \
		go test ./tests/integration/singlecluster/controller/irmanaged_kind/... \
		-v -timeout 30m $(if $(GINKGO_FOCUS),-ginkgo.focus '$(GINKGO_FOCUS)') -ginkgo.v
	@echo "✅ KIND IR-managed tests passed"

.PHONY: test-kind-raw
test-kind-raw: xet-build dep-crds ## 🧪 Run KIND-backed RawDeployment tests (real kubelet — needs docker + kind locally)
	@echo "🧪 Running KIND RawDeployment tests..."
	@PATH="$(LOCALBIN):$$PATH" command -v kind >/dev/null 2>&1 || { \
		echo "❌ kind is not installed. Install with: make kind (pins the version from hack/internal/tools/go.mod)"; \
		exit 1; \
	}
	@docker info >/dev/null 2>&1 || { \
		echo "❌ docker is not reachable. KIND tests need a running Docker daemon."; \
		exit 1; \
	}
	@# RawDeployment end-to-end on a real kubelet (its own cluster ome-raw-kind):
	@# the Deployment must actually schedule pods that report Ready, which the
	@# envtest controller/inferenceservice suite cannot observe.
	@PATH="$(LOCALBIN):$$PATH" \
		LD_LIBRARY_PATH="$(XET_LIB_PATH):$$LD_LIBRARY_PATH" \
		DYLD_LIBRARY_PATH="$(XET_LIB_PATH):$$DYLD_LIBRARY_PATH" \
		KIND_KEEP_CLUSTER=$${KIND_KEEP_CLUSTER:-true} \
		go test ./tests/integration/singlecluster/controller/rawdeployment_kind/... \
		-v -timeout 20m $(if $(GINKGO_FOCUS),-ginkgo.focus '$(GINKGO_FOCUS)') -ginkgo.v
	@echo "✅ KIND RawDeployment tests passed"

.PHONY: test-kind-scheduler-failover
test-kind-scheduler-failover: xet-build dep-crds ## 🧪 Run the gang scheduler KIND suite: leader failover and gang preemption (real kubelet — needs docker, kind and helm locally)
	@echo "🧪 Running the scheduler KIND suite (leader failover, gang preemption)..."
	@PATH="$(LOCALBIN):$$PATH" command -v kind >/dev/null 2>&1 || { \
		echo "❌ kind is not installed. Install with: make kind (pins the version from hack/internal/tools/go.mod)"; \
		exit 1; \
	}
	@PATH="$(LOCALBIN):$$PATH" command -v helm >/dev/null 2>&1 || { \
		echo "❌ helm is not installed. Install with: make helm (the suite installs charts/ome-scheduler)"; \
		exit 1; \
	}
	@docker info >/dev/null 2>&1 || { \
		echo "❌ docker is not reachable. KIND tests need a running Docker daemon."; \
		exit 1; \
	}
	@# Installs charts/ome-scheduler with two replicas and gang preemption into
	@# its OWN cluster (ome-scheduler-failover-kind, four workers), kills the
	@# leader's node, and frees a domain for a higher-priority gang.
	@# The suite skips without OME_TEST_SCHEDULER, so it defaults to the chart's name.
	@PATH="$(LOCALBIN):$$PATH" \
		LD_LIBRARY_PATH="$(XET_LIB_PATH):$$LD_LIBRARY_PATH" \
		DYLD_LIBRARY_PATH="$(XET_LIB_PATH):$$DYLD_LIBRARY_PATH" \
		KIND_KEEP_CLUSTER=$${KIND_KEEP_CLUSTER:-true} \
		OME_TEST_SCHEDULER=$${OME_TEST_SCHEDULER:-ome-scheduler} \
		go test ./tests/integration/singlecluster/controller/scheduler_failover_kind/... \
		-v -timeout 30m $(if $(GINKGO_FOCUS),-ginkgo.focus '$(GINKGO_FOCUS)') -ginkgo.v
	@echo "✅ scheduler KIND suite passed"

.PHONY: test-kind-clean
test-kind-clean: ## 🧹 Delete leftover KIND clusters from prior test-kind runs
	@PATH="$(LOCALBIN):$$PATH" kind get clusters 2>/dev/null | while read -r c; do \
		echo "🧹 Deleting kind cluster: $$c"; \
		PATH="$(LOCALBIN):$$PATH" kind delete cluster --name "$$c"; \
	done

# Alfred's E2E harness runs a nested KWOK control-plane in an isolated host
# namespace and points a real Alfred pod at that simulated API server.
ALFRED_E2E_IMG ?= $(ALFRED_IMG)
ALFRED_E2E_HOST_KUBECONFIG ?= $(KUBECONFIG)
ALFRED_E2E_HOST_CONTEXT ?=
ALFRED_E2E_NAMESPACE ?= alfred-e2e
ALFRED_E2E_PULL_SECRET_SOURCE ?= ome/alfred-build-registry

.PHONY: alfred-e2e-cluster
alfred-e2e-cluster: kustomize ## 🎩 Create an isolated nested KWOK Alfred E2E cluster
	@ALFRED_E2E_HOST_KUBECONFIG="$(ALFRED_E2E_HOST_KUBECONFIG)" \
		ALFRED_E2E_HOST_CONTEXT="$(ALFRED_E2E_HOST_CONTEXT)" \
		ALFRED_E2E_NAMESPACE="$(ALFRED_E2E_NAMESPACE)" \
		ALFRED_E2E_PULL_SECRET_SOURCE="$(ALFRED_E2E_PULL_SECRET_SOURCE)" \
		ALFRED_E2E_IMG="$(ALFRED_E2E_IMG)" \
		KUSTOMIZE_BIN="$(KUSTOMIZE)" \
		hack/alfred-e2e/create.sh

.PHONY: alfred-e2e-fragmentation
alfred-e2e-fragmentation: ## 🎩 Load and verify the deterministic fragmentation scenario
	@ALFRED_E2E_HOST_KUBECONFIG="$(ALFRED_E2E_HOST_KUBECONFIG)" \
		ALFRED_E2E_HOST_CONTEXT="$(ALFRED_E2E_HOST_CONTEXT)" \
		ALFRED_E2E_NAMESPACE="$(ALFRED_E2E_NAMESPACE)" \
		hack/alfred-e2e/fragmentation.sh

.PHONY: alfred-e2e-verify
alfred-e2e-verify: ## 🎩 Re-check Alfred metrics and recommendations in the E2E cluster
	@ALFRED_E2E_HOST_KUBECONFIG="$(ALFRED_E2E_HOST_KUBECONFIG)" \
		ALFRED_E2E_HOST_CONTEXT="$(ALFRED_E2E_HOST_CONTEXT)" \
		ALFRED_E2E_NAMESPACE="$(ALFRED_E2E_NAMESPACE)" \
		hack/alfred-e2e/verify.sh

.PHONY: alfred-e2e-clean
alfred-e2e-clean: ## 🎩 Delete the isolated nested-KWOK E2E namespace
	@ALFRED_E2E_HOST_KUBECONFIG="$(ALFRED_E2E_HOST_KUBECONFIG)" \
		ALFRED_E2E_HOST_CONTEXT="$(ALFRED_E2E_HOST_CONTEXT)" \
		ALFRED_E2E_NAMESPACE="$(ALFRED_E2E_NAMESPACE)" \
		hack/alfred-e2e/delete.sh


.PHONY: site-server
site-server: hugo ## 🌐 Start Hugo development server
	@echo "🌐 Starting Hugo development server..."
	@cd site && $(HUGO) server
	@echo "✅ Hugo server started"
