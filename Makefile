# kube-foundationdb: etcd shim for Kubernetes/kcp backed by FoundationDB.
#
# FoundationDB lives under .fdb/ of the checkout: `make fdb-install` puts the
# client library, headers, fdbserver and fdbcli there without root (see
# hack/install-fdb.sh). All Go builds need cgo pointed at that libfdb_c.
#
# The Prow jobs (.prow.yaml, hack/ci/prow/job.sh) run these same targets.

SHELL := /usr/bin/env bash

REPO_ROOT   := $(shell pwd)
FDB_DIR     := $(REPO_ROOT)/.fdb
FDB_CLUSTER := $(FDB_DIR)/fdb.cluster
FDB_VERSION ?= 7.3.77
# fdbserver processes `make fdb-start` runs. One process takes every role; a
# second roughly doubles commit throughput, which CI's write-heavy tests need.
FDB_PROCESSES ?= 1

export FDB_CLUSTER_FILE := $(FDB_CLUSTER)
export CGO_CFLAGS  := -I$(FDB_DIR)/include
export CGO_LDFLAGS := -L$(FDB_DIR)/lib -Wl,-rpath,$(FDB_DIR)/lib

KCP_BINARY ?= $(REPO_ROOT)/../../kcp-dev/kcp/bin/kcp
# The kcp releases the e2e suite is run against: the latest three minors.
KCP_VERSIONS ?= v0.34.1 v0.33.8 v0.32.5

# The etcd the migration e2e copies from and the benchmark compares with.
ETCD_VERSION ?= v3.7.5

IMAGE ?= kube-foundationdb:dev
CHART_DIR := deploy/chart

.PHONY: help
help: ## list the targets
	@grep -hE '^[a-zA-Z0-9_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  %-22s %s\n", $$1, $$2}'

.PHONY: build
build: ## build bin/kube-foundationdb and bin/etcd-migrate
	go build -o bin/kube-foundationdb ./cmd/kube-foundationdb
	CGO_ENABLED=0 go build -o bin/etcd-migrate ./cmd/etcd-migrate

# ---- FoundationDB for development and tests ----

.PHONY: fdb-install
fdb-install: ## install FoundationDB $(FDB_VERSION) into .fdb/ (no root)
	FDB_VERSION=$(FDB_VERSION) FDB_DIR=$(FDB_DIR) hack/install-fdb.sh

.PHONY: fdb-start
fdb-start: ## start a single-node FoundationDB server (idempotent)
	@if $(FDB_DIR)/bin/fdbcli -C $(FDB_CLUSTER) --exec "status minimal" --timeout 5 2>/dev/null | grep -q "available"; then \
		echo "FoundationDB already running"; \
	else \
		mkdir -p $(FDB_DIR)/data $(FDB_DIR)/logs; \
		nohup $(FDB_DIR)/bin/fdbserver -p 127.0.0.1:4500 -C $(FDB_CLUSTER) \
			--datadir $(FDB_DIR)/data --logdir $(FDB_DIR)/logs \
			> $(FDB_DIR)/logs/fdbserver.out 2>&1 & \
		for ((i = 2; i <= $(FDB_PROCESSES); i++)); do \
			port=$$((4499 + i)); mkdir -p $(FDB_DIR)/data-$$port; \
			nohup $(FDB_DIR)/bin/fdbserver -p 127.0.0.1:$$port -C $(FDB_CLUSTER) \
				--datadir $(FDB_DIR)/data-$$port --logdir $(FDB_DIR)/logs \
				> $(FDB_DIR)/logs/fdbserver-$$port.out 2>&1 & \
		done; \
		sleep 2; \
		$(FDB_DIR)/bin/fdbcli -C $(FDB_CLUSTER) --exec "configure new single ssd" --timeout 20 || true; \
		for i in $$(seq 1 30); do \
			if $(FDB_DIR)/bin/fdbcli -C $(FDB_CLUSTER) --exec "status minimal" --timeout 5 2>/dev/null | grep -q "available"; then break; fi; \
			sleep 1; \
		done; \
		$(FDB_DIR)/bin/fdbcli -C $(FDB_CLUSTER) --exec "status minimal" --timeout 20; \
	fi

.PHONY: fdb-stop
fdb-stop: ## stop the server fdb-start started
	pkill -f "fdbserver -p 127.0.0.1:45[0-9][0-9] -C $(FDB_CLUSTER)" || true

.PHONY: run
run: build fdb-start ## run the shim on 127.0.0.1:2379
	./bin/kube-foundationdb --listen-address 127.0.0.1:2379

# ---- Checks that need no FoundationDB server ----

.PHONY: verify
verify: verify-fmt vet verify-tidy chart-lint ## everything a pull request must pass without a database

.PHONY: verify-fmt
verify-fmt: ## gofmt
	@out=$$(gofmt -l cmd pkg test); \
	if [ -n "$$out" ]; then echo "unformatted files:"; echo "$$out"; exit 1; fi

.PHONY: vet
vet: ## go vet, both modules
	go vet ./...
	cd test/robustness && go vet ./...

.PHONY: verify-tidy
verify-tidy: ## go.mod and go.sum are tidy, both modules
	go mod tidy -diff
	cd test/robustness && go mod tidy -diff

.PHONY: chart-lint
chart-lint: ## lint the Helm chart and render it with each example values file
	helm lint $(CHART_DIR) --strict --set foundationdb.clusterFile.value=kube:fdb@127.0.0.1:4500
	@for values in $(CHART_DIR)/ci/*.yaml; do \
		echo "== helm template -f $$values"; \
		helm template kube-foundationdb $(CHART_DIR) --namespace kube-foundationdb -f $$values > /dev/null || exit 1; \
	done

# ---- Tests against a real FoundationDB ----

.PHONY: test
test: test-driver test-smoke ## driver and smoke tests

.PHONY: test-driver
test-driver: fdb-start ## driver unit/integration tests (real FDB)
	FDB_CONNECTION_STRING="kube:fdb@127.0.0.1:4500" go test ./pkg/drivers/fdb/ -count=1 -timeout 600s

SMOKE_PORT ?= 23790

.PHONY: test-smoke
test-smoke: build fdb-start ## etcd clientv3 smoke tests against a shim this target starts
	@./bin/kube-foundationdb --listen-address 127.0.0.1:$(SMOKE_PORT) --metrics-bind-address 0 \
		--fdb-directory smoke-$$$$ > $(FDB_DIR)/logs/shim-smoke.log 2>&1 & pid=$$!; \
	trap 'kill $$pid 2>/dev/null' EXIT; \
	for i in $$(seq 1 30); do \
		(exec 3<>/dev/tcp/127.0.0.1/$(SMOKE_PORT)) 2>/dev/null && break; \
		sleep 1; \
	done; \
	KUBE_FDB_ENDPOINT=http://127.0.0.1:$(SMOKE_PORT) go test ./test/smoke/ -v -count=1 \
		|| { echo "---- shim log ----"; tail -50 $(FDB_DIR)/logs/shim-smoke.log; exit 1; }

.PHONY: test-e2e
test-e2e: build fdb-start ## full e2e: the kcp binary at KCP_BINARY running on FoundationDB
	etcd=$$(hack/download-etcd.sh $(ETCD_VERSION)) || exit 1; \
	ETCD_BINARY=$$etcd KCP_BINARY=$(KCP_BINARY) go test ./test/e2e/ -v -count=1 -timeout 1500s

.PHONY: test-e2e-kcp
test-e2e-kcp: build fdb-start ## the e2e against each kcp release in KCP_VERSIONS (downloaded into .kcp/)
	@etcd=$$(hack/download-etcd.sh $(ETCD_VERSION)) || exit 1; \
	for version in $(KCP_VERSIONS); do \
		kcp=$$(hack/download-kcp.sh $$version) || exit 1; \
		echo "== kcp $$version"; \
		ETCD_BINARY=$$etcd KCP_BINARY=$$kcp go test ./test/e2e/ -v -count=1 -timeout 1500s || exit 1; \
	done

.PHONY: test-robustness
test-robustness: fdb-start ## etcd robustness harness: kube traffic + linearizability validation
	cd test/robustness && FDB_CONNECTION_STRING="kube:fdb@127.0.0.1:4500" go test . -count=1 -timeout 1800s

.PHONY: bench
bench: ## kube-style workload benchmark against a running shim (see test/bench)
	go run ./test/bench --endpoint http://127.0.0.1:2379 --prefix /registry/bench-$$(date +%s)

.PHONY: bench-compare
bench-compare: build fdb-start ## the benchmark against the shim and against real etcd, side by side
	hack/bench-compare.sh

# ---- Image and chart ----

.PHONY: image
image: ## build the linux container image $(IMAGE)
	docker build --build-arg FDB_VERSION=$(FDB_VERSION) -t $(IMAGE) .

.PHONY: docker
docker: image

.PHONY: e2e-kind
e2e-kind: ## the image, installed with the chart next to a FoundationDB in a kind cluster, serving etcd clients
	IMAGE=$(IMAGE) FDB_VERSION=$(FDB_VERSION) hack/e2e-kind.sh

# ---- Upstream Kubernetes conformance (sig-api-machinery) ----
# k3s runs in Docker with this shim as its datastore; the official conformance
# image then runs the sig-api-machinery suite against it. Mirrors f8n's harness.
#
# `make conformance-all` does the whole run. The three targets below it are the
# same steps by hand, with the shim in a terminal of its own.

K8S_VERSION ?= v1.37.4
# The Kubernetes minors conformance is run against: the latest three.
K8S_VERSIONS ?= v1.37.4 v1.36.8 v1.35.12
# Features orthogonal to storage (f8n's list), plus the ResourceQuota
# terminating-scopes spec: it races quota-usage propagation through the
# admission cache (several watch hops) and flakes about 1 run in 7 on loaded
# machines.
CONFORMANCE_SKIP ?= StorageVersionAPI|DynamicResourceAllocation|MutatingAdmissionPolicy|CoordinatedLeaderElection|VolumeAttributesClass|OrderedNamespaceDeletion|Slow|Flaky|should\shonor\stimeout|verify\sResourceQuota\swith\sterminating\sscopes

.PHONY: conformance-all
conformance-all: build fdb-start ## shim + k3s $(K8S_VERSION) + sig-api-machinery conformance, start to finish
	K8S_VERSION=$(K8S_VERSION) CONFORMANCE_SKIP='$(CONFORMANCE_SKIP)' hack/conformance.sh

.PHONY: conformance-shim
conformance-shim: build fdb-start ## shim for the k3s conformance cluster (0.0.0.0:2380)
	./bin/kube-foundationdb --listen-address 0.0.0.0:2380 \
		--metrics-bind-address 127.0.0.1:18081 --fdb-directory k3s-conformance

.PHONY: conformance-k3s
conformance-k3s: ## k3s in Docker using the shim as datastore (run conformance-shim first)
	docker rm -f k3s 2>/dev/null || true
	docker volume rm -f kubeconfig 2>/dev/null || true
	docker run -d --name k3s --privileged \
		--add-host=host.docker.internal:host-gateway \
		-e K3S_DATASTORE_ENDPOINT="http://host.docker.internal:2380" \
		-e K3S_TOKEN=devtoken \
		-v kubeconfig:/etc/rancher/k3s \
		docker.io/rancher/k3s:$(K8S_VERSION)-k3s1 server \
		--kube-apiserver-arg=etcd-compaction-interval=10s \
		--disable=coredns,servicelb,traefik,local-storage,metrics-server \
		--disable-network-policy
	@until docker exec k3s kubectl get --raw /readyz >/dev/null 2>&1; do sleep 2; done
	@echo "k3s ready on FoundationDB"

.PHONY: conformance
conformance: ## run upstream sig-api-machinery conformance against the k3s cluster
	docker rm -f kubeconformance 2>/dev/null || true
	docker run --rm --name kubeconformance \
		--network container:k3s \
		-e KUBECONFIG="/etc/rancher/k3s/k3s.yaml" \
		-e E2E_FOCUS="sig-api-machinery" \
		-e E2E_SKIP="$(CONFORMANCE_SKIP)" \
		-v kubeconfig:/etc/rancher/k3s:ro \
		--entrypoint /usr/local/bin/kubeconformance \
		registry.k8s.io/conformance:$(K8S_VERSION)
