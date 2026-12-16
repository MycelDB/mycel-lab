.PHONY: test build build-mycel-lab build-provider-emulator fmt check-docs check-workflows check-semantic-refactoring-manifests phase3-contracts phase4-contracts phase5-contracts phase6-contracts phase7-contracts phase8-contracts phase9-contracts phase10-contracts phase11-contracts phase12-contracts phase13-contracts validate-semantic-refactor-evidence phase6h1-tuning phase6h4-storage phase6h5-execution phase6h6-matrix phase6h7-recovery phase6h8a-global-matrix phase6h8a-global-topology phase6h8a-global-dense phase6h8b-vamana phase6h8b-vamana-dense phase6h8b-ivf phase6h8b-ivf-pq phase6h8b-ivf-pq-scale phase6h8b-ivf-pq-spherical phase6h8b-ivf-pq-format phase6h8-corrective-diagnostic phase6-release-finalist

PROVIDER_EMULATOR_IMAGE ?= local/mycel-provider-emulator:dev
MYCEL_ANN_RELEASE_DATASET ?= ann-stress-random-ip-1m-768-v1
EVIDENCE ?=

test: check-semantic-refactoring-manifests
	go test ./...

check-semantic-refactoring-manifests:
	python3 scripts/generateSemanticRefactoringBenchmarkManifest.py --check

build: build-mycel-lab

build-mycel-lab:
	go build ./cmd/mycel-lab

build-provider-emulator:
	docker build -f Dockerfile.emulator -t $(PROVIDER_EMULATOR_IMAGE) .

phase3-contracts:
	GOWORK=off go run ./cmd/mycel-lab phase3 run-all --workspace-root .. --require-clean

phase4-contracts:
	GOWORK=off go run ./cmd/mycel-lab phase4 run-all --workspace-root .. --require-clean

phase5-contracts:
	GOWORK=off go run ./cmd/mycel-lab phase5 run-all --workspace-root .. --require-clean

phase6-contracts:
	GOWORK=off go run ./cmd/mycel-lab phase6 run-all --workspace-root .. --require-clean

phase7-contracts:
	GOWORK=off go run ./cmd/mycel-lab phase7 run-all --workspace-root .. --require-clean --timeout 30m

phase8-contracts:
	GOWORK=off go run ./cmd/mycel-lab phase8 run-all --workspace-root .. --require-clean --timeout 30m

phase9-contracts:
	GOWORK=off go run ./cmd/mycel-lab phase9 run-all --workspace-root .. --require-clean --timeout 30m

phase10-contracts:
	GOWORK=off go run ./cmd/mycel-lab phase10 run-all --workspace-root .. --require-clean --timeout 30m

phase11-contracts:
	GOWORK=off go run ./cmd/mycel-lab phase11 run-all --workspace-root .. --require-clean --timeout 30m

phase12-contracts:
	GOWORK=off go run ./cmd/mycel-lab phase12 run-all --workspace-root .. --require-clean --timeout 30m

phase13-contracts:
	GOWORK=off go run ./cmd/mycel-lab phase13 run-all --workspace-root .. --require-clean --timeout 30m

validate-semantic-refactor-evidence:
	@test -n "$(EVIDENCE)" || (echo "set EVIDENCE=<phase13-release-evidence.json>"; exit 1)
	GOWORK=off go run ./cmd/mycel-lab release-evidence validate "$(EVIDENCE)"

phase6h1-tuning:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-TUNING-001 --workspace-root .. --require-clean --timeout 45m

phase6h4-storage:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-STORAGE-001 --workspace-root .. --require-clean --timeout 30m

phase6h5-execution:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-EXECUTION-001 --workspace-root .. --require-clean --timeout 30m

phase6h6-matrix:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-MATRIX-001 --workspace-root .. --require-clean --timeout 15m

phase6h7-recovery:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-RECOVERY-001 --workspace-root .. --require-clean --timeout 30m

phase6h8a-global-matrix:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-GLOBAL-MATRIX-001 --workspace-root .. --require-clean --timeout 2h15m

phase6h8a-global-topology:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-GLOBAL-TOPOLOGY-001 --workspace-root .. --require-clean --timeout 2h15m

phase6h8a-global-dense:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-GLOBAL-DENSE-001 --workspace-root .. --require-clean --timeout 4h15m

phase6h8b-vamana:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-VAMANA-001 --workspace-root .. --require-clean --timeout 6h

phase6h8b-vamana-dense:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-VAMANA-DENSE-001 --workspace-root .. --require-clean --timeout 6h30m

phase6h8b-ivf:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-IVF-001 --workspace-root .. --require-clean --timeout 4h30m

phase6h8b-ivf-pq:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-IVF-PQ-001 --workspace-root .. --require-clean --timeout 4h30m

phase6h8b-ivf-pq-scale:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-IVF-PQ-SCALE-001 --workspace-root .. --require-clean --timeout 4h30m

phase6h8b-ivf-pq-spherical:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-IVF-PQ-SPHERICAL-001 --workspace-root .. --require-clean --timeout 4h30m

phase6h8b-ivf-pq-format:
	GOWORK=off go run ./cmd/mycel-lab phase6 run SR-ANN-IVF-PQ-FORMAT-001 --workspace-root .. --require-clean --timeout 30m

phase6h8-corrective-diagnostic:
	@test "$(MYCEL_ANN_RELEASE_ISOLATED_HOST)" = "1" || (echo "set MYCEL_ANN_RELEASE_ISOLATED_HOST=1 only on a reviewed quiet qualification host"; exit 1)
	cd ../mycel && GOWORK=off MYCEL_ANN_RELEASE_CORRECTIVE_DIAGNOSTIC=1 MYCEL_ANN_RELEASE_CORRECTIVE_REQUIRE_QUALIFIED=1 MYCEL_ANN_RELEASE_ISOLATED_HOST=1 go test ./internal/index/hnsw -run '^TestControlledANNReleaseCorrectiveDiagnostic$$' -count=1 -v -timeout=14h

phase6-release-finalist:
	@test "$(MYCEL_ANN_RELEASE_ISOLATED_HOST)" = "1" || (echo "set MYCEL_ANN_RELEASE_ISOLATED_HOST=1 only on a reviewed quiet qualification host"; exit 1)
	cd ../mycel && GOWORK=off MYCEL_ANN_RELEASE_QUALIFICATION=1 MYCEL_ANN_RELEASE_ISOLATED_HOST=1 MYCEL_ANN_RELEASE_DATASET="$(MYCEL_ANN_RELEASE_DATASET)" go test ./internal/index/hnsw -run '^TestControlledANNReleaseQualificationEvidence$$' -count=1 -v -timeout=14h

fmt:
	gofmt -w $$(find . -name '*.go')

check-docs:
	python3 scripts/checkDocs.py docs/ tests/reliability/

check-workflows:
	python3 scripts/checkWorkflows.py
	python3 scripts/testWorkflowScripts.py
