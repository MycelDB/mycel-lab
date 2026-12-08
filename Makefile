.PHONY: test build build-mycel-lab build-provider-emulator fmt check-docs check-workflows check-semantic-refactoring-manifests phase3-contracts phase4-contracts phase5-contracts phase6-contracts phase6h1-tuning phase6h4-storage phase6h5-execution phase6h6-matrix phase6h7-recovery

PROVIDER_EMULATOR_IMAGE ?= local/mycel-provider-emulator:dev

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

fmt:
	gofmt -w $$(find . -name '*.go')

check-docs:
	python3 scripts/checkDocs.py docs/ tests/reliability/

check-workflows:
	python3 scripts/checkWorkflows.py
	python3 scripts/testWorkflowScripts.py
