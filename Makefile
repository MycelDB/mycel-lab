.PHONY: test build build-mycel-lab build-provider-emulator fmt check-docs check-workflows check-semantic-refactoring-manifests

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

fmt:
	gofmt -w $$(find . -name '*.go')

check-docs:
	python3 scripts/checkDocs.py docs/ tests/reliability/

check-workflows:
	python3 scripts/checkWorkflows.py
	python3 scripts/testWorkflowScripts.py
