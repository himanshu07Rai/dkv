GO ?= go

.PHONY: check build test

check:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi
	$(GO) vet ./...
	$(GO) test -race -count=1 ./...
	@echo GATES_OK

test:
	$(GO) test -race -count=1 ./...

build:
	$(GO) build -o bin/kvd ./cmd/kvd
	$(GO) build -o bin/kvctl ./cmd/kvctl
