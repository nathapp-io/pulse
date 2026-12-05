.PHONY: build test race lint vet fmt tidy docker-prober docker-viewer docker-debug clean

GO      ?= go
BIN     := bin
TAGS    :=
LDFLAGS := -s -w

build:
	$(GO) build $(TAGS) -ldflags '$(LDFLAGS)' -o $(BIN)/pulse-prober ./cmd/prober
	$(GO) build $(TAGS) -ldflags '$(LDFLAGS)' -o $(BIN)/pulse-viewer ./cmd/viewer

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

fmt:
	$(GO) fmt ./...

lint: vet

tidy:
	$(GO) mod tidy

# static, non-root, CGO-free (modernc.org/sqlite keeps CGO off)
docker-prober:
	docker buildx build --platform linux/amd64,linux/arm64 --target production --build-arg ROLE=prober -t pulse-prober:dev .

docker-viewer:
	docker buildx build --platform linux/amd64,linux/arm64 --target production --build-arg ROLE=viewer -t pulse-viewer:dev .

docker-debug:
	docker buildx build --platform linux/amd64,linux/arm64 --target debug -t pulse-debug:dev .

clean:
	rm -rf $(BIN)
