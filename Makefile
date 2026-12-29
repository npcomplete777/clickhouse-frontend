.PHONY: all build build-oss build-ee build-nochdb ui test clean dev

BINARY_DIR := bin
UI_DIR := ui

all: ui build-oss build-ee

ui:
	cd $(UI_DIR) && npm install && npm run build

build: ui build-oss

build-oss:
	mkdir -p $(BINARY_DIR)
	go build -ldflags="-s -w" -trimpath -o $(BINARY_DIR)/granule ./cmd/granule

build-ee:
	mkdir -p $(BINARY_DIR)
	go build -ldflags="-s -w" -trimpath -o $(BINARY_DIR)/granule-ee ./cmd/granule-ee

build-nochdb:
	mkdir -p $(BINARY_DIR)
	go build -tags nochdb -ldflags="-s -w" -trimpath -o $(BINARY_DIR)/granule-cloud ./cmd/granule

test:
	cd $(UI_DIR) && npm test
	go test -v -race ./pkg/... ./internal/... ./ee/...

dev: build-oss
	./$(BINARY_DIR)/granule dev --clickhouse-addr 127.0.0.1:9000 --database meridian --listen 127.0.0.1:8080

clean:
	rm -rf $(BINARY_DIR) $(UI_DIR)/dist
