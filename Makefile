.PHONY: all build build-oss build-ee build-nochdb ui test test-live e2e bench verify infra seed clean dev

BINARY_DIR := bin
UI_DIR := ui
CH_HTTP ?= http://127.0.0.1:18123

all: ui build-oss build-ee build-nochdb

ui:
	cd $(UI_DIR) && npm ci && npm run build

build: ui build-oss

build-oss:
	mkdir -p $(BINARY_DIR)
	go build -ldflags="-s -w" -trimpath -o $(BINARY_DIR)/granule ./cmd/granule

build-ee:
	mkdir -p $(BINARY_DIR)
	go build -ldflags="-s -w" -trimpath -o $(BINARY_DIR)/granule-ee ./cmd/granule-ee

# Stateless EE control plane without the chDB loader.
build-nochdb:
	mkdir -p $(BINARY_DIR)
	go build -tags nochdb -ldflags="-s -w" -trimpath -o $(BINARY_DIR)/granule-cloud ./cmd/granule-ee

# Unit tests. Live-infra tests skip when ClickHouse/Postgres aren't reachable.
test:
	cd $(UI_DIR) && npm test
	go test -race ./pkg/... ./internal/... ./ee/...

# Same, but missing infrastructure is a failure (run `make infra seed` first).
test-live:
	GRANULE_REQUIRE_LIVE=1 GRANULE_CH_NATIVE=127.0.0.1:19000 go test -count=1 -race ./pkg/... ./internal/... ./ee/...

infra:
	docker compose up -d

seed:
	python3 harness/seed_cluster.py --http-url $(CH_HTTP)

# Playwright against an already-running binary (GRANULE_E2E_URL, default :18080).
e2e:
	cd $(UI_DIR) && npm run test:e2e

bench:
	node scripts/bench.mjs

# Full pipeline: infra, seed, Go + UI tests, three binaries, Playwright, benchmark report.
verify:
	./scripts/verify_all.sh

dev: build-oss
	./$(BINARY_DIR)/granule dev --clickhouse-addr 127.0.0.1:9000 --database meridian --listen 127.0.0.1:8080

clean:
	rm -rf $(BINARY_DIR) $(UI_DIR)/dist/assets $(UI_DIR)/test-results test-results
