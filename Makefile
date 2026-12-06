# Load .env (if present) and export its variables to every recipe.
-include .env
export

COMPOSE := docker compose -f deploy/docker-compose.yml --env-file .env
GOOSE   := GOOSE_DRIVER=postgres GOOSE_DBSTRING="$(DATABASE_URL)" GOOSE_MIGRATION_DIR=migrations go tool goose
BINS    := api scheduler worker migrate chaos webhook-sink demo

.DEFAULT_GOAL := help
.PHONY: chaos chaos-up demo grafana-dashboard help up db down ps logs psql run-api run-worker run-scheduler run-sink migrate-up migrate-down migrate-status migrate-new build test test-integration lint fmt

help: ## Show available targets
	@grep -hE '^[a-zA-Z_-]+:.*## ' Makefile | awk 'BEGIN {FS = ":.*## "}; {printf "  %-18s %s\n", $$1, $$2}'

## --- Cluster (Docker Compose) ---
up: ## Build and start the whole cluster: postgres, migrate, api, scheduler, workers, prometheus, grafana
	$(COMPOSE) up -d --build
	@echo "dashboard: http://localhost:$(or $(API_PORT),8080)/ui/   grafana: http://localhost:$(or $(GRAFANA_PORT),3000)   prometheus: http://localhost:$(or $(PROMETHEUS_PORT),9090)"

db: ## Start only Postgres and wait until healthy (for running binaries with go run)
	$(COMPOSE) up -d --wait postgres

demo: ## Start the cluster for a live demo: short timings (deploy/demo.env) + demo control service
	$(COMPOSE) --env-file deploy/demo.env --profile demo up -d --build
	@echo "dashboard: http://localhost:$(or $(API_PORT),8080)/ui/  (switch on Demo in the header)   grafana: http://localhost:$(or $(GRAFANA_PORT),3000)"

## --- Chaos (Phase 6) ---
# make chaos N=1000 SEED=42 DURATION=5m   (SEED empty: the tool picks one and prints it)
N        ?= 200
SEED     ?=
DURATION ?= 2m
CHAOS_ARGS ?=
CHAOS_COMPOSE := $(COMPOSE) --env-file deploy/chaos.env

chaos-up: ## Start the cluster with chaos timings (deploy/chaos.env)
	$(CHAOS_COMPOSE) up -d --build

chaos: chaos-up ## Run chaos: make chaos N=1000 SEED=42 DURATION=5m CHAOS_ARGS="-faults kill-worker,pause-leader"
	set -a; . deploy/chaos.env; set +a; \
	go run ./cmd/chaos -n $(N) -duration $(DURATION) $(if $(SEED),-seed $(SEED)) $(CHAOS_ARGS)

down: ## Stop and remove containers, demo service included (keeps data volume)
	$(COMPOSE) --profile demo down

ps: ## Show cluster containers
	$(COMPOSE) ps

logs: ## Tail container logs (make logs s=worker for one service)
	$(COMPOSE) logs -f $(s)

## --- Run binaries locally (loads .env) ---
run-api: ## Run the API with go run
	go run ./cmd/api

run-worker: ## Run a worker with go run
	go run ./cmd/worker

run-scheduler: ## Run the scheduler (reaper, cron, outbox relay) with go run
	go run ./cmd/scheduler

run-sink: ## Run the demo webhook sink with go run (port SINK_PORT, default 8090)
	HTTP_PORT=$(or $(SINK_PORT),8090) go run ./cmd/webhook-sink

psql: ## Open a psql shell inside the Postgres container
	$(COMPOSE) exec postgres psql -U $(POSTGRES_USER) -d $(POSTGRES_DB)

## --- Migrations (goose) ---
migrate-up: ## Apply all pending migrations
	$(GOOSE) up

migrate-down: ## Roll back the most recent migration
	$(GOOSE) down

migrate-status: ## Show migration status
	$(GOOSE) status

migrate-new: ## Create a new SQL migration: make migrate-new name=create_tasks
	@test -n "$(name)" || (echo "usage: make migrate-new name=<snake_case_name>" && exit 1)
	$(GOOSE) -s create $(name) sql

## --- Go ---
build: ## Build all binaries into ./bin
	@mkdir -p bin
	@for b in $(BINS); do echo "building $$b"; go build -o bin/$$b ./cmd/$$b || exit 1; done

test: ## Run unit tests with the race detector
	go test -race ./...

test-integration: ## Run integration tests (needs Docker; tagged "integration")
	go test -race -tags=integration ./...

lint: ## Run go vet and staticcheck
	go vet ./...
	go tool staticcheck ./...

fmt: ## Format all Go code
	gofmt -w .

grafana-dashboard: ## Regenerate deploy/grafana/dashboards/engine.json from its script
	python3 deploy/grafana/scripts/gen_dashboard.py
