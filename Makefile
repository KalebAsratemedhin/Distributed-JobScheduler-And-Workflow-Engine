# Load .env (if present) and export its variables to every recipe.
-include .env
export

COMPOSE := docker compose -f deploy/docker-compose.yml --env-file .env
GOOSE   := GOOSE_DRIVER=postgres GOOSE_DBSTRING="$(DATABASE_URL)" GOOSE_MIGRATION_DIR=migrations go tool goose
BINS    := api scheduler worker migrate chaos webhook-sink

.DEFAULT_GOAL := help
.PHONY: help up db down ps logs psql run-api run-worker run-scheduler run-sink migrate-up migrate-down migrate-status migrate-new build test test-integration lint fmt

help: ## Show available targets
	@grep -hE '^[a-zA-Z_-]+:.*## ' Makefile | awk 'BEGIN {FS = ":.*## "}; {printf "  %-18s %s\n", $$1, $$2}'

## --- Cluster (Docker Compose) ---
up: ## Build and start the whole cluster: postgres, migrate, api, scheduler, workers
	$(COMPOSE) up -d --build

db: ## Start only Postgres and wait until healthy (for running binaries with go run)
	$(COMPOSE) up -d --wait postgres

down: ## Stop and remove containers (keeps data volume)
	$(COMPOSE) down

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
