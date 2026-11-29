# Load .env (if present) and export its variables to every recipe.
-include .env
export

COMPOSE := docker compose -f deploy/docker-compose.yml --env-file .env
GOOSE   := GOOSE_DRIVER=postgres GOOSE_DBSTRING="$(DATABASE_URL)" GOOSE_MIGRATION_DIR=migrations go tool goose
BINS    := api scheduler worker chaos

.DEFAULT_GOAL := help
.PHONY: help up down logs psql migrate-up migrate-down migrate-status migrate-new build test test-integration lint fmt

help: ## Show available targets
	@grep -hE '^[a-zA-Z_-]+:.*## ' Makefile | awk 'BEGIN {FS = ":.*## "}; {printf "  %-18s %s\n", $$1, $$2}'

## --- Local infrastructure ---
up: ## Start Postgres and wait until healthy
	$(COMPOSE) up -d --wait

down: ## Stop containers (keeps data volume)
	$(COMPOSE) down

logs: ## Tail container logs
	$(COMPOSE) logs -f

psql: ## Open a psql shell inside the Postgres container
	$(COMPOSE) exec postgres psql -U $(POSTGRES_USER) -d $(POSTGRES_DB)

run-api: ## Run the API locally
	go run ./cmd/api

run-worker: ## Run a worker locally
	go run ./cmd/worker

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
