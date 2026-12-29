.PHONY: up down migrate run demo psql test-setup test

up: ## Start PostgreSQL and wait until it is ready
	docker compose up -d --wait

down: ## Stop PostgreSQL (data is kept)
	docker compose down

migrate: ## Apply database migrations
	go run ./cmd/migrate

run: ## Start the API on http://127.0.0.1:8085
	go run ./cmd/api

demo: ## Send one payment 50 times (needs `make run` in another terminal)
	./scripts/demo.sh

psql: ## Open a database shell
	docker compose exec postgres psql -U payment payment_engine

test-setup: ## Check the setup only
	go test -race -count=1 -timeout=60s -run TestSetup ./...

test: ## Run every test
	go test -race -count=1 -timeout=60s ./...
