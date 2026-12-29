.PHONY: start stop up migrate run reconcile demo demo-crash demo-refunds demo-reconcile load psql proto test

start: ## Run everything in Docker (needs only Docker)
	docker compose --profile app up -d --build --wait
	@echo "API         http://127.0.0.1:8085"
	@echo "Dashboard   http://127.0.0.1:3005"
	@echo "Workflows   http://127.0.0.1:8243"

stop: ## Stop everything (data is kept)
	docker compose --profile app down

up: ## Start only PostgreSQL and Temporal, to work on the code
	docker compose up -d --wait

migrate: ## Apply database migrations
	go run ./cmd/migrate

run: ## Start the API, the worker and the fake bank outside Docker
	./scripts/run.sh

reconcile: ## Compare our books with the bank's now (needs `make start`)
	docker compose exec worker reconcile

demo: ## Send one payment 50 times (needs `make start`)
	./scripts/demo.sh

demo-crash: ## Kill the worker in the middle of 20 payments
	./scripts/demo-crash.sh

demo-refunds: ## Refund one payment 20 times at once, with the shop offline
	./scripts/demo-refunds.sh

demo-reconcile: ## Plant mistakes in both books and find them
	./scripts/demo-reconcile.sh

load: ## Send 300 payments a second and measure them (needs `make start`)
	./scripts/load.sh

psql: ## Open a database shell
	docker compose exec postgres psql -U payment payment_engine

proto: ## Regenerate the bank's gRPC code (needs protoc)
	GOBIN=$(CURDIR)/bin go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
	GOBIN=$(CURDIR)/bin go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
	PATH=$(CURDIR)/bin:$$PATH protoc -I proto \
		--go_out=. --go_opt=module=github.com/vishvam7738/payment-engine \
		--go-grpc_out=. --go-grpc_opt=module=github.com/vishvam7738/payment-engine \
		proto/bank/v1/bank.proto

test: ## Run every test (needs `make up`)
	go test -race -count=1 -timeout=120s ./...
