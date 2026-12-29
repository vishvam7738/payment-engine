.PHONY: up down migrate run demo demo-crash demo-refunds psql proto test

up: ## Start PostgreSQL and Temporal, and wait until they are ready
	docker compose up -d --wait

down: ## Stop them (data is kept)
	docker compose down

migrate: ## Apply database migrations
	go run ./cmd/migrate

run: ## Start the API, the worker and the fake bank
	./scripts/run.sh

demo: ## Send one payment 50 times (needs `make run` in another terminal)
	./scripts/demo.sh

demo-crash: ## Kill the worker in the middle of 20 payments
	./scripts/demo-crash.sh

demo-refunds: ## Refund one payment 20 times at once (needs `make run` in another terminal)
	./scripts/demo-refunds.sh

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
