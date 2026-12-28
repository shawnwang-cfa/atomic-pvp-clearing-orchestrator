.PHONY: vet test chaos bench demo run

vet:
	go vet ./...

test:
	go test -race -cover -v ./...

chaos:
	go test -race -v ./internal/chaos/...
	go run ./cmd/chaos-runner

bench:
	go test -run=^$$ -bench=. -benchmem -benchtime=1s ./internal/crypto ./internal/wal ./internal/orchestrator

demo:
	go run ./cmd/demo

run:
	go run ./cmd/orchestrator
