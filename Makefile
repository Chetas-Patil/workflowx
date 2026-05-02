.PHONY: test lint security build tidy cover

test:
	go test ./... -race -cover

cover:
	go test ./... -race -coverprofile=coverage.out -covermode=atomic
	go tool cover -func=coverage.out

build:
	go build ./...

tidy:
	go mod tidy

lint:
	@which golangci-lint > /dev/null || (echo "install golangci-lint: https://golangci-lint.run" && exit 1)
	golangci-lint run

security:
	@which gosec > /dev/null || go install github.com/securego/gosec/v2/cmd/gosec@latest
	gosec ./...
	@which govulncheck > /dev/null || go install golang.org/x/vuln/cmd/govulncheck@latest
	govulncheck ./...
