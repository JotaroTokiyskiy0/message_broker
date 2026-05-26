PROTO_DIR   := proto
GEN_DIR     := proto/gen
BINARY      := bin/broker

.PHONY: proto build run test bench coverage lint sast sca security docker-up docker-down clean

proto:
	protoc \
		--go_out=$(GEN_DIR) --go_opt=paths=source_relative \
		--go-grpc_out=$(GEN_DIR) --go-grpc_opt=paths=source_relative \
		-I $(PROTO_DIR) $(PROTO_DIR)/broker.proto

build:
	mkdir -p bin
	go build -o $(BINARY) ./cmd/broker

run: build
	./$(BINARY)

test:
	go test ./... -count=1 -race

bench:
	go test -bench=. -benchmem -run=^$$ ./...

coverage:
	go test ./... -coverprofile=coverage.out -count=1
	go tool cover -html=coverage.out -o coverage.html
	go tool cover -func=coverage.out | tail -1

lint:
	go vet ./...

# SAST — статический анализ кода
sast:
	staticcheck ./...

# SCA — анализ уязвимостей в зависимостях
sca:
	govulncheck ./...

# Полная проверка безопасности (SAST + SCA)
security: sast sca

docker-up:
	docker-compose up --build -d

docker-down:
	docker-compose down

clean:
	rm -rf bin/ coverage.out coverage.html
