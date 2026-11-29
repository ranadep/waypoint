DB_URL ?= postgres://waypoint:waypoint@localhost:5432/waypoint

db:
	docker compose up -d --wait postgres

run: db
	DATABASE_URL=$(DB_URL) go run ./cmd/waypoint

test: db
	DATABASE_URL=$(DB_URL) go test -race ./...

.PHONY: db run test
