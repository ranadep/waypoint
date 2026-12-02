PGPORT ?= 5432
export PGPORT
DB_URL ?= postgres://waypoint:waypoint@localhost:$(PGPORT)/waypoint

db:
	docker compose up -d --wait postgres

run: db
	DATABASE_URL=$(DB_URL) go run ./cmd/waypoint

test: db
	DATABASE_URL=$(DB_URL) go test -race -p 1 ./...

.PHONY: db run test
