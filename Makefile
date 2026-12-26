DATABASE_URL ?= postgres://pgqueue:pgqueue@localhost:5432/pgqueue
export DATABASE_URL

.PHONY: up down wait-db schema build test test-conformance bench report

up:
	docker compose -f infra/docker-compose.yml up -d

down:
	docker compose -f infra/docker-compose.yml down

# Blocks until the compose database accepts connections, so the next command
# does not race the container's startup.
wait-db:
	@printf 'waiting for postgres'
	@until docker compose -f infra/docker-compose.yml exec -T db pg_isready -U pgqueue >/dev/null 2>&1; do printf '.'; sleep 1; done
	@echo ' ready'

# Apply the schema to a database that is already running (compose does it on first start).
schema:
	psql "$(DATABASE_URL)" -v ON_ERROR_STOP=1 -f spec/schema.sql

build:
	npm run build

test:
	npm test

# Needs a database with the schema and a built dist/: this starts the API itself.
test-conformance: build
	node scripts/run-conformance.mjs

# Three runs per scenario, written to bench/results/. Needs k6 on PATH (or K6_BIN)
# and a database with the schema loaded.
bench: build
	node bench/run.mjs --fresh --runs 3

report:
	node bench/report.mjs
