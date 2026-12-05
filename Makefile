.PHONY: help build up down restart ps logs ready build-dev up-dev test-backend lint-frontend build-frontend package-offline

ENV_FILE ?= .env
APP_VERSION ?= 1.0.0
COMPOSE := docker compose --env-file $(ENV_FILE)
COMPOSE_DEV := docker compose -f docker-compose.yml -f docker-compose.dev.yml --env-file $(ENV_FILE)

help:
	@echo "dataplatform_ETL — common operations:"
	@echo "  make build            Build production images (backend + web)"
	@echo "  make up               Start production stack"
	@echo "  make down             Stop stack (keeps volumes)"
	@echo "  make ps               Show container health status"
	@echo "  make ready            Check /ready dependency status"
	@echo "  make logs             Follow logs for all services"
	@echo "  make up-dev           Start dev stack (live code mount + pytest image)"
	@echo "  make test-backend     Run pytest suite inside dev app-api container"
	@echo "  make lint-frontend    Run ESLint in frontend (via node:24-slim)"
	@echo "  make package-offline  Build offline air-gap bundle in dist/"

build:
	$(COMPOSE) build

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

restart:
	$(COMPOSE) up -d --force-recreate

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100

ready:
	@curl -fsS http://127.0.0.1:$${HTTP_PORT:-80}/ready | python3 -m json.tool

build-dev:
	$(COMPOSE_DEV) build

up-dev:
	$(COMPOSE_DEV) up -d

test-backend:
	$(COMPOSE_DEV) exec -T app-api pytest

lint-frontend:
	docker run --rm --user "$$(id -u):$$(id -g)" -e HOME=/tmp -v "$$(pwd)/frontend:/app" -w /app node:24.23.0-slim sh -c "npm ci && npm run lint"

build-frontend:
	docker build --target production --build-context nginxconf=./nginx -t dataplatform-etl-web:$(APP_VERSION) ./frontend

package-offline:
	./scripts/package-release.sh $(APP_VERSION)
