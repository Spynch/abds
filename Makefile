.DEFAULT_GOAL := run
ifeq ($(OS),Windows_NT)
PYTHON ?= py -3
else
PYTHON ?= python3
endif
COMPOSE = docker compose --env-file .env.local
.PHONY: run rund services stop gen load schema kafka-schema setup teardown streamer-start streamer-stop test
run:
	$(COMPOSE) up -d --build --wait
rund:
	$(COMPOSE) up --build
services:
	$(COMPOSE) ps
stop:
	$(COMPOSE) --profile stream down
gen:
	$(PYTHON) -m scripts.generate
load:
	$(PYTHON) -m scripts.manage load
schema:
	$(PYTHON) -m scripts.manage schema
kafka-schema:
	$(PYTHON) -m scripts.manage kafka-schema
setup: schema
	$(MAKE) kafka-schema
	$(MAKE) gen
	$(MAKE) load
teardown:
	$(COMPOSE) stop streamer
	$(PYTHON) -m scripts.manage teardown
streamer-start:
	$(COMPOSE) up -d --no-deps --build streamer
streamer-stop:
	$(COMPOSE) stop streamer
	$(PYTHON) -m scripts.manage drain
test:
	$(PYTHON) -m unittest discover -s tests -v
