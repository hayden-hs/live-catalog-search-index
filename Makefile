.DEFAULT_GOAL := help
GO ?= go
PYTHON ?= python3
export PYTHON

.PHONY: help up down build test integration demo smoke bench results
help:
	@echo "make results      Print the reference table with Python 3.9+"
	@echo "make test         Verify modules, vet, race-test and check the offline verifier"
	@echo "make build        Build bin/catalog"
	@echo "make up           Start PostgreSQL, Kafka, Debezium and Elasticsearch on loopback"
	@echo "make demo         Start the search API on 127.0.0.1:58103"
	@echo "make integration  Run Go tests against the local services"
	@echo "make smoke        Run a smaller failure experiment and audit it"
	@echo "make bench        Run 1,020,000 changes across 1,000,000 listings and audit the results"
	@echo "make down         Stop this stack and keep its volumes"

.local/postgres-password:
	@umask 077 && mkdir -p .local && "$(PYTHON)" -c 'from pathlib import Path; import secrets; Path("$@").open("x").write(secrets.token_hex(32))'

up: .local/postgres-password
	docker compose up -d --wait --wait-timeout 240

down:
	docker compose down

build:
	mkdir -p bin
	"$(GO)" build -trimpath -o bin/catalog .

test:
	"$(GO)" mod verify
	"$(GO)" vet ./...
	"$(GO)" test -race -count=1 ./...
	"$(PYTHON)" -B -m unittest discover -s scripts

integration:
	INTEGRATION_TESTS=1 "$(GO)" test -race -count=1 ./...

smoke bench: build
	sh scripts/bench.sh $@

results:
	@"$(PYTHON)" scripts/report.py results/reference.json

demo: build
	./bin/catalog demo -listings 10000
