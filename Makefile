.PHONY: install up down monitoring migrate seed api worker retry dlq test lint bench-kafka bench-adjudicator bench-http chaos report

# PYTHONPATH instead of relying on the editable install's .pth file, which macOS can mark hidden
# (Python 3.13 then skips it).
export PYTHONPATH := .
PY := .venv/bin/python

install:
	uv venv --python 3.13 .venv && uv pip install --python $(PY) -e ".[dev]"

up:
	docker compose up -d --wait kafka-1 kafka-2 kafka-3 postgres

monitoring:
	docker compose --profile monitoring up -d

down:
	docker compose --profile monitoring down

migrate:
	.venv/bin/alembic upgrade head

seed: migrate
	$(PY) scripts/seed.py --reset

api:
	.venv/bin/uvicorn claimstream.api:app --port 8090 --no-access-log

worker:
	CLAIMSTREAM_METRICS_PORT=9101 $(PY) -m claimstream.worker submitted

retry:
	CLAIMSTREAM_METRICS_PORT=9102 $(PY) -m claimstream.worker retry-0 & \
	CLAIMSTREAM_METRICS_PORT=9103 $(PY) -m claimstream.worker retry-1

dlq:
	CLAIMSTREAM_METRICS_PORT=9104 $(PY) -m claimstream.worker dlq

test: up
	.venv/bin/pytest -q --cov=claimstream --cov-report=term-missing

lint:
	.venv/bin/ruff check . && .venv/bin/ruff format --check . && .venv/bin/alembic check

bench-kafka: up
	./bench/run_kafka_matrix.sh

bench-adjudicator: up seed
	$(PY) bench/adjudicator_throughput.py

bench-http:
	k6 run -e RATE=$${RATE:-500} -e DURATION=$${DURATION:-60s} bench/http/ingest.js

chaos:
	./bench/chaos_broker_kill.sh

report:
	$(PY) bench/report.py
