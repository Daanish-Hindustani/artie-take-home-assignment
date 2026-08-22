.PHONY: install run worker test lint typecheck check clean-data

install:
	uv sync --extra dev --python 3.12

run:
	uv run uvicorn app.main:app --host 0.0.0.0 --port 8000

worker:
	uv run python -m worker.worker jobs

test:
	uv run python -m pytest

lint:
	uv run ruff check app worker tests

typecheck:
	uv run mypy app worker

check: test lint typecheck

clean-data:
	@echo "Refusing to delete durable queue data automatically. Remove ./data manually if intended."

