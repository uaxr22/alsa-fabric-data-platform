.PHONY: install test lint run-local build validate clean

install:
	pip install -e ".[dev,spark]"

lint:
	ruff check src tests scripts workspace
	sqlfluff lint sql/warehouse --ignore parsing

validate:
	python scripts/validate_workspace.py workspace

test:
	ALSA_FORCE_LOCAL=1 pytest --cov --cov-report=term-missing

run-local:
	python scripts/run_local_pipeline.py --root .local_lakehouse

build:
	python -m build --wheel --outdir dist

clean:
	rm -rf .local_lakehouse dist build *.egg-info .pytest_cache spark-warehouse
