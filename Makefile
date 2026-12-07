.PHONY: test lint check demo report timeline api cli docker

test:
	python -m unittest discover -s tests -v

lint:
	ruff check temporal_awareness --select F,E9,B

check: lint test
	python -m temporal_awareness.cli validate --cases tests/cases_extended --out data/reports

demo:
	python examples/run_demo.py

report:
	python examples/run_baseline_report.py

timeline:
	python examples/run_timeline_report.py

api:
	uvicorn temporal_awareness.api:create_app --factory --host 127.0.0.1 --port 8000

cli:
	python -m temporal_awareness.cli version

docker:
	docker compose up --build
