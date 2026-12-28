.DEFAULT_GOAL := help
.PHONY: help up run status report test psql logs down reset lock

RUN_ID := manual_$(shell date +%Y%m%dT%H%M%S)
PSQL = docker compose exec -T warehouse sh -c 'psql -q -U $$POSTGRES_USER -d $$POSTGRES_DB'

help:      ## Show this list
	@grep -E '^[a-z]+: .*##' $(MAKEFILE_LIST) | sed -E 's/:.*## / - /' | sed 's/^/  make /'

up:        ## Build and start everything, then wait for the first run (loads the full history)
	docker compose up -d --build --wait
	@bash scripts/wait_for_run.sh || { $(PSQL) < scripts/checks.sql; exit 1; }
	@cat scripts/summary.sql scripts/checks.sql | $(PSQL)

run:       ## Run the pipeline now and wait for it (only the last few days are loaded)
	@docker compose exec -T airflow airflow dags trigger ibex35_daily -r $(RUN_ID) >/dev/null 2>&1
	@bash scripts/wait_for_run.sh $(RUN_ID) || { $(PSQL) < scripts/checks.sql; exit 1; }
	@cat scripts/summary.sql scripts/checks.sql | $(PSQL)

status:    ## What's in the warehouse, what the latest load read, and the data checks
	@cat scripts/summary.sql scripts/checks.sql | $(PSQL)

report:    ## Draw the README's charts from the warehouse into docs/charts
	@docker compose exec -T airflow /opt/pipeline-venv/bin/python -m ibex_pipeline report --out /tmp/report
	@mkdir -p docs/charts && docker compose cp airflow:/tmp/report/. docs/charts

test:      ## Run the Python tests and the dbt unit tests in the container (your data isn't touched)
	docker compose exec -T -w /opt/ibex airflow /opt/pipeline-venv/bin/python -m pytest -q -p no:cacheprovider
	docker compose exec -T -w /opt/ibex/dbt airflow /opt/dbt-venv/bin/dbt test --resource-type unit_test --profiles-dir .

psql:      ## Open a SQL prompt on the warehouse
	docker compose exec warehouse sh -c 'psql -U $$POSTGRES_USER -d $$POSTGRES_DB'

logs:      ## Follow Airflow's logs
	docker compose logs -f airflow

down:      ## Stop everything (data is kept)
	docker compose down

reset:     ## Stop everything and delete the data
	docker compose down -v

lock:      ## Update the exact Python package versions in requirements/ (needs uv)
	uv pip compile pyproject.toml --all-extras --universal --python-version 3.12 --upgrade -q -o requirements/pipeline.txt
	uv pip compile requirements/dbt.in --universal --python-version 3.12 --upgrade -q -o requirements/dbt.txt
