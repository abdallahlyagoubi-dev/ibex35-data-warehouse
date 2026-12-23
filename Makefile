.DEFAULT_GOAL := help
.PHONY: help up run status test psql logs down reset

RUN_ID := manual_$(shell date +%Y%m%dT%H%M%S)
PSQL = docker compose exec -T warehouse sh -c 'psql -q -U $$POSTGRES_USER -d $$POSTGRES_DB'

help:      ## Show this list
	@grep -E '^[a-z]+: .*##' $(MAKEFILE_LIST) | sed -E 's/:.*## / - /' | sed 's/^/  make /'

up:        ## Build and start everything, then wait for the first run (loads the full history)
	docker compose up -d --build --wait
	@bash scripts/wait_for_run.sh || { $(PSQL) < scripts/checks.sql; exit 1; }
	@cat scripts/summary.sql scripts/checks.sql | $(PSQL)

run:       ## Run the pipeline now and wait for it (only new days are loaded)
	@docker compose exec -T airflow airflow dags trigger ibex35_daily -r $(RUN_ID) >/dev/null 2>&1
	@bash scripts/wait_for_run.sh $(RUN_ID) || { $(PSQL) < scripts/checks.sql; exit 1; }
	@cat scripts/summary.sql scripts/checks.sql | $(PSQL)

status:    ## What's in the warehouse, and the latest data checks
	@cat scripts/summary.sql scripts/checks.sql | $(PSQL)

test:      ## Run the test suite inside the container, against a separate database
	docker compose exec -T -w /opt/ibex airflow /opt/pipeline-venv/bin/python -m pytest -q -p no:cacheprovider

psql:      ## Open a SQL prompt on the warehouse
	docker compose exec warehouse sh -c 'psql -U $$POSTGRES_USER -d $$POSTGRES_DB'

logs:      ## Follow Airflow's logs
	docker compose logs -f airflow

down:      ## Stop everything (data is kept)
	docker compose down

reset:     ## Stop everything and delete the data
	docker compose down -v
