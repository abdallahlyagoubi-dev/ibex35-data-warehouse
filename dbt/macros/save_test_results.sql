{#
  Runs after every dbt command and keeps the result of each data test in quality.test_results,
  so warnings are one query away instead of buried in the Airflow logs, and there is a history
  of when each problem started and stopped.
#}
{% macro create_test_results_table() %}
create schema if not exists quality;
create table if not exists quality.test_results (
    invocation_id text        not null,
    run_at        timestamptz not null,
    test_name     text        not null,
    status        text        not null,
    failing_rows  integer,
    primary key (invocation_id, test_name)
);
{% endmacro %}

{% macro save_test_results(results) %}
{%- set tests = results | selectattr('node.resource_type', 'equalto', 'test') | list -%}
{%- if execute and tests -%}
insert into quality.test_results (invocation_id, run_at, test_name, status, failing_rows)
values
{%- for r in tests %}
    ('{{ invocation_id }}', '{{ run_started_at }}', '{{ r.node.name }}', '{{ r.status }}',
     {{ r.failures if r.failures is not none else 'null' }}){{ ',' if not loop.last }}
{%- endfor %}
{%- else -%}
select 1
{%- endif -%}
{% endmacro %}
