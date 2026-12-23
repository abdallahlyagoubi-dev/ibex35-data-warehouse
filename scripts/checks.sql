-- Result of the latest dbt test run: printed after every pipeline run, also when it failed.
\pset footer off
select to_regclass('quality.test_results') is not null as has_checks \gset
\if :has_checks
\echo Latest data checks
select (max(run_at) at time zone 'Europe/Madrid')::timestamp(0) as madrid_time,
       count(*) filter (where status = 'pass')                as passed,
       count(*) filter (where status = 'warn')                as warnings,
       count(*) filter (where status not in ('pass', 'warn')) as failed
from quality.test_results
where run_at = (select max(run_at) from quality.test_results);

\echo Checks that need a look (none is good)
select test_name, status, failing_rows
from quality.test_results
where run_at = (select max(run_at) from quality.test_results)
  and status <> 'pass'
order by status, test_name;
\endif
