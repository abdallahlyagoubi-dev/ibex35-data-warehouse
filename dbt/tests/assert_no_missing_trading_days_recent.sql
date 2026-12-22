-- Recent data must be complete. One row per company with a gap: up to three companies only warn,
-- the same number of failed downloads the loader accepts, so one bad symbol never blocks the
-- others however long it lasts. More than three fails the run: the load itself broke.
{{ config(severity='error', warn_if='>0', error_if='>3') }}
select symbol, count(*) as missing_days, min(missing_date) as first_missing_date
from ({{ missing_trading_days(recent_days=var('recent_window_days')) }}) as gaps
group by symbol
