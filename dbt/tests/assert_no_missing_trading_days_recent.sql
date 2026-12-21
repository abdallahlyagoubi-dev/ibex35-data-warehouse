-- Recent data must be complete. One or two missing company-days (a single failed download)
-- only warn; more than three fails the run, because that means the load itself broke.
{{ config(severity='error', warn_if='>0', error_if='>3') }}
{{ missing_trading_days(recent_days=var('recent_window_days')) }}
