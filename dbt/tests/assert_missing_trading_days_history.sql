-- Gaps anywhere in the history (suspensions, holes in Yahoo's data) are reported, not blocking.
{{ config(severity='warn') }}
{{ missing_trading_days() }}
