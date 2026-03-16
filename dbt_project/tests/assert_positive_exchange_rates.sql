-- Singular test: every exchange rate should be positive.
-- dbt treats any rows returned as failures.

select
    observation_date,
    currency_code,
    exchange_rate_cad

from {{ ref('stg_fx_rates') }}
where exchange_rate_cad <= 0
