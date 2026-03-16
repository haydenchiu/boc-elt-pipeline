with enriched as (

    select * from {{ ref('int_fx_rates_enriched') }}

),

with_trends as (

    select
        observation_date,
        currency_code,
        currency_name,
        country,
        region,
        exchange_rate_cad,

        {{ moving_average('exchange_rate_cad', 7) }}  as ma_7d,
        {{ moving_average('exchange_rate_cad', 30) }} as ma_30d,

        stddev(exchange_rate_cad) over (
            partition by currency_code
            order by observation_date
            rows between 29 preceding and current row
        ) as volatility_30d,

        min(exchange_rate_cad) over (
            partition by currency_code
            order by observation_date
            rows between 29 preceding and current row
        ) as min_30d,

        max(exchange_rate_cad) over (
            partition by currency_code
            order by observation_date
            rows between 29 preceding and current row
        ) as max_30d

    from enriched

)

select * from with_trends
order by observation_date desc, currency_code
