with fx_rates as (

    select * from {{ ref('stg_fx_rates') }}

),

currency_meta as (

    select * from {{ ref('currency_metadata') }}

),

enriched as (

    select
        fx.observation_date,
        fx.currency_code,
        cm.currency_name,
        cm.country,
        cm.region,
        fx.exchange_rate_cad

    from fx_rates fx
    inner join currency_meta cm
        on fx.currency_code = cm.currency_code

)

select * from enriched
