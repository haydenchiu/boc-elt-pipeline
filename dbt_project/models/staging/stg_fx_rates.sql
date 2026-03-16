with source as (

    select * from {{ source('raw', 'raw_fx_rates') }}

),

cleaned as (

    select
        observation_date,
        currency_code,
        exchange_rate as exchange_rate_cad,
        loaded_at

    from source
    where exchange_rate is not null

)

select * from cleaned
