with source as (

    select * from {{ source('raw', 'raw_bond_yields') }}

),

cleaned as (

    select
        observation_date,
        bond_series,
        yield_value as yield_pct,
        loaded_at

    from source
    where yield_value is not null

)

select * from cleaned
