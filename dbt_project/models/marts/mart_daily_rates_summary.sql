with fx_usd as (

    select
        observation_date,
        exchange_rate_cad as usd_cad_rate,
        lag(exchange_rate_cad) over (order by observation_date) as prev_usd_cad_rate

    from {{ ref('int_fx_rates_enriched') }}
    where currency_code = 'FXUSDCAD'

),

bond_2y as (

    select
        observation_date,
        yield_pct as bond_2y_yield

    from {{ ref('stg_bond_yields') }}
    where bond_series = 'BD.CDN.2YR.DQ.YLD'

),

bond_10y as (

    select
        observation_date,
        yield_pct as bond_10y_yield

    from {{ ref('stg_bond_yields') }}
    where bond_series = 'BD.CDN.10YR.DQ.YLD'

),

fx_count as (

    select
        observation_date,
        count(distinct currency_code) as num_currency_pairs,
        avg(exchange_rate_cad) as avg_fx_rate

    from {{ ref('int_fx_rates_enriched') }}
    group by observation_date

),

joined as (

    select
        fc.observation_date,
        fc.num_currency_pairs,
        fc.avg_fx_rate,
        fu.usd_cad_rate,
        fu.usd_cad_rate - fu.prev_usd_cad_rate as usd_cad_daily_change,
        b2.bond_2y_yield,
        b10.bond_10y_yield,
        b10.bond_10y_yield - b2.bond_2y_yield as yield_spread_10y_2y

    from fx_count fc
    left join fx_usd fu   on fc.observation_date = fu.observation_date
    left join bond_2y b2  on fc.observation_date = b2.observation_date
    left join bond_10y b10 on fc.observation_date = b10.observation_date

)

select * from joined
order by observation_date desc
