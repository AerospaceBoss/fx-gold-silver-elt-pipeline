{{config(materialized='view', schema='gold')}}

with daily as (

    -- gold/silver repeat on every currency row, so collapse to one row per date
    select
        date                  as rate_date,
        max(gold_price)       as gold_price_usd,
        max(silver_price)     as silver_price_usd
    from {{ ref('market_obt') }}
    where gold_price is not null
      and silver_price is not null
    group by date

),

windowed as (

    select
        rate_date,
        gold_price_usd,
        silver_price_usd,
        dateadd(year, -1, rate_date) as one_year_ago,

        gold_price_usd / nullif(silver_price_usd, 0) as gold_silver_ratio,

        (gold_price_usd - lag(gold_price_usd) over (order by rate_date))
            / nullif(lag(gold_price_usd) over (order by rate_date), 0) * 100  as gold_daily_pct,

        avg(gold_price_usd) over (order by rate_date
            rows between 29 preceding and current row)                        as gold_ma_30d,
        avg(silver_price_usd) over (order by rate_date
            rows between 29 preceding and current row)                        as silver_ma_30d,

        gold_price_usd
            / nullif(first_value(gold_price_usd) over (order by rate_date), 0) * 100 as gold_rebased_100

    from daily

)

select
    w.rate_date,
    w.gold_price_usd::number(38,15)                  as gold_price_usd,
    w.silver_price_usd::number(38,15)                as silver_price_usd,
    w.gold_silver_ratio::number(18,6)                as gold_silver_ratio,
    w.gold_daily_pct::number(18,6)                   as gold_daily_pct,
    w.gold_ma_30d::number(38,15)                     as gold_ma_30d,
    w.silver_ma_30d::number(38,15)                   as silver_ma_30d,
    ((w.gold_price_usd - p.gold_price_usd)
        / nullif(p.gold_price_usd, 0) * 100)::number(18,6)  as gold_yoy_pct,
    w.gold_rebased_100::number(18,6)                 as gold_rebased_100

from windowed w
asof join daily p
    match_condition (w.one_year_ago >= p.rate_date)
order by w.rate_date