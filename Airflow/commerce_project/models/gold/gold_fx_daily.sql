{{config(materialized='view', schema='gold')}}
with base as (

    select
        date,
        quote,
        rate
    from {{ ref('market_obt') }}
    where base = 'USD'

),

aggreg_included as (

    select
        date,
        quote,
        rate,
        lag(rate) over (partition by quote order by date)                              as prev_rate,
        avg(rate) over (partition by quote order by date
                        rows between 29 preceding and current row)                     as ma_30d,
        avg(rate) over (partition by quote order by date
                        rows between 199 preceding and current row)                    as ma_200d,
        first_value(rate) over (partition by quote order by date)                      as first_rate,
        count(*)  over (partition by quote order by date
                        rows between 199 preceding and current row)                    as n_200
    from base

)

select
    date,
    quote                                              as quote_currency,
    rate                                               as usd_rate,
    prev_rate,
    (rate - prev_rate) / nullif(prev_rate, 0) * 100    as daily_pct_change,
    ma_30d,
    case when n_200 = 200 then ma_200d end             as ma_200d,
    rate / nullif(first_rate, 0) * 100                 as rebased_100
from aggreg_included