{{
    config(
        materialized='view',
        schema='gold'
    )
}}
with base as (

    select date, quote, rate, year(date) as year
    from {{ ref('market_obt') }}
    where base = 'USD'

),

yearly_aggreg as (

    select
        year,
        quote,
        min(rate)                    as min_rate,
        max(rate)                    as max_rate,
        avg(rate)                    as avg_rate,
        stddev(rate)                 as rate_stddev,
        stddev(rate) / nullif(avg(rate), 0) as coef_variation
    from base
    group by year, quote

),

ranked as (

    select
        year,
        quote,
        date,
        rate,
        row_number() over (partition by quote, year order by date asc)  as rn_open,
        row_number() over (partition by quote, year order by date desc) as rn_close
    from base

),

open_rate as (
    select year, quote, date as open_date, rate as open_rate
    from ranked where rn_open = 1
),

close_rate as (
    select year, quote, date as close_date, rate as close_rate
    from ranked where rn_close = 1
),

joined as (

    select
        y.year,
        y.quote                                                     as quote_currency,
        o.open_date,
        c.close_date,
        o.open_rate,
        c.close_rate,
        y.min_rate,
        y.max_rate,
        y.avg_rate,
        y.rate_stddev,
        y.coef_variation,
        (c.close_rate - o.open_rate) / nullif(o.open_rate, 0) * 100 as yearly_pct_change
    from yearly_aggreg y
    join open_rate  o on y.year = o.year and y.quote = o.quote
    join close_rate c on y.year = c.year and y.quote = c.quote

)

select
    *,
    rank() over (partition by year order by yearly_pct_change desc) as yearly_pct_change_rank
from joined