{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='surrogate_key'
) }}

with new_er as (

    select
        date,
        base,
        quote,
        rate,
        ingested_at as er_ingested_at
    from {{ ref('exchange_rate') }}
    {% if is_incremental() %}
    where ingested_at > (
        select coalesce(max(er_ingested_at), '1900-01-01'::timestamp_ltz)
        from {{ this }}
    )
    {% endif %}

),

{% if is_incremental() %}
-- weekday rows already in the table that are still missing a gold or silver price
old_er as (

    select
        date,
        base,
        quote,
        rate,
        er_ingested_at
    from {{ this }}
    where (is_gold_null or is_silver_null)
      and not is_weekend

),
{% endif %}

merged_er as (

    select date, base, quote, rate, er_ingested_at
    from new_er

    {% if is_incremental() %}
    union all

    select date, base, quote, rate, er_ingested_at
    from old_er
    {% endif %}

),

-- one row per key; if a key is in both sets, the newest er row wins
deduplicated_er as (

    select date, base, quote, rate, er_ingested_at
    from merged_er
    qualify row_number() over (
        partition by date, quote
        order by er_ingested_at desc
    ) = 1

),

gold_prices as (

    select date, max_price, ingested_at
    from {{ ref('gold_prices') }}
    where date in (select date from deduplicated_er)
    qualify row_number() over (
        partition by date
        order by ingested_at desc
    ) = 1

),

silver_prices as (

    select date, max_price, ingested_at
    from {{ ref('silver_prices') }}
    where date in (select date from deduplicated_er)
    qualify row_number() over (
        partition by date
        order by ingested_at desc
    ) = 1

)

select
    md5(concat(to_varchar(er.date), '|', er.quote))   as surrogate_key,
    er.date                                           as date,
    er.base                                           as base,
    er.quote                                          as quote,
    er.rate                                           as rate,
    1 / nullif(er.rate, 0)                            as inverse_rate,

    year(er.date)                                     as year,
    quarter(er.date)                                  as quarter,
    month(er.date)                                    as month,
    case dayofweekiso(er.date)
    when 1 then 'Monday'
    when 2 then 'Tuesday'
    when 3 then 'Wednesday'
    when 4 then 'Thursday'
    when 5 then 'Friday'
    when 6 then 'Saturday'
    when 7 then 'Sunday'
    else 'Unknown'
    end as weekday,

    coalesce(dayofweekiso(er.date) = 6, true)   as is_weekend,

    gp.max_price                                      as gold_price,
    sp.max_price                                      as silver_price,

    gp.max_price is null                              as is_gold_null,
    sp.max_price is null                              as is_silver_null,

    er.er_ingested_at                                 as er_ingested_at,
    gp.ingested_at                                    as gold_ingested_at,
    sp.ingested_at                                    as silver_ingested_at

from deduplicated_er er
left join gold_prices   gp on er.date = gp.date
left join silver_prices sp on er.date = sp.date

where er.base  is not null
  and er.quote is not null
  and er.date  is not null
  and er.rate  > 0                              -- also excludes null rates
  and (gp.max_price is null or gp.max_price > 0)
  and (sp.max_price is null or sp.max_price > 0)