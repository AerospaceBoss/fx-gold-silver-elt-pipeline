{{config(materialized='incremental', schema='bronze')}}
with latest as (
   select  * 
   from {{source('commerce_pipeline_source','gold_prices')}}
   {% if is_incremental() %}
   where ingested_at > (select coalesce(max(ingested_at), '1900-01-01') from {{this}})
   {% endif %}
),
deduplicated as (
    select date, max_price, ingested_at
    from (
        select *, 
               row_number() over(partition by date order by ingested_at desc) as row_num
        from latest  
    ) t 
    where row_num = 1 
)
select * from deduplicated