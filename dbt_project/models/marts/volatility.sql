with base as (
    select * from {{ ref('stg_prices') }}

),

stats as (
    select
        coin_id,
        count(*) as num_observations,
        round(min(price_usd), 4) as price_min,
        round(max(price_usd), 4) as price_max,
        round(avg(price_usd), 4) as price_avg,
        round(stddev(price_usd), 4) as price_stddev,
        round(max(price_usd) - min(price_usd), 4) as price_range,
        round(avg(price_change_24h_pct), 4) as avg_24h_change_pct
    from base
    group by coin_id
)

select * from stats