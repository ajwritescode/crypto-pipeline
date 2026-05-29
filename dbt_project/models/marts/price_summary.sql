with base as (
    select * from {{ ref('stg_prices') }}
),

latest as (
    select
        coin_id,
        max(timestamp) as latest_timestamp
    from base
    group by coin_id
),

final as (
    select
        b.coin_id,
        b.timestamp,
        b.price_usd,
        b.market_cap_usd,
        b.volume_24h_usd,
        b.price_change_24h_pct,
        case
            when b.price_change_24h_pct > 0 then 'up'
            when b.price_change_24h_pct < 0 then 'down'
            else 'flat'
        end as trend
    from base b
    inner join latest l
        on b.coin_id = l.coin_id
        and b.timestamp = l.latest_timestamp
)

select * from final