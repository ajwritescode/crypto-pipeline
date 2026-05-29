with source as (
    select
        coin_id,
        timestamp,
        price_usd,
        market_cap_usd,
        volume_24h_usd,
        price_change_24h_pct
    from raw_prices
    where price_usd is not null
)

select * from source