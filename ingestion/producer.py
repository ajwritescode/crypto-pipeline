import json
import time
import requests
from datetime import datetime, timezone
from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC = "crypto_prices"
INTERVAL_SECONDS = 300

COINS = [
    "bitcoin", "ethereum", "solana", "binancecoin", "ripple",
    "cardano", "avalanche-2", "polkadot", "dogecoin", "chainlink"
]

def fetch_prices():
    url = "https://api.coingecko.com/api/v3/simple/price"
    params = {
        "ids": ",".join(COINS),
        "vs_currencies": "usd",
        "include_24hr_change": "true",
        "include_market_cap": "true",
        "include_24hr_vol": "true"
    }
    response = requests.get(url, params=params, timeout=10)
    response.raise_for_status()
    return response.json()

def build_messages(raw):
    messages = []
    ts = datetime.now(timezone.utc).isoformat()
    for coin_id, metrics in raw.items():
        messages.append({
            "coin_id": coin_id,
            "timestamp": ts,
            "price_usd": metrics.get("usd"),
            "market_cap_usd": metrics.get("usd_market_cap"),
            "volume_24h_usd": metrics.get("usd_24h_vol"),
            "price_change_24h_pct": metrics.get("usd_24h_change")
        })
    return messages

def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    print(f"Producer started. Publishing to topic '{TOPIC}' every {INTERVAL_SECONDS}s")

    while True:
        try:
            raw = fetch_prices()
            messages = build_messages(raw)
            for msg in messages:
                producer.send(TOPIC, value=msg)
                print(f"Published: {msg['coin_id']} @ ${msg['price_usd']}")
            producer.flush()
            print(f"Batch complete at {datetime.now(timezone.utc).isoformat()}")
        except Exception as e:
            print(f"Error: {e}")
        time.sleep(INTERVAL_SECONDS)

if __name__ == "__main__":
    main()