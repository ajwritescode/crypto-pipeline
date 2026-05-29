import json
import duckdb
import os
from kafka import KafkaConsumer

KAFKA_BROKER = "localhost:9092"
TOPIC = "crypto_prices"
DB_PATH = "data/crypto.duckdb"

def init_db(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS raw_prices (
            coin_id VARCHAR,
            timestamp TIMESTAMP WITH TIME ZONE,
            price_usd DOUBLE,
            market_cap_usd DOUBLE,
            volume_24h_usd DOUBLE,
            price_change_24h_pct DOUBLE
        )
    """)

def main():
    os.makedirs("data", exist_ok=True)
    conn = duckdb.connect(DB_PATH)
    init_db(conn)
    print(f"Connected to DuckDB at {DB_PATH}")

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=15000
    )
    print(f"Listening to topic '{TOPIC}'...")

    count = 0
    for message in consumer:
        record = message.value
        conn.execute("""
            INSERT INTO raw_prices VALUES (?, ?, ?, ?, ?, ?)
        """, [
            record["coin_id"],
            record["timestamp"],
            record["price_usd"],
            record["market_cap_usd"],
            record["volume_24h_usd"],
            record["price_change_24h_pct"]
        ])
        count += 1
        print(f"Inserted: {record['coin_id']} @ ${record['price_usd']}")

    conn.close()
    print(f"Done. {count} records inserted into DuckDB.")

if __name__ == "__main__":
    main()