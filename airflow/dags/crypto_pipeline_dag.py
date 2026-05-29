from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import json
import requests
import duckdb
import os
from datetime import datetime, timezone
from kafka import KafkaProducer, KafkaConsumer

DB_PATH = "/opt/airflow/data/crypto.duckdb"
KAFKA_BROKER = "kafka:29092"
TOPIC = "crypto_prices"

COINS = [
    "bitcoin", "ethereum", "solana", "binancecoin", "ripple",
    "cardano", "avalanche-2", "polkadot", "dogecoin", "chainlink"
]

default_args = {
    "owner": "abhijeet",
    "retries": 1,
    "retry_delay": timedelta(minutes=1)
}

def fetch_and_produce():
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
    raw = response.json()

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    ts = datetime.now(timezone.utc).isoformat()
    for coin_id, metrics in raw.items():
        msg = {
            "coin_id": coin_id,
            "timestamp": ts,
            "price_usd": metrics.get("usd"),
            "market_cap_usd": metrics.get("usd_market_cap"),
            "volume_24h_usd": metrics.get("usd_24h_vol"),
            "price_change_24h_pct": metrics.get("usd_24h_change")
        }
        producer.send(TOPIC, value=msg)
        print(f"Produced: {coin_id} @ ${msg['price_usd']}")
    producer.flush()
    producer.close()

def consume_to_duckdb():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = duckdb.connect(DB_PATH)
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

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="latest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=10000
    )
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
    consumer.close()
    conn.close()
    print(f"Done. {count} records inserted.")

def run_dbt():
    import subprocess
    result = subprocess.run(
        ["dbt", "run", "--project-dir", "/opt/airflow/dbt_project",
         "--profiles-dir", "/opt/airflow/dbt_project"],
        capture_output=True,
        text=True
    )
    print(result.stdout)
    print(result.stderr)
    if result.returncode != 0:
        raise Exception("dbt run failed")

with DAG(
    dag_id="crypto_pipeline",
    default_args=default_args,
    description="Crypto price pipeline: CoinGecko -> Kafka -> DuckDB -> dbt",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["crypto", "data-engineering"]
) as dag:

    t1 = PythonOperator(
        task_id="fetch_and_produce",
        python_callable=fetch_and_produce
    )

    t2 = PythonOperator(
        task_id="consume_to_duckdb",
        python_callable=consume_to_duckdb
    )

    t3 = PythonOperator(
        task_id="run_dbt_models",
        python_callable=run_dbt
    )

    t1 >> t2 >> t3