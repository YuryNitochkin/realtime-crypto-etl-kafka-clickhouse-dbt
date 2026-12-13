# Real-Time Crypto ETL Pipeline (WhiteBIT → ClickHouse → DBT -> Rill)

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white&style=for-the-badge)
![Kafka](https://img.shields.io/badge/Kafka-231F20?logo=apachekafka&logoColor=white&style=for-the-badge)
![ClickHouse](https://img.shields.io/badge/ClickHouse-FFCC01?logo=clickhouse&logoColor=black&style=for-the-badge)
![dbt](https://img.shields.io/badge/dbt-FF694B?logo=dbt&logoColor=white&style=for-the-badge)
![Rill](https://img.shields.io/badge/Rill-5B5BD6?logo=rilldata&logoColor=white&style=for-the-badge)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white&style=for-the-badge)

A fully containerized data pipeline that ingests real-time cryptocurrency trades from the WhiteBIT WebSocket API (BTC USDT), streams them through Kafka, stores them in ClickHouse, transforms them with dbt, and visualizes them in Rill.

## Dashboard Preview

![Rill Real-Time Dashboard](photo_2026-12-13_15-55-52.jpg)

## Tech Stack

- **Ingestion:** Python, Apache Kafka (KRaft)
- **Storage:** ClickHouse
- **Transformation:** dbt (dbt-clickhouse)
- **Visualization:** Rill (BI-as-code)
- **Infrastructure:** Docker, Docker Compose

## Architecture

```mermaid
graph TD
    classDef whitebit fill:#111827,stroke:#374151,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef python fill:#3776AB,stroke:#FFD43B,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef kafka fill:#F37021,stroke:#231F20,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef clickhouse fill:#FFCC01,stroke:#000000,stroke-width:2px,color:#000000,rx:8,ry:8
    classDef dbt fill:#FF694B,stroke:#FFFFFF,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef rill fill:#2563EB,stroke:#1E40AF,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef browser fill:#10B981,stroke:#047857,stroke-width:2px,color:#ffffff,rx:8,ry:8

    WB["WhiteBIT WebSocket API"]:::whitebit
    KP["Kafka Producer (Python)"]:::python
    KB["Apache Kafka Broker (Topic: raw-data)"]:::kafka
    KC["Kafka Consumer (Python, raw JSON)"]:::python
    CH["ClickHouse (analytics.raw_trades)"]:::clickhouse
    DBT["dbt (parse_trades, each 60s)"]:::dbt
    RILL["Rill (Live connector to ClickHouse)"]:::rill
    BR["Web Browser (http://localhost:9009)"]:::browser

    WB ==> KP
    KP ==> KB
    KB ==> KC
    KC ==> CH
    CH ==> DBT
    DBT ==> RILL
    RILL ==> BR

    linkStyle default stroke:#4B5563,stroke-width:2px
```

## How to run
```bash
git clone git@github.com:YuryNitochkin/realtime-crypto-etl-kafka-clickhouse-dbt.git
cd realtime-crypto-etl-kafka-clickhouse-dbt
chmod +x start.sh
./start.sh
```

The script waits for the first trades to arrive in ClickHouse and prints the dashboard link:

```http://localhost:9009/explore/parse_trades_metrics```

## To stop:

```bash
docker compose down
```

### Limitations
1. Refresh interval: dbt runs every 60 seconds. This is configurable via the DBT_RUN_INTERVAL environment variable in docker-compose.yml.

2. Tested environment: Linux (WSL 2 on Windows). Not tested on macOS (Apple Silicon/ARM64) or native Windows.

3. .env file: Committed intentionally for demonstration. It contains only local, non-sensitive credentials for the Docker network. In production, this is not acceptable — use a secret manager.

4. BI choice: Rill was chosen over Lightdash/Metabase/Superset/Redash because it supports "BI-as-code" (YAML dashboards) and does not require an S3 bucket or a separate CLI/DB/WEB server deployment step.

