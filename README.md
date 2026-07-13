
# Hedge Fund Stock Analytics Pipeline

## Overview

This project demonstrates an end-to-end data engineering pipeline for a hedge fund that monitors, analyzes, and ranks the Top 20 U.S. stocks based on market performance and financial fundamentals.

The pipeline ingests stock market data and company financial statements, stores them in a modern lakehouse architecture, transforms raw data into analytical datasets, generates investment signals, and delivers insights through dashboards and reports.

The primary objective is to showcase a production-grade data engineering architecture that combines batch processing, data quality, analytics, and visualization.

---

# Business Problem

Portfolio managers and research analysts need timely and reliable insights into the most influential stocks in the market.

Manually collecting and analyzing stock data is:

- Time-consuming
- Error-prone
- Difficult to scale
- Unsuitable for real-time decision making

This pipeline automates the entire process from data collection to investment insight generation.

---

# Architecture

```text
┌──────────────────┐
│   Data Sources   │
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│ Data Ingestion   │
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│  Data Lakehouse  │
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│ Data Processing  │
│ & Transformation │
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│ Stock Ranking &  │
│ Signal Engine    │
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│ Visualization &  │
│ Reporting Layer  │
└──────────────────┘
```

---

# Architecture Components

## 1. Data Sources

### Purpose

Collect raw market and financial data.

### Example Sources

#### Market Data

- Yahoo Finance
- Alpha Vantage
- Polygon.io
- Nasdaq API

#### Financial Data

- SEC EDGAR
- Financial Modeling Prep
- Company earnings reports

### Data Collected

- Daily stock prices
- Trading volume
- Market capitalization
- Balance sheets
- Income statements
- Cash flow statements

---

## 2. Data Ingestion Layer

### Purpose

Acquire data from external providers.

### Technologies

- Python
- Requests
- Airflow
- Spark Structured Streaming (optional)

### Tasks

- Download stock prices
- Download quarterly financials
- Validate API responses
- Capture ingestion metadata
- Handle retries and failures

### Output

Raw files stored in the lakehouse.

Example:

```text
/raw/stocks/
/raw/financials/
```

---

## 3. Data Lakehouse

### Purpose

Provide scalable and reliable storage.

### Technologies

- Amazon S3
- Apache Iceberg
- Delta Lake
- HDFS (optional)

### Storage Layers

#### Bronze Layer

Raw source data.

```text
bronze.stock_prices
bronze.financials
```

#### Silver Layer

Cleaned and standardized data.

```text
silver.stock_prices
silver.financials
```

#### Gold Layer

Business-ready analytical datasets.

```text
gold.stock_metrics
gold.stock_rankings
```

### Benefits

- Time travel
- Schema evolution
- ACID transactions
- Partition pruning

---

## 4. Data Processing & Transformation

### Purpose

Convert raw data into analytical datasets.

### Technologies

- Apache Spark
- Spark SQL
- PySpark
- Iceberg

### Processing Steps

#### Data Cleaning

- Remove duplicates
- Handle missing values
- Standardize formats

#### Data Enrichment

Calculate:

- Daily returns
- Moving averages
- Volatility
- Earnings growth
- Revenue growth

#### Data Modeling

Create analytical tables:

```text
fact_stock_prices
fact_financial_metrics

dim_company
dim_date
```

### Output

Curated datasets ready for investment analysis.

---

## 5. Stock Ranking & Signal Engine

### Purpose

Generate investment insights.

### Technologies

- Spark ML
- Python
- Pandas
- Scikit-Learn

### Metrics Calculated

#### Momentum Indicators

- 30-day return
- 90-day return
- Relative strength

#### Fundamental Indicators

- Revenue growth
- EPS growth
- Debt-to-equity ratio
- Return on equity

#### Risk Indicators

- Historical volatility
- Sharpe ratio
- Drawdown

### Example Scoring Formula

```text
Investment Score =
40% Momentum +
40% Fundamentals +
20% Risk
```

### Output

Daily stock rankings.

Example:

| Rank | Ticker | Score |
|--------|--------|--------|
| 1 | NVDA | 92 |
| 2 | MSFT | 89 |
| 3 | AAPL | 87 |

---

## 6. Visualization & Reporting Layer

### Purpose

Present insights to portfolio managers.

### Technologies

- Power BI
- Tableau
- Apache Superset
- Streamlit

### Dashboards

#### Executive Dashboard

- Top ranked stocks
- Portfolio summary
- Sector allocation

#### Market Dashboard

- Price trends
- Market performance
- Trading volumes

#### Risk Dashboard

- Volatility analysis
- Drawdown analysis
- Sharpe ratio comparison

---

# Data Quality Framework

## Validation Checks

### Completeness

```text
No missing stock prices
```

### Uniqueness

```text
Ticker + Date must be unique
```

### Freshness

```text
Data loaded within expected SLA
```

### Accuracy

```text
Price > 0
Volume > 0
```

### Tools

- Great Expectations
- Soda
- Custom Spark validation jobs

---

# Orchestration

## Workflow Scheduler

Apache Airflow

### DAG Structure

```text
Download Market Data
        │
        ▼
Download Financial Data
        │
        ▼
Load Bronze Tables
        │
        ▼
Create Silver Tables
        │
        ▼
Create Gold Tables
        │
        ▼
Generate Rankings
        │
        ▼
Refresh Dashboard
```

---

# Monitoring

## Operational Metrics

### Pipeline Metrics

- Job success rate
- Runtime duration
- Data freshness

### Business Metrics

- Number of stocks analyzed
- Ranking generation time
- Signal accuracy

### Tools

- Airflow UI
- Grafana
- Prometheus

---

# Example Technology Stack

| Layer | Technology |
|---------|------------|
| Data Sources | Yahoo Finance, SEC EDGAR |
| Ingestion | Python, Airflow |
| Storage | S3, Apache Iceberg |
| Processing | Apache Spark 4.x |
| Catalog | Polaris, Nessie, Hive Metastore |
| Data Quality | Great Expectations |
| Analytics | Spark ML, Python |
| Visualization | Power BI, Tableau |
| Monitoring | Grafana, Prometheus |

---

# Future Enhancements

### Real-Time Streaming

- Kafka
- Spark Structured Streaming

### Alternative Data

- News sentiment
- Social media sentiment
- Analyst recommendations

### Machine Learning

- Price forecasting
- Anomaly detection
- Portfolio optimization

### LLM Integration

- Earnings call summarization
- News summarization
- Investment insight generation

---

# Expected Outcome

The pipeline provides a fully automated investment analytics platform that:

- Collects market and financial data
- Maintains a governed lakehouse
- Produces curated analytical datasets
- Ranks stocks using quantitative metrics
- Delivers actionable insights through dashboards
- Demonstrates modern data engineering best practices using Spark, Iceberg, orchestration, data quality, and analytics

---

# Current Implementation

The repository includes one runnable entry point, `myprogram.py`, and the ingestion implementation is modularized by block under the `pipeline/` package.

## Finnhub Realtime Ingestion Block

### Purpose

The ingestion block connects to Finnhub over a websocket, subscribes to configured stock symbols, normalizes realtime trade messages, and persists every trade event for downstream lakehouse processing.

### Data Source

- Finnhub websocket endpoint: `wss://ws.finnhub.io`
- Realtime `trade` messages for the configured symbols

Finnhub only sends and stores rows when an actual trade event arrives for a subscribed symbol. Seeing `Subscribed to AAPL`, `Subscribed to MSFT`, and `Subscribed to AMZN` followed by only `MSFT` trade rows means the websocket subscription is active, but Finnhub has not sent trade events for the other symbols during that interval. The ingestion block prints a periodic idle-symbol reminder so this provider-side silence is visible in the console.

### Data Store Format

The long-running ingestion process stores data as append-only JSON Lines (`.jsonl`). JSONL was selected because each websocket event can be flushed as one durable line without rewriting a large file. The layout is partitioned by UTC trade date and symbol:

```text
data/raw/finnhub/trades/
└── date=YYYY-MM-DD/
    └── symbol=<SYMBOL>/
        └── trades.jsonl
```

Each trade record includes:

- `source`
- `symbol`
- `price`
- `volume`
- `conditions`
- `finnhub_timestamp_ms`
- `trade_timestamp_utc`
- `ingested_at_utc`

This format is easy to append from a single long-running process and easy to load later into Bronze/Silver lakehouse tables.

### Error Handling and Backoff

If the websocket fails or closes, the ingestion block reconnects using exponential backoff:

```text
10 seconds -> 20 seconds -> 40 seconds -> ... -> 300 seconds maximum
```

If failures persist through the maximum 300-second interval, the program terminates instead of retrying forever.

### Configuration

All runtime variables that normally change by environment are externalized in `env.txt`:

```bash
FINNHUB_API_KEY=your_finnhub_api_key
FINNHUB_SYMBOLS=AAPL,MSFT,AMZN
FINNHUB_OUTPUT_DIR=data/raw/finnhub/trades
FINNHUB_PING_INTERVAL_SECONDS=30
FINNHUB_PING_TIMEOUT_SECONDS=10
FINNHUB_INITIAL_BACKOFF_SECONDS=10
FINNHUB_MAX_BACKOFF_SECONDS=300
FINNHUB_IDLE_SYMBOL_WARNING_SECONDS=60
```

### Setup

Install dependencies:

```bash
pip install -r requirements.txt
```

Edit `env.txt` and set `FINNHUB_API_KEY` to a valid Finnhub API key.

### Run

Run the realtime ingestion block:

```bash
python myprogram.py --run-pipeline ingestion
```

Use an explicit dotenv file:

```bash
python myprogram.py --run-pipeline ingestion --env-file env.txt
```

### CLI Options

```text
--run-pipeline ingestion       Selects the ingestion block.
--env-file env.txt             Dotenv file with FINNHUB_API_KEY and ingestion settings.
```

## Code Organization

The project follows a modular block-level structure:

```text
myprogram.py              CLI entry point
pipeline/
├── __init__.py           Pipeline package marker
├── config.py             Environment loading and ingestion configuration
├── ingestion.py          Finnhub websocket block and retry policy
└── storage.py            Append-only JSONL trade and error stores
```

## Finnhub Realtime Ingestion Error Persistence

The realtime ingestion block persists non-trade Finnhub server messages, invalid JSON payloads, websocket errors, connection exceptions, and close events as JSON Lines records. This makes provider-side subscription or symbol errors reviewable after a long-running process exits.

By default, error records are written below:

```text
data/raw/finnhub/errors/date=YYYY-MM-DD/event_type=<event_type>/errors.jsonl
```

Set `FINNHUB_ERROR_OUTPUT_DIR` in `env.txt` to override the destination. Each record includes the source, event type, human-readable message, details from the provider or websocket callback, and the UTC observation timestamp.
