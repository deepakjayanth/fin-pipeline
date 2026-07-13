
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

The repository currently includes one runnable pipeline program, `myprogram.py`, with the ingestion block implemented against Finnhub.

## Finnhub Ingestion Block

### Purpose

The ingestion block collects raw company and financial fundamentals from Finnhub and writes source-shaped raw files that later pipeline stages can transform into lakehouse tables.

### Data Source

- Finnhub company profile endpoint
- Finnhub basic financials endpoint
- Finnhub reported financials endpoint

### Data Written

By default, files are written under `data/raw/finnhub/`:

```text
data/raw/finnhub/
├── manifest.json
└── <SYMBOL>/
    ├── company_profile.jsonl
    ├── financial_ratios.jsonl
    └── financial_statements.jsonl
```

Each output record includes ingestion metadata such as `symbol`, `source`, and `ingested_at`.

### Setup

Install dependencies:

```bash
pip install -r requirements.txt
```

Create a `.env` file or pass an env file with `--env-file`:

```bash
FINNHUB_API_KEY=your_finnhub_api_key
```

### Run

Run the ingestion block with the required pipeline selector:

```bash
python myprogram.py --run-pipeline ingestion
```

Run ingestion for specific symbols:

```bash
python myprogram.py --run-pipeline ingestion --symbols AAPL,MSFT,NVDA
```

Write raw output to a custom directory:

```bash
python myprogram.py --run-pipeline ingestion --symbols AAPL --output-dir /tmp/finnhub_raw
```

Use an explicit dotenv file:

```bash
python myprogram.py --run-pipeline ingestion --env-file env.txt
```

### CLI Options

```text
--run-pipeline ingestion       Selects the ingestion block.
--symbols AAPL,MSFT            Comma-separated symbols to ingest.
--output-dir data/raw/finnhub  Raw output directory.
--years 5                      Number of recent reported-financial years.
--frequency annual             Finnhub financial frequency: annual or quarterly.
--env-file env.txt             Optional dotenv file with FINNHUB_API_KEY.
```

## Code Organization

The project follows the requirement that each pipeline block has one Python program. The ingestion block is modularized inside `myprogram.py` using small classes for configuration, Finnhub extraction, transformation, file writing, and orchestration.
