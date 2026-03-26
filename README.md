# 🏎️ F1 Distributed Data Platform

End-to-end big data + ML platform for Formula 1 analytics built entirely with free, open-source tools and Databricks Free Edition.

---

## Quick Start (One Week Plan)

```
Day 1 → Ingest data + convert to Parquet
Day 2 → Spark batch pipeline (Bronze → Silver → Gold)
Day 3 → Kafka streaming pipeline
Day 4 → ML training (XGBoost) + MLflow
Day 5 → FastAPI + Streamlit dashboard
Day 6 → Docker Compose full stack
Day 7 → Tests + CI/CD + cleanup
```

---

## Repository Structure

```
f1-platform/
├── ingestion/
│   ├── fastf1_ingestion.py         # Pull 2022–2023 race data from FastF1
│   └── convert_to_parquet.py       # CSV → typed Parquet
├── pipelines/
│   ├── spark_transformation.py     # Basic Spark aggregation (Week 3 MapReduce)
│   ├── spark_partitioned.py        # Bronze → Silver → Gold medallion batch pipeline
│   └── spark_sql_analysis.py       # Spark SQL analytics on Gold layer
├── streaming/
│   ├── producer.py                 # Kafka producer simulating live race data
│   └── spark_streaming_pipeline.py # Structured Streaming → Bronze/Silver/Gold
├── ml/
│   └── train_xgboost.py            # XGBoost points predictor + MLflow logging
├── api/
│   └── main.py                     # FastAPI prediction endpoint
├── dashboard/
│   └── app.py                      # Streamlit analytics dashboard
├── tests/
│   └── test_pipeline.py            # PySpark unit tests
├── .github/
│   └── workflows/ci.yml            # GitHub Actions CI
├── docker-compose.yml              # Full stack: Kafka, Spark, MinIO, MLflow, API, Dashboard
├── Dockerfile.api
├── Dockerfile.dashboard
├── requirements.txt
└── README.md
```

---

## Prerequisites

```bash
# Python 3.11+
pip install -r requirements.txt

# Docker Desktop (for full stack)
# Java 11+ (for local PySpark)
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
```

---

## Step-by-Step Execution

### Step 1 — Ingest Data

```bash
# Pull 2022 + 2023 race results from FastF1 API
python ingestion/fastf1_ingestion.py

# Convert to Parquet with correct types
python ingestion/convert_to_parquet.py
```

Output: `data/raw/f1_results_2022_2023.csv` and `data/parquet/f1_results.parquet`

---

### Step 2 — Batch Pipeline (Bronze → Silver → Gold)

```bash
# Basic transformation + driver standings
python pipelines/spark_transformation.py

# Full medallion pipeline with partitioning + window functions
python pipelines/spark_partitioned.py

# Spark SQL analytics
python pipelines/spark_sql_analysis.py
```

Output:
```
data/parquet/
├── bronze/          # Raw, partitioned by Season
├── silver/          # Driver totals per season
├── silver_constructors/
├── gold/            # Top 3 drivers per season
└── gold_constructors/  # Top constructor per season
```

---

### Step 3 — Streaming Pipeline

Terminal 1 — Start Kafka:
```bash
docker-compose up -d zookeeper kafka
```

Terminal 2 — Start Spark Streaming consumer:
```bash
python streaming/spark_streaming_pipeline.py
```

Terminal 3 — Start Kafka Producer:
```bash
python streaming/producer.py
```

Watch Bronze/Silver/Gold streaming layers populate in `data/streaming/`.

---

### Step 4 — ML Training

```bash
# Train XGBoost model on Silver layer, logs to MLflow
python ml/train_xgboost.py

# View MLflow UI
mlflow ui --backend-store-uri mlruns
# Open http://localhost:5000
```

---

### Step 5 — Serve + Dashboard

```bash
# FastAPI prediction endpoint
uvicorn api.main:app --reload
# Open http://localhost:8000/docs

# Streamlit dashboard
streamlit run dashboard/app.py
# Open http://localhost:8501
```

---

### Step 6 — Full Stack with Docker

```bash
docker-compose up -d

# Services:
# Spark UI      → http://localhost:8080
# Kafka         → localhost:9092
# MinIO console → http://localhost:9001  (minioadmin / minioadmin)
# MLflow UI     → http://localhost:5000
# FastAPI docs  → http://localhost:8000/docs
# Dashboard     → http://localhost:8501
```

---

### Step 7 — Tests + CI

```bash
# Run unit tests
pytest tests/ -v --cov=pipelines --cov=ml

# Lint
flake8 . --max-line-length=120
```

Push to GitHub → GitHub Actions runs lint + tests automatically.

---

## Data Flow

```
FastF1 API / Ergast API
        │
        ├── Batch ──► data/raw/ ──► Parquet ──► Spark Pipeline ──► Bronze/Silver/Gold
        │
        └── Stream ──► Kafka ──► Spark Structured Streaming ──► Streaming Bronze/Silver/Gold
                                                                         │
                                                               Feature Engineering
                                                                         │
                                                               XGBoost (MLflow tracked)
                                                                         │
                                                          FastAPI endpoint + Streamlit UI
```

---

## Key Bug Fixes from v1

| File | Bug | Fix |
|------|-----|-----|
| `fastf1_ingestion.py` | Column named `TeamName`, downstream used `Constructor` | Renamed at ingestion |
| `convert_to_parquet.py` | Wrong CSV path (`data/` vs `data/raw/`) | Fixed path |
| `spark_transformation.py` | `import sum` shadows Python builtin | Use `spark_sum` alias |
| `spark_streaming_pipeline.py` | `row_number()` on streaming DF — unsupported | Moved to `foreachBatch` |
| `producer.py` | Mismatched driver/constructor lists | Proper dict mapping |
| `docker-compose.yml` | Single Kafka listener breaks container networking | Added INTERNAL + EXTERNAL listeners |

---

## Databricks Free Edition (Cloud Alternative)

1. Sign up free at https://community.cloud.databricks.com
2. Create a cluster (Serverless or Standard)
3. Upload notebooks from `pipelines/` and `ml/` as `.ipynb`
4. Use Delta Live Tables for the medallion pipeline
5. MLflow is built-in — no separate server needed
6. Deploy model via Databricks Model Serving

---

## Tech Stack

| Layer | Tool | Cost |
|-------|------|------|
| Ingestion | FastF1 API | Free |
| Streaming | Apache Kafka | Free |
| Batch + Stream Processing | Apache Spark (PySpark) | Free |
| Cloud Notebooks | Databricks Free Edition | Free |
| Storage | MinIO / Delta Lake / Parquet | Free |
| ML | XGBoost + Scikit-learn | Free |
| Experiment Tracking | MLflow | Free |
| API | FastAPI | Free |
| Dashboard | Streamlit | Free |
| Infrastructure | Docker Compose | Free |
| CI/CD | GitHub Actions | Free |
