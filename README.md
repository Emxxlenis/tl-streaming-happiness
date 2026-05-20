# Workshop 3 — Streaming ETL with Apache Kafka and Machine Learning

Course: **ETL (G01)** · Universidad Autónoma de Occidente · Program: Data Engineering and AI.

This project implements a complete **streaming ETL pipeline** that:

1. Integrates five heterogeneous *World Happiness* CSV files (2015–2019) into a unified schema.
2. Trains and serializes a regression model that predicts the happiness score.
3. Streams events to Apache Kafka.
4. Consumes events, validates them, runs real-time inference and stores everything in PostgreSQL.
5. Exposes KPIs through a BI dashboard that queries the database.

The implementation follows the structure and contracts specified in the Workshop-3 PDF.

---

## 1. Architecture

### Offline (batch)

```
data/raw/*.csv
   │
   ▼
EDA + Cleaning + Schema Harmonization   (notebooks/eda.ipynb)
   │
   ▼
data/processed/happiness_unified.csv
   │
   ▼
Feature Engineering + Train Regression  (notebooks/model_training.ipynb)
   │
   ▼
models/model.pkl  +  data/streaming/stream_input.csv
```

### Streaming (real-time)

```
data/streaming/stream_input.csv
   │
   ▼
Kafka Producer  (kafka/producer.py)
   │  topic: happiness-predictions
   ▼
Kafka Topic  (Confluent Kafka in Docker)
   │
   ▼
Kafka Consumer  (kafka/consumer.py)
   │
   │── 1) persist raw event           ─► raw_happiness_events (PostgreSQL)
   │── 2) validate schema/values
   │── 3) load model.pkl  (once)
   │── 4) predict (consistent feature order)
   └── 5) store result                ─► fact_predictions (PostgreSQL)
                                          ▼
                                    Power BI / Looker Studio
                                    (4 mandatory KPIs)
```

---

## 2. Repository layout

```
workshop3/
├── data/
│   ├── raw/                 # original CSVs (2015–2019)
│   ├── processed/           # unified, cleaned dataset
│   └── streaming/           # held-out split fed to the Kafka producer
├── notebooks/
│   ├── eda.ipynb            # Step 1–2: EDA + cleaning
│   └── model_training.ipynb # Step 3–4: features + training
├── kafka/
│   ├── producer.py          # Step 5
│   └── consumer.py          # Step 6
├── models/
│   ├── model.pkl            # serialized sklearn Pipeline
│   └── model_meta.json      # feature order + metrics
├── sql/
│   ├── create_tables.sql    # auto-loaded by Postgres on first start
│   └── kpis.sql             # KPI queries for the dashboard
├── dashboards/              # screenshots / .pbix / link
├── docker-compose.yml       # Zookeeper + Kafka + Postgres + Kafka-UI
├── requirements.txt
└── README.md
```

---

## 3. Data cleaning decisions (PDF Step 2)

The five files do **not** share the same schema. The cleaning pipeline:

1. **Column renaming** — every yearly CSV is mapped to the unified snake_case
   schema:
   `country, year, gdp, family, health, freedom, generosity, corruption, happiness_score`.
   The mappings live in `RENAME_MAPS` inside [notebooks/eda.ipynb](notebooks/eda.ipynb)
   and reconcile three naming conventions:
   * 2015/2016 — `Economy (GDP per Capita)`, `Family`, `Health (Life Expectancy)`, …
   * 2017 — dotted names: `Economy..GDP.per.Capita.`, `Health..Life.Expectancy.`, …
   * 2018/2019 — completely renamed: `GDP per capita`, `Social support`, `Healthy life expectancy`, …
2. **Type casting** — `country` to `str`, `year` to `int`, all indicators to `float64`.
3. **Country normalization** — trim whitespace and unify known variants
   (`Taiwan Province of China` → `Taiwan`, `Hong Kong S.A.R., China` → `Hong Kong`, …).
4. **Missing values** — only 2018 had one missing value in `corruption`.
   We **imputed with the column median** rather than dropping the row, to
   preserve country coverage.
5. **Duplicates** — drop exact duplicates and any duplicated `(country, year)` keys
   (none were found, but the guard is in place).
6. **Leakage-prone columns excluded**: `happiness_rank`, `dystopia_residual`,
   `whisker_high/low`, `lower/upper confidence interval`, `standard_error`,
   `region`. These are either derived from the score or absent in later years.

Output: **`data/processed/happiness_unified.csv`** with shape `(782, 9)`.

---

## 4. Feature engineering decisions (PDF Step 3)

* **Selected features**: `gdp, family, health, freedom, generosity, corruption`.
  These are **exactly** the six numerical fields the producer streams (PDF §Step 5).
  Choosing them guarantees that the feature vector used during inference matches the
  one used during training **in number and order** — this is the most common
  source of real-time inference bugs and is enforced by `model_meta.json`.
* `country` is not used as a feature (high cardinality; would bias toward
  over-represented countries). It is preserved on the event for dashboarding.
* `year` is not a model feature; it identifies the event in the dimension model.
* **Scaling**: a `StandardScaler` is wrapped in the sklearn `Pipeline`, so the
  serialized `model.pkl` already contains the scaler — the consumer does not
  re-implement preprocessing.

---

## 5. ML pipeline (PDF Step 4)

* **Train/test split**: 70% / 30% with `random_state=42` for reproducibility.
* **Model**: `RandomForestRegressor(n_estimators=200)` inside the sklearn
  `Pipeline`. Random Forest was chosen because it does not require feature
  scaling, it handles non-linearities, and it is robust to the small dataset.
* **Metrics on the test split** (latest run):
  * MAE  ≈ **0.408**
  * RMSE ≈ **0.522**
  * R²   ≈ **0.782**
* **Artifacts**: `models/model.pkl` (the whole Pipeline) and
  `models/model_meta.json` (feature order + metrics) — the consumer reads
  `feature_order` to build the inference vector deterministically.

> The workshop key insight: *this is not a competition for ML accuracy*. The
> point is end-to-end integration, reproducibility and pipeline reliability.

---

## 6. Kafka pipeline (PDF §Part B)

### Producer — [kafka/producer.py](kafka/producer.py)

* Reads `data/streaming/stream_input.csv` (the held-out test split).
* Emits one JSON message per row to the topic **`happiness-predictions`**,
  with **exactly** the JSON contract from the PDF:

  ```json
  {"country": "Colombia", "year": 2019, "gdp": 1.2, "family": 0.8,
   "health": 0.9, "freedom": 0.6, "generosity": 0.3, "corruption": 0.1,
   "actual_happiness_score": 6.2}
  ```

* A configurable fraction of events (`--corrupt-pct`, default 8%) is deliberately
  malformed (missing field, wrong type, NaN, out-of-range) so the consumer's
  validation logic is exercised end-to-end. Each variant is logged as `BAD`.

### Consumer — [kafka/consumer.py](kafka/consumer.py)

Follows the **strict order required by PDF §Step 6**:

1. Receive event from `happiness-predictions`.
2. **Persist the raw event** into `raw_happiness_events` *before* any
   transformation (status starts as `PENDING`). NaN/Inf are sanitized to `null`
   in JSONB but the original error is captured in `error_message`.
3. Validate the schema: required fields, types, ranges, missing-features-required-by-model.
4. On validation failure, update the row's `processing_status` to
   `INVALID_SCHEMA` or `INVALID_VALUES`, skip prediction and **continue**
   (the pipeline does not crash).
5. On success, build the feature vector using the **exact order** declared in
   `model_meta.json` and call `model.predict`.
6. If prediction throws, update the row to `PREDICTION_ERROR`.
7. Insert the result into `fact_predictions`, linked to the raw event by
   `raw_event_id` and to the dimensions by `country_id` / `date_id`.

---

## 7. Database schema (PDF §Part C)

PostgreSQL 16, auto-initialized from [sql/create_tables.sql](sql/create_tables.sql).

| Table                      | Purpose                                                              |
|----------------------------|----------------------------------------------------------------------|
| `raw_happiness_events`     | Raw Kafka payload (JSONB) + processing status + error message        |
| `dim_country`              | Country dimension (upsert as new countries arrive)                   |
| `dim_date`                 | Date dimension (year-grain — one row per surveyed year)              |
| `fact_predictions`         | Prediction fact: actual, predicted, error, FK to raw event + dims    |
| `dim_raw_event` (view)     | Logical dimension over the raw table                                 |

`processing_status` is constrained to one of:
`VALID, INVALID_SCHEMA, INVALID_VALUES, PREDICTION_ERROR, PENDING`.

Every row in `fact_predictions` references the row in `raw_happiness_events`
that produced it (`raw_event_id` foreign key), enabling full traceability and
re-processing.

---

## 8. Dashboard & KPIs (PDF Step 9)

The dashboard is built with **Metabase** — an open-source BI tool that runs as a
Docker container on Ubuntu (no installation required) and connects directly to the
PostgreSQL container in the same Docker network.

> Metabase is available at **http://localhost:3000** once the stack is up.
> It reads the database — not CSV files — which satisfies the PDF requirement.

The required KPIs are produced by the queries in [sql/kpis.sql](sql/kpis.sql):

1. **Average prediction error** — `AVG(ABS(prediction_error))` — scalar KPI card.
2. **Predictions by country** — bar chart from the "Predictions by country" query.
3. **Predicted vs actual score** — scatter plot, x = `actual_score`, y = `predicted_score`.
4. **Prediction trends over time** — line chart grouped by `prediction_timestamp` minute.

### Metabase setup (first time only)

1. Open http://localhost:3000 and complete the onboarding wizard.
2. **Add database** → PostgreSQL:
   * Display name: `happiness_db`
   * Host: `postgres`  *(Docker service name, NOT localhost)*
   * Port: `5432`
   * Database: `happiness_db`
   * User: `happiness`
   * Password: `happiness`
3. Click **Save**.
4. Use **New → Question → Native query** and paste each query from
   [sql/kpis.sql](sql/kpis.sql) to build the four KPI visuals.
5. Add them to a new **Dashboard** and take screenshots.
6. Place the screenshots in [dashboards/](dashboards/).

Place screenshots and the dashboard file (or link) inside [dashboards/](dashboards/).

---

## 9. Execution instructions

> Prerequisites: Docker + Docker Compose, Python 3.10+.

### 9.1 Install Python dependencies

```bash
pip install -r requirements.txt
```

### 9.2 Bring up the infrastructure

```bash
docker compose up -d
```

This starts:

* `ws3-zookeeper` (port 2181)
* `ws3-kafka`     (ports 9092 from host, 29092 inside the docker network)
* `ws3-postgres`  (port 5432) — auto-loads `sql/create_tables.sql`
* `ws3-kafka-ui`  (port 8080) — http://localhost:8080 to inspect topics
* `ws3-metabase`  (port 3000) — http://localhost:3000 dashboard UI

### 9.3 Run the offline pipeline (notebooks)

Open the notebooks in order:

1. [notebooks/eda.ipynb](notebooks/eda.ipynb) — produces `data/processed/happiness_unified.csv`.
2. [notebooks/model_training.ipynb](notebooks/model_training.ipynb) — produces `models/model.pkl`, `models/model_meta.json` and `data/streaming/stream_input.csv`.

### 9.4 Run the streaming pipeline

Open two terminals.

**Terminal 1 — consumer (start first so it does not miss messages):**

```bash
python kafka/consumer.py
```

**Terminal 2 — producer:**

```bash
python kafka/producer.py            # streams the full held-out split (~235 events)
# optional flags:
#   --limit 30          # only the first N messages
#   --sleep 0.4         # seconds between messages
#   --corrupt-pct 0.15  # fraction of malformed events
```

### 9.5 Verify in the database

```bash
docker exec -it ws3-postgres psql -U happiness -d happiness_db -c \
  "SELECT processing_status, COUNT(*) FROM raw_happiness_events GROUP BY 1;"

docker exec -it ws3-postgres psql -U happiness -d happiness_db -c \
  "SELECT COUNT(*) AS predictions, AVG(ABS(prediction_error)) AS mae FROM fact_predictions;"
```

Expected (from the latest end-to-end run):

```
 processing_status | count
-------------------+-------
 INVALID_SCHEMA    |    20
 INVALID_VALUES    |    21
 VALID             |   203

 predictions | mae
-------------+--------
         203 | 0.4019
```

### 9.6 Connect the dashboard

Point Power BI / Looker Studio to PostgreSQL with the credentials above and use
[sql/kpis.sql](sql/kpis.sql) as the source queries.

### 9.7 Tear down

```bash
docker compose down -v   # -v also removes the postgres volume
```

---

## 10. Deliverables checklist (PDF §9)

* [x] ETL notebooks ([notebooks/eda.ipynb](notebooks/eda.ipynb), [notebooks/model_training.ipynb](notebooks/model_training.ipynb))
* [x] Producer and consumer scripts ([kafka/producer.py](kafka/producer.py), [kafka/consumer.py](kafka/consumer.py))
* [x] Serialized model ([models/model.pkl](models/model.pkl))
* [x] SQL scripts ([sql/create_tables.sql](sql/create_tables.sql), [sql/kpis.sql](sql/kpis.sql))
* [x] Dashboard folder ([dashboards/](dashboards/)) — add your screenshots / `.pbix` here
* [x] `requirements.txt`
* [x] `docker-compose.yml`
* [x] This `README.md` covering: project description, architecture, cleaning, feature engineering, Kafka pipeline, DB schema, dashboard, execution instructions.
