# Enterprise AI Data Lakehouse with Autonomous Quality Governance
## Full Free Implementation Plan

---

## Technology Mapping: Paid → Free

| Original (Paid) | Free Replacement | Notes |
|---|---|---|
| Databricks | Apache Spark (Docker) + DuckDB | Local cluster via docker-compose |
| Azure ADLS Gen2 | MinIO | S3-compatible object storage, self-hosted |
| Delta Lake (Databricks) | Delta Lake OSS | Open source, same format |
| Azure Purview | OpenMetadata | Self-hosted data catalog + lineage |
| Atlan | OpenMetadata | Same tool covers both use cases |
| GPT-4o API | Ollama (Llama 3.1 8B) or Claude API free tier | Run locally with Ollama |
| JIRA | GitHub Issues API | Free with any GitHub repo |
| Snowflake | DuckDB + PostgreSQL | DuckDB for analytics, PG for metadata |
| Azure infrastructure | Docker Compose | All local, zero cloud cost |
| Terraform | Docker Compose | Local infra-as-code |
| Power BI DirectQuery | Grafana + Streamlit | Both free and self-hosted |
| Kafka (managed) | Apache Kafka OSS | Self-hosted via docker-compose |
| Airflow (managed) | Apache Airflow OSS | Self-hosted via docker-compose |

---

## Project Structure

```
lakehouse/
├── infra/                        # Docker Compose infrastructure
│   ├── docker-compose.yml        # All services: Kafka, MinIO, Airflow, Spark, etc.
│   ├── kafka/
│   ├── minio/
│   ├── airflow/
│   ├── openmetadata/
│   └── spark/
│
├── ingestion/                    # Phase 2: Kafka producers + Spark consumers
│   ├── producers/
│   │   ├── cms_claims_producer.py
│   │   ├── financial_txn_producer.py
│   │   └── supply_chain_producer.py
│   └── consumers/
│       ├── bronze_writer.py       # PySpark Structured Streaming → Delta Lake
│       └── schema_registry.py
│
├── lakehouse/                    # Phase 3: Medallion layers
│   ├── bronze/
│   │   └── delta_writer.py        # Raw Delta tables on MinIO
│   ├── silver/
│   │   └── dbt_models/            # dbt Core transformations
│   │       ├── claims_cleaned.sql
│   │       ├── transactions_normalized.sql
│   │       └── supply_chain_joined.sql
│   ├── gold/
│   │   └── dbt_models/
│   │       ├── claims_scd2.sql    # SCD Type 2 history
│   │       ├── financial_mart.sql
│   │       └── supply_chain_kpis.sql
│   └── dbt_project.yml
│
├── quality/                      # Phase 4: LLM-powered DQ engine
│   ├── orchestrator.py            # LangChain agent — main DQ brain
│   ├── profiler.py                # Auto-profile new datasets
│   ├── expectation_generator.py   # GE suite generator via LLM
│   ├── dq_runner.py               # Run DQ checks, score results
│   ├── anomaly_detector.py        # Root-cause analysis via LLM
│   ├── ticket_filer.py            # Auto-file GitHub Issues
│   └── great_expectations/
│       └── expectations/          # Generated GE suites stored here
│
├── orchestration/                # Phase 5: Airflow DAGs
│   └── dags/
│       ├── bronze_ingestion_dag.py
│       ├── silver_transform_dag.py
│       ├── gold_mart_dag.py
│       ├── dq_orchestrator_dag.py
│       ├── lineage_publish_dag.py
│       └── sensors/
│           └── cross_domain_sensor.py
│
├── api/                          # Phase 6: FastAPI service
│   ├── main.py
│   ├── auth.py                    # JWT auth
│   ├── routers/
│   │   ├── datasets.py
│   │   ├── quality.py
│   │   └── lineage.py
│   └── row_security.py            # Row-level security filter
│
├── dashboard/                    # Phase 6: Streamlit UI
│   ├── app.py
│   ├── pages/
│   │   ├── pipeline_health.py
│   │   ├── dq_scorecard.py
│   │   ├── lineage_explorer.py
│   │   └── anomaly_log.py
│   └── grafana/
│       └── dashboards/
│           └── pipeline_metrics.json
│
├── catalog/                      # OpenMetadata integration
│   ├── register_datasets.py
│   ├── publish_lineage.py
│   └── tag_policies.py
│
├── tests/
│   ├── test_ingestion.py
│   ├── test_quality.py
│   └── test_api.py
│
├── .github/
│   └── workflows/
│       ├── ci.yml                 # Run tests on PR
│       └── dq_daily.yml           # Scheduled DQ checks
│
└── requirements.txt
```

---

## Phase 1: Infrastructure Setup (Days 1–3)

**Goal:** All services running locally via Docker Compose.

### Services in docker-compose.yml

```yaml
services:
  # Message Queue
  zookeeper:        image: confluentinc/cp-zookeeper:7.5.0
  kafka:            image: confluentinc/cp-kafka:7.5.0  (3 brokers)
  schema-registry:  image: confluentinc/cp-schema-registry:7.5.0
  kafka-ui:         image: provectuslabs/kafka-ui  (free web UI)

  # Object Storage (Azure ADLS replacement)
  minio:            image: minio/minio  (S3-compatible)

  # Compute
  spark-master:     image: bitnami/spark:3.5
  spark-worker-1:   image: bitnami/spark:3.5
  spark-worker-2:   image: bitnami/spark:3.5

  # Orchestration
  airflow-webserver: apache/airflow:2.9.0
  airflow-scheduler: apache/airflow:2.9.0
  airflow-worker:    apache/airflow:2.9.0
  redis:             redis:7  (Airflow Celery backend)
  postgres:          postgres:15  (Airflow + dbt metadata)

  # Data Catalog + Lineage (Azure Purview replacement)
  openmetadata-server: openmetadata/server:1.3.0
  openmetadata-ingestion: openmetadata/ingestion:1.3.0
  elasticsearch:    elasticsearch:8.10.0  (OpenMetadata backend)

  # LLM (GPT-4o replacement)
  ollama:           ollama/ollama  (Llama 3.1 8B runs locally)

  # API + Dashboard
  fastapi:          (built from ./api)
  streamlit:        (built from ./dashboard)
  grafana:          grafana/grafana
  prometheus:       prom/prometheus
```

**Ports exposed:**
- Kafka UI: localhost:8080
- MinIO Console: localhost:9001
- Airflow: localhost:8090
- Spark UI: localhost:4040
- OpenMetadata: localhost:8585
- Ollama: localhost:11434
- FastAPI docs: localhost:8000/docs
- Streamlit: localhost:8501
- Grafana: localhost:3000

---

## Phase 2: Data Ingestion — 3 Kafka Streams (Days 4–6)

**Goal:** 7 Kafka topics, 3 domain producers, PySpark Structured Streaming consumers writing Bronze Delta tables to MinIO.

### Kafka Topics
```
cms.claims.raw          # Healthcare — CMS CCLF format
cms.claims.dlq          # Dead-letter queue
financial.txn.raw       # Credit card / wire transfers
financial.txn.dlq
supply.telemetry.raw    # IoT sensor readings
supply.telemetry.dlq
pipeline.metrics        # Internal observability events
```

### Producers (simulate real data)
Each producer generates realistic fake data using `faker` + domain-specific schemas:
- **cms_claims_producer.py** — CMS CCLF claim records (claim_id, member_id, diagnosis_codes, procedure_codes, amounts)
- **financial_txn_producer.py** — transactions (txn_id, account_id, merchant, amount, currency, timestamp)
- **supply_chain_producer.py** — IoT telemetry (device_id, sensor_type, reading, lat/lon, timestamp)

Volume target: ~1,000 events/sec per topic for demo (scales to 120K/sec in production)

### Bronze Writer (PySpark Structured Streaming)
```python
# Pattern for all 3 consumers
spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "cms.claims.raw")
    .load()
    .writeStream
    .format("delta")
    .option("checkpointLocation", "s3a://bronze/cms_claims/_checkpoints/")
    .option("path", "s3a://bronze/cms_claims/")
    .partitionBy("year", "month", "day")
    .trigger(processingTime="60 seconds")
    .start()
```

Delta tables land in MinIO at `s3a://bronze/{domain}/{table}/year=.../month=.../day=.../`

---

## Phase 3: Medallion Architecture — dbt Core (Days 7–10)

**Goal:** Bronze → Silver → Gold transformations using dbt Core (free OSS).

### Bronze Layer (raw Delta on MinIO)
- No transformations, append-only
- Schema evolution via Delta Lake schema merging
- Retention: 90 days

### Silver Layer (cleaned, typed, deduplicated)
Key dbt models:
```sql
-- silver/claims_cleaned.sql
SELECT
    claim_id,
    CAST(member_id AS STRING)             AS member_id,
    CAST(service_date AS DATE)            AS service_date,
    ARRAY(diagnosis_codes)                AS diagnosis_codes,
    billed_amount,
    paid_amount,
    _ingested_at,
    current_timestamp()                   AS _transformed_at
FROM {{ source('bronze', 'cms_claims') }}
WHERE claim_id IS NOT NULL
  AND service_date >= '2020-01-01'
QUALIFY ROW_NUMBER() OVER (PARTITION BY claim_id ORDER BY _ingested_at DESC) = 1
```

### Gold Layer (SCD Type 2 + business marts)
```sql
-- gold/claims_scd2.sql  (SCD Type 2 with valid_from / valid_to / is_current)
-- gold/financial_mart.sql  (daily transaction aggregates by merchant category)
-- gold/supply_chain_kpis.sql  (hourly device health + anomaly flags)
```

dbt runs on DuckDB locally; Delta tables read via `dbt-spark` adapter when scaling.

---

## Phase 4: LLM-Powered Autonomous Data Quality Engine (Days 11–18)

**Goal:** LangChain agent that auto-profiles datasets, generates Great Expectations suites, runs DQ checks, does root-cause analysis, and files GitHub Issues — all without human intervention.

### Architecture

```
New Dataset Arrives
        │
        ▼
[Profiler] ──────────────────────────────────────────────────────────────
Auto-profile: row count, null %, distinct %, min/max/mean, data types,
sample rows, schema fingerprint
        │
        ▼
[LLM — expectation_generator.py]
Prompt: "Given this schema and profile, generate a Great Expectations
suite with 15–25 expectations. Cover: nullability, ranges, formats,
referential integrity, business rules. Return as JSON."
        │
        ▼
[Great Expectations Runner — dq_runner.py]
Run suite against latest Delta table partition
Compute: pass %, failed expectations, affected row count
        │
        ├── PASS (>95%) ───── log to OpenMetadata, update DQ scorecard
        │
        └── FAIL (<95%) ─────▶ [LLM — anomaly_detector.py]
                               Prompt: "These DQ checks failed: {details}.
                               The pipeline history is: {recent_runs}.
                               Schema diff vs yesterday: {diff}.
                               Provide: root cause (1-2 sentences),
                               severity (P1/P2/P3), recommended fix."
                                        │
                                        ▼
                               [ticket_filer.py]
                               Auto-file GitHub Issue with:
                               - Title: "[DQ-ALERT] {domain} {severity}: {summary}"
                               - Body: profile diff, failed expectations,
                                 LLM root cause, recommended fix, affected tables
                               - Labels: domain, severity, auto-generated
                               - Assigned: from CODEOWNERS lookup
```

### Key Files

**orchestrator.py** — LangChain agent with tools:
```python
tools = [
    profile_dataset,          # Tool: run Pandas profiling on Delta table
    generate_ge_suite,        # Tool: call LLM to generate expectations JSON
    run_dq_checks,            # Tool: execute GE suite, return results
    analyze_anomaly,          # Tool: call LLM with failure context
    file_github_issue,        # Tool: create issue via GitHub API
    publish_to_openmetadata,  # Tool: update catalog with DQ score
]
agent = create_react_agent(llm=ollama_llm, tools=tools)
```

**LLM choice (free):**
- Option A: `Ollama` with `llama3.1:8b` — fully local, no API cost
- Option B: `Claude API` free tier via `langchain-anthropic`
- Option C: `Google Gemini` free tier (1M tokens/day free)

**Expectation categories generated automatically:**
1. Schema expectations (column existence, types)
2. Null / completeness expectations
3. Range expectations (from min/max in profile)
4. Format expectations (regex for IDs, dates, codes)
5. Referential integrity (foreign key cross-table checks)
6. Statistical expectations (mean ± 3σ drift detection)
7. Business rules (domain-specific: claim amounts > 0, etc.)
8. Freshness expectations (max row age)

---

## Phase 5: Airflow Orchestration — 25+ DAGs (Days 19–22)

**Goal:** Full DAG suite with cross-domain sensors, retry logic, and Slack/email alerting.

### DAG Inventory

| DAG | Schedule | Purpose |
|-----|----------|---------|
| `bronze_cms_ingestion` | @continuous | Monitor Kafka → write Bronze Delta |
| `bronze_financial_ingestion` | @continuous | Monitor Kafka → write Bronze Delta |
| `bronze_supply_ingestion` | @continuous | Monitor Kafka → write Bronze Delta |
| `silver_transform_cms` | 0 * * * * | Hourly Bronze → Silver for claims |
| `silver_transform_financial` | 0 * * * * | Hourly Bronze → Silver for txns |
| `silver_transform_supply` | 0 * * * * | Hourly Bronze → Silver for telemetry |
| `gold_claims_scd2` | 0 2 * * * | Daily Gold mart build |
| `gold_financial_mart` | 0 2 * * * | Daily Gold mart build |
| `gold_supply_kpis` | 0 2 * * * | Daily Gold mart build |
| `dq_orchestrator_cms` | 0 6 * * * | Auto-profile + GE run for claims |
| `dq_orchestrator_financial` | 0 6 * * * | Auto-profile + GE run for txns |
| `dq_orchestrator_supply` | 0 6 * * * | Auto-profile + GE run for supply |
| `lineage_publish` | 0 8 * * * | Push lineage to OpenMetadata |
| `dq_scorecard_report` | 0 9 * * * | Generate DQ summary + email |
| `schema_drift_monitor` | */30 * * * * | Every 30min schema diff check |
| `pipeline_health_check` | */5 * * * * | Kafka lag, Spark job health |
| `data_retention_cleanup` | 0 0 * * 0 | Weekly Bronze cleanup |
| `catalog_sync` | 0 * * * * | Sync new tables to OpenMetadata |
| ... | | |

### Cross-Domain Sensor Pattern
```python
# Claims gold mart waits for ALL silver layers to be fresh
silver_cms_sensor    = DeltaTableSensor(table="silver.claims_cleaned", ...)
silver_finance_sensor = DeltaTableSensor(table="silver.transactions", ...)

with TaskGroup("wait_for_silver") as wait:
    [silver_cms_sensor, silver_finance_sensor]

wait >> build_gold_mart
```

### Alerting
- Slack webhook (free) for P1/P2 failures
- Email via Airflow SMTP for DQ reports
- Prometheus metrics exported from Airflow → Grafana dashboard

---

## Phase 6: FastAPI Microservice + Streamlit Dashboard (Days 23–27)

### FastAPI (api/)

**Endpoints:**
```
POST /auth/token          JWT login
GET  /datasets/           List all registered datasets + DQ scores
GET  /datasets/{id}/profile  Latest profile stats
GET  /datasets/{id}/quality  GE results + trend
GET  /lineage/{table}     Column-level lineage graph
GET  /anomalies/          Recent DQ anomaly log + root causes
GET  /health/             Pipeline health metrics
POST /quality/run         Trigger on-demand DQ check
```

**Security:**
- JWT Bearer tokens (PyJWT)
- Row-level security: claims data filtered by user's `allowed_domains` claim in JWT

### Streamlit Dashboard (dashboard/)

**Pages:**
1. **Pipeline Health** — Kafka lag, Spark throughput, ingestion rates (live via Prometheus API)
2. **DQ Scorecard** — Per-domain DQ pass % trend, failed expectation heatmap
3. **Anomaly Log** — Table of auto-filed issues with LLM root cause summaries
4. **Lineage Explorer** — Interactive DAG of Bronze → Silver → Gold lineage (using `pyvis`)
5. **Data Catalog** — Browse datasets, tags, owners (embedded OpenMetadata iframe or API call)

### Grafana
- Import pre-built JSON dashboards for Kafka + Airflow metrics
- Prometheus scrapes: Kafka JMX, Airflow StatsD, Spark metrics, custom DQ metrics

---

## Phase 7: Data Catalog — OpenMetadata (Days 28–30)

**Goal:** Replace Azure Purview + Atlan with OpenMetadata (self-hosted, 100% free).

### What OpenMetadata provides
- Dataset discovery and search
- Column-level lineage (Bronze → Silver → Gold)
- Data quality scores per table
- Ownership and tagging
- Automated metadata ingestion from Spark/dbt/Airflow

### Integration points
- **dbt integration:** `openmetadata-ingestion[dbt]` reads dbt manifest.json → publishes lineage
- **Airflow integration:** OpenMetadata Airflow plugin tracks DAG → dataset dependencies
- **Delta Lake integration:** Custom Python ingestion script reads Delta table metadata
- **DQ scores:** `quality/orchestrator.py` calls OpenMetadata API to post GE results

---

## Phase 8: CI/CD — GitHub Actions Free Tier (Days 31–33)

### .github/workflows/ci.yml
```yaml
on: [push, pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: Start test infrastructure
        run: docker-compose -f infra/docker-compose.test.yml up -d
      - name: Run unit tests
        run: pytest tests/ -v --cov
      - name: Run dbt compile
        run: dbt compile --profiles-dir . --project-dir lakehouse/
      - name: Run Great Expectations
        run: python quality/dq_runner.py --env test
```

### .github/workflows/dq_daily.yml
```yaml
on:
  schedule:
    - cron: '0 6 * * *'  # 6 AM daily
jobs:
  dq_scan:
    runs-on: ubuntu-latest
    steps:
      - name: Trigger DQ Orchestrator
        run: curl -X POST http://$AIRFLOW_URL/api/v1/dags/dq_orchestrator_all/dagRuns
```

---

## Implementation Order (6-Week Sprint)

| Week | Focus | Deliverable |
|------|-------|-------------|
| Week 1 | Infra | docker-compose.yml with all services running |
| Week 1 | Infra | MinIO buckets, Kafka topics, Spark cluster verified |
| Week 2 | Ingestion | 3 Kafka producers generating realistic data |
| Week 2 | Ingestion | PySpark consumers writing Bronze Delta tables to MinIO |
| Week 3 | Medallion | dbt Silver models (clean, deduplicate, type-cast) |
| Week 3 | Medallion | dbt Gold models (SCD2, marts, KPIs) |
| Week 4 | DQ Engine | Profiler + GE suite generator via LLM |
| Week 4 | DQ Engine | Anomaly detector + GitHub Issue auto-filer |
| Week 5 | Orchestration | 15+ Airflow DAGs wired with sensors |
| Week 5 | API/Dashboard | FastAPI + Streamlit + Grafana |
| Week 6 | Catalog | OpenMetadata lineage publishing |
| Week 6 | CI/CD | GitHub Actions test + deploy pipeline |

---

## Free Cost Breakdown

| Component | Cost |
|-----------|------|
| Compute | $0 — all local Docker |
| Storage | $0 — MinIO on local disk |
| Kafka | $0 — OSS |
| Airflow | $0 — OSS |
| Delta Lake | $0 — OSS |
| dbt Core | $0 — OSS |
| Great Expectations | $0 — OSS |
| OpenMetadata | $0 — self-hosted |
| LLM (Ollama) | $0 — runs on CPU/GPU locally |
| LLM (Claude API) | $0 — free tier (if you prefer API) |
| GitHub Actions | $0 — 2000 min/month free |
| Streamlit | $0 — OSS |
| Grafana | $0 — OSS |
| **Total** | **$0/month** |

---

## Hardware Requirements (Minimum)

- **RAM:** 16 GB (32 GB recommended — Spark + Kafka + Ollama all running)
- **CPU:** 8 cores (4 minimum, performance will be slow)
- **Disk:** 50 GB free for Delta tables + Docker images
- **GPU (optional):** LLM inference is 10x faster with any GPU; Ollama supports CUDA/Metal

---

## Key Python Dependencies

```txt
# Streaming + Lakehouse
pyspark==3.5.0
delta-spark==3.1.0
kafka-python==2.0.2

# dbt
dbt-core==1.7.0
dbt-spark==1.7.0
dbt-duckdb==1.7.0

# LLM + DQ
langchain==0.2.0
langchain-community==0.2.0
langchain-anthropic==0.1.0   # if using Claude
ollama==0.2.0                # if using local Ollama
great_expectations==0.18.0
pandas-profiling==3.6.0      # or ydata-profiling

# API + Dashboard
fastapi==0.111.0
uvicorn==0.30.0
pyjwt==2.8.0
streamlit==1.35.0
pyvis==0.3.2                 # lineage graph visualization

# Catalog + Metadata
openmetadata-ingestion==1.3.0

# GitHub Issues
PyGithub==2.3.0

# Infra + Utils
boto3==1.34.0                # MinIO S3 API
apache-airflow==2.9.0
prometheus-client==0.20.0
pytest==8.2.0
```

---

## Next Steps

Run `./docs/IMPLEMENTATION_PLAN.md Phase 1` means:
1. Create `infra/docker-compose.yml`
2. Create `.env` with all passwords/ports
3. Run `docker-compose up -d`
4. Verify all 12 services are healthy

Tell me which phase to start implementing and I'll write the actual code.
