.PHONY: help up down restart logs status pull-llm init-kafka init test clean

DOCKER_COMPOSE = docker compose -f infra/docker-compose.yml --env-file .env

help:
	@echo ""
	@echo "  AI Data Lakehouse — Command Reference"
	@echo "  ─────────────────────────────────────"
	@echo "  make up           Start all services"
	@echo "  make down         Stop all services"
	@echo "  make restart      Restart all services"
	@echo "  make status       Show service health"
	@echo "  make logs s=<svc> Tail logs for a service"
	@echo "  make pull-llm     Download Llama 3.1 8B into Ollama (~4.7 GB)"
	@echo "  make init         One-time setup (buckets, topics, Airflow, LLM)"
	@echo "  make producers    Start all 3 Kafka producers"
	@echo "  make bronze       Submit PySpark bronze streaming job"
	@echo "  make silver       Run dbt Silver models"
	@echo "  make gold         Run dbt Gold models"
	@echo "  make dq           Run LLM DQ pipeline on all tables"
	@echo "  make test         Run full test suite"
	@echo "  make clean        Remove all Docker volumes (destructive!)"
	@echo ""
	@echo "  UIs:"
	@echo "    Airflow:      http://localhost:8090  (admin / Admin123!)"
	@echo "    MinIO:        http://localhost:9001  (lakehouse_admin)"
	@echo "    Kafka UI:     http://localhost:8080"
	@echo "    Spark UI:     http://localhost:4040"
	@echo "    Streamlit:    http://localhost:8501"
	@echo "    FastAPI docs: http://localhost:8000/docs"
	@echo "    Grafana:      http://localhost:3000  (admin / Grafana123!)"
	@echo "    OpenMetadata: http://localhost:8585"
	@echo ""

up:
	$(DOCKER_COMPOSE) up -d
	@echo "Waiting 30s for services to start..."
	@sleep 30
	$(DOCKER_COMPOSE) ps

down:
	$(DOCKER_COMPOSE) down

restart:
	$(DOCKER_COMPOSE) restart

status:
	$(DOCKER_COMPOSE) ps

logs:
	$(DOCKER_COMPOSE) logs -f $(s)

# ─── One-time init ────────────────────────────────────────────────────────────
init: up
	@echo "Initializing Airflow..."
	$(DOCKER_COMPOSE) run --rm airflow-init
	@echo "Setting Airflow variables..."
	$(DOCKER_COMPOSE) exec airflow-webserver airflow variables set minio_access_key lakehouse_admin
	$(DOCKER_COMPOSE) exec airflow-webserver airflow variables set minio_secret_key LakehouseSecret123!
	$(DOCKER_COMPOSE) exec airflow-webserver airflow connections add spark_default \
	  --conn-type spark --conn-host spark-master --conn-port 7077
	@echo "Init complete. Run 'make pull-llm' to download the LLM model."

pull-llm:
	@echo "Pulling Llama 3.1 8B (~4.7 GB — this will take a few minutes)..."
	$(DOCKER_COMPOSE) exec ollama ollama pull llama3.1:8b
	@echo "LLM ready."

# ─── Pipeline commands ────────────────────────────────────────────────────────
producers:
	@echo "Starting 3 Kafka producers..."
	python ingestion/producers/cms_claims_producer.py --brokers localhost:9092 --rate 100 &
	python ingestion/producers/financial_txn_producer.py --brokers localhost:9092 --rate 200 &
	python ingestion/producers/supply_chain_producer.py --brokers localhost:9092 --rate 500 &
	@echo "Producers running in background. Check Kafka UI at http://localhost:8080"

bronze:
	$(DOCKER_COMPOSE) exec spark-master spark-submit \
	  --packages io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
	  /opt/bitnami/spark/jobs/consumers/bronze_writer.py

silver:
	cd lakehouse && dbt run --profiles-dir . --select tag:silver --target spark

gold:
	cd lakehouse && dbt run --profiles-dir . --select tag:gold --target spark

dq:
	$(DOCKER_COMPOSE) exec airflow-webserver airflow dags trigger dq_orchestrator

# ─── Testing ──────────────────────────────────────────────────────────────────
test:
	pytest tests/ -v --cov=. --cov-report=term-missing

test-fast:
	pytest tests/ -v -k "not integration and not slow"

# ─── Cleanup ──────────────────────────────────────────────────────────────────
clean:
	@echo "WARNING: This will delete all data volumes. Press Ctrl+C to cancel..."
	@sleep 5
	$(DOCKER_COMPOSE) down -v
	@echo "All volumes deleted."
