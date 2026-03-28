# Airflow ETL POC

A small proof-of-concept Apache Airflow stack that runs a daily ETL-style DAG: extract simulated employee data, transform and validate it with shared helpers, simulate loading to a warehouse, then log a summary and Slack-style notification text.

## Stack

| Component | Role |
|-----------|------|
| **PostgreSQL 13** | Airflow metadata database |
| **Airflow 2.8.1** (`LocalExecutor`) | Scheduler + webserver |
| **Docker Compose** | Orchestrates services and volume mounts |

DAGs and plugins are bind-mounted from this repo into the containers (`./dags`, `./plugins`, `./logs`).

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/install/) (Compose V2: `docker compose`)

## Quick start

From the project root (e.g. `D:\airflow_poc`):

```bash
docker compose up -d
```

On first run, the `airflow-init` service runs database migrations and creates an admin user:

| Setting | Value |
|---------|--------|
| Username | `admin` |
| Password | `admin` |

Open the UI: **http://localhost:8080**

The DAG `etl_data_pipeline` is configured with `DAGS_ARE_PAUSED_AT_CREATION: false`, so it should be unpaused after startup. It runs on a **daily** schedule (`@daily`).

Check service status:

```bash
docker compose ps
```

## DAG: `etl_data_pipeline`

Linear flow:

1. **extract** — Builds a small in-memory dataset (simulated I/O delay).
2. **transform** — Uses `etl_helpers.transform_dataset` (trim/title names, parse age/salary, drop empty names).
3. **validate** — Uses `etl_helpers.validate_dataset`; fails the task if any record fails checks (name, age range, salary, email).
4. **load** — Uses `etl_helpers.simulate_db_insert` (logs pseudo-SQL; no real warehouse).
5. **notify** — Logs a text summary and a Slack-formatted message (logging only; wire `SlackOperator` in production if needed).

State is passed between tasks via **XCom**.

## Project layout

```
airflow_poc/
├── docker-compose.yaml   # Postgres, webserver, scheduler, init
├── requirements.txt      # Pin set for local/dev or custom images
├── dags/
│   └── etl_pipeline.py   # DAG definition
├── plugins/
│   └── etl_helpers.py    # Transform, validate, load simulation, notifications
└── logs/                 # Airflow logs (mounted)
```

## Configuration notes

- **Executor:** `LocalExecutor` (metadata in Postgres; not Celery).
- **Examples:** Disabled (`LOAD_EXAMPLES: false`).
- **Fernet key:** Empty in compose; set `AIRFLOW__CORE__FERNET_KEY` for production to encrypt connections.

## Stopping and cleanup

```bash
docker compose down
```

To remove the Postgres volume as well (wipes Airflow DB):

```bash
docker compose down -v
```

## Local Python environment (optional)

If you want to edit DAGs/plugins with IDE type-checking or run tests against pinned deps:

```bash
python -m venv .venv
.venv\Scripts\activate   # Windows
pip install -r requirements.txt
```

The running Airflow containers use the image’s baked dependencies; changing `requirements.txt` does not automatically update the container unless you extend the image or install into a custom build.
