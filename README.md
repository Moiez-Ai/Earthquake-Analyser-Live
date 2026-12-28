# Earthquake Analyser Live

Real-time data pipeline for tracking and processing earthquake reports. It pulls live feeds from USGS and EMSC plus local CSV files dropped into an `inbox/` folder, runs them through a pool of workers to clean and store them in PostgreSQL, and pushes updates to a live web dashboard over WebSockets. Pipeline health and alerts are monitored in Grafana.

Start everything with:

    docker compose up --build

For full setup instructions (Docker setup, troubleshooting, and demo steps), see [docs/SETUP_GUIDE.md](docs/SETUP_GUIDE.md).

## Quick start

1. Install Docker (Docker Desktop on Windows/macOS, or Engine + Compose plugin on Linux).
2. Open a terminal in this project folder.
3. Run `docker compose up --build` (the first build takes a few minutes).
4. Open the services below:

| Service | Address | Login |
| --- | --- | --- |
| Live dashboard | http://localhost:8080 | none |
| REST API docs | http://localhost:8000/docs | none |
| RabbitMQ management | http://localhost:15672 | quake / quake_pass |
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | none |
| Pushgateway | http://localhost:9091 | none |
| PostgreSQL | localhost:5433, db `quakes` | quake / quake_pass |

Stop everything with `Ctrl+C` or `docker compose down` (add `-v` if you also want to wipe stored database volumes).

## How it works

1. **Ingest:** A cron-based `ingestor` pulls from the USGS API, the EMSC API, and `inbox/*.csv`. It saves the raw files untouched to a shared `staging` volume and publishes a message to RabbitMQ.
2. **Process:** 3 identical `worker` containers consume from RabbitMQ, validate and clean the data, derive alert fields, and write rows to PostgreSQL using upserts so duplicate runs don't create duplicate records.
3. **Stream:** After writing to the database, workers publish an event to Redis pub/sub. The FastAPI `api` service forwards it over WebSockets to the nginx-served web UI.
4. **Monitor:** Workers and RabbitMQ expose metrics to Prometheus. Since the ingestor runs on a schedule and exits, it pushes its metrics to Pushgateway. Grafana reads from Prometheus to display the dashboard and trigger 3 alert rules.

## Project structure

    docker-compose.yml   all services and volumes
    .env                 passwords, worker count, schedules, retry limits
    ingestor/            scheduled fetcher that stages raw data and queues batches
    worker/              consumer logic (worker.py, transform.py, metrics.py, replay.py)
    db/init.sql          PostgreSQL schema (batches, quakes, alerts)
    api/                 FastAPI REST + WebSocket server
    ui/                  live dashboard (index.html) and nginx.conf
    rabbitmq/            broker config and enabled plugins
    prometheus/          scrape targets
    grafana/             provisioned datasource, dashboard, and alert rules
    inbox/               folder for dropping CSV field reports
    docs/SETUP_GUIDE.md  detailed guide

## Useful `.env` settings

- `WORKER_COUNT`: number of worker replicas (default `3`). Scale live with `docker compose up -d --scale worker=5`
- `MAX_ATTEMPTS`: retries before a batch is sent to the dead-letter queue (default `3`)
- `DEMO_DELAY_SECONDS`: adds a delay per batch so you can demo a mid-job crash
- `API_CHECK_MINUTES` / `INBOX_CHECK_MINUTES`: schedule interval for the ingestor

## Running tests

You can test the transformation rules locally without Docker:

    cd worker
    python -m unittest discover -s tests -v

## Data sources

- USGS earthquake GeoJSON feed (magnitude 2.5+, past hour, no key required)
- EMSC SeismicPortal FDSN event service (no key required, CC BY 4.0)
- Local CSV field reports placed in `inbox/`
