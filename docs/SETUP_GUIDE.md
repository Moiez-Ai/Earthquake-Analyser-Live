# Setup guide

This guide walks through everything from an empty computer to a running pipeline, then
through every tool one by one: what it does in this project, which file configures it,
and how to check that it works.

Contents

1. What you need
2. Install Docker (Windows, macOS, Linux)
3. Start the project
4. Tool by tool
5. Demo scenarios
6. Troubleshooting
7. What each file does
8. Notes on the design

---

## 1. What you need

- A computer with at least 4 GB of free RAM (11 containers run at once) and about 3 GB of disk.
- An internet connection (Docker downloads images, and the two agencies are public web APIs).
- A terminal: PowerShell on Windows, Terminal on macOS/Linux.
- A browser.

You do not need to install Python, PostgreSQL, RabbitMQ, Redis, Prometheus or Grafana
yourself. Docker runs all of them.

---

## 2. Install Docker

Docker runs every part of the project in its own container. Docker Compose is the tool
that starts all the containers together from `docker-compose.yml`.

### Windows 10/11

1. Open PowerShell as administrator and run `wsl --install`, then restart the computer.
   (WSL 2 is the Linux layer Docker Desktop uses. If your PC already has it, skip this.)
2. Download Docker Desktop from https://www.docker.com/products/docker-desktop/ and run the installer.
   Keep "Use WSL 2 instead of Hyper-V" ticked.
3. Start Docker Desktop and wait until the whale icon in the tray says "Engine running".
4. Open a new PowerShell window and check:

       docker --version
       docker compose version

   Both should print a version number.

If virtualization is disabled you will get an error when Docker starts. Turn on
"Intel VT-x / AMD-V / SVM" in the BIOS and try again.

### macOS

1. Download Docker Desktop for your chip (Apple silicon or Intel) from the same page and
   drag it into Applications.
2. Open it and accept the prompts. Wait for "Engine running".
3. In Terminal run `docker --version` and `docker compose version`.

### Linux (Ubuntu/Debian example)

1. Follow the official steps at https://docs.docker.com/engine/install/ubuntu/ to install
   Docker Engine and the Compose plugin (`docker-compose-plugin`).
2. So you do not need `sudo` every time:

       sudo usermod -aG docker $USER

   Then log out and back in.
3. Check with `docker --version` and `docker compose version`.

Note: the command is `docker compose` (with a space). The old `docker-compose` (with a dash)
is a different, older program.

---

## 3. Start the project

1. Unzip the project and open a terminal inside the folder (the one that contains `docker-compose.yml`).
   On Windows you can open the folder in Explorer, click the address bar, type `powershell` and press Enter.
2. Start everything:

       docker compose up --build

   - `up` creates and starts the containers.
   - `--build` builds the images for the ingestor, worker and api from their Dockerfiles.
   - The first run downloads about 1.5 GB, so give it a few minutes. Later starts take seconds.
3. Watch the log. A healthy start looks roughly like this, in this order:
   - postgres: "database system is ready to accept connections"
   - rabbitmq: "Server startup complete"
   - ingestor: "first run at startup", then lines like `queued batch ab12cd34 (usgs, ...)`
   - worker: "worker ... is waiting for batches", then `batch ... done: 12 rows written`
   - api: "subscribed to redis channel quake.events"
4. Open http://localhost:8080. The tiles and the table fill as soon as the first batch is processed
   (usually under a minute).

To run in the background instead, use `docker compose up --build -d` and follow logs with
`docker compose logs -f worker` (replace `worker` with any service name).

Useful commands:

| Command | What it does |
| --- | --- |
| `docker compose ps` | list containers and their state |
| `docker compose logs -f ingestor` | follow one service's log |
| `docker compose stop` | stop, keep data |
| `docker compose down` | remove containers, keep data (volumes) |
| `docker compose down -v` | remove containers and delete all data (database, queues, staging, Grafana) |
| `docker compose up -d --scale worker=5` | change the number of workers while running |

Addresses:

| Tool | Address | Login |
| --- | --- | --- |
| Live dashboard | http://localhost:8080 | - |
| API docs | http://localhost:8000/docs | - |
| RabbitMQ | http://localhost:15672 | quake / quake_pass |
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | - |
| Pushgateway | http://localhost:9091 | - |
| PostgreSQL | localhost:5433 | quake / quake_pass, db `quakes` |

The passwords are set in `.env`. If you change them after the first start you must run
`docker compose down -v` once, because Postgres only reads its password the first time it creates its data.

---

## 4. Tool by tool

### 4.1 Docker Compose (`docker-compose.yml`, `.env`)

What it is here: the description of the whole system. Each block under `services:` is one container.

Things worth understanding:

- `build: ./worker` means "build the image from the Dockerfile in that folder".
  `image: postgres:16-alpine` means "download a ready-made image".
- `depends_on` with `condition: service_healthy` makes a container wait until the other one's
  health check passes. That is why the workers do not start before RabbitMQ and Postgres are ready.
- `volumes` keep data when containers are removed: `pgdata` (database), `rabbitmq_data` (queues),
  `staging` (raw files), `prometheus_data`, `grafana_data`.
- `./inbox:/inbox` is a bind mount. The folder on your computer and the folder inside the
  ingestor and api containers are the same folder.
- `deploy.replicas: ${WORKER_COUNT:-3}` is the single setting for the number of workers.
  `${NAME:-3}` means "use NAME from `.env`, or 3 if it is missing".
- Containers talk to each other by service name. The worker reaches the database at host
  `postgres` and the queue at host `rabbitmq`. These names only work inside Docker.

### 4.2 Ingestor, cron and staging (`ingestor/`, `staging` service)

What it does: every 5 minutes it downloads the USGS and EMSC data, checks `inbox/`, saves
every response unchanged into the staging area, adds a "pending" row to `batches` and sends
one message per batch to RabbitMQ. Then it exits. It never cleans data.

How the schedule works:

1. `ingestor/Dockerfile` installs `cron` into a Python image.
2. `ingestor/entrypoint.sh` runs when the container starts. It
   - saves the container's environment variables to `/app/env.sh` (cron starts jobs with an
     empty environment, so each job loads this file first),
   - writes two cron lines to `/etc/cron.d/ingestor`: APIs + inbox every `API_CHECK_MINUTES`,
     inbox only every `INBOX_CHECK_MINUTES`,
   - runs one ingest immediately so you do not wait 5 minutes,
   - starts `cron` in the foreground.
3. `ingest.py` does the work. A lock stops two runs overlapping: the full run waits its turn, the inbox run skips.

The inbox is checked every minute (not only every 5) so a CSV you drop shows up quickly,
matching the "on arrival" refresh in the proposal. If you want exactly 5 minutes for
everything, set `INBOX_CHECK_MINUTES=5` in `.env`.

Staging: raw files are saved under `raw/<source>/<date>/<time>_<batch_id>.<json|csv>` in the
`staging` volume. The `staging` container owns that volume and deletes files older than
`STAGING_KEEP_DAYS` (default 7) once an hour.

Check it:

    docker compose logs ingestor
    docker compose exec staging find /staging/raw -type f
    docker compose exec staging cat /staging/raw/usgs/<date>/<file>.json

Run an ingest by hand:

    docker compose exec ingestor python /app/ingest.py all

Inbox files: when the ingestor picks up a CSV it saves a copy to staging, queues it, and moves
the original to `inbox/processed/` (so it is not picked up again). The sample file
`inbox/sample_field_reports.csv` is therefore moved after the first run.

The CSV format is `event_id,event_time,magnitude,depth_km,place,lat,lon`.

### 4.3 RabbitMQ (`rabbitmq/`)

What it does: holds batch messages until a worker takes them.

Open http://localhost:15672 and log in with `quake` / `quake_pass`, then click **Queues and Streams**.
You will see three queues:

| Queue | Purpose |
| --- | --- |
| `quake.batches` | the main queue. Workers read from it. |
| `quake.batches.retry` | a failed batch waits here 5 seconds, then returns to the main queue |
| `quake.batches.dead` | the dead-letter queue: batches that failed 3 times |

How retries work:

1. A worker reads a message and tries to process it. The message stays "unacked" while it works.
2. If it works, the worker acknowledges it (the message disappears).
3. If it fails, the worker rejects it. RabbitMQ moves it to the retry queue and, after 5 seconds, back to the main queue.
4. RabbitMQ counts the rejections in the message's `x-death` header. On the 3rd failure the worker
   publishes the message to the dead-letter queue instead and acknowledges the original.
5. If a worker dies in the middle of a batch, the message was never acknowledged, so RabbitMQ
   hands it to another worker. This does not count as a failure.

Look inside a queue: click the queue name, open **Get messages**, set Ack mode to
"Nack message requeue true" and press **Get Message(s)**. A dead-lettered message has the
headers `x-failure-reason` and `x-attempts`.

Put dead-lettered batches back (after you fixed the cause): open `quake.batches.dead`, expand
**Move messages**, enter `quake.batches` as the destination and click **Move messages**.

Config files:

- `rabbitmq/enabled_plugins`: switches on the management page, the Prometheus metrics endpoint
  (port 15692, only used inside Docker) and the shovel plugin that powers "Move messages".
- `rabbitmq/rabbitmq.conf`: tells the Prometheus plugin to report each queue separately,
  otherwise Grafana could not tell the main queue and the dead-letter queue apart.

The queues are created by the ingestor and workers themselves when they start (the same
declaration is in `ingest.py` and `worker.py`, keep them equal).

### 4.4 Workers (`worker/`)

What they do: take one batch at a time, then run these steps (all rules are in `worker/transform.py`):

| Step | What happens |
| --- | --- |
| Validate | magnitude must be a number, latitude -90..90, longitude -180..180, time present. Bad rows are counted in `batches.rows_rejected`. |
| Clean and normalize | USGS, EMSC and CSV fields go into one layout, place text is trimmed, each row is tagged `usgs`, `emsc` or `manual`. |
| Convert units | USGS epoch milliseconds and EMSC ISO text both become UTC timestamps. Depth is stored positive, in km. |
| Remove duplicates | `INSERT ... ON CONFLICT (source, event_id) DO UPDATE`. A revised event updates the row, and the same batch twice gives the same result. |
| Derived fields | `severity`, `depth_class`, `near_pakistan`, and an alert row when magnitude >= 5.0, or >= 4.0 near Pakistan. |

Alert levels: `high` for magnitude 5 or more, `watch` for 4.0-4.9 near Pakistan.

The "near Pakistan" test is a rough box: latitude 23.5 to 37.2, longitude 60.8 to 77.9. Change it in `transform.py`.

The worker writes to the database in one transaction and acknowledges the message only after the
commit worked. After the commit it publishes one event on the Redis channel `quake.events`.

Scaling:

    docker compose up -d --scale worker=5      # more workers
    docker compose up -d --scale worker=1      # fewer
    docker compose logs -f worker              # all workers' logs together

Each worker's id is its container id (shown in `docker ps`).

### 4.5 PostgreSQL (`db/init.sql`)

Postgres creates the three tables from `init.sql` the first time it starts with an empty volume.

Open a SQL prompt:

    docker compose exec postgres psql -U quake -d quakes

Useful queries:

    \dt                                              -- list tables
    SELECT count(*) FROM quakes;
    SELECT source, count(*) FROM quakes GROUP BY source;
    SELECT event_time, magnitude, severity, place FROM quakes ORDER BY event_time DESC LIMIT 10;
    SELECT * FROM alerts ORDER BY created_at DESC LIMIT 10;
    SELECT batch_id, source, status, attempts, rows_rejected FROM batches ORDER BY created_at DESC LIMIT 10;
    SELECT severity, count(*) FROM quakes GROUP BY severity;

Leave with `\q`.

From a GUI tool such as DBeaver, pgAdmin or DataGrip: host `localhost`, port `5433`, database
`quakes`, user `quake`, password `quake_pass`. (5433 is used on your computer so it does not clash
with a Postgres you may already have on 5432.)

Batch status goes `pending` -> `processing` -> `done`, or `failed` after the last attempt.

### 4.6 Redis

Redis is only used as a message bus between the workers and the API. Nothing is stored in it.

Watch the events as they happen:

    docker compose exec redis redis-cli subscribe quake.events

You will see one JSON message after each batch (a batch that changed nothing still sends a short one).
Press `Ctrl+C` to leave.

### 4.7 API (`api/main.py`)

FastAPI service on http://localhost:8000. Interactive documentation: http://localhost:8000/docs
(you can try every endpoint there).

| Endpoint | What it returns |
| --- | --- |
| `GET /api/quakes?limit=100&min_magnitude=4&source=usgs` | recent earthquakes |
| `GET /api/alerts` | recent alerts |
| `GET /api/batches` | recent batches and their status |
| `GET /api/stats` | counts for the dashboard tiles |
| `GET /api/health` | checks the database and Redis |
| `POST /api/demo/drill?count=1` | drops fake CSV files into the inbox |
| `WS /ws` | live events for the browser |

Try from the terminal:

    curl http://localhost:8000/api/stats
    curl "http://localhost:8000/api/quakes?min_magnitude=5"

How live updates work: the API holds one subscription to the Redis channel and forwards every message
to all connected browsers over WebSocket.

### 4.8 Live dashboard (`ui/`)

Open http://localhost:8080. It is plain HTML and JavaScript. nginx (`ui/nginx.conf`) serves the page
and forwards `/api` and `/ws` to the API, so the browser only talks to one address.

What you see: tiles with totals, a table of recent earthquakes (new rows flash), alerts, a
latitude/longitude plot with the "near Pakistan" box, and a pipeline activity log.

The three demo buttons:

- **Drop drill file**: the API writes a CSV with 3-6 fake events into `inbox/`. Within about a minute
  the ingestor queues it and the events appear on the page. Some are large enough to raise alerts.
- **Pause stream**: new events are kept in the background and shown when you press **Resume stream**.
- **Cut connection**: closes the WebSocket on purpose. Press **Reconnect** and the page reloads the
  latest data from the API, so nothing is missed. If the connection drops by itself the page
  reconnects automatically (waiting 1, 2, 4... up to 10 seconds).

### 4.9 Pushgateway (http://localhost:9091)

Used only by the ingestor, which exits too fast to be scraped. At the end of each run it pushes when it finished,
how many batches it queued and which sources failed. Workers are scraped directly on `:8001/metrics`.

### 4.10 Prometheus (`prometheus/prometheus.yml`, http://localhost:9090)

Prometheus stores the numbers every 10 seconds. It scrapes the workers (every replica, found through Docker DNS),
the Pushgateway (ingestor metrics) and RabbitMQ.

Check it:

1. Open **Status > Targets**. `quake_worker` should list one UP target per worker; `pushgateway`, `rabbitmq` and `prometheus` should be UP.
2. Open **Graph** and try:

       rabbitmq_queue_messages{queue="quake.batches"}
       sum(worker_busy)
       sum by (source) (increase(batches_processed_total[10m]))
       count(up{job="quake_worker"} == 1)

If `rabbitmq_queue_messages` returns nothing, list the metric names your RabbitMQ version really uses:

    docker compose exec rabbitmq curl -s localhost:15692/metrics | grep queue_messages

and, if they differ, change the names in `grafana/dashboards/pipeline-health.json` and `grafana/provisioning/alerting/alert-rules.yml`.

### 4.11 Grafana (`grafana/`, http://localhost:3000)

Log in with `admin` / `admin` (Grafana may ask you to change it, you can skip). Everything is created from files at
startup, you do not click anything to set it up:

- `grafana/provisioning/datasources/prometheus.yml`: connects Grafana to Prometheus.
- `grafana/provisioning/dashboards/dashboards.yml`: tells Grafana to load dashboards from `grafana/dashboards/`.
- `grafana/dashboards/pipeline-health.json`: the dashboard. It is the home page after login.
- `grafana/provisioning/alerting/alert-rules.yml`: the three alert rules.

The dashboard has: workers alive, workers busy, queue depth, dead-letter queue size, batches and rows in
the last hour, then one graph for each of the five worker metrics plus the RabbitMQ queues.

Alert rules (**Alerting > Alert rules**, folder "Earthquake Analyser"):

| Rule | Fires when |
| --- | --- |
| WorkerDown | fewer workers are up than the most seen in the last 10 minutes (for 30 s). Scaling down also fires it |
| QueueBacklog | more than 20 batches in `quake.batches` for 2 minutes |
| DeadLetterGrowing | the dead-letter queue got bigger within the last 5 minutes |

States: Normal, Pending (condition is true but the waiting time is not over), Firing. There is no
email set up, so alerts only show in the Grafana page. To get notifications, add a contact point under
**Alerting > Contact points**.

---

## 5. Demo scenarios

Run these in order, or pick the ones you want to show. Keep http://localhost:8080 and Grafana open.

### A. Normal flow

1. `docker compose logs -f ingestor worker`. Wait for a batch to appear.
2. Watch the live page: rows appear and flash. Check the log panel on the right.
3. In Grafana, `batches_processed_total` goes up.

### B. CSV drill

1. Press **Drop drill file** on the live page.
2. Within a minute: ingestor log shows `queued batch ... (manual ...)`, a worker logs `done`, new rows and alerts appear.
3. Check `inbox/processed/`: the file was moved there.

### C. Scale the workers

1. `docker compose up -d --scale worker=5`. Two new containers start.
2. Grafana "Workers alive" becomes 5, `worker_busy` shows five lines.
3. Back down: `docker compose up -d --scale worker=2`.

### D. Crash recovery

Set `DEMO_DELAY_SECONDS=8` in `.env`, run `docker compose up -d`, and wait for all workers to be ready.

**D1: a worker dies and stays down (shows the alert).**

1. Press **Drop drill file** and watch `docker compose logs -f worker` to see which worker takes it (up to a minute).
2. Kill that one: `docker ps`, then `docker kill <container id>`.
3. The batch goes back to the queue and another worker finishes it. `attempts` in `batches` shows 2.
4. After about a minute **WorkerDown** fires. Docker does NOT restart a container you killed yourself.
5. Bring it back with `docker compose up -d`.

**D2: a worker crashes on its own (shows the automatic restart).**

1. Drop another drill file and note the number of the busy worker in the log (`worker-2` means index 2).
2. `docker compose exec --index 2 worker python -c "import os,signal; os.kill(1, signal.SIGUSR1)"`
3. The log shows "simulated crash", the batch is redelivered, and `restart: unless-stopped` starts the worker again
   (`docker compose ps` shows its uptime reset). It is back too quickly for WorkerDown to fire.

Set `DEMO_DELAY_SECONDS=0` again afterwards.

### E. Queue backlog

1. Stop the workers: `docker compose stop worker`.
2. Drop 25 drill files at once: `curl -X POST "http://localhost:8000/api/demo/drill?count=25"` (on Windows PowerShell use `curl.exe -X POST "http://localhost:8000/api/demo/drill?count=25"`).
3. Within a minute the ingestor queues 25 batches. RabbitMQ shows 25 ready messages, the Grafana queue depth turns red.
4. After 2 minutes **QueueBacklog** goes to Firing.
5. `docker compose start worker`. The workers drain the queue and the alert resolves.

### F. Dead-letter queue

1. Create a broken CSV that has the wrong columns:

       printf 'foo,bar\n1,2\n' > inbox/broken.csv

   (PowerShell: `"foo,bar`n1,2" | Out-File -Encoding ascii inbox/broken.csv`)
2. Within a minute watch `docker compose logs -f worker`: "attempt 1 of 3 failed", "attempt 2 of 3 failed", then
   "failed 3 times, moving it to the dead-letter queue". Each retry is 5 seconds apart.
3. RabbitMQ: `quake.batches.dead` now holds 1 message. `batches` shows status `failed`.
4. **DeadLetterGrowing** fires in Grafana.
5. Clean up: purge the dead-letter queue in RabbitMQ (queue page, **Purge Messages**).
   For good batches that landed there, fix the cause and run `docker compose exec worker python replay.py`.

### G. Database outage

1. `docker compose stop postgres`, then drop a drill file.
2. Workers log "database is unreachable" and keep returning the batch to the queue. No attempt is used up.
3. `docker compose start postgres`. The batch is processed. Nothing is dead-lettered.

### G. Safe to repeat (idempotent)

1. `SELECT count(*) FROM quakes;` and note the number.
2. Copy a processed file back: `cp inbox/processed/*sample_field_reports.csv inbox/again.csv`
   (Windows: use `Copy-Item`).
3. After it is processed, the count is the same. The worker logs `0 rows written` because every
   row already exists and is unchanged.
4. Edit the copy before dropping it (change one magnitude): that row is updated, not duplicated.

---

## 6. Troubleshooting

| Problem | What to do |
| --- | --- |
| `docker: command not found` or "cannot connect to the Docker daemon" | Start Docker Desktop (Windows/macOS) or `sudo systemctl start docker` (Linux). |
| "port is already allocated" | Another program uses that port. Close it, or change the left number in `ports:` in `docker-compose.yml`. |
| Workers keep restarting | `docker compose logs worker`. Usually RabbitMQ or Postgres is not ready yet. Wait, or run `docker compose down` then up again. |
| RabbitMQ error `PRECONDITION_FAILED ... inequivalent arg` | The queue already exists with different settings. Run `docker compose down -v` to start clean. |
| Live page is empty | Check `docker compose logs ingestor`. If a source failed (no internet, agency down) the other still works. Drop a drill file to test the rest. |
| Live page says "reconnecting" | The API is down or restarting: `docker compose ps api` and `docker compose logs api`. |
| Nothing arrives from USGS | The feed only holds events from the past hour with magnitude 2.5+, so it can be quiet. EMSC covers the last 3 hours. |
| Grafana panels show "No data" | Wait a minute. Check Prometheus **Status > Targets**. |
| QueueBacklog panels never show data | See 4.10: confirm the metric name with the `curl ... grep queue_messages` command. |
| WorkerDown fires after scaling down | Expected. It clears within 10 minutes. |
| Ingestor does not run on schedule | `docker compose logs ingestor`. Run once by hand: `docker compose exec ingestor python /app/ingest.py all`. |
| Windows: "invalid mount path" or inbox is empty | Run the command from inside the project folder, and make sure Docker Desktop has file sharing enabled for that drive. |
| Out of disk space | `docker system prune` removes unused images (it asks first). |
| Start again from nothing | `docker compose down -v` then `docker compose up --build`. |

---

## 7. What each file does

| File | Purpose |
| --- | --- |
| `docker-compose.yml` | defines the 11 containers, ports, volumes, health checks, startup order |
| `.env` | passwords and settings read by Compose |
| `ingestor/Dockerfile` | Python image with cron |
| `ingestor/entrypoint.sh` | writes the cron schedule, runs once, starts cron |
| `ingestor/ingest.py` | fetches APIs, reads the inbox, saves raw files, queues batches |
| `ingestor/requirements.txt` | Python libraries for the ingestor |
| `worker/Dockerfile` | image for the workers |
| `worker/worker.py` | queue consumer, database writes, retries, dead-lettering, Redis events |
| `worker/transform.py` | validation, cleaning, unit conversion, derived fields |
| `worker/metrics.py` | the five Prometheus metrics, served on `/metrics` |
| `worker/tests/test_transform.py` | unit tests using the proposal's sample data |
| `worker/requirements.txt` | Python libraries for the worker |
| `db/init.sql` | creates `batches`, `quakes`, `alerts` |
| `api/main.py` | REST endpoints, WebSocket, drill button endpoint |
| `api/Dockerfile`, `api/requirements.txt` | image for the API |
| `ui/index.html` | the live page (HTML, CSS and JavaScript in one file) |
| `ui/nginx.conf` | serves the page and forwards `/api` and `/ws` |
| `rabbitmq/rabbitmq.conf`, `rabbitmq/enabled_plugins` | broker settings and plugins |
| `prometheus/prometheus.yml` | what Prometheus scrapes |
| `grafana/provisioning/...` | datasource, dashboard loader, alert rules |
| `grafana/dashboards/pipeline-health.json` | the pipeline health dashboard |
| `inbox/sample_field_reports.csv` | the three sample field reports from the proposal |

---

## 8. Notes on the design

Small decisions that go beyond the proposal text, so you can explain them:

- **Inbox checked every minute.** The proposal says CSV files are refreshed "on arrival" but the ingestor
  runs every 5 minutes. A second cron line checks only the inbox every minute. Set `INBOX_CHECK_MINUTES=5` to remove it.
- **The staging area** is a Docker volume. The `staging` container exists to own it and clean old files.
- **Retries** use a RabbitMQ retry queue with a 5 second delay, and the number of failures is read from the
  `x-death` header. The `attempts` column in `batches` counts how many times a worker started the batch (a crash
  also counts there, but not towards the 3 failures).
- **Unchanged rows are not rewritten.** The upsert only updates a row when something really changed. That keeps
  the live page quiet (the USGS "past hour" feed repeats the same events every 5 minutes) and makes `rows_written_total` meaningful.
- **Alerts have a unique key** `(source, event_id, level)` so reprocessing never creates the same alert twice.
  A revised event that reaches a higher level creates a new alert.
- **Metrics.** Workers are scraped through Docker DNS; the ingestor pushes to the Pushgateway because it exits quickly.
- **Not covered:** the dashboard does not show an email/Slack notification for alerts, and there is no login on
  the live page or API. It is a local demo project.
