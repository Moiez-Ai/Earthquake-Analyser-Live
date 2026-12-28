"""
The ingestor. Cron starts it, it does its job and it exits.

    python ingest.py all     USGS + EMSC + the CSV inbox
    python ingest.py inbox   only the CSV inbox

What it does for every source:
  1. get the data
  2. save it in the staging folder exactly as it arrived
  3. write a "pending" row in the batches table
  4. put one message about it on the RabbitMQ queue

It does not clean or change the data. That is the workers' job.
"""
import fcntl
import glob
import json
import logging
import os
import shutil
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

import pika
import psycopg2
import requests
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s ingestor: %(message)s")
log = logging.getLogger("ingestor")

STAGING_DIR = os.getenv("STAGING_DIR", "/staging")
INBOX_DIR = os.getenv("INBOX_DIR", "/inbox")

USGS_URL = os.getenv(
    "USGS_URL",
    "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/2.5_hour.geojson",
)
EMSC_URL = os.getenv("EMSC_URL", "https://www.seismicportal.eu/fdsnws/event/1/query")
EMSC_WINDOW_MINUTES = int(os.getenv("EMSC_WINDOW_MINUTES", "180"))

HEADERS = {"User-Agent": "earthquake-analyser-live/1.0 (student project)"}

# ---- queue layout -------------------------------------------------------
# Keep this block the same as in worker/worker.py. If the two files declare a
# queue differently RabbitMQ refuses the second one.
QUEUE = "quake.batches"
RETRY_EXCHANGE = "quake.retry"
RETRY_QUEUE = "quake.batches.retry"
DEAD_EXCHANGE = "quake.dlx"
DEAD_QUEUE = "quake.batches.dead"
RETRY_DELAY_MS = 5000


def declare_queues(channel):
    # last stop for batches that failed too many times
    channel.exchange_declare(DEAD_EXCHANGE, exchange_type="direct", durable=True)
    channel.queue_declare(DEAD_QUEUE, durable=True)
    channel.queue_bind(DEAD_QUEUE, DEAD_EXCHANGE, routing_key=QUEUE)

    # a rejected batch waits here for a few seconds, then goes back to the main queue
    channel.exchange_declare(RETRY_EXCHANGE, exchange_type="direct", durable=True)
    channel.queue_declare(
        RETRY_QUEUE,
        durable=True,
        arguments={
            "x-message-ttl": RETRY_DELAY_MS,
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": QUEUE,
        },
    )
    channel.queue_bind(RETRY_QUEUE, RETRY_EXCHANGE, routing_key=QUEUE)

    # the main queue: a rejected message is sent to the retry exchange
    channel.queue_declare(
        QUEUE,
        durable=True,
        arguments={
            "x-dead-letter-exchange": RETRY_EXCHANGE,
            "x-dead-letter-routing-key": QUEUE,
        },
    )


# ---- helpers ------------------------------------------------------------
def take_lock(wait):
    """
    Only one ingest run at a time. Both cron jobs start in the same minute every
    5 minutes, so the full run waits its turn and the inbox-only run just skips.
    """
    lock_file = open("/tmp/ingest.lock", "w")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | (0 if wait else fcntl.LOCK_NB))
    except BlockingIOError:
        return None
    return lock_file


def push_metrics(mode, batches, errors):
    """The ingestor exits too fast to be scraped, so it pushes to the Pushgateway."""
    registry = CollectorRegistry()
    Gauge("ingestor_last_run_timestamp_seconds", "When the last run finished",
          registry=registry).set_to_current_time()
    queued = Gauge("ingestor_last_run_batches", "Batches queued by the last run",
                   ["source"], registry=registry)
    failed = Gauge("ingestor_last_run_errors", "Failures in the last run",
                   ["source"], registry=registry)
    for source in ("usgs", "emsc", "manual"):
        queued.labels(source).set(batches.get(source, 0))
        failed.labels(source).set(errors.get(source, 0))
    try:
        push_to_gateway(os.getenv("PUSHGATEWAY_URL", "pushgateway:9091"), job="quake_ingestor",
                        grouping_key={"mode": mode}, registry=registry, timeout=3)
    except Exception as err:
        log.warning("could not push metrics: %s", err)


def connect_rabbit():
    credentials = pika.PlainCredentials(
        os.getenv("RABBITMQ_USER", "guest"), os.getenv("RABBITMQ_PASS", "guest")
    )
    params = pika.ConnectionParameters(
        host=os.getenv("RABBITMQ_HOST", "rabbitmq"),
        credentials=credentials,
        heartbeat=60,
        connection_attempts=5,
        retry_delay=3,
    )
    return pika.BlockingConnection(params)


def save_raw(source, ext, content):
    """Write the bytes we received into staging. Returns (batch_id, relative path)."""
    batch_id = uuid.uuid4().hex
    now = datetime.now(timezone.utc)
    folder = os.path.join("raw", source, now.strftime("%Y-%m-%d"))
    name = f"{now.strftime('%Y%m%dT%H%M%SZ')}_{batch_id}.{ext}"

    os.makedirs(os.path.join(STAGING_DIR, folder), exist_ok=True)
    final_path = os.path.join(STAGING_DIR, folder, name)
    tmp_path = final_path + ".part"
    with open(tmp_path, "wb") as f:
        f.write(content)
    os.replace(tmp_path, final_path)  # so nobody ever sees a half written file

    return batch_id, f"{folder}/{name}"


def register_batch(batch_id, source, raw_path):
    """Add the 'pending' row. If the database is down we only warn: the worker adds the row itself."""
    conn = None
    try:
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            dbname=os.getenv("POSTGRES_DB", "quakes"),
            user=os.getenv("POSTGRES_USER", "quake"),
            password=os.getenv("POSTGRES_PASSWORD", ""),
            connect_timeout=5,
        )
        with conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO batches (batch_id, source, raw_path, status) "
                "VALUES (%s, %s, %s, 'pending') ON CONFLICT (batch_id) DO NOTHING",
                (batch_id, source, raw_path),
            )
    except Exception as err:
        log.warning("could not write batch row for %s (%s), the worker will do it", batch_id, err)
    finally:
        if conn is not None:
            conn.close()


def send_batch(channel, source, ext, content):
    batch_id, raw_path = save_raw(source, ext, content)
    register_batch(batch_id, source, raw_path)

    message = {
        "batch_id": batch_id,
        "source": source,
        "raw_path": raw_path,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    channel.basic_publish(
        exchange="",
        routing_key=QUEUE,
        body=json.dumps(message).encode(),
        properties=pika.BasicProperties(
            delivery_mode=2,  # survive a broker restart
            content_type="application/json",
            message_id=batch_id,
        ),
        mandatory=True,
    )
    log.info("queued batch %s (%s, %d bytes) -> %s", batch_id[:8], source, len(content), raw_path)
    return batch_id


# ---- the three sources --------------------------------------------------
def fetch_usgs():
    response = requests.get(USGS_URL, headers=HEADERS, timeout=30)
    response.raise_for_status()
    return response.content


def fetch_emsc():
    start = datetime.now(timezone.utc) - timedelta(minutes=EMSC_WINDOW_MINUTES)
    params = {
        "format": "json",
        "orderby": "time",
        "limit": 500,
        "starttime": start.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    response = requests.get(EMSC_URL, params=params, headers=HEADERS, timeout=30)
    response.raise_for_status()
    return response.content


def handle_inbox(channel, batches, errors):
    files = sorted(glob.glob(os.path.join(INBOX_DIR, "*.csv")))
    if not files:
        log.info("inbox is empty")
        return

    done_dir = os.path.join(INBOX_DIR, "processed")
    os.makedirs(done_dir, exist_ok=True)

    for path in files:
        # skip files that are still being copied into the folder
        if time.time() - os.path.getmtime(path) < 2:
            log.info("%s is very new, leaving it for the next run", os.path.basename(path))
            continue
        try:
            with open(path, "rb") as f:
                content = f.read()
            send_batch(channel, "manual", "csv", content)
            batches["manual"] = batches.get("manual", 0) + 1
            # only move the file after the message is safely on the queue
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
            shutil.move(path, os.path.join(done_dir, f"{stamp}_{os.path.basename(path)}"))
        except Exception:
            errors["manual"] = errors.get("manual", 0) + 1
            log.exception("inbox file %s failed, it stays in the inbox", path)


# ---- main ---------------------------------------------------------------
def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "all"

    lock = take_lock(wait=(mode == "all"))
    if lock is None:
        log.info("another ingest run is still going, skipping this one")
        return 0

    log.info("run started (mode=%s)", mode)
    connection = connect_rabbit()
    channel = connection.channel()
    channel.confirm_delivery()  # publish raises an error if the broker does not accept the message
    declare_queues(channel)

    batches, errors = {}, {}
    if mode == "all":
        for name, fetch in (("usgs", fetch_usgs), ("emsc", fetch_emsc)):
            try:
                send_batch(channel, name, "json", fetch())
                batches[name] = 1
            except Exception:
                errors[name] = 1
                # one agency being down should not stop the other one
                log.exception("%s failed", name)

    handle_inbox(channel, batches, errors)

    connection.close()
    push_metrics(mode, batches, errors)
    log.info("run finished")
    return 0


if __name__ == "__main__":
    sys.exit(main())
