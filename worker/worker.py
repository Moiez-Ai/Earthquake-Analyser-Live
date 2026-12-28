"""
The worker. Takes one batch at a time from RabbitMQ, cleans it with
transform.py and writes it to PostgreSQL.

The important rule: the message is acknowledged only AFTER the database write
worked. If the worker dies before that, RabbitMQ gives the batch to another
worker. Because of the (source, event_id) upsert, doing a batch twice does no harm.
"""
import json
import logging
import os
import signal
import time
from datetime import datetime, timezone

import pika
import psycopg2
import redis
from psycopg2.extras import execute_values

import metrics
from transform import PARSERS, dedupe_rows

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s worker: %(message)s")
log = logging.getLogger("worker")

STAGING_DIR = os.getenv("STAGING_DIR", "/staging")
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))
DEMO_DELAY = float(os.getenv("DEMO_DELAY_SECONDS", "0"))
EVENT_CHANNEL = "quake.events"  # the API listens on this Redis channel

# ---- queue layout (same as ingestor/ingest.py, keep them equal) ----------
QUEUE = "quake.batches"
RETRY_EXCHANGE = "quake.retry"
RETRY_QUEUE = "quake.batches.retry"
DEAD_EXCHANGE = "quake.dlx"
DEAD_QUEUE = "quake.batches.dead"
RETRY_DELAY_MS = 5000


def declare_queues(channel):
    channel.exchange_declare(DEAD_EXCHANGE, exchange_type="direct", durable=True)
    channel.queue_declare(DEAD_QUEUE, durable=True)
    channel.queue_bind(DEAD_QUEUE, DEAD_EXCHANGE, routing_key=QUEUE)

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

    channel.queue_declare(
        QUEUE,
        durable=True,
        arguments={
            "x-dead-letter-exchange": RETRY_EXCHANGE,
            "x-dead-letter-routing-key": QUEUE,
        },
    )


# ---- SQL -----------------------------------------------------------------
# The WHERE at the end means "only touch the row if something really changed".
# So processing the same batch again changes nothing and returns no rows.
UPSERT_SQL = """
INSERT INTO quakes (source, event_id, event_time, magnitude, depth_km, depth_class,
                    place, lat, lon, severity, near_pakistan, batch_id, updated_at)
VALUES %s
ON CONFLICT (source, event_id) DO UPDATE SET
    event_time    = EXCLUDED.event_time,
    magnitude     = EXCLUDED.magnitude,
    depth_km      = EXCLUDED.depth_km,
    depth_class   = EXCLUDED.depth_class,
    place         = EXCLUDED.place,
    lat           = EXCLUDED.lat,
    lon           = EXCLUDED.lon,
    severity      = EXCLUDED.severity,
    near_pakistan = EXCLUDED.near_pakistan,
    batch_id      = EXCLUDED.batch_id,
    updated_at    = now()
WHERE (quakes.event_time, quakes.magnitude, quakes.depth_km, quakes.place, quakes.lat, quakes.lon)
      IS DISTINCT FROM
      (EXCLUDED.event_time, EXCLUDED.magnitude, EXCLUDED.depth_km, EXCLUDED.place, EXCLUDED.lat, EXCLUDED.lon)
RETURNING source, event_id, (xmax = 0) AS inserted
"""
UPSERT_TEMPLATE = "(" + ", ".join(["%s"] * 12) + ", now())"

ALERT_SQL = """
INSERT INTO alerts (source, event_id, level, message)
VALUES %s
ON CONFLICT (source, event_id, level) DO NOTHING
RETURNING id, source, event_id, level, message, created_at
"""


def db_connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        dbname=os.getenv("POSTGRES_DB", "quakes"),
        user=os.getenv("POSTGRES_USER", "quake"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
        connect_timeout=5,
    )


def database_is_up():
    try:
        db_connect().close()
        return True
    except psycopg2.OperationalError:
        return False


def set_batch_status(batch_id, status):
    """Best effort. Used on the failure path, where the database may be the thing that is broken."""
    if not batch_id:
        return
    try:
        conn = db_connect()
        try:
            with conn, conn.cursor() as cur:
                cur.execute("UPDATE batches SET status = %s WHERE batch_id = %s", (status, batch_id))
        finally:
            conn.close()
    except Exception as err:
        log.warning("could not set batch %s to %s: %s", batch_id, status, err)


# ---- the actual work ------------------------------------------------------
def claim_batch(msg):
    """
    Make sure the batch row exists and mark it 'processing' (counting the attempt).
    Returns True if the batch was already finished earlier. That can happen when a
    worker wrote the data but died before it could acknowledge the message.
    """
    conn = db_connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO batches (batch_id, source, raw_path, status) "
                "VALUES (%s, %s, %s, 'pending') ON CONFLICT (batch_id) DO NOTHING",
                (msg["batch_id"], msg["source"], msg["raw_path"]),
            )
            cur.execute("SELECT status FROM batches WHERE batch_id = %s FOR UPDATE", (msg["batch_id"],))
            if cur.fetchone()[0] == "done":
                return True
            cur.execute(
                "UPDATE batches SET status = 'processing', attempts = attempts + 1 WHERE batch_id = %s",
                (msg["batch_id"],),
            )
        return False
    finally:
        conn.close()


def upsert_quakes(cur, rows, batch_id):
    """Write the rows. Returns only the ones that were new or really changed."""
    if not rows:
        return []

    values = [
        (r["source"], r["event_id"], r["event_time"], r["magnitude"], r["depth_km"],
         r["depth_class"], r["place"], r["lat"], r["lon"], r["severity"],
         r["near_pakistan"], batch_id)
        for r in rows
    ]
    result = execute_values(cur, UPSERT_SQL, values, template=UPSERT_TEMPLATE, fetch=True)

    by_key = {(r["source"], r["event_id"]): r for r in rows}
    changed = []
    for source, event_id, inserted in result:
        row = dict(by_key[(source, event_id)])
        row["is_new"] = inserted
        changed.append(row)
    return changed


def insert_alerts(cur, changed_rows):
    values = [
        (r["source"], r["event_id"], r["alert"]["level"], r["alert"]["message"])
        for r in changed_rows
        if r["alert"]
    ]
    if not values:
        return []
    result = execute_values(cur, ALERT_SQL, values, fetch=True)
    return [
        {"id": a[0], "source": a[1], "event_id": a[2], "level": a[3],
         "message": a[4], "created_at": a[5].isoformat()}
        for a in result
    ]


def process_batch(msg):
    """Read the raw file, clean it, write it. Returns (rows_written, event for the dashboard)."""
    with open(os.path.join(STAGING_DIR, msg["raw_path"]), "rb") as f:
        raw = f.read()

    rows, rejected = PARSERS[msg["source"]](raw)
    rows = dedupe_rows(rows)

    if DEMO_DELAY:
        time.sleep(DEMO_DELAY)  # only for demos, lets you kill a worker mid-batch

    conn = db_connect()
    try:
        with conn, conn.cursor() as cur:  # one transaction: all or nothing
            changed = upsert_quakes(cur, rows, msg["batch_id"])
            new_alerts = insert_alerts(cur, changed)
            cur.execute(
                "UPDATE batches SET status = 'done', rows_rejected = %s WHERE batch_id = %s",
                (rejected, msg["batch_id"]),
            )
    finally:
        conn.close()

    quake_keys = ("source", "event_id", "magnitude", "depth_km", "depth_class", "place",
                  "lat", "lon", "severity", "near_pakistan", "is_new")
    event = {
        "type": "batch",
        "batch_id": msg["batch_id"],
        "source": msg["source"],
        "rows_written": len(changed),
        "rows_rejected": rejected,
        "quakes": [
            dict({k: r[k] for k in quake_keys}, event_time=r["event_time"].isoformat())
            for r in changed[:200]
        ],
        "alerts": new_alerts,
        "at": datetime.now(timezone.utc).isoformat(),
    }
    return len(changed), event


# ---- failure handling -------------------------------------------------------
def failed_attempts(properties):
    """
    How often this batch was already rejected. RabbitMQ keeps that count for us
    in the x-death header every time a message is dead-lettered.
    """
    deaths = (properties.headers or {}).get("x-death") or []
    return sum(
        int(d.get("count", 0))
        for d in deaths
        if d.get("queue") == QUEUE and d.get("reason") == "rejected"
    )


def retry_or_give_up(channel, method, properties, body, batch_id, error):
    failures = failed_attempts(properties) + 1

    if failures < MAX_ATTEMPTS:
        log.warning("attempt %d of %d failed, retrying in %d s", failures, MAX_ATTEMPTS, RETRY_DELAY_MS // 1000)
        set_batch_status(batch_id, "pending")
        # requeue=False sends it to the retry queue, it comes back after the delay
        channel.basic_nack(method.delivery_tag, requeue=False)
        return

    log.error("batch %s failed %d times, moving it to the dead-letter queue", batch_id, failures)
    channel.basic_publish(
        exchange=DEAD_EXCHANGE,
        routing_key=QUEUE,
        body=body,
        properties=pika.BasicProperties(
            delivery_mode=2,
            headers={"x-failure-reason": str(error)[:500], "x-attempts": failures},
        ),
        mandatory=True,
    )
    channel.basic_ack(method.delivery_tag)  # the dead-letter copy is safe, so the original can go
    set_batch_status(batch_id, "failed")


def handle(channel, method, properties, body, redis_client):
    msg, source = None, "unknown"
    started = time.monotonic()
    metrics.BUSY.set(1)

    try:
        msg = json.loads(body)
        source = msg.get("source", "unknown")
        if source not in metrics.SOURCES:
            source = "unknown"

        if claim_batch(msg):
            log.info("batch %s was already done, just acknowledging", msg["batch_id"][:8])
            written, event = 0, None
        else:
            written, event = process_batch(msg)

    except (psycopg2.OperationalError, psycopg2.InterfaceError) as err:
        if database_is_up():
            metrics.FAILED.labels(source).inc()
            log.exception("processing failed")
            retry_or_give_up(channel, method, properties, body, (msg or {}).get("batch_id"), err)
        else:
            # not the batch's fault: put it back without using up one of its attempts
            log.warning("database is unreachable, batch goes back to the queue: %s", err)
            channel.connection.sleep(RETRY_DELAY_MS / 1000)  # keeps the RabbitMQ heartbeat going
            channel.basic_nack(method.delivery_tag, requeue=True)

    except Exception as err:
        metrics.FAILED.labels(source).inc()
        log.exception("processing failed")
        retry_or_give_up(channel, method, properties, body, (msg or {}).get("batch_id"), err)

    else:
        # the database write worked, now it is safe to acknowledge
        channel.basic_ack(method.delivery_tag)
        metrics.PROCESSED.labels(source).inc()
        metrics.ROWS_WRITTEN.labels(source).inc(written)
        log.info("batch %s (%s) done: %d rows written", msg["batch_id"][:8], source, written)

        if event:
            try:
                redis_client.publish(EVENT_CHANNEL, json.dumps(event))
            except Exception as err:
                # the dashboard can catch up through the API, so this is not a failure
                log.warning("could not publish to redis: %s", err)

    finally:
        metrics.DURATION.observe(time.monotonic() - started)
        metrics.BUSY.set(0)


# ---- main loop ----------------------------------------------------------------
stopping = False


def on_stop_signal(signum, frame):
    global stopping
    stopping = True
    log.info("stop signal received, finishing the current batch first")


def on_crash_signal(signum, frame):
    """For the demo: die at once, with no clean-up and no ack, like a real crash."""
    log.error("simulated crash")
    os._exit(1)


def rabbit_params():
    credentials = pika.PlainCredentials(
        os.getenv("RABBITMQ_USER", "guest"), os.getenv("RABBITMQ_PASS", "guest")
    )
    return pika.ConnectionParameters(
        host=os.getenv("RABBITMQ_HOST", "rabbitmq"),
        credentials=credentials,
        heartbeat=60,
    )


def consume_forever(redis_client):
    while not stopping:
        try:
            connection = pika.BlockingConnection(rabbit_params())
            channel = connection.channel()
            channel.confirm_delivery()
            declare_queues(channel)
            channel.basic_qos(prefetch_count=1)  # one batch at a time per worker
            log.info("worker %s is waiting for batches", metrics.WORKER_ID)

            # inactivity_timeout makes the loop wake up every 2 s even when the queue is empty
            for method, properties, body in channel.consume(QUEUE, inactivity_timeout=2):
                if method is None:
                    if stopping:
                        break
                    continue
                handle(channel, method, properties, body, redis_client)
                if stopping:
                    break

            channel.cancel()
            connection.close()

        except (pika.exceptions.AMQPError, OSError) as err:
            log.warning("lost the connection to RabbitMQ (%s), trying again in 5 s", err)
            time.sleep(5)


def main():
    signal.signal(signal.SIGTERM, on_stop_signal)
    signal.signal(signal.SIGINT, on_stop_signal)

    redis_client = redis.Redis.from_url(
        os.getenv("REDIS_URL", "redis://redis:6379/0"), socket_timeout=3
    )
    signal.signal(signal.SIGUSR1, on_crash_signal)
    metrics.serve()
    consume_forever(redis_client)
    log.info("worker stopped")


if __name__ == "__main__":
    main()
