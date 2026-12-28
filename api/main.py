"""
REST + WebSocket service.

  GET  /api/quakes   recent earthquakes
  GET  /api/alerts   recent alerts
  GET  /api/batches  recent batches (status, attempts, rejected rows)
  GET  /api/stats    numbers for the tiles on the dashboard
  GET  /api/health   is the database and redis reachable
  POST /api/demo/drill   drops a CSV drill file into the inbox folder
  WS   /ws           live events, forwarded from the Redis channel the workers publish to
"""
import asyncio
import logging
import os
import random
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import asyncpg
import redis.asyncio as aioredis
from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s api: %(message)s")
log = logging.getLogger("api")

DB_DSN = "postgresql://{user}:{password}@{host}:{port}/{db}".format(
    user=os.getenv("POSTGRES_USER", "quake"),
    password=os.getenv("POSTGRES_PASSWORD", ""),
    host=os.getenv("POSTGRES_HOST", "postgres"),
    port=os.getenv("POSTGRES_PORT", "5432"),
    db=os.getenv("POSTGRES_DB", "quakes"),
)
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
INBOX_DIR = os.getenv("INBOX_DIR", "/inbox")
EVENT_CHANNEL = "quake.events"

QUAKE_COLUMNS = (
    "source, event_id, event_time, magnitude, depth_km, depth_class, place, "
    "lat, lon, severity, near_pakistan, batch_id, updated_at"
)


class Browsers:
    """Keeps the list of open WebSockets and sends a message to all of them."""

    def __init__(self):
        self.sockets = set()

    async def add(self, websocket):
        await websocket.accept()
        self.sockets.add(websocket)

    def remove(self, websocket):
        self.sockets.discard(websocket)

    async def send_to_all(self, text):
        for websocket in list(self.sockets):
            try:
                await websocket.send_text(text)
            except Exception:
                self.sockets.discard(websocket)  # that browser is gone


browsers = Browsers()


async def listen_to_redis():
    """One subscription for the whole API, no matter how many browsers are connected."""
    while True:
        try:
            client = aioredis.from_url(REDIS_URL, decode_responses=True)
            pubsub = client.pubsub()
            await pubsub.subscribe(EVENT_CHANNEL)
            log.info("subscribed to redis channel %s", EVENT_CHANNEL)
            async for message in pubsub.listen():
                if message["type"] == "message":
                    await browsers.send_to_all(message["data"])
        except asyncio.CancelledError:
            raise
        except Exception as err:
            log.warning("redis listener lost its connection (%s), retrying", err)
            await asyncio.sleep(3)


@asynccontextmanager
async def lifespan(app):
    app.state.pool = await asyncpg.create_pool(DB_DSN, min_size=1, max_size=5)
    listener = asyncio.create_task(listen_to_redis())
    yield
    listener.cancel()
    await app.state.pool.close()


app = FastAPI(title="Earthquake Analyser Live", lifespan=lifespan)


# ---- REST -------------------------------------------------------------------
@app.get("/api/health")
async def health():
    async with app.state.pool.acquire() as conn:
        await conn.fetchval("SELECT 1")
    redis_client = aioredis.from_url(REDIS_URL)
    try:
        await redis_client.ping()
    finally:
        await redis_client.aclose()
    return {"status": "ok"}


@app.get("/api/quakes")
async def quakes(
    limit: int = Query(100, ge=1, le=500),
    min_magnitude: float | None = None,
    source: str | None = None,
    updated_since: datetime | None = None,
):
    where, args = [], []
    if min_magnitude is not None:
        args.append(min_magnitude)
        where.append(f"magnitude >= ${len(args)}")
    if source:
        args.append(source)
        where.append(f"source = ${len(args)}")
    if updated_since:
        args.append(updated_since)
        where.append(f"updated_at > ${len(args)}")

    sql = f"SELECT {QUAKE_COLUMNS} FROM quakes"
    if where:
        sql += " WHERE " + " AND ".join(where)
    args.append(limit)
    sql += f" ORDER BY event_time DESC LIMIT ${len(args)}"

    async with app.state.pool.acquire() as conn:
        rows = await conn.fetch(sql, *args)
    return [dict(r) for r in rows]


@app.get("/api/alerts")
async def alerts(limit: int = Query(50, ge=1, le=200)):
    async with app.state.pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, source, event_id, level, message, created_at "
            "FROM alerts ORDER BY created_at DESC, id DESC LIMIT $1",
            limit,
        )
    return [dict(r) for r in rows]


@app.get("/api/batches")
async def batches(limit: int = Query(20, ge=1, le=100)):
    async with app.state.pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT batch_id, source, raw_path, status, attempts, rows_rejected, created_at "
            "FROM batches ORDER BY created_at DESC LIMIT $1",
            limit,
        )
    return [dict(r) for r in rows]


@app.get("/api/stats")
async def stats():
    async with app.state.pool.acquire() as conn:
        totals = await conn.fetchrow(
            "SELECT count(*) AS total, "
            "count(*) FILTER (WHERE event_time > now() - interval '24 hours') AS last_24h, "
            "max(magnitude) AS biggest FROM quakes"
        )
        by_severity = await conn.fetch("SELECT severity, count(*) AS n FROM quakes GROUP BY severity")
        by_source = await conn.fetch("SELECT source, count(*) AS n FROM quakes GROUP BY source")
        by_status = await conn.fetch("SELECT status, count(*) AS n FROM batches GROUP BY status")
        alert_count = await conn.fetchval("SELECT count(*) FROM alerts")
        last_batch = await conn.fetchval("SELECT max(created_at) FROM batches")

    return {
        "total": totals["total"],
        "last_24h": totals["last_24h"],
        "biggest": totals["biggest"],
        "alerts": alert_count,
        "last_batch_at": last_batch,
        "by_severity": {r["severity"]: r["n"] for r in by_severity},
        "by_source": {r["source"]: r["n"] for r in by_source},
        "batches": {r["status"]: r["n"] for r in by_status},
    }


# ---- demo button --------------------------------------------------------------
# a few places in and around Pakistan to put the fake events at
DRILL_PLACES = [
    ("Quetta", 30.18, 66.99),
    ("Muzaffarabad", 34.37, 73.47),
    ("Gilgit", 35.92, 74.31),
    ("Peshawar", 34.01, 71.58),
    ("Hindu Kush region", 36.50, 70.80),
    ("Karachi", 24.86, 67.01),
]


@app.post("/api/demo/drill")
async def drop_drill_file(count: int = Query(1, ge=1, le=50)):
    """
    Writes `count` CSV files with a few fake events each into the inbox folder.
    The ingestor finds them on its next inbox check. The file is written under a
    temporary name and renamed at the end, so the ingestor never reads half a file.
    """
    stamp = int(datetime.now(timezone.utc).timestamp() * 1000)
    created = []

    for i in range(count):
        lines = ["event_id,event_time,magnitude,depth_km,place,lat,lon"]
        for j in range(random.randint(3, 6)):
            name, lat, lon = random.choice(DRILL_PLACES)
            lines.append(",".join([
                f"drill-{stamp}-{i}-{j}",
                datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                f"{random.uniform(3.0, 6.3):.1f}",
                str(random.choice([8, 15, 33, 60, 110, 250])),
                f"Drill event near {name}",
                f"{lat + random.uniform(-0.4, 0.4):.2f}",
                f"{lon + random.uniform(-0.4, 0.4):.2f}",
            ]))

        filename = f"drill_{stamp}_{i}.csv"
        final_path = os.path.join(INBOX_DIR, filename)
        with open(final_path + ".tmp", "w", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
        os.replace(final_path + ".tmp", final_path)
        created.append(filename)

    log.info("dropped %d drill file(s) into %s", count, INBOX_DIR)
    return {"files": created}


# ---- WebSocket ------------------------------------------------------------------
@app.websocket("/ws")
async def live(websocket: WebSocket):
    await browsers.add(websocket)
    try:
        await websocket.send_text('{"type": "hello"}')
        while True:
            text = await websocket.receive_text()
            if text == "ping":  # the page sends this now and then to keep proxies from closing the socket
                await websocket.send_text('{"type": "pong"}')
    except WebSocketDisconnect:
        pass
    finally:
        browsers.remove(websocket)
