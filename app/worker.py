"""Transformation worker. Docker Compose runs 4 identical copies.

For each queue message (one batch):
  read the raw file from staging -> validate, clean, convert, dedupe, derive
  -> upsert into PostgreSQL and mark the batch done (one transaction)
  -> acknowledge the message -> publish a small event to Redis.

If anything fails the message goes back to the queue; after 3 failed
attempts RabbitMQ moves it to the dead-letter queue (batches.dead).
"""
import json
import logging
import socket
import time
from datetime import datetime, timezone
from pathlib import Path

import redis
from prometheus_client import Counter, Gauge, Histogram, start_http_server

import database
import rabbit
import transform
from settings import settings

log = logging.getLogger("worker")
WORKER = socket.gethostname()
MAX_ATTEMPTS = 3
EVENTS_CHANNEL = "price-updates"

# Metrics served on http://<worker>:8000/metrics and scraped by Prometheus
BATCHES_PROCESSED = Counter("batches_processed_total", "Batches finished", ["source"])
BATCHES_FAILED = Counter("batches_failed_total", "Batch attempts that failed", ["source"])
PROCESSING_SECONDS = Histogram("batch_processing_seconds", "Seconds to process one batch",
                               buckets=(0.5, 1, 2, 3, 4, 5, 7.5, 10, 20, 30))
ROWS_WRITTEN = Counter("rows_written_total", "Rows written to PostgreSQL", ["source"])
WORKER_BUSY = Gauge("worker_busy", "1 while this worker is processing a batch")

events = redis.Redis(host=settings.redis_host)


# ---------------------------------------------------------------- database steps

def start_attempt(batch_id: str) -> int:
    """Mark the batch 'processing' and count this attempt (saved immediately)."""
    with database.connect() as conn:
        row = conn.execute("UPDATE batches SET status = 'processing', attempts = attempts + 1 "
                           "WHERE batch_id = %s RETURNING attempts", (batch_id,)).fetchone()
    if row is None:
        raise ValueError(f"batch {batch_id} is not in the batches table")
    return row["attempts"]


def record_failure(batch_id: str, error: Exception, give_up: bool) -> None:
    try:
        with database.connect() as conn:
            conn.execute("UPDATE batches SET status = %s, error = %s WHERE batch_id = %s",
                         ("failed" if give_up else "pending", str(error)[:500], batch_id))
    except Exception:
        log.exception("Could not save the failure of %s", batch_id)


def latest_usdt_rate(conn) -> float:
    """USDT -> PKR rate = the newest CoinGecko price of USDT.

    On the very first run the CoinGecko batch may still be processing, so wait up to 30 s.
    """
    for _ in range(15):
        row = conn.execute("SELECT price_pkr FROM prices WHERE coin = 'USDT' AND source = 'coingecko' "
                           "ORDER BY observed_at DESC LIMIT 1").fetchone()
        if row:
            return row["price_pkr"]
        time.sleep(2)
    raise RuntimeError("no USDT -> PKR rate yet: no CoinGecko batch has been processed")


def previous_readings(conn, records: list) -> dict:
    """For each coin in the batch, its newest stored reading from before this one."""
    if not records:
        return {}
    rows = conn.execute("""
        SELECT batch.coin, prev.observed_at, prev.price_pkr, prev.change_24h_pct, prev.gap_pct
        FROM unnest(%s::text[], %s::timestamptz[]) AS batch (coin, observed_at)
        CROSS JOIN LATERAL (
            SELECT observed_at, price_pkr, change_24h_pct, gap_pct
            FROM prices
            WHERE prices.coin = batch.coin AND prices.source = %s
              AND prices.observed_at < batch.observed_at
            ORDER BY prices.observed_at DESC
            LIMIT 1
        ) AS prev
    """, ([r.coin for r in records], [r.observed_at for r in records], records[0].source)).fetchall()
    return {row["coin"]: row for row in rows}


def latest_coingecko_prices(conn) -> dict:
    rows = conn.execute("SELECT DISTINCT ON (coin) coin, price_pkr FROM prices "
                        "WHERE source = 'coingecko' ORDER BY coin, observed_at DESC").fetchall()
    return {row["coin"]: row["price_pkr"] for row in rows}


def save_prices(conn, records: list, batch_id: str) -> None:
    """Upsert: a reading that is already stored is updated, never duplicated."""
    rows = [record.model_dump() | {"batch_id": batch_id} for record in records]
    with conn.cursor() as cursor:
        cursor.executemany("""
            INSERT INTO prices (coin, source, observed_at, price_usdt, price_pkr, change_24h_pct,
                                volume_24h, market_cap_pkr, change_pct, gap_pct, batch_id)
            VALUES (%(coin)s, %(source)s, %(observed_at)s, %(price_usdt)s, %(price_pkr)s,
                    %(change_24h_pct)s, %(volume_24h)s, %(market_cap_pkr)s, %(change_pct)s,
                    %(gap_pct)s, %(batch_id)s)
            ON CONFLICT (coin, source, observed_at) DO UPDATE SET
                price_usdt = EXCLUDED.price_usdt, price_pkr = EXCLUDED.price_pkr,
                change_24h_pct = EXCLUDED.change_24h_pct, volume_24h = EXCLUDED.volume_24h,
                market_cap_pkr = EXCLUDED.market_cap_pkr, change_pct = EXCLUDED.change_pct,
                gap_pct = EXCLUDED.gap_pct, batch_id = EXCLUDED.batch_id
        """, rows)


def save_alerts(conn, records: list, previous: dict) -> int:
    """Check the alert rules on Binance readings of coins listed on both sources.

    Returns how many new alerts were stored.
    """
    new_alerts = 0
    for record in records:
        if record.source != "binance" or record.gap_pct is None:
            continue                                     # only coins we can compare on both sources
        for rule, message in transform.find_alerts(record, previous.get(record.coin)):
            cursor = conn.execute("INSERT INTO alerts (coin, rule, message, created_at) "
                                  "VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING",
                                  (record.coin, rule, message, record.observed_at))
            new_alerts += cursor.rowcount
    return new_alerts


def save_trades(conn, trades: list, batch_id: str) -> None:
    with conn.cursor() as cursor:
        cursor.executemany("INSERT INTO portfolio (coin, amount, buy_price_pkr, bought_on, batch_id) "
                           "VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                           [(t.coin, t.amount, t.buy_price_pkr, t.bought_on, batch_id) for t in trades])


# ---------------------------------------------------------------- one batch

def process_batch(batch_id: str, source: str, file_path: str) -> tuple[int, int]:
    """Transform one staged file and store it. Returns (rows written, new alerts)."""
    raw = Path(file_path).read_bytes()                   # the untouched file from staging
    new_alerts = 0
    with database.connect() as conn:                     # everything below is one transaction
        if source == "csv":
            records = transform.clean_portfolio_csv(raw.decode("utf-8-sig"))
            time.sleep(settings.demo_delay_seconds)
            save_trades(conn, records, batch_id)
        else:
            if source == "binance":
                records = transform.clean_binance(json.loads(raw), latest_usdt_rate(conn))
            elif source == "coingecko":
                records = transform.clean_coingecko(json.loads(raw))
            else:
                raise ValueError(f"unknown source {source}")
            records.sort(key=lambda r: r.coin)           # same row order in every worker: no deadlocks
            previous = previous_readings(conn, records)
            transform.add_derived_fields(records, previous, latest_coingecko_prices(conn))
            time.sleep(settings.demo_delay_seconds)
            save_prices(conn, records, batch_id)
            new_alerts = save_alerts(conn, records, previous)

        conn.execute("UPDATE batches SET status = 'done', rows_written = %s, finished_at = now(), "
                     "error = NULL WHERE batch_id = %s", (len(records), batch_id))
    return len(records), new_alerts                      # leaving the 'with' block committed it all


def publish_event(batch_id: str, source: str, rows: int, new_alerts: int) -> None:
    """Tell the API something changed. It pushes the update to every open dashboard."""
    event = {"batch_id": batch_id, "source": source, "rows": rows, "alerts": new_alerts,
             "worker": WORKER, "finished_at": datetime.now(timezone.utc).isoformat()}
    try:
        events.publish(EVENTS_CHANNEL, json.dumps(event))
    except redis.RedisError as error:
        log.warning("Could not publish the event: %s", error)


def handle_message(channel, method, properties, body) -> None:
    try:
        message = json.loads(body)
        batch_id, source, file_path = message["batch_id"], message["source"], message["file_path"]
    except (ValueError, KeyError):
        log.error("Unreadable message, moved to the dead-letter queue: %r", body[:200])
        channel.basic_nack(method.delivery_tag, requeue=False)
        return

    log.info("Picked %s", batch_id)
    WORKER_BUSY.set(1)
    started = time.time()
    attempts = 0
    try:
        attempts = start_attempt(batch_id)
        rows, new_alerts = process_batch(batch_id, source, file_path)
    except Exception as error:
        BATCHES_FAILED.labels(source).inc()
        give_up = attempts >= MAX_ATTEMPTS
        log.error("%s failed (attempt %d of %d): %s", batch_id, attempts, MAX_ATTEMPTS, error)
        record_failure(batch_id, error, give_up)
        if give_up:
            channel.basic_nack(method.delivery_tag, requeue=False)   # RabbitMQ moves it to batches.dead
        else:
            time.sleep(5)                                            # short pause, then back to the queue
            channel.basic_nack(method.delivery_tag, requeue=True)
        return
    finally:
        WORKER_BUSY.set(0)

    channel.basic_ack(method.delivery_tag)               # only after the database write succeeded
    seconds = time.time() - started
    PROCESSING_SECONDS.observe(seconds)
    BATCHES_PROCESSED.labels(source).inc()
    ROWS_WRITTEN.labels(source).inc(rows)
    log.info("Done %s: %d rows, %d new alerts, %.1f s", batch_id, rows, new_alerts, seconds)
    publish_event(batch_id, source, rows, new_alerts)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    start_http_server(8000)                              # /metrics for Prometheus
    connection = rabbit.connect()
    channel = connection.channel()
    rabbit.declare_queues(channel)
    channel.basic_qos(prefetch_count=1)                  # one batch at a time per worker
    channel.basic_consume(queue=rabbit.QUEUE, on_message_callback=handle_message)   # manual acks
    log.info("Worker %s waiting for batches", WORKER)
    channel.start_consuming()


if __name__ == "__main__":
    main()
