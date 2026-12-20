"""Ingestor: cron runs this every 5 minutes, then it exits.

  1. collect  - scan the inbox folder for CSV files, call CoinGecko and Binance
  2. stage    - save every response exactly as received in the staging volume
  3. record   - add a 'pending' row to the batches table
  4. queue    - publish one RabbitMQ message per batch
  5. metrics  - push run metrics to the Pushgateway (we exit too fast to be scraped)

Rule: the ingestor never cleans data. That is the workers' job.
"""
import logging
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

import database
import rabbit
from settings import settings

log = logging.getLogger("ingestor")
SOURCES = ("csv", "coingecko", "binance")


def fetch(url: str, params: dict | None = None, headers: dict | None = None, tries: int = 3) -> bytes:
    """GET a URL. On 429 (rate limit), 5xx or a network error: wait, then retry."""
    problem = ""
    for attempt in range(1, tries + 1):
        try:
            response = requests.get(url, params=params, headers=headers, timeout=30)
        except requests.RequestException as error:
            problem = str(error)
            wait = 5 * attempt
        else:
            if response.status_code == 200:
                return response.content                 # raw bytes, untouched
            if response.status_code != 429 and response.status_code < 500:
                response.raise_for_status()             # e.g. 401 wrong key: retrying won't help
            problem = f"HTTP {response.status_code}"
            wait = int(response.headers.get("Retry-After", 5 * attempt))
        if attempt < tries:
            log.warning("%s failed (%s), retry %d/%d in %d s", url, problem, attempt, tries - 1, wait)
            time.sleep(min(wait, 60))
    raise RuntimeError(f"gave up after {tries} tries: {problem}")


def fetch_coingecko() -> bytes:
    """Top 100 coins priced in PKR. The demo key is read from .env."""
    headers = {}
    if settings.coingecko_api_key:
        headers["x-cg-demo-api-key"] = settings.coingecko_api_key
    else:
        log.warning("COINGECKO_API_KEY is empty in .env, using CoinGecko without a key")
    return fetch(f"{settings.coingecko_url}/api/v3/coins/markets",
                 params={"vs_currency": "pkr", "per_page": 100, "page": 1}, headers=headers)


def fetch_binance() -> bytes:
    """24 h statistics for every Binance trading pair (no key needed)."""
    return fetch(f"{settings.binance_url}/api/v3/ticker/24hr")


def stage(batch_id: str, data: bytes, extension: str) -> str:
    """Save raw bytes to /staging/raw/<yyyy-mm-dd>/<batch_id>.<extension>."""
    folder = Path(settings.staging_dir) / "raw" / datetime.now(timezone.utc).strftime("%Y-%m-%d")
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{batch_id}.{extension}"
    path.write_bytes(data)
    return str(path)


def register(conn, channel, batch_id: str, source: str, file_path: str) -> None:
    """Add the batch to the batches table, then send its queue message."""
    conn.execute("INSERT INTO batches (batch_id, source, file_path) VALUES (%s, %s, %s)",
                 (batch_id, source, file_path))
    conn.commit()
    rabbit.publish_batch(channel, batch_id, source, file_path)
    log.info("Queued %s (%s)", batch_id, file_path)


def collect_inbox(conn, channel, stamp: str) -> int:
    """Every CSV in the inbox becomes a batch; the file then moves to inbox/processed/."""
    inbox = Path(settings.inbox_dir)
    processed = inbox / "processed"
    processed.mkdir(parents=True, exist_ok=True)
    count = 0
    for csv_file in sorted(inbox.glob("*.csv")):
        batch_id = f"csv-{stamp}-{csv_file.stem.replace(' ', '_')}"
        file_path = stage(batch_id, csv_file.read_bytes(), "csv")
        register(conn, channel, batch_id, "csv", file_path)
        shutil.move(csv_file, processed / f"{stamp}-{csv_file.name}")
        count += 1
    return count


def push_metrics(staged: dict, failed: dict, started: float) -> None:
    """Send this run's numbers to the Pushgateway, where Prometheus collects them."""
    registry = CollectorRegistry()
    Gauge("ingestor_last_run_timestamp_seconds", "When the ingestor last finished",
          registry=registry).set_to_current_time()
    Gauge("ingestor_run_seconds", "How long the last run took", registry=registry).set(time.time() - started)
    staged_gauge = Gauge("ingestor_batches_staged", "Batches staged in the last run", ["source"], registry=registry)
    failed_gauge = Gauge("ingestor_source_failed", "1 if a source failed in the last run", ["source"], registry=registry)
    for source in SOURCES:
        staged_gauge.labels(source).set(staged[source])
        failed_gauge.labels(source).set(failed[source])
    try:
        push_to_gateway(settings.pushgateway_address, job="ingestor", registry=registry)
    except OSError as error:
        log.warning("Could not push metrics: %s", error)


def run() -> None:
    started = time.time()
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    staged = dict.fromkeys(SOURCES, 0)
    failed = dict.fromkeys(SOURCES, 0)

    connection = rabbit.connect()
    channel = connection.channel()
    rabbit.declare_queues(channel)

    with database.connect() as conn:
        # 1. CSV inbox (portfolio trades)
        staged["csv"] = collect_inbox(conn, channel, stamp)

        # 2. The two APIs. CoinGecko goes first because its USDT price is
        #    needed to convert Binance prices into rupees.
        for source, fetch_source in (("coingecko", fetch_coingecko), ("binance", fetch_binance)):
            try:
                data = fetch_source()
            except Exception as error:                  # one source failing must not stop the other
                log.error("%s failed: %s", source, error)
                failed[source] = 1
                continue
            batch_id = f"{source}-{stamp}"
            register(conn, channel, batch_id, source, stage(batch_id, data, "json"))
            staged[source] = 1

    connection.close()
    push_metrics(staged, failed, started)
    log.info("Run finished in %.1f s: %s", time.time() - started, staged)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    run()
