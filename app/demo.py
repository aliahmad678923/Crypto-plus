"""Demo commands for the viva. Run them inside the ingestor container:

  docker compose exec ingestor python demo.py burst 30     30 batches at once (scaling demo)
  docker compose exec ingestor python demo.py requeue      process the last Binance batch again (idempotency)
  docker compose exec ingestor python demo.py bad-batch    a broken file: fails 3 times -> dead-letter queue
  docker compose exec ingestor python demo.py status       batches and row counts
"""
import sys
import time
from datetime import datetime, timezone

import database
import rabbit
from ingest import fetch_binance, register, stage


def burst(count: int) -> None:
    """Fetch Binance once and queue it as `count` separate batches (about 740 prices each)."""
    data = fetch_binance()
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    connection = rabbit.connect()
    channel = connection.channel()
    rabbit.declare_queues(channel)
    with database.connect() as conn:
        for number in range(1, count + 1):
            batch_id = f"binance-{stamp}-burst{number:02d}"
            register(conn, channel, batch_id, "binance", stage(batch_id, data, "json"))
    connection.close()
    print(f"Queued {count} batches. Watch the queue drain in Grafana and RabbitMQ.")


def count_prices(conn) -> int:
    return conn.execute("SELECT count(*) AS n FROM prices").fetchone()["n"]


def requeue(batch_id: str | None) -> None:
    """Send an already processed batch through the workers again."""
    with database.connect() as conn:
        if batch_id is None:
            row = conn.execute("SELECT batch_id FROM batches WHERE source = 'binance' AND status = 'done' "
                               "ORDER BY finished_at DESC LIMIT 1").fetchone()
            if row is None:
                print("No finished Binance batch yet.")
                return
            batch_id = row["batch_id"]
        batch = conn.execute("SELECT * FROM batches WHERE batch_id = %s", (batch_id,)).fetchone()
        if batch is None:
            print(f"Unknown batch {batch_id}")
            return
        before = count_prices(conn)
        print(f"Re-queueing {batch_id} ({batch['rows_written']} rows). Prices table now: {before} rows")
        conn.execute("UPDATE batches SET status = 'pending', attempts = 0, finished_at = NULL "
                     "WHERE batch_id = %s", (batch_id,))
        conn.commit()

    connection = rabbit.connect()
    channel = connection.channel()
    rabbit.declare_queues(channel)
    rabbit.publish_batch(channel, batch_id, batch["source"], batch["file_path"])
    connection.close()

    for _ in range(60):                                  # wait up to 2 minutes for a worker
        time.sleep(2)
        with database.connect() as conn:
            status = conn.execute("SELECT status FROM batches WHERE batch_id = %s", (batch_id,)).fetchone()["status"]
            if status == "done":
                after = count_prices(conn)
                print(f"Processed again. Prices table now: {after} rows "
                      f"({'unchanged' if after == before else f'changed by {after - before}'})")
                return
    print("Still waiting for a worker; check that workers are running.")


def bad_batch() -> None:
    """Stage a broken file. The worker fails on it 3 times, then it goes to batches.dead."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    batch_id = f"binance-{stamp}-bad"
    data = b'[{"symbol": "BTCUSDT", "lastPrice": "4658'        # cut off half-way: not valid JSON
    connection = rabbit.connect()
    channel = connection.channel()
    rabbit.declare_queues(channel)
    with database.connect() as conn:
        register(conn, channel, batch_id, "binance", stage(batch_id, data, "json"))
    connection.close()
    print(f"Queued {batch_id}. It will fail 3 times and land in batches.dead (about 15 s).")


def status() -> None:
    with database.connect() as conn:
        print("Batches by status:")
        for row in conn.execute("SELECT status, count(*) AS n FROM batches GROUP BY status ORDER BY status"):
            print(f"  {row['status']:<11} {row['n']}")
        for table in ("prices", "portfolio", "alerts"):
            n = conn.execute(f"SELECT count(*) AS n FROM {table}").fetchone()["n"]
            print(f"{table:<10} {n} rows")


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else "status"
    if command == "burst":
        burst(int(sys.argv[2]) if len(sys.argv) > 2 else 30)
    elif command == "requeue":
        requeue(sys.argv[2] if len(sys.argv) > 2 else None)
    elif command == "bad-batch":
        bad_batch()
    elif command == "status":
        status()
    else:
        print(__doc__)
