"""API service: FastAPI with REST endpoints and one WebSocket per browser.

Workers publish a small event to Redis after every batch. This service listens
for those events, reads the fresh numbers from PostgreSQL and pushes them to
every open dashboard straight away. The browser never polls.
"""
import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone

import redis.asyncio as aioredis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

import database
from settings import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
log = logging.getLogger("api")
EVENTS_CHANNEL = "price-updates"
clients: set[WebSocket] = set()                          # one entry per open dashboard


def to_json(rows: list[dict]) -> list[dict]:
    """Dates and times become ISO text so they can be sent as JSON."""
    return [{key: value.isoformat() if isinstance(value, (datetime, date)) else value
             for key, value in row.items()} for row in rows]


def load_dashboard() -> dict:
    """Everything the dashboard shows, read from PostgreSQL in one go."""
    with database.connect() as conn:
        latest = conn.execute("""
            SELECT DISTINCT ON (coin, source)
                   coin, source, price_pkr, change_24h_pct, gap_pct, market_cap_pkr, observed_at
            FROM prices
            WHERE observed_at > now() - interval '1 day'
            ORDER BY coin, source, observed_at DESC""").fetchall()
        history = conn.execute("""
            SELECT source, observed_at, price_pkr FROM (
                SELECT source, observed_at, price_pkr,
                       row_number() OVER (PARTITION BY source ORDER BY observed_at DESC) AS n
                FROM prices WHERE coin = 'BTC') AS recent
            WHERE n <= 45
            ORDER BY observed_at""").fetchall()
        holdings = conn.execute("""
            SELECT coin, sum(amount) AS amount, sum(amount * buy_price_pkr) AS cost
            FROM portfolio GROUP BY coin ORDER BY coin""").fetchall()
        alerts = conn.execute("SELECT coin, rule, message, created_at FROM alerts "
                              "ORDER BY created_at DESC, id DESC LIMIT 8").fetchall()
        batch_counts = conn.execute("SELECT status, count(*) AS n FROM batches GROUP BY status").fetchall()
        last_batch = conn.execute("SELECT batch_id, source, rows_written, finished_at FROM batches "
                                  "WHERE status = 'done' ORDER BY finished_at DESC LIMIT 1").fetchone()
        price_rows = conn.execute("SELECT count(*) AS n FROM prices").fetchone()["n"]

    # coin -> {"binance": row, "coingecko": row}
    by_coin: dict[str, dict] = {}
    for row in latest:
        by_coin.setdefault(row["coin"], {})[row["source"]] = row

    def summary(coin: str) -> dict:
        gecko = by_coin.get(coin, {}).get("coingecko")
        binance = by_coin.get(coin, {}).get("binance")
        main = gecko or binance
        return {
            "coin": coin,
            "price_pkr": main["price_pkr"] if main else None,
            "change_24h_pct": main["change_24h_pct"] if main else None,
            "coingecko_pkr": gecko["price_pkr"] if gecko else None,
            "binance_pkr": binance["price_pkr"] if binance else None,
            "gap_pct": binance["gap_pct"] if binance else None,
            "market_cap_pkr": gecko["market_cap_pkr"] if gecko else None,
        }

    on_both = [coin for coin, sources in by_coin.items() if len(sources) == 2]
    table = sorted((summary(coin) for coin in on_both), key=lambda r: r["market_cap_pkr"] or 0, reverse=True)

    # Portfolio value and profit / loss at today's prices
    items, value_total, cost_total = [], 0.0, 0.0
    for holding in holdings:
        price = summary(holding["coin"])["price_pkr"]
        value = holding["amount"] * price if price else None
        items.append({"coin": holding["coin"], "amount": holding["amount"], "cost": holding["cost"],
                      "value": value, "profit": value - holding["cost"] if value is not None else None})
        if value is not None:
            value_total += value
            cost_total += holding["cost"]

    return {
        "cards": [summary(coin) for coin in settings.watchlist],
        "table": table[:20],
        "history": {source: [{"t": row["observed_at"].isoformat(), "price": row["price_pkr"]}
                             for row in history if row["source"] == source]
                    for source in ("binance", "coingecko")},
        "portfolio": {"items": items, "value": value_total, "cost": cost_total,
                      "profit": value_total - cost_total,
                      "profit_pct": (value_total / cost_total - 1) * 100 if cost_total else None},
        "alerts": to_json(alerts),
        "stats": {"price_rows": price_rows,
                  "batches": {row["status"]: row["n"] for row in batch_counts},
                  "last_batch": to_json([last_batch])[0] if last_batch else None},
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }


async def broadcast(message: dict) -> None:
    for websocket in list(clients):
        try:
            await websocket.send_json(message)
        except Exception:
            clients.discard(websocket)                   # browser tab was closed


async def listen_for_events() -> None:
    """Runs in the background: Redis event -> fresh data -> push to every browser."""
    while True:
        try:
            pubsub = aioredis.Redis(host=settings.redis_host).pubsub()
            await pubsub.subscribe(EVENTS_CHANNEL)
            log.info("Listening for worker events on Redis channel %s", EVENTS_CHANNEL)
            async for message in pubsub.listen():
                if message["type"] != "message":
                    continue
                event = json.loads(message["data"])
                if clients:
                    dashboard = await asyncio.to_thread(load_dashboard)
                    await broadcast({"event": event, "dashboard": dashboard})
        except Exception as error:
            log.warning("Redis listener stopped (%s), reconnecting in 3 s", error)
            await asyncio.sleep(3)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(listen_for_events())
    yield
    task.cancel()


app = FastAPI(title="Crypto Pulse API", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.get("/api/dashboard")
def dashboard():
    """Same data the WebSocket pushes."""
    return load_dashboard()


@app.get("/api/prices/{coin}")
def price_history(coin: str, limit: int = 50):
    """Latest readings of one coin from both sources."""
    with database.connect() as conn:
        rows = conn.execute("SELECT coin, source, observed_at, price_usdt, price_pkr, change_24h_pct, "
                            "change_pct, gap_pct, batch_id FROM prices WHERE coin = %s "
                            "ORDER BY observed_at DESC LIMIT %s", (coin.upper(), limit)).fetchall()
    return to_json(rows)


@app.get("/api/batches")
def batches(limit: int = 20):
    """The batch log: pending -> processing -> done / failed."""
    with database.connect() as conn:
        rows = conn.execute("SELECT * FROM batches ORDER BY created_at DESC LIMIT %s", (limit,)).fetchall()
    return to_json(rows)


@app.get("/health")
def health():
    return {"status": "ok", "open_websockets": len(clients)}


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    clients.add(websocket)
    try:
        # Send the current numbers once, then only pushes from the listener
        await websocket.send_json({"event": None, "dashboard": await asyncio.to_thread(load_dashboard)})
        while True:
            await websocket.receive_text()               # keeps the connection open
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(websocket)
