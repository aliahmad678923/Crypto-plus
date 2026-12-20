# Crypto Pulse

Live crypto prices in Pakistani rupees. Every 5 minutes the system collects prices from **Binance** and **CoinGecko**, cleans them with **4 parallel workers**, converts them to **PKR**, stores them in **PostgreSQL** and pushes every update to a live dashboard over a **WebSocket**. The whole thing starts with one command.

Data Engineering · Bonus Project

| Member | Roll no. | Part |
|---|---|---|
| Ali Ahmad | 2025-AI-351 | Collect, stage, queue and monitor: ingestor, staging, RabbitMQ, Docker Compose, Prometheus, Grafana |
| Habibullah Imran | 2025-AI-344 | Transform, store and stream: workers, PostgreSQL, Redis events, FastAPI WebSocket, dashboard |

---

## How it works

```
Binance API ─┐                                                     ┌─> redis ─> api (FastAPI + WebSocket) ─> browser
CoinGecko API├─> ingestor ─> staging volume ─> rabbitmq ─> worker x4 ┤
CSV inbox ───┘   (cron)       (raw files)     (batches.raw)          └─> postgres
                    │                              │                      │
                    └─> pushgateway ─> prometheus <┴──── /metrics ────────┘ ─> grafana
```

1. **Collect** (`ingestor`): cron runs `ingest.py` every 5 minutes. It reads new CSV files from `inbox/`, calls CoinGecko (top 100 coins in PKR) and Binance (24 h stats of every pair). If an API answers 429 or 5xx, it waits and tries again.
2. **Stage**: each response is saved **exactly as received** in the `staging` volume (`/staging/raw/<date>/<batch_id>.json`) and gets a `pending` row in the `batches` table. The ingestor never cleans anything.
3. **Queue**: one RabbitMQ message per batch goes to `batches.raw`. Then the ingestor pushes its run metrics to the Pushgateway and exits.
4. **Transform** (`worker` x4): each worker takes one message at a time and:
   - **validates** every record with a Pydantic model (coin present, price above 0, volume not negative, valid time). Bad records are logged and skipped.
   - **cleans**: `"46584.54000000"` becomes a number, `BTCUSDT` becomes `BTC`, `btc` and `Bitcoin` both become `BTC`, pairs nobody traded are dropped.
   - **converts**: USDT to PKR using CoinGecko's Tether price, Binance milliseconds to UTC timestamps, CSV dates `dd/mm/yyyy` to ISO.
   - **removes duplicates** inside the batch, and across batches with `UNIQUE (coin, source, observed_at)` + `INSERT ... ON CONFLICT DO UPDATE`.
   - **adds derived fields**: % change since the previous reading, the Binance vs CoinGecko gap, and alerts (2% move in 5 min, 24 h change crossing 10%, sources 1% apart).
5. **Store**: all rows and the batch's `done` status are written in one transaction. Only then is the message **acknowledged**. A batch that fails 3 times is moved to the dead-letter queue `batches.dead` and marked `failed`.
6. **Stream**: the worker publishes a small event on Redis. The `api` hears it, reads the fresh numbers from PostgreSQL and pushes them to every open dashboard through its WebSocket. The browser never polls.

## Tech stack

Python 3.12 (requests, pydantic, pika, psycopg, FastAPI, prometheus_client) · RabbitMQ · PostgreSQL · Redis · nginx · Prometheus + Pushgateway · Grafana · Docker Compose

## Folder map

| Path | What it is | Owner |
|---|---|---|
| `docker-compose.yml` | All 11 containers and how they connect | Ali |
| `app/ingest.py`, `app/crontab` | The cron job: collect, stage, queue | Ali |
| `app/rabbit.py` | Queue names, dead-letter setup, publishing | Ali |
| `app/demo.py` | Demo commands: burst, re-queue, bad batch, status | Ali |
| `monitoring/` | Prometheus config, alert rules, Grafana dashboard | Ali |
| `app/transform.py` | Validation, cleaning, conversion, dedupe, alert rules | Habibullah |
| `app/worker.py` | The worker: queue → database → event | Habibullah |
| `database/init.sql` | Tables: `batches`, `prices`, `portfolio`, `alerts` | Habibullah |
| `app/api.py` | REST + WebSocket service | Habibullah |
| `price-ui/index.html` | The live dashboard page (served by nginx) | Habibullah |
| `app/settings.py`, `app/database.py` | Shared settings (from `.env`) and database connection | both |
| `inbox/` | Drop portfolio CSV files here | — |

---

## Setup (first time)

1. Install **Docker Desktop** and start it (wait for "Engine running").
2. In the project folder, copy `.env.example` to `.env` (`copy .env.example .env`) and paste the CoinGecko demo key:
   ```
   COINGECKO_API_KEY=CG-xxxxxxxxxxxxxxxx
   ```
   The key is only read from `.env`. The file is in `.gitignore`, so it never goes to GitHub. Without a key CoinGecko still works, just with a lower limit.

## Run

Open a terminal in the project folder:

```powershell
docker compose up -d --build
```

The first build takes a few minutes. After about a minute, the first data is in.

| Open | Address | Login |
|---|---|---|
| Live price dashboard | http://localhost:8080 | – |
| Grafana health dashboard | http://localhost:3000 | opens directly (admin: `admin` / `admin123`) |
| RabbitMQ queues | http://localhost:15672 | `crypto` / `crypto123` |
| API docs (REST) | http://localhost:8000/docs | – |
| Prometheus targets and alerts | http://localhost:9090/targets | – |

Stop everything with `docker compose down`. The data stays for next time.

## Demo: the five qualities

Keep Grafana and the RabbitMQ "Queues" page open while you run these.

**Scaling: more workers, more batches per minute**
```powershell
docker compose up -d --scale worker=1
docker compose exec ingestor python demo.py burst 30
```
One worker clears about 18 batches a minute, the queue grows and QueueBacklog fires after about a minute. Then:
```powershell
docker compose up -d --scale worker=4
```
Four workers clear about 65 batches a minute (3 to 4 times more) and the queue drains in seconds.
(Each batch has a 3-second demo delay, `DEMO_DELAY_SECONDS` in `.env`, so the difference is easy to see. Set it to 0 for full speed.)

**Fault tolerance: a crash loses no data**
```powershell
docker compose exec ingestor python demo.py burst 10
docker kill crypto-pulse-worker-1
```
The batch that worker was holding was never acknowledged, so RabbitMQ gives it to another worker (`docker compose logs worker` shows the same batch picked twice). `docker compose exec ingestor python demo.py status` shows every batch `done` and none lost, and WorkerDown fires in Grafana. `docker kill` counts as a manual stop, so Docker does not restart that container by itself. Bring it back with `docker compose up -d`.

**Idempotency: same batch twice, same result**
```powershell
docker compose exec ingestor python demo.py requeue
```
It prints the `prices` row count before and after processing the last Binance batch again. The count does not change.

**Decoupling: stages don't wait for each other**
```powershell
docker compose stop worker
docker compose exec ingestor python ingest.py
docker compose start worker
```
With the workers stopped, collection still works and batches wait in the queue. When the workers start, the backlog drains.

**Observability: you can see what is happening**
Grafana shows workers up, queue depth, batches per minute, dead-letter count, processing time per worker and the 3 alerts. To see an alert fire:
```powershell
docker compose exec ingestor python demo.py bad-batch
```
A broken file fails 3 times, moves to `batches.dead` and `DeadLetterGrowing` fires.

## Useful commands

```powershell
docker compose ps                                   # what is running
docker compose logs -f worker                       # follow the workers' logs
docker compose exec ingestor python ingest.py       # collect now instead of waiting 5 minutes
docker compose exec ingestor python demo.py status  # batches and row counts
docker compose exec postgres psql -U crypto -d cryptopulse   # SQL on the database
```

To add portfolio trades, put a CSV in `inbox/` with this header (it is picked up on the next run and moved to `inbox/processed/`):
```
coin,amount,buy_price_pkr,date
btc,0.015,11950000,02/12/2026
```

To look at the tables from VS Code (e.g. the "Database Client" extension): host `localhost`, port `5433`, user `crypto`, password `crypto123`, database `cryptopulse`. (Port 5433, not 5432, so it doesn't clash with a PostgreSQL already installed on the PC. Inside Docker the containers still use 5432.)

To start completely fresh (this **deletes** the database and the staged files): `docker compose down -v`

## Troubleshooting

- **Dashboard says "Reconnecting…"**: the `api` container is not up yet. Check `docker compose ps` and `docker compose logs api`.
- **No CoinGecko data / 401 in the ingestor log**: the key in `.env` is wrong. Fix it, then run `docker compose up -d` again.
- **Docker Desktop says "WSL is not installed"**: run `wsl --install --no-distribution` in an Admin PowerShell, restart the PC, then open Docker Desktop again.
- **Build stops with "no such host" or "unexpected EOF"**: the internet dropped while downloading images. Run `docker compose up -d --build` again; finished downloads are kept.
- **Port already in use**: another program is using 8080, 3000, 5433, 8000, 9090, 9091 or 15672. Close it, or change the left-hand port in `docker-compose.yml`.
