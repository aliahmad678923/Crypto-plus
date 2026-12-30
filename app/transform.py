"""Transformations done inside each worker.

Pure functions only (no database, no network), so each step is easy to test:
  validate  - Pydantic models check every record
  clean     - text -> numbers, BTCUSDT -> BTC, btc / Bitcoin -> BTC, drop dead pairs
  convert   - USDT -> PKR, milliseconds -> timestamps, dd/mm/yyyy -> ISO date
  dedupe    - one record per (coin, source, observed_at)
  derive    - % change since last reading, source gap, alert flags
"""
import csv
import io
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Literal

from pydantic import BaseModel, Field, ValidationError

log = logging.getLogger(__name__)

#  Full names that people type in the CSV, mapped to the ticker symbol
COIN_NAMES = {
    "BITCOIN": "BTC", "ETHEREUM": "ETH", "TETHER": "USDT", "SOLANA": "SOL",
    "RIPPLE": "XRP", "DOGECOIN": "DOGE", "CARDANO": "ADA", "BINANCECOIN": "BNB",
}


class PriceRecord(BaseModel):
    """One price reading of one coin from one source."""
    coin: str = Field(min_length=1)
    source: Literal["binance", "coingecko"]
    observed_at: datetime
    price_usdt: float = Field(gt=0)
    price_pkr: float = Field(gt=0)
    change_24h_pct: float | None = None
    volume_24h: float | None = Field(default=None, ge=0)
    market_cap_pkr: float | None = Field(default=None, ge=0)
    # Derived fields, filled in by add_derived_fields()
    change_pct: float | None = None
    gap_pct: float | None = None

# python
class TradeRecord(BaseModel):
    """One portfolio trade from a CSV file in the inbox."""
    coin: str = Field(min_length=1)
    amount: float = Field(gt=0)
    buy_price_pkr: float = Field(gt=0)
    bought_on: date


def normalise_coin(text: str) -> str:
    """'btc', ' BTC ' and 'Bitcoin' all become 'BTC'."""
    coin = text.strip().upper()
    return COIN_NAMES.get(coin, coin)


def remove_duplicates(records: list, key) -> list:
    """Keep the first record for each key, drop the rest."""
    seen = set()
    unique = []
    for record in records:
        k = key(record)
        if k not in seen:
            seen.add(k)
            unique.append(record)
    return unique


def price_key(record: PriceRecord):
    return (record.coin, record.source, record.observed_at)


# ---------------------------------------------------------------- Binance

def clean_binance(tickers: list[dict], usdt_to_pkr: float) -> list[PriceRecord]:
    """Binance /ticker/24hr response -> clean PriceRecords in PKR."""
    records, skipped = [], 0
    for ticker in tickers:
        symbol = ticker.get("symbol", "")
        if not symbol.endswith("USDT"):
            continue                                   # only coins priced in USDT
        try:
            if float(ticker["volume"]) == 0:
                continue                               # nobody traded it: dead pair
            price_usdt = float(ticker["lastPrice"])    # "46584.54000000" -> 46584.54
            record = PriceRecord(
                coin=normalise_coin(symbol.removesuffix("USDT")),   # BTCUSDT -> BTC
                source="binance",
                observed_at=datetime.fromtimestamp(ticker["closeTime"] / 1000, tz=timezone.utc),
                price_usdt=price_usdt,
                price_pkr=price_usdt * usdt_to_pkr,                  # USDT -> PKR
                change_24h_pct=float(ticker["priceChangePercent"]),
                volume_24h=float(ticker["volume"]),
            )
        except (KeyError, TypeError, ValueError, ValidationError) as error:
            skipped += 1
            log.warning("Skipped invalid Binance record %s: %s", symbol, str(error).splitlines()[0])
            continue
        records.append(record)
    if skipped:
        log.info("Binance: %d invalid records skipped", skipped)
    return remove_duplicates(records, price_key)


# ---------------------------------------------------------------- CoinGecko

def usdt_rate_from_coingecko(coins: list[dict]) -> float:
    """CoinGecko's price of Tether (USDT) in PKR is our USDT -> PKR rate."""
    for coin in coins:
        if coin.get("id") == "tether" and coin.get("current_price"):
            return float(coin["current_price"])
    raise ValueError("Tether price missing from the CoinGecko batch")


def clean_coingecko(coins: list[dict]) -> list[PriceRecord]:
    """CoinGecko /coins/markets (vs_currency=pkr) response -> clean PriceRecords."""
    usdt_to_pkr = usdt_rate_from_coingecko(coins)
    records, skipped = [], 0
    for coin in coins:
        try:
            price_pkr = float(coin["current_price"])
            record = PriceRecord(
                coin=normalise_coin(coin["symbol"]),            # "btc" -> "BTC"
                source="coingecko",
                observed_at=coin["last_updated"],              # ISO text -> datetime (UTC)
                price_usdt=price_pkr / usdt_to_pkr,
                price_pkr=price_pkr,
                change_24h_pct=coin.get("price_change_percentage_24h"),
                market_cap_pkr=coin.get("market_cap"),
            )
        except (KeyError, TypeError, ValueError, ValidationError) as error:
            skipped += 1
            log.warning("Skipped invalid CoinGecko record %s: %s", coin.get("id"), str(error).splitlines()[0])
            continue
        records.append(record)
    if skipped:
        log.info("CoinGecko: %d invalid records skipped", skipped)
    # Several bridged tokens share a symbol; the list is sorted by market cap,
    # so keeping the first one keeps the real coin.
    return remove_duplicates(records, price_key)


# ---------------------------------------------------------------- CSV inbox

def clean_portfolio_csv(text: str) -> list[TradeRecord]:
    """CSV with columns coin, amount, buy_price_pkr, date (dd/mm/yyyy)."""
    records, skipped = [], 0
    for row in csv.DictReader(io.StringIO(text)):
        try:
            record = TradeRecord(
                coin=normalise_coin(row["coin"]),
                amount=float(row["amount"]),
                buy_price_pkr=float(row["buy_price_pkr"]),
                bought_on=datetime.strptime(row["date"].strip(), "%d/%m/%Y").date(),  # -> ISO date
            )
        except (KeyError, TypeError, ValueError, AttributeError, ValidationError) as error:
            skipped += 1
            log.warning("Skipped invalid CSV row %s: %s", row, str(error).splitlines()[0])
            continue
        records.append(record)
    if skipped:
        log.info("CSV: %d invalid rows skipped", skipped)
    return remove_duplicates(records, lambda r: (r.coin, r.bought_on, r.amount, r.buy_price_pkr))


# ---------------------------------------------------------------- derived fields

def percent_change(new: float, old: float | None) -> float | None:
    if not old:
        return None
    return round((new / old - 1) * 100, 4)


# A ticker can mean two different coins on two sites (e.g. LIT). A gap this
# big is not a price gap, so such coins are not compared.
SAME_COIN_MAX_GAP_PCT = 20


def add_derived_fields(records: list[PriceRecord], previous: dict, coingecko_prices: dict) -> None:
    """Fill change_pct and gap_pct on each record.

    previous:          coin -> the newest earlier reading of that coin (same source)
    coingecko_prices:  coin -> latest CoinGecko price in PKR (used for Binance rows)
    """
    for record in records:
        before = previous.get(record.coin)
        record.change_pct = percent_change(record.price_pkr, before["price_pkr"] if before else None)
        if record.source == "binance":
            # gap = how far Binance is from CoinGecko for the same coin
            gap = percent_change(record.price_pkr, coingecko_prices.get(record.coin))
            if gap is not None and abs(gap) <= SAME_COIN_MAX_GAP_PCT:
                record.gap_pct = gap


def find_alerts(record: PriceRecord, before: dict | None) -> list[tuple[str, str]]:
    """Alert rules for one Binance reading. Returns (rule, message) pairs.

    move_5m     price moved 2% or more since the reading about 5 minutes ago
    move_24h    24 h change crossed 10% (only when it crosses, so no repeats)
    source_gap  Binance and CoinGecko crossed 1% apart
    """
    alerts = []

    if before and record.change_pct is not None and abs(record.change_pct) >= 2:
        minutes = (record.observed_at - before["observed_at"]) / timedelta(minutes=1)
        if minutes <= 10:
            direction = "up" if record.change_pct > 0 else "down"
            alerts.append(("move_5m", f"{record.coin} {direction} {abs(record.change_pct):.1f}% "
                                      f"in {max(1, round(minutes))} min"))

    change = record.change_24h_pct
    old_change = before["change_24h_pct"] if before else None
    if change is not None and abs(change) >= 10 and (old_change is None or abs(old_change) < 10):
        direction = "up" if change > 0 else "down"
        alerts.append(("move_24h", f"{record.coin} {direction} {abs(change):.1f}% in 24 h"))

    gap = record.gap_pct
    old_gap = before["gap_pct"] if before else None
    if gap is not None and abs(gap) >= 1 and (old_gap is None or abs(old_gap) < 1):
        alerts.append(("source_gap", f"{record.coin}: Binance and CoinGecko are {abs(gap):.1f}% apart"))

    return alerts
