
#!/usr/bin/env python3
"""
Real-time WebSocket client for streaming stock prices/trades into SQLite.

Features
--------
- Async WebSocket client with automatic reconnect and exponential backoff
- Burst handling via bounded asyncio.Queue (basic backpressure)
- Fast batched inserts into SQLite (WAL mode) with durable commits
- Provider abstraction (Finnhub default); easy to add Polygon/Alpaca, etc.
- Simple CLI: choose symbols, channel (trades or quotes), and DB path

Usage
-----
# 1) Install dependency
pip install websockets

# 2) Set your API key (for Finnhub)
export FINNHUB_TOKEN=YOUR_TOKEN

# 3) Run (stream TSLA and AAPL trades)
python realtime_ws_to_db.py --symbols TSLA AAPL --channel trades --db ./marketdata.db

# 4) Query the database
sqlite3 marketdata.db 'SELECT symbol, price, volume, ts_event FROM trades ORDER BY ts_event DESC LIMIT 10;'

Schema
------
- trades(symbol TEXT, price REAL, volume INTEGER, exchange TEXT, conditions TEXT,
         ts_event INTEGER, ts_received INTEGER)
- quotes(symbol TEXT, bp REAL, bs INTEGER, ap REAL, as INTEGER, exchange TEXT,
         ts_event INTEGER, ts_received INTEGER)

You can index the event timestamp and symbol for faster analytics.
"""

import os
import asyncio
import json
import math
import time
import signal
import sqlite3
import logging
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional

try:
    import websockets
except ImportError as e:
    raise SystemExit(
        "Missing dependency 'websockets'. Install with:\n\n    pip install websockets\n"
    ) from e


# --------------------------- Logging ---------------------------------

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s.%(msecs)03d %(levelname)s %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("ws-streamer")


# --------------------------- DB Layer --------------------------------

class SQLiteSink:
    """
    High-throughput SQLite writer with WAL and batched inserts.
    """
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False, isolation_level=None)
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self.conn.execute("PRAGMA temp_store=MEMORY;")
        self._create_schema()

    def _create_schema(self) -> None:
        self.conn.execute(
            """CREATE TABLE IF NOT EXISTS trades (
                symbol      TEXT NOT NULL,
                price       REAL NOT NULL,
                volume      INTEGER NOT NULL,
                exchange    TEXT,
                conditions  TEXT,
                ts_event    INTEGER NOT NULL,
                ts_received INTEGER NOT NULL
            );"""
        )
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trades_symbol_ts ON trades(symbol, ts_event);"
        )

        self.conn.execute(
            """CREATE TABLE IF NOT EXISTS quotes (
                symbol      TEXT NOT NULL,
                bp          REAL NOT NULL,   -- bid price
                bs          INTEGER NOT NULL,-- bid size
                ap          REAL NOT NULL,   -- ask price
                as          INTEGER NOT NULL,-- ask size
                exchange    TEXT,
                ts_event    INTEGER NOT NULL,
                ts_received INTEGER NOT NULL
            );"""
        )
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_quotes_symbol_ts ON quotes(symbol, ts_event);"
        )

    def insert_trades(self, rows: Iterable[tuple]) -> None:
        self.conn.executemany(
            "INSERT INTO trades(symbol, price, volume, exchange, conditions, ts_event, ts_received) "
            "VALUES (?, ?, ?, ?, ?, ?, ?);",
            rows,
        )

    def insert_quotes(self, rows: Iterable[tuple]) -> None:
        self.conn.executemany(
            "INSERT INTO quotes(symbol, bp, bs, ap, as, exchange, ts_event, ts_received) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?);",
            rows,
        )

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass


# ----------------------- Provider Abstraction ------------------------

@dataclass
class ProviderConfig:
    name: str
    base_ws_url: str
    token_env: str
    channel: str  # 'trades' or 'quotes'


class Provider:
    """
    Minimal provider adapter for Finnhub's WebSocket format.
    Messages we expect:
      Trades: {"data":[{"s":"AAPL","p":228.12,"v":100,"t":1700000000000, "e":12}],"type":"trade"}
      Quotes: {"data":[{"s":"AAPL","bp":228.1,"bs":1,"ap":228.2,"as":2,"t":1700000000001,"e":12}],"type":"quote"}
    Docs: https://finnhub.io/docs/api/websocket-trades
    """
    def __init__(self, cfg: ProviderConfig):
        self.cfg = cfg
        token = os.getenv(cfg.token_env)
        if not token:
            raise SystemExit(
                f"Missing API token for {cfg.name}. Set environment variable {cfg.token_env}."
            )
        self.ws_url = f"{cfg.base_ws_url}?token={token}"

    def subscribe_message(self, symbol: str) -> str:
        """
        Finnhub requires messages like: {"type":"subscribe", "symbol":"AAPL"}
        For quotes, use symbol like "AAPL" as well (same subscribe).
        """
        return json.dumps({"type": "subscribe", "symbol": symbol})

    def parse(self, raw: str, now_ns: int) -> Dict[str, List[tuple]]:
        """
        Parse a Finnhub payload into rows for DB insertion.
        Returns dict with possible keys 'trades' and/or 'quotes'.
        """
        out: Dict[str, List[tuple]] = {}
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            return out

        t = msg.get("type")
        data = msg.get("data") or []
        if not isinstance(data, list):
            return out

        if t == "trade":
            rows = []
            for d in data:
                # Not all fields always present; be defensive
                symbol = d.get("s")
                price = float(d.get("p", 0.0))
                volume = int(d.get("v", 0))
                exchange = str(d.get("e")) if d.get("e") is not None else None
                conditions = None  # Finnhub trades don't expose condition codes explicitly
                ts_event = int(d.get("t", 0))  # usually in ms
                rows.append((symbol, price, volume, exchange, conditions, ts_event, now_ns))
            if rows:
                out["trades"] = rows

        elif t == "quote":
            rows = []
            for d in data:
                symbol = d.get("s")
                bp = float(d.get("bp", 0.0))
                bs = int(d.get("bs", 0))
                ap = float(d.get("ap", 0.0))
                a_s = int(d.get("as", 0))
                exchange = str(d.get("e")) if d.get("e") is not None else None
                ts_event = int(d.get("t", 0))
                rows.append((symbol, bp, bs, ap, a_s, exchange, ts_event, now_ns))
            if rows:
                out["quotes"] = rows

        return out


# -------------------------- Streamer ---------------------------------

class Streamer:
    def __init__(
        self,
        provider: Provider,
        symbols: List[str],
        channel: str,
        db_path: str,
        queue_maxsize: int = 10_000,
        batch_size: int = 500,
        flush_interval_s: float = 0.5,
    ) -> None:
        self.provider = provider
        self.symbols = symbols
        self.channel = channel.lower()
        self.queue: asyncio.Queue[str] = asyncio.Queue(maxsize=queue_maxsize)
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s
        self.sink = SQLiteSink(db_path)
        self._stop = asyncio.Event()

    async def _receiver(self) -> None:
        """
        Connects to WS, subscribes, and pushes raw messages to the queue.
        Implements reconnect with exponential backoff.
        """
        backoff = 1.0
        max_backoff = 30.0

        while not self._stop.is_set():
            try:
                logger.info("Connecting to %s", self.provider.ws_url)
                async with websockets.connect(self.provider.ws_url, ping_interval=20, max_queue=16) as ws:
                    # Subscribe to each symbol once connected
                    for sym in self.symbols:
                        await ws.send(self.provider.subscribe_message(sym))
                        await asyncio.sleep(0)  # yield

                    logger.info("Subscribed to %d symbols on channel '%s'", len(self.symbols), self.channel)
                    backoff = 1.0  # reset backoff on success

                    async for message in ws:
                        # Try to enqueue without blocking forever; drop oldest if full
                        try:
                            self.queue.put_nowait(message)
                        except asyncio.QueueFull:
                            _ = self.queue.get_nowait()  # drop oldest
                            self.queue.put_nowait(message)
            except Exception as e:
                logger.warning("WebSocket error: %s. Reconnecting in %.1fs", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(max_backoff, backoff * 2.0)

    async def _consumer(self) -> None:
        """
        Consumes raw messages, parses, and writes to DB in batches.
        """
        trades_batch: List[tuple] = []
        quotes_batch: List[tuple] = []
        last_flush = time.perf_counter()

        while not self._stop.is_set():
            try:
                msg = await asyncio.wait_for(self.queue.get(), timeout=self.flush_interval_s)
                now_ns = time.time_ns()
                parsed = self.provider.parse(msg, now_ns)
                if "trades" in parsed:
                    trades_batch.extend(parsed["trades"])
                if "quotes" in parsed:
                    quotes_batch.extend(parsed["quotes"])
            except asyncio.TimeoutError:
                pass  # periodic flush

            now = time.perf_counter()
            if (
                len(trades_batch) >= self.batch_size
                or len(quotes_batch) >= self.batch_size
                or (now - last_flush) >= self.flush_interval_s
            ):
                if trades_batch:
                    self.sink.insert_trades(trades_batch)
                    logger.debug("Inserted %d trades", len(trades_batch))
                    trades_batch.clear()
                if quotes_batch:
                    self.sink.insert_quotes(quotes_batch)
                    logger.debug("Inserted %d quotes", len(quotes_batch))
                    quotes_batch.clear()
                last_flush = now

        # Final flush on stop
        if trades_batch:
            self.sink.insert_trades(trades_batch)
        if quotes_batch:
            self.sink.insert_quotes(quotes_batch)

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, lambda: asyncio.create_task(self.stop()))

        receiver = asyncio.create_task(self._receiver())
        consumer = asyncio.create_task(self._consumer())
        await asyncio.wait([receiver, consumer], return_when=asyncio.FIRST_COMPLETED)
        await self.stop()

    async def stop(self) -> None:
        if not self._stop.is_set():
            self._stop.set()
            logger.info("Stopping streamer...")
            # Drain queue quickly
            while not self.queue.empty():
                try:
                    _ = self.queue.get_nowait()
                except Exception:
                    break
            self.sink.close()


# ---------------------------- CLI ------------------------------------

def _provider_from_args(channel: str) -> Provider:
    # Finnhub default
    cfg = ProviderConfig(
        name="Finnhub",
        base_ws_url="wss://ws.finnhub.io",
        token_env="FINNHUB_TOKEN",
        channel=channel,
    )
    return Provider(cfg)


def parse_args(argv: Optional[List[str]] = None):
    import argparse

    p = argparse.ArgumentParser(description="Stream real-time stock trades/quotes into SQLite")
    p.add_argument("--symbols", nargs="+", required=True, help="List of symbols to subscribe to (e.g., AAPL TSLA)")
    p.add_argument("--channel", choices=["trades", "quotes"], default="trades", help="Which channel to store")
    p.add_argument("--db", default="./marketdata.db", help="SQLite database path")
    p.add_argument("--batch-size", type=int, default=500, help="Max rows per insert batch")
    p.add_argument("--flush-interval", type=float, default=0.5, help="Flush interval seconds")
    p.add_argument("--queue-size", type=int, default=10_000, help="Max in-memory queue size before dropping oldest")
    return p.parse_args(argv)


def main():
    args = parse_args()
    provider = _provider_from_args(args.channel)
    streamer = Streamer(
        provider=provider,
        symbols=args.symbols,
        channel=args.channel,
        db_path=args.db,
        batch_size=args.batch_size,
        flush_interval_s=args.flush_interval,
        queue_maxsize=args.queue_size,
    )
    asyncio.run(streamer.run())


if __name__ == "__main__":
    main()
