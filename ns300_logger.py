#!/usr/bin/env python3
"""
NS300 SMDR Collector (Python)
- Connects to Panasonic NS-series SMDR feed over TCP (Telnet-style)
- Sends username/password (default SMDR / PCCSMDR)
- Streams lines to a daily log file and MySQL 'smdr_raw' table
- Auto-reconnects with backoff and health logs
- Uses blocking sockets + TCP keepalive so idle periods don't time out
"""
import os
import sys
import time
import socket
import threading
import queue
from datetime import datetime
from typing import Optional

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

PBX_HOST = os.getenv("PBX_HOST", "192.168.4.5")
PBX_PORT = int(os.getenv("PBX_PORT", "2300"))
PBX_USER = os.getenv("PBX_USER", "SMDR")
PBX_PASS = os.getenv("PBX_PASS", "PCCSMDR")
MYSQL_DSN = os.getenv("MYSQL_DSN", "mysql+pymysql://user:adminpass@127.0.0.1:3306/pabx")
LOG_DIR = os.getenv("LOG_DIR", "./logs")
HEALTH_EVERY = int(os.getenv("HEALTH_EVERY", "300"))  # seconds

os.makedirs(LOG_DIR, exist_ok=True)

def logpath() -> str:
    d = datetime.now().strftime("%Y-%m-%d")
    return f"{LOG_DIR}/smdr-{d}.log"

def writeline(line: str) -> None:
    with open(logpath(), "a", encoding="utf-8") as f:
        f.write(line.rstrip("\r\n") + "\n")

def get_engine() -> Engine:
    eng = create_engine(MYSQL_DSN, pool_pre_ping=True, pool_recycle=1800, future=True)
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS smdr_raw (
              id BIGINT PRIMARY KEY AUTO_INCREMENT,
              received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
              line TEXT NOT NULL
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """))
    return eng

def db_writer(engine: Engine, q: queue.Queue):
    """Background worker that inserts lines into MySQL."""
    while True:
        batch = []
        try:
            item = q.get(timeout=1.0)
            batch.append(item)
            while len(batch) < 500:
                try:
                    batch.append(q.get_nowait())
                except queue.Empty:
                    break
        except queue.Empty:
            continue
        try:
            with engine.begin() as conn:
                conn.execute(text("INSERT INTO smdr_raw(line) VALUES " + ",".join(["(:l)"] * len(batch))), [{"l": b} for b in batch])
        except Exception as e:
            print(f"[DB] Insert error: {e}", file=sys.stderr)

def connect_and_stream(engine: Engine):
    """Connects to PBX and streams SMDR lines; reconnects on failure."""
    backoff = 2
    db_q: queue.Queue[str] = queue.Queue(maxsize=10000)
    threading.Thread(target=db_writer, args=(engine, db_q), daemon=True).start()
    last_health = 0

    while True:
        try:
            print(f"[SMDR] Connecting to {PBX_HOST}:{PBX_PORT} ...")
            with socket.create_connection((PBX_HOST, PBX_PORT), timeout=10.0) as sock:
                # Keep the socket open even when idle; SMDR emits only after calls
                sock.settimeout(None)  # blocking
                # Enable TCP keepalive (best-effort; platform-dependent)
                try:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                    for opt, val in (
                        (getattr(socket, 'TCP_KEEPIDLE', None), 60),
                        (getattr(socket, 'TCP_KEEPINTVL', None), 30),
                        (getattr(socket, 'TCP_KEEPCNT',  None), 5),
                    ):
                        if opt is not None:
                            sock.setsockopt(socket.IPPROTO_TCP, opt, val)
                except Exception:
                    pass

                def sendln(s: str):
                    sock.sendall((s + "\r\n").encode("utf-8", errors="ignore"))

                # Some NS systems prompt; others accept immediate creds.
                time.sleep(0.2)
                sendln(PBX_USER)
                time.sleep(0.4)
                sendln(PBX_PASS)

                buf = b""
                while True:
                    chunk = sock.recv(4096)
                    if not chunk:
                        raise ConnectionError("Socket closed by remote")
                    buf += chunk
                    # Normalize CRLF/CR and split by LF
                    buf = buf.replace(b"\r", b"")
                    while b"\n" in buf:
                        line, buf = buf.split(b"\n", 1)
                        s = line.decode("utf-8", errors="ignore").strip()
                        if not s:
                            continue
                        # Filter banner/prompt noise
                        sl = s.lower()
                        if sl.startswith(("login", "password", "-smdr", "enter password")):
                            continue
                        writeline(s)
                        try:
                            db_q.put_nowait(s)
                        except queue.Full:
                            # Backpressure: drop to file-only to avoid blocking
                            print("[DB] Queue full; wrote to file only.", file=sys.stderr)

                        now = time.time()
                        if now - last_health >= HEALTH_EVERY:
                            last_health = now
                            print(f"[SMDR] Alive. Last line: {s[:80]!r}")

            # If we exit cleanly, loop to reconnect
            print("[SMDR] Disconnected gracefully. Reconnecting...")

        except Exception as e:
            print(f"[SMDR] Connection error: {e}. Reconnecting in {backoff}s...", file=sys.stderr)
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)

if __name__ == "__main__":
    print("[INIT] Starting NS300 SMDR collector (Python)")
    engine = get_engine()
    connect_and_stream(engine)
