#!/usr/bin/env python3
"""
NS300 SMDR Fan-out "Tee" (Python)
- One upstream connection to PBX SMDR
- Broadcasts each SMDR line to local TCP clients (TEE_PORT)
- Also writes to file and MySQL 'smdr_raw'
"""
import os, sys, time, socket, threading, queue
from datetime import datetime
from typing import Set, Tuple

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

PBX_HOST = os.getenv("PBX_HOST", "192.168.4.5")
PBX_PORT = int(os.getenv("PBX_PORT", "2300"))
PBX_USER = os.getenv("PBX_USER", "SMDR")
PBX_PASS = os.getenv("PBX_PASS", "PCCSMDR")

TEE_HOST = os.getenv("TEE_HOST", "0.0.0.0")
TEE_PORT = int(os.getenv("TEE_PORT", "9230"))

MYSQL_DSN = os.getenv("MYSQL_DSN", "mysql+pymysql://user:adminpass@127.0.0.1:3306/pabx")
LOG_DIR   = os.getenv("LOG_DIR", "./logs")
HEALTH_EVERY = int(os.getenv("HEALTH_EVERY", "300"))

os.makedirs(LOG_DIR, exist_ok=True)

def logpath(): return f"{LOG_DIR}/smdr-{datetime.now():%Y-%m-%d}.log"
def writeline(s: str):
    with open(logpath(), "a", encoding="utf-8") as f:
        f.write(s.rstrip("\r\n") + "\n")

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

clients: Set[socket.socket] = set()
clients_lock = threading.Lock()

def tee_server():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((TEE_HOST, TEE_PORT))
    srv.listen(50)
    print(f"[TEE] Listening on {TEE_HOST}:{TEE_PORT}")
    while True:
        c, addr = srv.accept()
        c.settimeout(60.0)
        with clients_lock:
            clients.add(c)
        print(f"[TEE] Client connected: {addr[0]}:{addr[1]} (total={len(clients)})")
        threading.Thread(target=client_drain, args=(c, addr), daemon=True).start()

def client_drain(c: socket.socket, addr: Tuple[str,int]):
    try:
        while True:
            data = c.recv(4096)
            if not data:
                break
    except Exception:
        pass
    finally:
        try:
            c.close()
        except Exception:
            pass
        with clients_lock:
            clients.discard(c)
        print(f"[TEE] Client disconnected: {addr[0]}:{addr[1]} (total={len(clients)})")

def broadcast(line: str):
    data = (line + "\n").encode("utf-8", errors="ignore")
    stale = []
    with clients_lock:
        for c in clients:
            try:
                c.sendall(data)
            except Exception:
                stale.append(c)
        for c in stale:
            try: c.close()
            except Exception: pass
            clients.discard(c)

def db_worker(engine: Engine, q: queue.Queue):
    while True:
        batch = []
        try:
            item = q.get(timeout=1.0)
            batch.append(item)
            while len(batch) < 500:
                try: batch.append(q.get_nowait())
                except queue.Empty: break
        except queue.Empty:
            continue
        try:
            with engine.begin() as conn:
                conn.execute(text("INSERT INTO smdr_raw(line) VALUES " + ",".join(["(:l)"]*len(batch))), [{"l": b} for b in batch])
        except Exception as e:
            print(f"[DB] Insert error: {e}", file=sys.stderr)

def connect_and_stream(engine: Engine):
    q: queue.Queue[str] = queue.Queue(maxsize=10000)
    threading.Thread(target=db_worker, args=(engine, q), daemon=True).start()

    backoff = 2
    last_health = 0
    while True:
        try:
            print(f"[SMDR] Connecting to {PBX_HOST}:{PBX_PORT} ...")
            with socket.create_connection((PBX_HOST, PBX_PORT), timeout=10.0) as sock:
                sock.settimeout(None)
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

                def sendln(s: str): sock.sendall((s + "\r\n").encode("utf-8", errors="ignore"))
                time.sleep(0.2); sendln(PBX_USER)
                time.sleep(0.4); sendln(PBX_PASS)

                buf = b""
                while True:
                    chunk = sock.recv(4096)
                    if not chunk:
                        raise ConnectionError("socket closed by remote")
                    buf += chunk.replace(b"\r", b"")
                    while b"\n" in buf:
                        raw, buf = buf.split(b"\n", 1)
                        s = raw.decode("utf-8", errors="ignore").strip()
                        if not s: continue
                        if s.lower().startswith(("login", "password", "-smdr", "enter password")):
                            continue
                        writeline(s)
                        try: q.put_nowait(s)
                        except queue.Full: pass
                        broadcast(s)

                        now = time.time()
                        if now - last_health > HEALTH_EVERY:
                            last_health = now
                            print(f"[SMDR] Alive, last='{s[:80]}' (clients={len(clients)})")
            print("[SMDR] Disconnected, reconnecting...")
        except Exception as e:
            print(f"[SMDR] Error: {e}. Reconnecting in {backoff}s...", file=sys.stderr)
            time.sleep(backoff); backoff = min(backoff*2, 60)

if __name__ == "__main__":
    print("[INIT] NS300 SMDR Tee starting")
    engine = get_engine()
    threading.Thread(target=tee_server, daemon=True).start()
    connect_and_stream(engine)
