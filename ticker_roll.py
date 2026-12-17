#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ticker_roll.py — "ролл" стаканов MetaScalp (ролл сроков/суффиксов тикеров).

Только stdlib: sqlite3, urllib, json, tkinter, argparse, shutil, datetime.
Зависимостей нет — можно запускать через `uv run ticker_roll.py` или `python ticker_roll.py`.

Что делает:
  1) Копирует настройки OrderBookSettings из тикеров с суффиксом SRC в тикеры
     с суффиксом DST (UPDATE, если строка (Ticker, MarketId) уже есть, иначе INSERT).
  2) Переключает стаканы в UI через POST /api/change-ticker (только GET/POST!).
  3) Перед любыми записями в БД делает резервную копию.

Примеры:
  uv run ticker_roll.py --no-gui --dry-run
  uv run ticker_roll.py --no-gui --dry-run --markets 58,59,60
  uv run ticker_roll.py --no-gui --src 3.27 --dst 6.27 --markets 59
  uv run ticker_roll.py --no-gui --steps '[{"type":"settings","src":"3.27","dst":"6.27","markets":[59]}]'
  uv run ticker_roll.py            # GUI
"""

from __future__ import annotations

import argparse
import json
import os
import queue
import shutil
import sqlite3
import sys
import threading
import time
from datetime import datetime
from urllib import error, request

# ---------------------------------------------------------------------------
# Константы
# ---------------------------------------------------------------------------

def _default_db_path() -> str:
    env = os.environ.get("META_SCALP_DB")
    if env:
        return env
    return os.path.join(
        os.path.expanduser("~"),
        "AppData",
        "Roaming",
        "MetaScalp",
        "MetaScalp.db",
    )


DEFAULT_DB = _default_db_path()
DEFAULT_PORTS = list(range(17845, 17856))  # /ping отвечает на 17845..17855

MARKET_IDS = {58: "Stock", 59: "Futures", 60: "Currency"}
# MarketId в БД -> MarketType, который ожидает API change-ticker
MARKET_ID_TO_TYPE = {58: 9, 59: 1, 60: 12}

DEFAULT_STEPS = [
    {"type": "settings", "src": "3.27", "dst": "6.27", "markets": [59]},
    {"type": "switch", "src": "3.27", "dst": "6.27", "markets": [59]},
    {"type": "settings", "src": "12.26", "dst": "3.27", "markets": [59]},
    {"type": "switch", "src": "12.26", "dst": "3.27", "markets": [59]},
]


class TransportError(RuntimeError):
    """Запрещённый/неподдерживаемый транспортный метод (PUT, DELETE и т.п.)."""


# ---------------------------------------------------------------------------
# Транспорт: MetaScalp API (только GET / POST)
# ---------------------------------------------------------------------------

class MetaScalpAPI:
    def __init__(self, host: str = "127.0.0.1", ports=DEFAULT_PORTS, timeout: float = 10.0,
                 log=None):
        self.host = host
        self.ports = list(ports)
        self.timeout = timeout
        self.port = None
        self.log = log or (lambda m: None)

    def base_url(self) -> str:
        if self.port is None:
            self.discover_port()
        return f"http://{self.host}:{self.port}"

    def discover_port(self) -> int:
        """Находит живой порт MetaScalp по /ping (17845..17855)."""
        for p in self.ports:
            try:
                status, payload = self._request("GET", "/ping", port=p)
            except Exception as exc:  # порт не слушается / connection refused
                self.log(f"  порт {p}: не отвечает ({exc.__class__.__name__})")
                continue
            if status == 200:
                self.port = p
                self.log(f"MetaScalp API найден: {self.host}:{p} ({payload})")
                return p
        raise TransportError(f"MetaScalp API не найден на портах {self.ports}")

    def _request(self, method: str, path: str, body=None, port=None):
        """Единственная точка транспорта. Разрешены строго GET и POST."""
        method = method.upper()
        if method not in ("GET", "POST"):
            raise TransportError(
                f"Метод {method} запрещён: ticker_roll использует только GET и POST "
                f"(PUT/DELETE не отправляются никогда)."
            )
        if port is None:
            if self.port is None:
                self.discover_port()
            port = self.port
        url = f"http://{self.host}:{port}{path}"
        data = None
        headers = {"Accept": "application/json", "User-Agent": "ticker-roll/1.0"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = request.Request(url, data=data, headers=headers, method=method)
        try:
            with request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                try:
                    payload = json.loads(raw) if raw else None
                except json.JSONDecodeError:
                    payload = raw
                return resp.status, payload
        except error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            return exc.code, raw
        except error.URLError as exc:
            raise TransportError(f"GET/POST {url}: {exc.reason}") from exc

    def get(self, path: str):
        status, payload = self._request("GET", path)
        if status >= 400:
            raise TransportError(f"GET {path} -> HTTP {status}: {payload}")
        return payload

    def post(self, path: str, body: dict):
        status, payload = self._request("POST", path, body)
        return status, payload


# ---------------------------------------------------------------------------
# БД: копирование настроек OrderBookSettings
# ---------------------------------------------------------------------------

def _db_connect(db_path: str, dry_run: bool) -> sqlite3.Connection:
    if not os.path.exists(db_path):
        raise FileNotFoundError(f"База не найдена: {db_path}")
    # В dry-run открываем строго read-only: физически невозможно что-то записать.
    for attempt in range(1, 4):
        try:
            if dry_run:
                try:
                    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30.0)
                except sqlite3.OperationalError:
                    # fallback: обычное соединение + PRAGMA query_only
                    con = sqlite3.connect(db_path, timeout=30.0)
                    con.execute("PRAGMA query_only=ON")
            else:
                con = sqlite3.connect(db_path, timeout=30.0)
            con.row_factory = sqlite3.Row
            return con
        except sqlite3.OperationalError as exc:
            # MetaScalp может кратковременно держать lock (WAL checkpoint)
            if attempt >= 3:
                raise
            time.sleep(1.5 * attempt)


def _swap_suffix(ticker: str, src: str, dst: str) -> str:
    """FIXR-3.27 + (3.27 -> 6.27) = FIXR-6.27 (суффикс заменяется, регистр тикера сохраняется)."""
    return ticker[: len(ticker) - len(src)] + dst


def copy_settings(db_path: str, src_suffix: str, dst_suffix: str,
                  market_ids=None, dry_run: bool = False, log=None,
                  verbose: bool = True, max_examples: int = 8) -> dict:
    """
    Копирует SettingsSet из строк, чей Ticker заканчивается на src_suffix
    (регистронезависимо), в строки с тем же тикером, но с dst_suffix.

    Если (Ticker, MarketId) уже существует — обновляется SettingsSet.
    Иначе — INSERT (ApiKey/ExchangeId/MarketId из источника, IsDefault = 0).
    """
    log = log or (lambda m: None)
    stats = {
        "type": "settings", "src": src_suffix, "dst": dst_suffix,
        "found": 0, "updated": 0, "inserted": 0,
        "skipped_market": 0, "skipped_same": 0, "dry_run": dry_run,
    }
    if not src_suffix or not dst_suffix:
        log("  ! пустой суффикс — шаг пропущен")
        return stats

    wanted = set(market_ids) if market_ids else None
    examples = []
    con = _db_connect(db_path, dry_run)
    try:
        rows = con.execute(
            "SELECT Id, ApiKey, ExchangeId, MarketId, SettingsSet, Ticker "
            "FROM OrderBookSettings WHERE Ticker LIKE ? ORDER BY MarketId, Ticker",
            (f"%{src_suffix}",),
        ).fetchall()

        targets = []
        for r in rows:
            ticker = r["Ticker"] or ""
            if not ticker.lower().endswith(src_suffix.lower()):
                continue
            market_id = r["MarketId"]
            if wanted is not None and market_id not in wanted:
                stats["skipped_market"] += 1
                continue
            dst_ticker = _swap_suffix(ticker, src_suffix, dst_suffix)
            if dst_ticker.lower() == ticker.lower():
                stats["skipped_same"] += 1
                continue
            targets.append((r, ticker, dst_ticker))

        stats["found"] = len(targets)
        for idx, (r, ticker, dst_ticker) in enumerate(targets):
            market_id = r["MarketId"]
            existing = con.execute(
                "SELECT Id FROM OrderBookSettings WHERE Ticker = ? COLLATE NOCASE AND MarketId = ?",
                (dst_ticker, market_id),
            ).fetchone()

            if verbose:
                action = "UPDATE" if existing else "INSERT"
                examples.append(f"    {action} {ticker} -> {dst_ticker} (MarketId={market_id}, src row Id={r['Id']})")

            if dry_run:
                if existing:
                    stats["updated"] += 1
                else:
                    stats["inserted"] += 1
                continue

            if existing:
                con.execute(
                    "UPDATE OrderBookSettings SET SettingsSet = ? WHERE Id = ?",
                    (r["SettingsSet"], existing["Id"]),
                )
                stats["updated"] += 1
            else:
                con.execute(
                    "INSERT INTO OrderBookSettings (ApiKey, ExchangeId, IsDefault, MarketId, SettingsSet, Ticker) "
                    "VALUES (?, ?, 0, ?, ?, ?)",
                    (r["ApiKey"], r["ExchangeId"], market_id, r["SettingsSet"], dst_ticker),
                )
                stats["inserted"] += 1

        if not dry_run:
            con.commit()
    finally:
        con.close()

    for line in examples[:max_examples]:
        log(line)
    if verbose and len(examples) > max_examples:
        log(f"    ... и ещё {len(examples) - max_examples} случаев")
    log(
        f"  settings {src_suffix} -> {dst_suffix}: найдено {stats['found']}, "
        f"обновлено {stats['updated']}, вставлено {stats['inserted']}, "
        f"вне рынка {stats['skipped_market']}"
        + (" [DRY-RUN, не записано]" if dry_run else " [записано]")
    )
    return stats


# ---------------------------------------------------------------------------
# БД: BindingTypes (Id -> Name)
# ---------------------------------------------------------------------------

def load_binding_names(db_path: str) -> dict:
    con = _db_connect(db_path, dry_run=True)
    try:
        return {row["Id"]: row["Name"] for row in con.execute("SELECT Id, Name FROM BindingTypes")}
    finally:
        con.close()


# ---------------------------------------------------------------------------
# UI: переключение стаканов
# ---------------------------------------------------------------------------

def switch_tickers(api: MetaScalpAPI, src_suffix: str, dst_suffix: str,
                   db_path: str = None, binding_names=None,
                   market_ids=None, dry_run: bool = False,
                   log=None, verbose: bool = True, max_examples: int = 8) -> dict:
    """
    Переключает стаканы в UI MetaScalp:
      - документы берутся из GET /api/ui/state (дедуп по (linkNumber, ticker));
      - linkNumber = 1 ("Active window") и None пропускаются;
      - имя binding берётся из таблицы BindingTypes (Id = linkNumber -> Name);
      - Exchange/Market берутся из GET /api/connections по connectionId документа;
      - POST /api/change-ticker {"Exchange":..,"Market":..,"Ticker":..,"Binding":..}.
    """
    log = log or (lambda m: None)
    stats = {
        "type": "switch", "src": src_suffix, "dst": dst_suffix,
        "documents": 0, "planned": 0, "posted": 0, "ok": 0, "failed": 0,
        "skipped_binding": 0, "skipped_market": 0, "dry_run": dry_run,
        # пред-проверка наличия целевого тикера на connection
        "connections_checked": 0, "ticker_checked": 0,
        "skipped_no_ticker": 0, "skipped_no_ticker_list": [],
    }

    state = api.get("/api/ui/state")
    connections = api.get("/api/connections").get("connections", [])
    conn_by_id = {c.get("Id"): c for c in connections}
    bindings = load_binding_names(db_path) if db_path else {}

    docs = {}
    for window in state.get("windows", []):
        for tab in window.get("tabs", []):
            for doc in tab.get("documents", []):
                link_number = doc.get("linkNumber")
                ticker = doc.get("ticker")
                if link_number is None or link_number == 1:
                    continue
                if not ticker or not ticker.lower().endswith(src_suffix.lower()):
                    continue
                key = (link_number, ticker)
                if key in docs:
                    continue
                docs[key] = doc

    stats["documents"] = len(docs)
    wanted_types = None
    if market_ids:
        wanted_types = {MARKET_ID_TO_TYPE[m] for m in market_ids if m in MARKET_ID_TO_TYPE}

    wanted_bindings = set(binding_names) if binding_names else None
    examples = []

    # Кэш тикеров по connectionId: GET /api/connections/{id}/tickers делается один раз на connection.
    ticker_cache = {}

    def connection_tickers(conn_id):
        """Множество имён тикеров connection (нижний регистр) или None, если получить не удалось."""
        if conn_id in ticker_cache:
            return ticker_cache[conn_id]
        try:
            payload = api.get(f"/api/connections/{conn_id}/tickers")
        except TransportError as exc:
            log(f"    ! проверка тикеров: GET /api/connections/{conn_id}/tickers не удалась "
                f"({exc}) — проверку для этой connection пропускаем")
            ticker_cache[conn_id] = None
            return None
        if isinstance(payload, dict):
            items = payload.get("tickers") or payload.get("Tickers") or []
        elif isinstance(payload, list):
            items = payload
        else:
            items = []
        names = set()
        for item in items:
            if isinstance(item, dict):
                name = item.get("Name") or item.get("name") or item.get("Ticker") or item.get("ticker")
            else:
                name = item
            if name:
                names.add(str(name).strip().lower())
        ticker_cache[conn_id] = names
        stats["connections_checked"] += 1
        return names

    for (link_number, ticker), doc in sorted(docs.items()):
        binding = bindings.get(link_number)
        if not binding:
            stats["skipped_binding"] += 1
            examples.append(f"    SKIP linkNumber={link_number} {ticker}: binding не найден в BindingTypes")
            continue
        if wanted_bindings and binding not in wanted_bindings:
            stats["skipped_binding"] += 1
            continue

        conn = conn_by_id.get(doc.get("connectionId"))
        if not conn:
            stats["skipped_market"] += 1
            examples.append(f"    SKIP linkNumber={link_number} {ticker}: connection {doc.get('connectionId')} не найден")
            continue
        market_type = conn.get("MarketType")
        if wanted_types and market_type not in wanted_types:
            stats["skipped_market"] += 1
            continue

        dst_ticker = _swap_suffix(ticker, src_suffix, dst_suffix)

        # Пред-проверка: тикер должен существовать на этой connection, иначе POST бессмысленен.
        available = connection_tickers(conn.get("Id") or doc.get("connectionId"))
        if available is None:
            examples.append(f"    linkNumber={link_number} {ticker}: проверка тикеров недоступна, POST пропускаем на свой риск")
        else:
            stats["ticker_checked"] += 1
            if dst_ticker.lower() not in available:
                stats["skipped_no_ticker"] += 1
                stats["skipped_no_ticker_list"].append(dst_ticker)
                examples.append(
                    f"    SKIP linkNumber={link_number}: пропущен: тикер {dst_ticker} "
                    f"нет на connection {conn.get('Id') or doc.get('connectionId')}"
                )
                continue

        body = {
            "Exchange": conn.get("ExchangeId"),
            "Market": market_type,
            "Ticker": dst_ticker,
            "Binding": binding,
        }
        stats["planned"] += 1
        examples.append(f"    {'DRY' if dry_run else 'POST'} /api/change-ticker "
                        f"linkNumber={link_number} binding={binding} {ticker} -> {dst_ticker} "
                        f"(Exchange={body['Exchange']}, Market={body['Market']})")

        if dry_run:
            continue

        status, payload = api.post("/api/change-ticker", body)
        stats["posted"] += 1
        if 200 <= status < 300:
            stats["ok"] += 1
            log(f"    OK {binding}: {ticker} -> {dst_ticker} {payload}")
        else:
            stats["failed"] += 1
            log(f"    ERROR {binding}: {ticker} -> {dst_ticker} HTTP {status}: {payload}")

    for line in examples[:max_examples]:
        log(line)
    if verbose and len(examples) > max_examples:
        log(f"    ... и ещё {len(examples) - max_examples} стаканов")
    log(
        f"  switch {src_suffix} -> {dst_suffix}: документов {stats['documents']}, "
        f"планов {stats['planned']}, отправлено {stats['posted']}, ok {stats['ok']}, "
        f"ошибок {stats['failed']}, пропущено(binding/рынок) {stats['skipped_binding']}/{stats['skipped_market']}, "
        f"проверка тикеров: проверено {stats['ticker_checked']} (connections {stats['connections_checked']}), "
        f"пропущено(нет тикера) {stats['skipped_no_ticker']}"
        + (" [DRY-RUN, POST не отправлялся]" if dry_run else "")
    )
    return stats


# ---------------------------------------------------------------------------
# Резервная копия
# ---------------------------------------------------------------------------

def make_backup(db_path: str, log=None) -> str:
    log = log or (lambda m: None)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    dst = f"{db_path}_backup_{ts}.db"
    shutil.copy2(db_path, dst)
    log(f"Резервная копия: {dst} ({os.path.getsize(dst)} байт)")
    return dst


# ---------------------------------------------------------------------------
# Ролл (последовательность шагов)
# ---------------------------------------------------------------------------

def run_roll(db_path: str, steps, dry_run: bool, backup: bool,
             api: MetaScalpAPI = None, log=None, verbose: bool = True) -> list:
    log = log or (lambda m: None)
    results = []

    has_writes = (not dry_run) and any(s.get("type") == "settings" for s in steps)
    if backup and has_writes:
        make_backup(db_path, log)

    for i, step in enumerate(steps, 1):
        kind = step.get("type")
        src = step.get("src")
        dst = step.get("dst")
        markets = step.get("markets")
        log(f"Шаг {i}: {kind} {src} -> {dst} рынки={markets or 'все'}")
        if kind == "settings":
            results.append(copy_settings(
                db_path, src, dst, market_ids=markets, dry_run=dry_run,
                log=log, verbose=verbose, max_examples=6 if verbose else 0))
        elif kind == "switch":
            if api is None:
                api = MetaScalpAPI(log=log)
                api.discover_port()
            results.append(switch_tickers(
                api, src, dst, db_path=db_path,
                binding_names=step.get("bindings"), market_ids=markets,
                dry_run=dry_run, log=log, verbose=verbose, max_examples=6 if verbose else 0))
        else:
            log(f"  ! неизвестный тип шага {kind!r} — пропущен")
    return results


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args(argv=None):
    p = argparse.ArgumentParser(
        description="Ролл стаканов MetaScalp: копирование настроек + смена тикеров через API.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--no-gui", action="store_true", help="без GUI, только консоль")
    p.add_argument("--dry-run", action="store_true", help="ничего не писать в БД и не отправлять POST")
    p.add_argument("--db", default=DEFAULT_DB, help="путь к MetaScalp.db")
    p.add_argument("--port", type=int, default=None, help="порт API (иначе авто-поиск 17845..17855)")
    p.add_argument("--timeout", type=float, default=10.0, help="таймаут HTTP-запросов, секунд")
    p.add_argument("--markets", default="59", help="фильтр рынков: 58=Stock, 59=Futures, 60=Currency ('all' = все)")
    p.add_argument("--src", default=None, help="суффикс-источник (одна пара вместо пресета)")
    p.add_argument("--dst", default=None, help="суффикс-цель (одна пара вместо пресета)")
    p.add_argument("--steps", default=None, help='JSON-массив шагов, например [{"type":"settings","src":"3.27","dst":"6.27","markets":[59]}]')
    p.add_argument("--bindings", default=None, help="фильтр binding имён для switch (через запятую)")
    p.add_argument("--no-backup", action="store_true", help="не делать резервную копию перед записью")
    p.add_argument("--exit-after", type=float, default=0.0,
                   help="GUI: автоматически закрыть окно через N секунд (0 = не закрывать)")
    p.add_argument("--summary", action="store_true", help="только итоги, без перечисления случаев")
    return p.parse_args(argv)


def _parse_markets(value):
    if not value or value.lower() == "all":
        return None
    out = []
    for part in str(value).split(","):
        part = part.strip()
        if not part:
            continue
        m = int(part)
        if m not in MARKET_IDS:
            raise ValueError(f"неизвестный рынок {m} (допустимо 58/59/60)")
        out.append(m)
    return out or None


def cli_main(args) -> int:
    def log(msg):
        print(msg)

    try:
        markets = _parse_markets(args.markets)
    except ValueError as exc:
        print(f"Ошибка: {exc}")
        return 2

    if args.steps:
        steps = json.loads(args.steps)
    elif args.src and args.dst:
        steps = [
            {"type": "settings", "src": args.src, "dst": args.dst, "markets": markets},
            {"type": "switch", "src": args.src, "dst": args.dst, "markets": markets},
        ]
    else:
        steps = [dict(s) for s in DEFAULT_STEPS]
        if markets is not None:
            for s in steps:
                s["markets"] = markets

    api = MetaScalpAPI(timeout=args.timeout, log=log)
    if args.port:
        api.port = args.port
        api.ports = [args.port]

    binding_names = [b.strip() for b in args.bindings.split(",")] if args.bindings else None
    if binding_names:
        for s in steps:
            if s.get("type") == "switch":
                s["bindings"] = binding_names

    print(f"База:   {args.db}")
    print(f"Режим:  {'DRY-RUN (только чтение)' if args.dry_run else 'ЗАПИСЬ'}")
    print(f"Рынки:  {', '.join(f'{m} ({MARKET_IDS[m]})' for m in markets) if markets else 'все'}")
    print(f"Шаги:   {len(steps)}")

    results = run_roll(
        args.db, steps, dry_run=args.dry_run, backup=not args.no_backup,
        api=api, log=log, verbose=not args.summary,
    )

    print("Итог:")
    for r in results:
        if r["type"] == "settings":
            print(f"  {r['src']} -> {r['dst']}: найдено {r['found']}, обновлено {r['updated']}, вставлено {r['inserted']}")
        else:
            print(f"  {r['src']} -> {r['dst']}: документов {r['documents']}, планов {r['planned']}, ok {r['ok']}, ошибок {r['failed']}")
            passed = r["ticker_checked"] - r["skipped_no_ticker"]
            print(f"    проверка тикеров: проверено {r['ticker_checked']} стаканов "
                  f"(connections {r['connections_checked']}), прошли {passed}, "
                  f"пропущено {r['skipped_no_ticker']}")
            for name in r["skipped_no_ticker_list"][:5]:
                print(f"      пропущен: {name}")
    return 0


# ---------------------------------------------------------------------------
# GUI (tkinter)
# ---------------------------------------------------------------------------

def gui_main(args) -> int:
    import tkinter as tk
    from tkinter import ttk

    log_q = queue.Queue()

    def log(msg):
        print(msg)
        log_q.put(msg)

    root = tk.Tk()
    root.title("MetaScalp ticker roll")
    root.geometry("900x720")

    frm = ttk.Frame(root, padding=10)
    frm.pack(fill="both", expand=True)

    # --- База и флаги ---
    row1 = ttk.Frame(frm)
    row1.pack(fill="x")
    ttk.Label(row1, text="База:").pack(side="left")
    db_var = tk.StringVar(value=args.db)
    db_entry = ttk.Entry(row1, textvariable=db_var, width=60)
    db_entry.pack(side="left", fill="x", expand=True)

    dry_var = tk.BooleanVar(value=True)
    backup_var = tk.BooleanVar(value=True)
    ttk.Checkbutton(row1, text="Dry-run", variable=dry_var).pack(side="left", padx=8)
    ttk.Checkbutton(row1, text="Резервная копия", variable=backup_var).pack(side="left")

    # --- Рынки ---
    row2 = ttk.Frame(frm)
    row2.pack(fill="x", pady=6)
    ttk.Label(row2, text="Рынки:").pack(side="left")
    market_vars = {}
    for mid, name in MARKET_IDS.items():
        v = tk.BooleanVar(value=(mid == 59))
        market_vars[mid] = v
        ttk.Checkbutton(row2, text=f"{mid} {name}", variable=v).pack(side="left", padx=6)

    # --- Шаги ---
    row3 = ttk.LabelFrame(frm, text="Шаги ролла", padding=6)
    row3.pack(fill="both", expand=False, pady=6)

    tree = ttk.Treeview(row3, columns=("type", "src", "dst", "markets"),
                        show="headings", height=6)
    for col, w in (("type", 80), ("src", 80), ("dst", 80), ("markets", 120)):
        tree.heading(col, text=col)
        tree.column(col, width=w)
    tree.pack(fill="both", expand=True)

    for s in DEFAULT_STEPS:
        tree.insert("", "end", values=(s["type"], s["src"], s["dst"], ",".join(map(str, s["markets"]))))

    add_row = ttk.Frame(row3)
    add_row.pack(fill="x", pady=6)
    type_var = tk.StringVar(value="settings")
    src_var = tk.StringVar(value="3.27")
    dst_var = tk.StringVar(value="6.27")
    mk_var = tk.StringVar(value="59")
    ttk.Label(add_row, text="Тип").pack(side="left")
    ttk.Combobox(add_row, textvariable=type_var, values=["settings", "switch"], width=9).pack(side="left")
    ttk.Label(add_row, text="Src").pack(side="left", padx=6)
    ttk.Entry(add_row, textvariable=src_var, width=8).pack(side="left")
    ttk.Label(add_row, text="Dst").pack(side="left", padx=6)
    ttk.Entry(add_row, textvariable=dst_var, width=8).pack(side="left")
    ttk.Label(add_row, text="Рынки").pack(side="left", padx=6)
    ttk.Entry(add_row, textvariable=mk_var, width=10).pack(side="left")
    def add_step():
        tree.insert("", "end", values=(type_var.get().strip(), src_var.get().strip(),
                                       dst_var.get().strip(), mk_var.get().strip()))

    def remove_step():
        sel = tree.selection()
        if sel:
            tree.delete(sel[0])

    ttk.Button(add_row, text="Добавить шаг", command=add_step).pack(side="left", padx=6)
    ttk.Button(add_row, text="Удалить выбранный", command=remove_step).pack(side="left")


    # --- Лог ---
    log_box = tk.Text(frm, height=18, wrap="none")
    log_box.pack(fill="both", expand=True, pady=6)

    def drain():
        while not log_q.empty():
            log_box.insert("end", log_q.get() + "\n")
        root.after(200, drain)

    root.after(200, drain)

    def collect_steps():
        steps = []
        for item in tree.get_children():
            t, src, dst, mk = tree.item(item)["values"]
            markets = [int(x) for x in str(mk).split(",") if x.strip()]
            steps.append({"type": str(t), "src": str(src), "dst": str(dst), "markets": markets})
        return steps

    status_var = tk.StringVar(value="Готово к запуску")
    ttk.Label(frm, textvariable=status_var).pack(fill="x")

    def run():
        steps = collect_steps()
        status_var.set("Выполняется...")
        def worker():
            try:
                api = MetaScalpAPI(timeout=args.timeout, log=log)
                if args.port:
                    api.port = args.port
                    api.ports = [args.port]
                res = run_roll(db_var.get(), steps, dry_run=dry_var.get(),
                               backup=backup_var.get(), api=api, log=log)
                status_var.set(f"Завершено: {len(steps)} шагов")
            except Exception as exc:
                log(f"ОШИБКА: {exc}")
                status_var.set("Ошибка")
        threading.Thread(target=worker, daemon=True).start()

    ttk.Button(frm, text="Выполнить", command=run).pack(fill="x", pady=6)

    exit_after = getattr(args, "exit_after", 0) or 0
    if exit_after > 0:
        log(f"GUI: авто-закрытие окна через {exit_after} секунд (--exit-after)")
        root.after(int(exit_after * 1000), root.destroy)

    root.mainloop()
    return 0


def main() -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass
    args = parse_args()
    if args.no_gui:
        return cli_main(args)
    try:
        return gui_main(args)
    except ImportError:
        print("tkinter недоступен — используй --no-gui", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
