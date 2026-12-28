"""NJT rail arrivals — fetches real-time schedule data from NJT API V2.

Uses the JSON-returning endpoints getTrainStopList and getTrainSchedule documented at
https://developer.njtransit.com/registration/files/NJTRANSIT_RailData_API_V2.pdf.

Memory policy: no more than BATCH_SIZE dicts are held in process memory at any one time.
All iteration uses generators; DB inserts are batched at BATCH_SIZE.
"""

import logging
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Iterator

from sqlalchemy import delete, insert, select, text

from db import get_conn, njt_arrivals_table, njt_stops_table
from transit_general import (
    ARRIVALS_DISPLAY_LIMIT, BATCH_SIZE, NJT_GTFSRT_BASE,
    _batched, _fetch_json_post, _NJT_LINE_IDS, _njt_token,
)

logger = logging.getLogger('njt_arrivals_log')
logger.setLevel(logging.INFO)
logger.propagate = False  # don't bubble to root, so other modules' loggers are unaffected

_REFRESH_LOCK = threading.Lock()
_STOPS_REFRESH_INTERVAL = 24 * 60 * 60
_MAX_LINE_WORKERS = 5


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _stops_fresh() -> bool:
    with get_conn() as conn:
        row = conn.execute(
            select(njt_stops_table.c.stop_id)
            .where(njt_stops_table.c.fetched_at > text("NOW() - INTERVAL '24 hours'"))
            .limit(1)
        ).first()
    fresh = row is not None
    logger.info("NJT stop freshness checked: fresh=%s", fresh)
    return fresh


def _parse_line_rows(trainline: str, token: str) -> list[dict]:
    started = time.monotonic()
    rows = list(_parse_njt_arrivals_for_line(trainline, token))
    logger.info("NJT line parsed: line=%s rows=%d elapsed=%.3fs", trainline, len(rows), time.monotonic() - started)
    return rows


def _load_njt_line_rows(token: str) -> tuple[list[dict], int, int]:
    rows: list[dict] = []
    succeeded = 0
    failed = 0
    with ThreadPoolExecutor(max_workers=_MAX_LINE_WORKERS) as executor:
        futures = {executor.submit(_parse_line_rows, line, token): line for line in _NJT_LINE_IDS}
        for future in as_completed(futures):
            line = futures[future]
            try:
                line_rows = future.result()
            except Exception:
                failed += 1
                logger.exception("NJT line refresh failed: line=%s", line)
                continue
            succeeded += 1
            rows.extend(line_rows)
    logger.info("NJT lines loaded: succeeded=%d failed=%d rows=%d", succeeded, failed, len(rows))
    return rows, succeeded, failed

    """Attach a FileHandler to the njt_arrivals_log logger.

    Intended to be called once at app startup (e.g. from routes._fast_startup),
    not at import time. Attaching at import can raise PermissionError on
    read-only filesystems (e.g. a Docker container where the CWD is read-only)
    and crash the backend before its healthcheck can succeed. By the time the
    lifespan hook fires, the filesystem is known-good.

    OSError on open is swallowed into a stderr message so a broken log path
    never blocks startup or breaks the healthcheck.
    """
    log_path = os.getenv("NJT_LOG_PATH", "njt_arrivals.log")
    try:
        handler = logging.FileHandler(log_path)
        handler.setFormatter(logging.Formatter(
            "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
        ))
        logger.addHandler(handler)
    except OSError as e:
        sys.stderr.write(f"[njt_arrivals] could not open {log_path}: {e}\n")


# ---------------------------------------------------------------------------
# Stop metadata refresh
# ---------------------------------------------------------------------------

def _parse_njt_stops(token: str | None = None) -> Iterator[dict]:
    """Yield stop_id → name + line_ids rows from getTrainStopList."""
    started = time.monotonic()
    token = token if token is not None else _njt_token()
    if not token:
        logger.warning("NJT stop parsing skipped: no token")
        return
    payload = _fetch_json_post(
        f"{NJT_GTFSRT_BASE}/getTrainStopList",
        {"token": token},
    )
    if not payload:
        logger.error("NJT stop list fetch failed")
        return
    stops = payload if isinstance(payload, list) else (
        payload.get("STOPS") or payload.get("stops") or payload.get("TrainStops") or []
    )
    logger.info("NJT stop list fetched: count=%d", len(stops))
    for row in stops:
        if not isinstance(row, dict):
            continue
        sid = (
            row.get("STATION_ID") or row.get("station_id") or row.get("stop_id")
            or row.get("StopId") or ""
        )
        name = (
            row.get("STATIONNAME") or row.get("station_name") or row.get("name")
            or row.get("StopName") or ""
        )
        if not sid:
            continue
        raw_lines = (
            row.get("TRAINLINE") or row.get("trainline") or row.get("line_ids")
            or row.get("Lines") or ""
        )
        line_ids = (
            [s.strip() for s in raw_lines.split(",") if s.strip()]
            if isinstance(raw_lines, str) else [str(s) for s in raw_lines]
        )
        yield {"stop_id": sid, "name": name, "line_ids": line_ids}
    logger.info("NJT stop parsing complete: elapsed=%.3fs", time.monotonic() - started)


def _refresh_njt_stops(token: str | None = None) -> bool:
    """Replace stop metadata only after a complete successful fetch."""
    started = time.monotonic()
    rows = list(_parse_njt_stops(token))
    if not rows:
        logger.error("NJT stop refresh aborted: no rows fetched")
        return False
    with get_conn() as conn:
        conn.execute(delete(njt_stops_table))
        for batch in _batched(iter(rows)):
            conn.execute(insert(njt_stops_table), batch)
    logger.info("NJT stops refreshed: rows=%d elapsed=%.3fs", len(rows), time.monotonic() - started)
    return True
def _parse_njt_arrivals_for_line(trainline: str, token: str) -> Iterator[dict]:
    """Yield scheduled train-stop rows for one NJT train line."""
    full_name = _NJT_LINE_IDS.get(trainline, trainline)
    started = time.monotonic()
    try:
        payload = _fetch_json_post(
            f"{NJT_GTFSRT_BASE}/getTrainSchedule",
            {"token": token, "trainline": trainline},
            timeout=15,
        )
    except Exception:
        logger.exception("NJT train schedule request failed: line=%s", full_name)
        return
    if not payload:
        logger.error("NJT train schedule fetch returned no payload: line=%s", full_name)
        return
    items = payload if isinstance(payload, list) else (
        payload.get("ITEMS") or payload.get("items") or payload.get("TRAINS")
        or payload.get("trains") or []
    )
    logger.info("NJT train schedule fetched: line=%s items=%d", full_name, len(items))
    for item in items:
        if not isinstance(item, dict):
            continue
        train_id = item.get("TRAIN_ID") or item.get("train_id") or ""
        origin = item.get("ORIGIN") or item.get("origin") or item.get("FromStation") or ""
        destination = item.get("DESTINATION") or item.get("destination") or item.get("ToStation") or ""
        station = item.get("STATION") or item.get("station") or item.get("Station") or origin
        headsign = item.get("HEADSIGN") or item.get("headsign") or item.get("Headsign") or ""
        track = item.get("TRACK") or item.get("track") or item.get("Track") or ""
        status = item.get("STATUS") or item.get("status") or item.get("TrainStatus") or ""
        dep_raw = item.get("DEPARTURE_TIME") or item.get("departure_time") or item.get("ScheduledDeparture") or 0
        arr_raw = item.get("ARRIVAL_TIME") or item.get("arrival_time") or item.get("ScheduledArrival") or 0
        try:
            departure_time = int(dep_raw) if dep_raw else 0
        except (TypeError, ValueError):
            departure_time = 0
        try:
            arrival_time = int(arr_raw) if arr_raw else 0
        except (TypeError, ValueError):
            arrival_time = 0
        yield {"train_id": train_id, "route_id": trainline, "line_full_name": full_name,
               "origin": origin, "destination": destination, "station": station,
               "departure_time": departure_time, "arrival_time": arrival_time,
               "headsign": headsign, "track": track, "status": status}
    logger.info("NJT train schedule parsed: line=%s elapsed=%.3fs", full_name, time.monotonic() - started)


def parse_njt_arrivals(trainline: str) -> Iterator[dict]:
    """Yield scheduled train-stop rows for the requested NJT train line."""
    token = _njt_token()
    if not token:
        logger.warning("NJT arrival parsing skipped: no token")
        return
    yield from _parse_njt_arrivals_for_line(trainline, token)


# Kept for callers that used the previous private parser name.
def _parse_njt_arrivals() -> Iterator[dict]:
    token = _njt_token()
    if not token:
        logger.warning("NJT arrival parsing skipped: no token")
        return
    for trainline in _NJT_LINE_IDS:
        yield from _parse_njt_arrivals_for_line(trainline, token)


def _njt_fresh() -> bool:
    with get_conn() as conn:
        row = conn.execute(
            select(njt_arrivals_table.c.id)
            .where(njt_arrivals_table.c.fetched_at > text("NOW() - INTERVAL '180 seconds'"))
            .limit(1)
        ).first()
    fresh = row is not None
    logger.info("NJT arrival freshness checked: fresh=%s", fresh)
    return fresh


def refresh_njt_arrivals() -> bool:
    if not _REFRESH_LOCK.acquire(blocking=False):
        logger.info("NJT arrival refresh skipped: another refresh is in progress")
        return False
    started = time.monotonic()
    try:
        token = _njt_token()
        if not token:
            logger.error("NJT arrival refresh skipped: no credentials configured")
            return False
        if not _stops_fresh():
            _refresh_njt_stops(token)
        rows, succeeded, failed = _load_njt_line_rows(token)
        if failed or succeeded == 0 or not rows:
            logger.error("NJT arrival refresh aborted: succeeded=%d failed=%d rows=%d", succeeded, failed, len(rows))
            return False
        with get_conn() as conn:
            conn.execute(delete(njt_arrivals_table))
            for batch in _batched(iter(rows)):
                conn.execute(insert(njt_arrivals_table), batch)
        logger.info("NJT arrivals refreshed: rows=%d elapsed=%.3fs", len(rows), time.monotonic() - started)
        return True
    except Exception:
        logger.exception("NJT arrival refresh failed")
        return False
    finally:
        _REFRESH_LOCK.release()


def fetch_njt_schedules(
    origin: str = "",
    destination: str = "",
    route_id: str = "",
    limit: int = ARRIVALS_DISPLAY_LIMIT,
    offset: int = 0,
) -> dict:
    limit = min(limit, ARRIVALS_DISPLAY_LIMIT)
    if not _njt_fresh():
        refresh_njt_arrivals()
    now = int(time.time())
    stmt = (
        select(njt_arrivals_table)
        .where(njt_arrivals_table.c.departure_time >= now - 300)
        .order_by(njt_arrivals_table.c.departure_time)
    )
    if origin:
        stmt = stmt.where(njt_arrivals_table.c.station.ilike(f"%{origin}%"))
    if destination:
        stmt = stmt.where(njt_arrivals_table.c.destination.ilike(f"%{destination}%"))
    if route_id:
        stmt = stmt.where(
            (njt_arrivals_table.c.route_id.ilike(f"%{route_id}%"))
            | (njt_arrivals_table.c.line_full_name.ilike(f"%{route_id}%"))
        )
    stmt = stmt.limit(limit).offset(offset)
    with get_conn() as conn:
        rows = [dict(row) for row in conn.execute(stmt).mappings().fetchall()]
        latest = conn.execute(
            select(njt_arrivals_table.c.fetched_at)
            .order_by(njt_arrivals_table.c.fetched_at.desc())
            .limit(1)
        ).scalar()
    status = "ok" if rows else ("empty" if latest is not None else "error")
    logger.info("NJT schedule query: origin=%r destination=%r route=%r rows=%d status=%s", origin, destination, route_id, len(rows), status)
    return {"schedules": rows, "status": status, "last_refresh_at": latest.isoformat() if latest else None}
