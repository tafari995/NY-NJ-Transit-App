"""
Shared utilities for the transit data layer.

Contains config constants, static reference data, HTTP helpers, GTFS loading,
name resolution, and station/line listing functions used by all arrivals and
alerts modules.

Memory policy: no more than BATCH_SIZE dicts are held in process memory at
any one time. All iteration uses generators; DB inserts are batched at BATCH_SIZE.
"""

import csv
import io
import json
import os
import threading
import time
import zipfile
from functools import lru_cache
from pathlib import Path
from typing import Iterator

import httpx
from google.transit import gtfs_realtime_pb2
from sqlalchemy import delete, func, insert, or_, select

import db
from db import get_conn, gtfs_routes_table, gtfs_stops_table

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

BATCH_SIZE = 10
LINES_PAGE_SIZE = 50  # higher cap for line/route listings (many agencies have 24+ lines)
ARRIVALS_DISPLAY_LIMIT = 20

# Maps each MTA subway route_id to the GTFS-RT feed key that carries it.
SUBWAY_FEED_ROUTES: dict[str, str] = {
    "1": "subway_1234567", "2": "subway_1234567", "3": "subway_1234567",
    "4": "subway_1234567", "5": "subway_1234567", "6": "subway_1234567",
    "6X": "subway_1234567", "7": "subway_1234567", "7X": "subway_1234567",
    "GS": "subway_1234567",
    "A": "subway_ace", "C": "subway_ace", "E": "subway_ace",
    "B": "subway_bdfm", "D": "subway_bdfm", "F": "subway_bdfm",
    "FX": "subway_bdfm", "M": "subway_bdfm", "FS": "subway_bdfm",
    "G": "subway_g",
    "J": "subway_jz", "Z": "subway_jz",
    "L": "subway_l",
    "N": "subway_nqrw", "Q": "subway_nqrw", "R": "subway_nqrw", "W": "subway_nqrw",
    "H": "subway_sir", "SIR": "subway_sir",
}

_DATA = Path(__file__).parent / "data"


# ---------------------------------------------------------------------------
# Static reference data (loaded once from JSON at import time)
# ---------------------------------------------------------------------------

def _load_json(name: str):
    with open(_DATA / name) as f:
        return json.load(f)


_API_FEEDS: dict = _load_json("api_feeds.json")
_ENUMS: dict = _load_json("alert_enums.json")
_ALERT_CAUSE: dict[str, str] = _ENUMS["cause"]
_ALERT_EFFECT: dict[str, str] = _ENUMS["effect"]
_AGENCY_NAMES: dict[str, str] = _ENUMS["agency_names"]

_PATH_STATIONS: dict[str, str] = _load_json("path_stations.json")
_PATH_ROUTES: dict[str, dict] = _load_json("path_routes.json")
_NJT_LINES: dict[str, dict] = _load_json("njtransit_lines.json")
_NJT_STATIONS: list[str] = sorted(
    {s for info in _NJT_LINES.values() for s in info["major_stations"]}
)

MTA_ALERTS_URL: str = _API_FEEDS["mta_alerts"]
MTA_TRIP_FEEDS: dict[str, str] = _API_FEEDS["mta_trips"]
MTA_STATIC_GTFS_URLS: dict[str, str] = _API_FEEDS["mta_static_gtfs"]
PATH_GTFSRT_URL: str = _API_FEEDS["path_gtfsrt"]
NJT_GTFSRT_BASE: str = _API_FEEDS["njt_realtime_trains"]


# ---------------------------------------------------------------------------
# Internal utilities
# ---------------------------------------------------------------------------

def _batched(it: Iterator, n: int = BATCH_SIZE) -> Iterator[list]:
    """Yield successive lists of at most n items from an iterator."""
    batch: list = []
    for item in it:
        batch.append(item)
        if len(batch) >= n:
            yield batch
            batch = []
    if batch:
        yield batch


def _stream_csv(content: bytes) -> Iterator[dict]:
    """Yield rows from a GTFS CSV one at a time without building a list."""
    reader = csv.DictReader(io.StringIO(content.decode("utf-8-sig")))
    yield from reader


def _fetch_bytes(url: str, headers: dict | None = None, timeout: int = 30) -> bytes | None:
    try:
        with httpx.Client(timeout=timeout) as client:
            resp = client.get(url, headers=headers or {})
            resp.raise_for_status()
            return resp.content
    except Exception as e:
        print(f"[transit_general] fetch failed {url}: {e}")
        return None


def _fetch_protobuf(url: str, headers: dict | None = None) -> "gtfs_realtime_pb2.FeedMessage | None":
    raw = _fetch_bytes(url, headers=headers, timeout=15)
    if not raw:
        return None
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(raw)
    return feed


def _fetch_bytes_post(url: str, data: dict, timeout: int = 30) -> bytes | None:
    try:
        with httpx.Client(timeout=timeout) as client:
            resp = client.post(url, data=data)
            resp.raise_for_status()
            return resp.content
    except Exception as e:
        print(f"[transit_general] POST fetch failed {url}: {e}")
        return None


def _fetch_protobuf_post(url: str, data: dict) -> "gtfs_realtime_pb2.FeedMessage | None":
    raw = _fetch_bytes_post(url, data, timeout=15)
    if not raw:
        return None
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(raw)
    return feed


def _fetch_json_post(url: str, data: dict, timeout: int = 30) -> dict | list | None:
    """POST form-encoded data and return parsed JSON, or None on failure."""
    try:
        with httpx.Client(timeout=timeout) as client:
            resp = client.post(url, data=data)
            resp.raise_for_status()
            return resp.json()
    except Exception as e:
        print(f"[transit_general] JSON POST fetch failed {url}: {e}")
        return None


# Maps NJT API V2 short trainline codes (used by getTrainSchedule) to the full
# line names used as keys in _NJT_LINES. Northern Branch (NB) and Atlantic
# City (AC) are intentionally omitted — they have no real-time feed coverage.
_NJT_LINE_IDS: dict[str, str] = {
    "NEC": "Northeast Corridor",
    "NJCL": "North Jersey Coast",
    "RVL": "Raritan Valley",
    "M&E": "Morris & Essex",
    "MNBN": "Montclair-Boonton",
    "GLAD": "Gladstone",
    "ML": "Main Line",
    "BS": "Bergen County",
    "PVL": "Pascack Valley",
    "PJC": "Port Jervis",
    "PS": "Princeton Shuttle",
}


# NJT token cache — refreshed every NJT_TOKEN_TTL seconds
_NJT_TOKEN: dict[str, object] = {"token": "", "expires": 0.0}
_NJT_TOKEN_LOCK = threading.Lock()
NJT_TOKEN_TTL = 40 * 60  # conservative 20-minute lifetime


def _njt_token() -> str:
    """Return a live NJT session token, fetching a fresh one when needed."""
    now = time.time()
    with _NJT_TOKEN_LOCK:
        if _NJT_TOKEN["token"] and now < float(_NJT_TOKEN["expires"]):  # type: ignore[arg-type]
            return str(_NJT_TOKEN["token"])
    username = os.getenv("NJT_USERNAME", "")
    password = os.getenv("NJT_PASSWORD", "")
    if not username or not password:
        print("[transit_general] NJT_USERNAME / NJT_PASSWORD not set — NJT arrivals and alerts will be empty.")
        return ""
    try:
        with httpx.Client(timeout=15) as client:
            resp = client.post(
                f"{NJT_GTFSRT_BASE}/getToken",
                data={"username": username, "password": password},
            )
            if resp.status_code != 200:
                print(f"[transit_general] NJT getToken HTTP {resp.status_code}: {resp.text[:200]}")
                return ""
            token = resp.json().get("UserToken", "")
            if token:
                with _NJT_TOKEN_LOCK:
                    _NJT_TOKEN["token"] = token
                    _NJT_TOKEN["expires"] = time.time() + NJT_TOKEN_TTL
                return token
            print(f"[transit_general] NJT getToken returned no UserToken: {resp.text[:200]}")
    except Exception as e:
        print(f"[transit_general] NJT getToken failed: {e}")
    return ""


# ---------------------------------------------------------------------------
# Static GTFS → DB
# ---------------------------------------------------------------------------

def _build_stop_routes(zf: zipfile.ZipFile, names: list[str], agency: str) -> dict[str, list[str]]:
    """Return stop_id → sorted route short names, built from trips.txt + stop_times.txt.

    For subway, stop IDs in stop_times carry a trailing N/S direction suffix that is
    stripped so they match the parent-station IDs stored in stops.txt.
    """
    print(f"[transit_general] Building stop→route map for {agency} (may take a moment)...")

    route_short: dict[str, str] = {}
    if "routes.txt" in names:
        for row in _stream_csv(zf.read("routes.txt")):
            rid = row.get("route_id", "")
            sn = row.get("route_short_name", "") or row.get("route_long_name", "") or rid
            if rid:
                route_short[rid] = sn

    trip_route: dict[str, str] = {}
    if "trips.txt" in names:
        for row in _stream_csv(zf.read("trips.txt")):
            tid, rid = row.get("trip_id", ""), row.get("route_id", "")
            if tid and rid:
                trip_route[tid] = rid

    stop_routes: dict[str, set[str]] = {}
    if "stop_times.txt" in names:
        for row in _stream_csv(zf.read("stop_times.txt")):
            sid, tid = row.get("stop_id", ""), row.get("trip_id", "")
            if not sid or not tid:
                continue
            rid = trip_route.get(tid, "")
            if not rid:
                continue
            norm = sid.rstrip("NS") if agency == "subway" else sid
            stop_routes.setdefault(norm, set()).add(route_short.get(rid, rid))

    print(f"[transit_general] Stop→route map built: {len(stop_routes)} stops for {agency}.")
    return {k: sorted(v) for k, v in stop_routes.items()}


def _gtfs_loaded(agency: str) -> bool:
    with get_conn() as conn:
        row = conn.execute(
            select(gtfs_stops_table.c.stop_id)
            .where(gtfs_stops_table.c.agency == agency)
            .limit(1)
        ).first()
    return row is not None


def _load_gtfs_to_db(agency: str, zip_url: str) -> None:
    """Download a GTFS zip and stream its routes/stops into the DB."""
    if _gtfs_loaded(agency):
        print(f"[transit_general] GTFS already loaded for {agency}, skipping.")
        return

    print(f"[transit_general] Downloading GTFS for {agency}...")
    raw = _fetch_bytes(zip_url)
    if not raw:
        print(f"[transit_general] Could not download GTFS for {agency}.")
        return

    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            names = zf.namelist()

            def _route_rows() -> Iterator[dict]:
                for row in _stream_csv(zf.read("routes.txt")):
                    rid = row.get("route_id", "")
                    if rid:
                        yield {
                            "agency": agency,
                            "route_id": rid,
                            "short_name": row.get("route_short_name", ""),
                            "long_name": row.get("route_long_name", ""),
                            "color": row.get("route_color", ""),
                            "text_color": row.get("route_text_color", ""),
                        }

            def _stop_rows() -> Iterator[dict]:
                stop_route_map = _build_stop_routes(zf, names, agency)
                for row in _stream_csv(zf.read("stops.txt")):
                    sid = row.get("stop_id", "")
                    loc = row.get("location_type", "")
                    # "0"/missing = regular stop (LIRR, MNR); "1" = parent station (subway)
                    if sid and loc in ("0", "1", ""):
                        base_name = row.get("stop_name", "")
                        norm = sid.rstrip("NS") if agency == "subway" else sid
                        routes = stop_route_map.get(norm) or stop_route_map.get(sid)
                        name = f"{base_name} ({', '.join(routes)})" if routes else base_name
                        yield {
                            "agency": agency,
                            "stop_id": sid,
                            "name": name,
                            "lat": row.get("stop_lat", ""),
                            "lon": row.get("stop_lon", ""),
                        }

            with get_conn() as conn:
                # Clear any partial data from prior aborted loads before inserting.
                conn.execute(delete(gtfs_routes_table).where(gtfs_routes_table.c.agency == agency))
                conn.execute(delete(gtfs_stops_table).where(gtfs_stops_table.c.agency == agency))
                if "routes.txt" in names:
                    for batch in _batched(_route_rows()):
                        conn.execute(insert(gtfs_routes_table), batch)
                if "stops.txt" in names:
                    for batch in _batched(_stop_rows()):
                        conn.execute(insert(gtfs_stops_table), batch)

    except Exception as e:
        print(f"[transit_general] GTFS load failed for {agency}: {e}")
        return

    print(f"[transit_general] GTFS loaded for {agency}.")


def refresh_static_gtfs() -> None:
    """Load static GTFS for all MTA agencies (skips if already in DB)."""
    for agency, url in MTA_STATIC_GTFS_URLS.items():
        _load_gtfs_to_db(agency, url)


# ---------------------------------------------------------------------------
# Name resolution (DB-backed, LRU-cached per process)
# ---------------------------------------------------------------------------

@lru_cache(maxsize=256)
def get_stop_name(agency: str, stop_id: str) -> str:
    with get_conn() as conn:
        row = conn.execute(
            select(gtfs_stops_table.c.name)
            .where(gtfs_stops_table.c.agency == agency)
            .where(gtfs_stops_table.c.stop_id == stop_id)
        ).first()
    return row[0] if row else stop_id


@lru_cache(maxsize=128)
def get_route_name(agency: str, route_id: str) -> str:
    with get_conn() as conn:
        row = conn.execute(
            select(gtfs_routes_table.c.short_name, gtfs_routes_table.c.long_name)
            .where(gtfs_routes_table.c.agency == agency)
            .where(gtfs_routes_table.c.route_id == route_id)
        ).first()
    if row:
        return row[0] or row[1] or route_id
    return route_id


# ---------------------------------------------------------------------------
# Station / line listing
# ---------------------------------------------------------------------------

def get_stations(
    agency: str,
    limit: int = BATCH_SIZE,
    offset: int = 0,
    search: str = "",
    route_id: str = "",
) -> list[dict]:
    """Return a page of stations for the given agency, optionally filtered by route."""
    limit = min(limit, BATCH_SIZE)

    if agency == "path":
        items = sorted(_PATH_STATIONS.items(), key=lambda x: x[1])
        if route_id:
            route_stations = set(_PATH_ROUTES.get(route_id, {}).get("stations", []))
            if route_stations:
                items = [(sid, n) for sid, n in items if n in route_stations]
        if search:
            items = [(sid, n) for sid, n in items if search.lower() in n.lower()]
        page = items[offset : offset + limit]
        return [{"id": sid, "name": name} for sid, name in page]

    if agency == "njt":
        stations = _NJT_STATIONS
        if search:
            stations = [s for s in stations if search.lower() in s.lower()]
        page = stations[offset : offset + limit]
        return [{"id": s, "name": s} for s in page]

    if agency == "subway":
        # Subway stops are stored with directional duplicates (L15, L15N, L15S all named
        # "Jefferson St"). GROUP BY name deduplicates; MIN(stop_id) picks the parent.
        # Route filter uses stop_id prefix (L train → "L%") since DB names lack suffixes.
        stmt = (
            select(
                func.min(gtfs_stops_table.c.stop_id).label("stop_id"),
                gtfs_stops_table.c.name,
            )
            .where(gtfs_stops_table.c.agency == agency)
            .group_by(gtfs_stops_table.c.name)
            .order_by(gtfs_stops_table.c.name)
        )
        if search:
            stmt = stmt.where(gtfs_stops_table.c.name.ilike(f"%{search}%"))
        if route_id:
            stmt = stmt.where(gtfs_stops_table.c.stop_id.ilike(f"{route_id}%"))
        stmt = stmt.limit(limit).offset(offset)
        with get_conn() as conn:
            rows = conn.execute(stmt).fetchall()
        return [{"id": r[0], "name": r[1]} for r in rows]

    if agency in ("lirr", "mnr"):
        stmt = (
            select(gtfs_stops_table.c.stop_id, gtfs_stops_table.c.name)
            .where(gtfs_stops_table.c.agency == agency)
            .order_by(gtfs_stops_table.c.name)
            .limit(limit)
            .offset(offset)
        )
        if search:
            stmt = stmt.where(gtfs_stops_table.c.name.ilike(f"%{search}%"))
        if route_id:
            rname = get_route_name(agency, route_id)
            stmt = stmt.where(
                or_(
                    gtfs_stops_table.c.name.ilike(f"% ({rname})"),
                    gtfs_stops_table.c.name.ilike(f"% ({rname}, %"),
                    gtfs_stops_table.c.name.ilike(f"%, {rname}, %"),
                    gtfs_stops_table.c.name.ilike(f"%, {rname})"),
                )
            )
        with get_conn() as conn:
            rows = conn.execute(stmt).fetchall()
        return [{"id": r[0], "name": r[1]} for r in rows]

    return []


def get_lines(
    agency: str,
    limit: int = LINES_PAGE_SIZE,
    offset: int = 0,
) -> list[dict]:
    """Return a page of lines/routes for the given agency."""
    limit = min(limit, LINES_PAGE_SIZE)

    if agency == "path":
        items = list(_PATH_ROUTES.items())
        page = items[offset : offset + limit]
        return [{"id": rid, "name": info["name"], "color": info["color"]} for rid, info in page]

    if agency == "njt":
        items = list(_NJT_LINES.items())
        page = items[offset : offset + limit]
        return [{"id": name, "name": name, "color": info["color"]} for name, info in page]

    if agency in ("lirr", "mnr", "subway"):
        with get_conn() as conn:
            rows = conn.execute(
                select(
                    gtfs_routes_table.c.route_id,
                    func.min(gtfs_routes_table.c.short_name).label("short_name"),
                    func.min(gtfs_routes_table.c.long_name).label("long_name"),
                    func.min(gtfs_routes_table.c.color).label("color"),
                )
                .where(gtfs_routes_table.c.agency == agency)
                .group_by(gtfs_routes_table.c.route_id)
                .order_by(func.min(gtfs_routes_table.c.short_name), func.min(gtfs_routes_table.c.long_name))
                .limit(limit)
                .offset(offset)
            ).fetchall()
        return [{"id": r[0], "name": r[1] or r[2], "color": r[3]} for r in rows]

    return []
