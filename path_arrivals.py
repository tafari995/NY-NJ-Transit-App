"""PATH arrivals — fetches all PATH trains from GTFS-RT; no origin/destination filtering at fetch time."""

import time
from typing import Iterator

from sqlalchemy import delete, insert, select, text

from db import get_conn, path_arrivals_table
from transit_general import (
    ARRIVALS_DISPLAY_LIMIT, BATCH_SIZE, PATH_GTFSRT_URL,
    _PATH_ROUTES, _PATH_STATIONS, _batched, _fetch_protobuf,
)


def _path_terminal(route_id: str, direction: int) -> str:
    stations = _PATH_ROUTES.get(route_id, {}).get("stations", [])
    if not stations:
        return ""
    return stations[-1] if direction == 1 else stations[0]


def _parse_path_arrivals() -> Iterator[dict]:
    """Yield one row per (train, downstream destination) so any station pair
    on the same route can be queried, not just terminals. PATH GTFS-RT only
    reports the train's next stop, so downstream destinations are derived
    from the static route station list in data/path_routes.json."""
    feed = _fetch_protobuf(PATH_GTFSRT_URL)
    if not feed:
        return
    now = int(time.time())
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        tu = entity.trip_update
        if not tu.stop_time_update:
            continue
        route_id = tu.trip.route_id
        direction = tu.trip.direction_id
        route_info = _PATH_ROUTES.get(route_id, {})
        route_name = route_info.get("name", route_id)
        stations = route_info.get("stations", [])
        stu = tu.stop_time_update[0]
        sid = stu.stop_id
        dep_time = (
            (stu.departure.time if stu.departure.HasField("time") else None)
            or (stu.arrival.time if stu.arrival.HasField("time") else None)
        )
        if not dep_time or dep_time <= now - 300:
            continue
        origin_name = _PATH_STATIONS.get(sid, sid)

        if stations and origin_name in stations:
            idx = stations.index(origin_name)
            downstream = stations[idx + 1:] if direction == 1 else list(reversed(stations[:idx]))
        else:
            terminal = _path_terminal(route_id, direction)
            downstream = [terminal] if terminal else []

        for dest in downstream:
            yield {
                "route_id": route_id,
                "route_name": route_name,
                "trip_id": tu.trip.trip_id,
                "origin": origin_name,
                "destination": dest,
                "departure_time": dep_time,
                "direction": direction,
            }


def _path_fresh() -> bool:
    with get_conn() as conn:
        row = conn.execute(
            select(path_arrivals_table.c.id)
            .where(path_arrivals_table.c.fetched_at > text("NOW() - INTERVAL '60 seconds'"))
            .limit(1)
        ).first()
    return row is not None


def refresh_path_arrivals() -> None:
    with get_conn() as conn:
        conn.execute(path_arrivals_table.delete())
        for batch in _batched(_parse_path_arrivals()):
            conn.execute(insert(path_arrivals_table), batch)
    print("[path_arrivals] Table refreshed.")


def fetch_path_schedules(
    origin: str = "",
    destination: str = "",
    limit: int = ARRIVALS_DISPLAY_LIMIT,
    offset: int = 0,
) -> list[dict]:
    limit = min(limit, ARRIVALS_DISPLAY_LIMIT)
    if not _path_fresh():
        refresh_path_arrivals()
    now = int(time.time())
    stmt = (
        select(path_arrivals_table)
        .where(path_arrivals_table.c.departure_time >= now - 300)
        .order_by(path_arrivals_table.c.departure_time)
    )
    if origin:
        stmt = stmt.where(path_arrivals_table.c.origin.ilike(f"%{origin}%"))
    if destination:
        stmt = stmt.where(path_arrivals_table.c.destination.ilike(f"%{destination}%"))
    stmt = stmt.limit(limit).offset(offset)
    with get_conn() as conn:
        rows = conn.execute(stmt).mappings().fetchall()
    return [dict(r) for r in rows]
