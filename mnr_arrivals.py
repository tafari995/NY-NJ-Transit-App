"""Metro-North arrivals — fetches all active trips; stores one row per (trip, origin stop)."""

import time
from typing import Iterator

from sqlalchemy import delete, insert, select, text

from db import get_conn, mnr_arrivals_table
from transit_general import (
    ARRIVALS_DISPLAY_LIMIT, BATCH_SIZE, MTA_TRIP_FEEDS,
    _batched, _fetch_protobuf, get_route_name, get_stop_name,
)


def _parse_mnr_arrivals() -> Iterator[dict]:
    """Yield one row per (trip, origin stop, downstream destination stop) so
    users can query any station pair on the trip, not just trip terminals."""
    feed = _fetch_protobuf(MTA_TRIP_FEEDS["mnr"])
    if not feed:
        return
    now = int(time.time())
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        tu = entity.trip_update
        stops: list[tuple[str, int | None, int | None]] = []  # (stop_id, dep, arr)
        for stu in tu.stop_time_update:
            arr = stu.arrival.time if stu.arrival.HasField("time") else None
            dep = stu.departure.time if stu.departure.HasField("time") else None
            t = dep or arr
            if t and t > now - 300:
                stops.append((stu.stop_id, dep, arr))
        if len(stops) < 2:
            continue
        route_id = tu.trip.route_id
        route_name = get_route_name("mnr", route_id)
        names = {sid: get_stop_name("mnr", sid) for sid, _, _ in stops}
        for i in range(len(stops) - 1):
            o_sid, o_dep, o_arr = stops[i]
            o_time = o_dep or o_arr
            if not o_time or o_time < now - 300:
                continue
            for j in range(i + 1, len(stops)):
                d_sid, d_dep, d_arr = stops[j]
                d_time = d_arr or d_dep
                if not d_time:
                    continue
                duration = round((d_time - o_time) / 60)
                yield {
                    "route_id": route_id,
                    "route_name": route_name,
                    "trip_id": tu.trip.trip_id,
                    "origin": names[o_sid],
                    "destination": names[d_sid],
                    "departure_time": o_time,
                    "arrival_time": d_time,
                    "duration_min": duration,
                    "direction": tu.trip.direction_id,
                }


def _mnr_fresh() -> bool:
    with get_conn() as conn:
        row = conn.execute(
            select(mnr_arrivals_table.c.id)
            .where(mnr_arrivals_table.c.fetched_at > text("NOW() - INTERVAL '60 seconds'"))
            .limit(1)
        ).first()
    return row is not None


def refresh_mnr_arrivals() -> None:
    with get_conn() as conn:
        conn.execute(delete(mnr_arrivals_table))
        for batch in _batched(_parse_mnr_arrivals()):
            conn.execute(insert(mnr_arrivals_table), batch)
    print("[mnr_arrivals] Table refreshed.")


def fetch_mnr_schedules(
    origin: str = "",
    destination: str = "",
    route_id: str = "",
    limit: int = ARRIVALS_DISPLAY_LIMIT,
    offset: int = 0,
) -> list[dict]:
    limit = min(limit, ARRIVALS_DISPLAY_LIMIT)
    if not _mnr_fresh():
        refresh_mnr_arrivals()
    now = int(time.time())
    stmt = (
        select(mnr_arrivals_table)
        .where(mnr_arrivals_table.c.departure_time >= now - 300)
        .order_by(mnr_arrivals_table.c.departure_time)
    )
    if origin:
        stmt = stmt.where(mnr_arrivals_table.c.origin.ilike(f"%{origin}%"))
    if destination:
        stmt = stmt.where(mnr_arrivals_table.c.destination.ilike(f"%{destination}%"))
    if route_id:
        stmt = stmt.where(mnr_arrivals_table.c.route_id == route_id)
    stmt = stmt.limit(limit).offset(offset)
    with get_conn() as conn:
        rows = conn.execute(stmt).mappings().fetchall()
    return [dict(r) for r in rows]
