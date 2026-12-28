"""
Alert fetching, parsing, and DB storage/querying.

Fetches MTA GTFS-RT alerts and static PATH advisories, writes them to the
alerts table, and exposes a query function for the API layer.
"""

import time
from typing import Iterator

from google.transit import gtfs_realtime_pb2
from sqlalchemy import Text, cast, delete, func, insert, select

from db import alerts_table, get_conn
from transit_general import (
    BATCH_SIZE,
    MTA_ALERTS_URL,
    NJT_GTFSRT_BASE,
    _ALERT_CAUSE,
    _ALERT_EFFECT,
    _AGENCY_NAMES,
    _batched,
    _fetch_bytes,
    _fetch_bytes_post,
    _load_json,
    _njt_token,
    get_route_name,
)


def _is_active(active_periods: list[dict], now: int) -> bool:
    if not active_periods:
        return True
    for p in active_periods:
        start = p.get("start") or 0
        end = p.get("end") or float("inf")
        if start <= now <= end:
            return True
    return False


def _parse_mta_alert_feed(raw: bytes) -> Iterator[dict]:
    """Yield one alert dict at a time from MTA GTFS-RT bytes."""
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(raw)
    now = int(time.time())
    cutoff = now - (48 * 3600)

    for entity in feed.entity:
        alert = entity.alert

        active_periods: list[dict] = []
        for period in alert.active_period:
            start = period.start if period.HasField("start") else None
            end = period.end if period.HasField("end") else None
            if start:
                active_periods.append({"start": start, "end": end})

        alert_time = min(
            (p["start"] for p in active_periods if p.get("start")), default=now
        )
        if alert_time < cutoff:
            continue

        route_ids: set[str] = set()
        agency_ids: set[str] = set()
        for ie in alert.informed_entity:
            if ie.route_id:
                route_ids.add(ie.route_id)
            if ie.agency_id:
                agency_ids.add(ie.agency_id)

        agency_label = ", ".join(
            _AGENCY_NAMES.get(a, a) for a in agency_ids
        ) or "MTA"

        route_names: set[str] = set()
        for rid in route_ids:
            if "MTASBWY" in agency_ids or "MTA NYCT" in agency_ids:
                route_names.add(rid)
            elif "LI" in agency_ids:
                route_names.add(get_route_name("lirr", rid))
            elif "MNR" in agency_ids:
                route_names.add(get_route_name("mnr", rid))
            else:
                route_names.add(rid)

        header = (
            alert.header_text.translation[0].text
            if alert.header_text.translation else ""
        )
        description = (
            alert.description_text.translation[0].text
            if alert.description_text.translation else ""
        )
        is_planned = entity.id.startswith("lmm:planned_work")
        cause = _ALERT_CAUSE.get(str(alert.cause), "Unknown")
        effect = _ALERT_EFFECT.get(str(alert.effect), "Unknown")
        is_active = _is_active(active_periods, now)

        yield {
            "id": entity.id,
            "agency": agency_label,
            "routes": sorted(route_names),
            "route_ids": sorted(route_ids),
            "header": header,
            "description": description,
            "cause": cause,
            "effect": effect,
            "is_planned_work": is_planned,
            "active_periods": active_periods,
            "timestamp": alert_time,
            "is_active": is_active,
        }

        # Emit a relabeled NJ Transit copy for Port Jervis / Pascack Valley
        if "50" in route_ids or "51" in route_ids:
            njt_routes = [
                {"50": "Pascack Valley Line", "51": "Port Jervis Line"}.get(rid, rid)
                for rid in sorted(route_ids)
            ]
            yield {
                "id": "njt:" + entity.id,
                "agency": "NJ Transit",
                "routes": njt_routes,
                "route_ids": sorted(route_ids),
                "header": header,
                "description": description,
                "cause": cause,
                "effect": effect,
                "is_planned_work": is_planned,
                "active_periods": active_periods,
                "timestamp": alert_time,
                "is_active": is_active,
            }


def _parse_njt_alert_feed(raw: bytes) -> Iterator[dict]:
    """Yield one alert dict at a time from NJT GTFS-RT alert bytes."""
    from google.transit import gtfs_realtime_pb2 as _pb2
    feed = _pb2.FeedMessage()
    feed.ParseFromString(raw)
    now = int(time.time())
    cutoff = now - (48 * 3600)

    for entity in feed.entity:
        alert = entity.alert
        active_periods: list[dict] = []
        for period in alert.active_period:
            start = period.start if period.HasField("start") else None
            end = period.end if period.HasField("end") else None
            if start:
                active_periods.append({"start": start, "end": end})

        alert_time = min(
            (p["start"] for p in active_periods if p.get("start")), default=now
        )
        if alert_time < cutoff:
            continue

        route_ids: set[str] = set()
        for ie in alert.informed_entity:
            if ie.route_id:
                route_ids.add(ie.route_id)

        header = (
            alert.header_text.translation[0].text
            if alert.header_text.translation else ""
        )
        description = (
            alert.description_text.translation[0].text
            if alert.description_text.translation else ""
        )
        cause = _ALERT_CAUSE.get(str(alert.cause), "Unknown")
        effect = _ALERT_EFFECT.get(str(alert.effect), "Unknown")
        is_active = _is_active(active_periods, now)

        yield {
            "id": "njt:" + entity.id,
            "agency": "NJ Transit",
            "routes": sorted(route_ids),
            "route_ids": sorted(route_ids),
            "header": header,
            "description": description,
            "cause": cause,
            "effect": effect,
            "is_planned_work": False,
            "active_periods": active_periods,
            "timestamp": alert_time,
            "is_active": is_active,
        }


def _path_alerts_from_json() -> Iterator[dict]:
    """Yield standing PATH advisories from data/path_alerts.json."""
    now = int(time.time())
    for entry in _load_json("path_alerts.json"):
        yield {**entry, "timestamp": now, "is_active": True}


def refresh_alerts() -> None:
    """Replace the alerts table with freshly fetched MTA + NJT + PATH alerts."""
    mta_raw = _fetch_bytes(MTA_ALERTS_URL, timeout=15)
    njt_token = _njt_token()
    njt_raw = (
        _fetch_bytes_post(f"{NJT_GTFSRT_BASE}/getAlerts", {"token": njt_token}, timeout=15)
        if njt_token else None
    )

    def _all_alerts() -> Iterator[dict]:
        if mta_raw:
            yield from _parse_mta_alert_feed(mta_raw)
        if njt_raw:
            yield from _parse_njt_alert_feed(njt_raw)
        yield from _path_alerts_from_json()

    with get_conn() as conn:
        conn.execute(delete(alerts_table))
        for batch in _batched(_all_alerts()):
            conn.execute(insert(alerts_table), batch)

    print("[transit_alerts] Alerts table refreshed.")


_AGENCY_FILTER_ALIASES: dict[str, str] = {
    "njt": "NJ Transit",
}


def query_alerts(
    agency: str = "",
    route: str = "",
    limit: int = BATCH_SIZE,
    offset: int = 0,
) -> dict:
    """Return at most `limit` alerts from the DB (newest first) plus total count.

    Uses two DB queries — a COUNT on a subquery and a paged SELECT — so no
    more than BATCH_SIZE rows are ever held in process memory.
    """
    limit = min(limit, BATCH_SIZE)
    base = select(alerts_table).order_by(alerts_table.c.timestamp.desc())
    if agency:
        agency = _AGENCY_FILTER_ALIASES.get(agency.lower(), agency)
        base = base.where(alerts_table.c.agency.ilike(f"%{agency}%"))
    if route:
        base = base.where(cast(alerts_table.c.routes, Text).ilike(f"%{route}%"))
    with get_conn() as conn:
        total = conn.execute(
            select(func.count()).select_from(base.subquery())
        ).scalar() or 0
        rows = conn.execute(base.limit(limit).offset(offset)).mappings().fetchall()
    return {"alerts": [dict(r) for r in rows], "total": total}
