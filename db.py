"""
SQLAlchemy engine, table definitions, and connection context manager.

DATABASE_URL defaults to the local docker-compose postgres instance.
Override via the DATABASE_URL environment variable for other deployments.
"""

import os
from contextlib import contextmanager

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Integer,
    JSON,
    MetaData,
    SmallInteger,
    String,
    Table,
    create_engine,
    func,
)
from sqlalchemy.pool import QueuePool

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://transit:transit@localhost:5432/transit",
)

engine = create_engine(
    DATABASE_URL,
    poolclass=QueuePool,
    pool_size=5,
    max_overflow=10,
    pool_pre_ping=True,
)

metadata = MetaData()

alerts_table = Table(
    "alerts",
    metadata,
    Column("id", String, primary_key=True),
    Column("agency", String, nullable=False),
    Column("routes", JSON),
    Column("route_ids", JSON),
    Column("header", String),
    Column("description", String),
    Column("cause", String),
    Column("effect", String),
    Column("is_planned_work", Boolean, default=False),
    Column("active_periods", JSON),
    Column("timestamp", BigInteger),
    Column("is_active", Boolean, default=True),
    Column("fetched_at", DateTime(timezone=True), server_default=func.now()),
)

njt_arrivals_table = Table(
    "njt_arrivals", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("route_name", String),
    Column("origin", String),
    Column("destination", String),
    Column("departure_time", BigInteger),
    Column("fetched_at", DateTime(timezone=True), server_default=func.now()),
)

path_arrivals_table = Table(
    "path_arrivals", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("route_id", String),
    Column("route_name", String),
    Column("trip_id", String),
    Column("origin", String),
    Column("destination", String),
    Column("departure_time", BigInteger),
    Column("direction", SmallInteger),
    Column("fetched_at", DateTime(timezone=True), server_default=func.now()),
)

lirr_arrivals_table = Table(
    "lirr_arrivals", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("route_id", String),
    Column("route_name", String),
    Column("trip_id", String),
    Column("origin", String),
    Column("destination", String),
    Column("departure_time", BigInteger),
    Column("arrival_time", BigInteger),
    Column("duration_min", SmallInteger),
    Column("direction", SmallInteger),
    Column("fetched_at", DateTime(timezone=True), server_default=func.now()),
)

mnr_arrivals_table = Table(
    "mnr_arrivals", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("route_id", String),
    Column("route_name", String),
    Column("trip_id", String),
    Column("origin", String),
    Column("destination", String),
    Column("departure_time", BigInteger),
    Column("arrival_time", BigInteger),
    Column("duration_min", SmallInteger),
    Column("direction", SmallInteger),
    Column("fetched_at", DateTime(timezone=True), server_default=func.now()),
)

subway_arrivals_table = Table(
    "subway_arrivals", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("route_id", String),
    Column("route_name", String),
    Column("trip_id", String),
    Column("origin", String),
    Column("destination", String),
    Column("departure_time", BigInteger),
    Column("arrival_time", BigInteger),
    Column("duration_min", SmallInteger),
    Column("direction", SmallInteger),
    Column("fetched_at", DateTime(timezone=True), server_default=func.now()),
)

gtfs_stops_table = Table(
    "gtfs_stops",
    metadata,
    Column("agency", String, nullable=False),
    Column("stop_id", String, nullable=False),
    Column("name", String),
    Column("lat", String),
    Column("lon", String),
)

gtfs_routes_table = Table(
    "gtfs_routes",
    metadata,
    Column("agency", String, nullable=False),
    Column("route_id", String, nullable=False),
    Column("short_name", String),
    Column("long_name", String),
    Column("color", String),
    Column("text_color", String),
)


@contextmanager
def get_conn():
    """Yield a connection; commit on success, rollback on exception."""
    conn = engine.connect()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def create_tables() -> None:
    metadata.create_all(engine)
