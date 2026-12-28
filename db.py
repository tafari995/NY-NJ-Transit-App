"""
SQLAlchemy engine, table definitions, and connection context manager.

DATABASE_URL defaults to the local docker-compose postgres instance.
Override via the DATABASE_URL environment variable for other deployments.
"""

import logging
import os
from contextlib import contextmanager
from typing import Callable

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
    inspect,
    text,
)
from sqlalchemy.dialects import postgresql
from sqlalchemy.pool import QueuePool

logger = logging.getLogger(__name__)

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
    "njt_arrivals",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("train_id", String),
    Column("route_id", String),
    Column("line_full_name", String),
    Column("origin", String),
    Column("destination", String),
    Column("station", String),
    Column("departure_time", BigInteger),
    Column("arrival_time", BigInteger),
    Column("headsign", String),
    Column("track", String),
    Column("status", String),
    Column("fetched_at", DateTime(timezone=True), server_default=func.now()),
)

njt_stops_table = Table(
    "njt_stops",
    metadata,
    Column("stop_id", String, primary_key=True),
    Column("name", String),
    Column("line_ids", JSON),
    Column("fetched_at", DateTime(timezone=True), server_default=func.now()),
)

path_arrivals_table = Table(
    "path_arrivals",
    metadata,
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
    "lirr_arrivals",
    metadata,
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
    "mnr_arrivals",
    metadata,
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
    "subway_arrivals",
    metadata,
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


def _synchronize_schemas() -> None:
    """Compare Python-defined table schemas against the live PostgreSQL
    schemas and issue ALTER TABLE statements so the database matches the
    Python definitions. Python definitions are the source of truth.

    For each table in ``metadata`` this drops columns that exist in the
    database but not in the Python schema and adds columns that exist in
    Python but not in the database. Tables that exist only in the database
    are left untouched, as are column type/nullability differences for
    columns present in both (those require a separate, more careful
    migration).
    """
    with engine.begin() as conn:
        inspector = inspect(conn)
        for table in metadata.sorted_tables:
            table_name = table.name
            if not inspector.has_table(table_name):
                logger.warning(
                    "Table %s not present after create_all; skipping sync",
                    table_name,
                )
                continue

            actual = {c["name"]: c for c in inspector.get_columns(table_name)}
            expected = {c.name: c for c in table.columns}

            # Drop columns that exist in the DB but not in Python.
            for col_name in list(actual):
                if col_name not in expected:
                    logger.info("Dropping column %s.%s", table_name, col_name)
                    conn.execute(
                        text(
                            f'ALTER TABLE "{table_name}" '
                            f'DROP COLUMN IF EXISTS "{col_name}"'
                        )
                    )

            # Add columns that exist in Python but not in the DB.
            for col_name, col in expected.items():
                if col_name not in actual:
                    logger.info(
                        "Adding column %s.%s (%s)",
                        table_name,
                        col_name,
                        col.type,
                    )
                    conn.execute(
                        text(
                            f'ALTER TABLE "{table_name}" '
                            f'ADD COLUMN IF NOT EXISTS "{col_name}" {col.type.compile(dialect=conn.dialect)}'
                        )
                    )


def create_tables() -> None:
    """Create any missing tables, then synchronize the live PostgreSQL
    schemas so they match the Python definitions in this module."""
    metadata.create_all(engine)
    _synchronize_schemas()
