"""Async SQLAlchemy models and storage helpers."""

import math
import os
from collections.abc import AsyncIterator, Iterable
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    Float,
    Index,
    String,
    UniqueConstraint,
    event,
    text,
)
from sqlalchemy.dialects import mysql
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.sql import Insert, literal_column
from sqlalchemy.engine import URL


UTC = timezone.utc
READING_FIELDS = (
    "schema_version",
    "seq",
    "node_id",
    "ts",
    "time_src",
    "mode",
    "lat",
    "lon",
    "fix",
    "sats",
    "gas_raw",
    "gas_ratio",
    "temp",
    "rh",
    "noise_idx",
    "noise_peak",
    "noise_hits",
    "edge_alert",
    "sim",
    "is_fault",
    "triggered_layers",
    "event_label",
)
NULLABLE_FIELDS = (
    "lat",
    "lon",
    "gas_raw",
    "gas_ratio",
    "temp",
    "rh",
    "noise_idx",
    "noise_peak",
    "noise_hits",
)


class Base(DeclarativeBase):
    pass


class Reading(Base):
    __tablename__ = "readings"
    __table_args__ = (
        UniqueConstraint("node_id", "ts", name="uq_node_ts"),
        Index("idx_ts", "ts"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    schema_version: Mapped[int] = mapped_column(mysql.TINYINT, nullable=False)
    seq: Mapped[int] = mapped_column(mysql.INTEGER(unsigned=True), nullable=False)
    node_id: Mapped[str] = mapped_column(String(32), nullable=False)
    ts: Mapped[datetime] = mapped_column(mysql.DATETIME(fsp=3), nullable=False)
    time_src: Mapped[str] = mapped_column(String(8), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), nullable=False)
    lat: Mapped[float | None] = mapped_column(Float, nullable=True)
    lon: Mapped[float | None] = mapped_column(Float, nullable=True)
    fix: Mapped[bool] = mapped_column(Boolean, nullable=False)
    sats: Mapped[int] = mapped_column(mysql.TINYINT(unsigned=True), nullable=False)
    gas_raw: Mapped[int | None] = mapped_column(
        mysql.SMALLINT(unsigned=True), nullable=True
    )
    gas_ratio: Mapped[float | None] = mapped_column(Float, nullable=True)
    temp: Mapped[float | None] = mapped_column(Float, nullable=True)
    rh: Mapped[float | None] = mapped_column(Float, nullable=True)
    noise_idx: Mapped[float | None] = mapped_column(Float, nullable=True)
    noise_peak: Mapped[float | None] = mapped_column(Float, nullable=True)
    noise_hits: Mapped[int | None] = mapped_column(
        mysql.SMALLINT(unsigned=True), nullable=True
    )
    edge_alert: Mapped[bool] = mapped_column(Boolean, nullable=False)
    sim: Mapped[bool] = mapped_column(Boolean, nullable=False)
    is_fault: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("0")
    )
    triggered_layers: Mapped[str] = mapped_column(
        String(64), nullable=False, default="", server_default=text("''")
    )
    event_label: Mapped[str] = mapped_column(
        String(64), nullable=False, default="Normal", server_default=text("'Normal'")
    )


class Event(Base):
    __tablename__ = "events"
    __table_args__ = (Index("idx_events_start", "start_ts"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    node_id: Mapped[str] = mapped_column(String(32), nullable=False)
    start_ts: Mapped[datetime] = mapped_column(mysql.DATETIME(fsp=3), nullable=False)
    end_ts: Mapped[datetime] = mapped_column(mysql.DATETIME(fsp=3), nullable=False)
    lat: Mapped[float | None] = mapped_column(Float, nullable=True)
    lon: Mapped[float | None] = mapped_column(Float, nullable=True)
    triggered_layers: Mapped[str] = mapped_column(String(64), nullable=False)
    event_label: Mapped[str] = mapped_column(String(64), nullable=False)
    severity: Mapped[str] = mapped_column(String(16), nullable=False)
    sim: Mapped[bool] = mapped_column(Boolean, nullable=False)


def _database_url() -> str:
    configured_url = os.getenv("DATABASE_URL")
    if configured_url:
        return configured_url
    return URL.create(
        drivername="mysql+asyncmy",
        username=os.getenv("MYSQL_USER", "air_app"),
        password=os.getenv("MYSQL_PASSWORD", "local-app-password"),
        host=os.getenv("MYSQL_HOST", "db"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        database=os.getenv("MYSQL_DATABASE", "air_quality"),
    ).render_as_string(hide_password=False)


engine = create_async_engine(_database_url(), pool_pre_ping=True, connect_args={"allow_public_key_retrieval": True})
SessionLocal = async_sessionmaker(engine, expire_on_commit=False)


@event.listens_for(engine.sync_engine, "connect")
def _set_session_timezone(dbapi_connection: Any, _connection_record: Any) -> None:
    cursor = dbapi_connection.cursor()
    cursor.execute("SET time_zone = '+00:00'")
    cursor.close()


def _utc_datetime(value: Any) -> datetime:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("ts must be an ISO-8601 UTC timestamp") from exc
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError("ts must be an ISO-8601 UTC timestamp")
    if value.utcoffset() != timedelta(0):
        raise ValueError("ts must be an ISO-8601 UTC timestamp")
    return value.astimezone(UTC).replace(tzinfo=None)


def normalize_reading(packet: dict[str, Any]) -> dict[str, Any]:
    """Return only persisted schema fields and normalize nullable NaN values."""
    values = {
        field: packet.get(
            field,
            {
                "is_fault": False,
                "triggered_layers": "",
                "event_label": "Normal",
            }.get(field),
        )
        for field in READING_FIELDS
    }
    values["ts"] = _utc_datetime(values["ts"])
    for field in NULLABLE_FIELDS:
        value = values[field]
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            try:
                if not math.isfinite(value):
                    values[field] = None
            except OverflowError:
                values[field] = None
    return values


def reading_insert_statement(values: dict[str, Any]) -> Insert:
    return mysql_insert(Reading).values(**values).on_duplicate_key_update(
        id=literal_column("id")
    )


async def insert_reading(
    packet: dict[str, Any], session: AsyncSession | None = None
) -> None:
    values = normalize_reading(packet)
    statement = reading_insert_statement(values)
    if session is not None:
        await session.execute(statement)
        return
    async with SessionLocal() as own_session:
        async with own_session.begin():
            await own_session.execute(statement)


async def insert_readings(
    packets: Iterable[dict[str, Any]], session: AsyncSession | None = None
) -> None:
    if session is not None:
        for packet in packets:
            await insert_reading(packet, session=session)
        return
    async with SessionLocal() as own_session:
        async with own_session.begin():
            for packet in packets:
                await insert_reading(packet, session=own_session)


async def get_session() -> AsyncIterator[AsyncSession]:
    async with SessionLocal() as session:
        yield session


async def dispose_engine() -> None:
    await engine.dispose()
