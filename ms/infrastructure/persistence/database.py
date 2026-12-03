import os
import time
from typing import AsyncGenerator
from datetime import datetime, timezone
from uuid import UUID, uuid4

from sqlalchemy import create_engine, DateTime, Index, Text, String, Integer, BigInteger, select, func, UniqueConstraint
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker
from eventsourcing.persistence import Tracking
from eventsourcing_sqlalchemy.recorders import SQLAlchemyTrackingRecorder
from eventsourcing.utils import get_topic
from eventsourcing.domain import DomainEvent
from dataclasses import asdict

from ms.infrastructure.persistence.models import NotificationTrackingModel, PersonModel
from worker.outbox_worker import PersonMessageModel


def utcnow(): return datetime.now(timezone.utc)

# Reutiliza a URL do PostgreSQL com psycopg v3
DATABASE_URL = os.getenv(
    "SQLALCHEMY_URL",
    "postgresql+psycopg://postgres:genbrdb123@192.168.100.175:5432/eventsourcing_db",
)

# synchronous writes
engine = create_engine(
    DATABASE_URL,
    echo=False,
    pool_pre_ping=True,
    pool_recycle=1800,
    pool_size=10,
    max_overflow=20,
    isolation_level="READ COMMITTED"
)

SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,
    autocommit=False,
    expire_on_commit=True,
)

# asynchronous readings
async_engine = create_async_engine(
    DATABASE_URL,
    echo=False,
    isolation_level="AUTOCOMMIT",
    pool_pre_ping=True,
    pool_recycle=1800,
    pool_size=10,
    max_overflow=20
)

AsyncSessionLocal = async_sessionmaker(
    bind=async_engine,
    class_=AsyncSession,
    autoflush=False,
    autocommit=False,
    expire_on_commit=False,
    info={"read_only": True},
)

# async def get_async_session() -> AsyncGenerator[AsyncSession, None]:
#     async with AsyncSessionLocal() as session:
#         yield session


class SQLAlchemyPersonView(SQLAlchemyTrackingRecorder):
    """Materialized View que implementa TrackingRecorder para o eventsourcing >= 9.5."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

    def max_tracking_id(self, application_name: str) -> int | None:
        with SessionLocal() as session:
            stmt = select(func.max(NotificationTrackingModel.notification_id)).where(
                NotificationTrackingModel.application_name == application_name
            )
            return session.scalar(stmt)

    def insert_tracking(self, tracking: Tracking) -> None:
        with SessionLocal() as session:
            session.add(
                NotificationTrackingModel(
                    application_name=tracking.application_name,
                    notification_id=tracking.notification_id,
                )
            )
            session.commit()

    def wait(self, application_name: str, notification_id: int, timeout: float = 1.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            max_id = self.max_tracking_id(application_name)
            if max_id is not None and max_id >= notification_id:
                return
            time.sleep(0.05)
        raise TimeoutError(f"Timeout aguardando notification_id {notification_id}")

    # --- Métodos de Comando da View (Transação Atômica View + Tracking) ---

    def create_person(self, person_id: UUID, name: str, tracking: Tracking, event: DomainEvent | None = None) -> None:
        with SessionLocal() as session:

            # Project tracking
            session.add(
                NotificationTrackingModel(
                    application_name=tracking.application_name,
                    notification_id=tracking.notification_id,
                )
            )

            # Project read data
            session.add(
                NotificationTrackingModel(
                    id=person_id,
                    name=name
                )
            )

            # Project queue message
            if event:
                session.add(
                    PersonMessageModel(
                        application_name=tracking.application_name,
                        notification_id=tracking.notification_id,
                        aggregate_id=event.originator_id,
                        aggregate_version=event.originator_version,
                        event_type=get_topic(type(event)).split(":")[1],
                        event_occurred_at=event.timestamp,
                        event_payload={k: v for k, v in asdict(event).items() if k not in {"originator_id", "originator_version", "originator_topic", "timestamp"}}
                    )
                )
            session.commit()

    def update_person_name(self, person_id: UUID, new_name: str, tracking: Tracking) -> None:
        with SessionLocal() as session:
            session.add(
                NotificationTrackingModel(
                    application_name=tracking.application_name,
                    notification_id=tracking.notification_id,
                )
            )
            person = session.get(PersonModel, person_id)
            if person:
                person.name = new_name
            session.commit()