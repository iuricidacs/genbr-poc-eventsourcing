import os
import time
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4


from sqlalchemy import create_engine, DateTime, Index, Text, String, Integer, BigInteger, select, func, UniqueConstraint
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from eventsourcing.persistence import Tracking
from eventsourcing_sqlalchemy.recorders import SQLAlchemyTrackingRecorder
from eventsourcing.utils import get_topic
from eventsourcing.domain import DomainEvent
from dataclasses import asdict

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

class Base(DeclarativeBase):
    pass


class PersonReadModel(Base):
    __tablename__ = "person"

    id: Mapped[UUID] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)


class PersonMessageModel(Base):

    __tablename__ = "person_messages"

    __table_args__ = (
        Index("ix_outbox_status_created", "status", "created_at"),
        UniqueConstraint("aggregate_id", "aggregate_version", name="un_aggregate"),
    )
    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    application_name: Mapped[str] = mapped_column(String(20), nullable=False)
    notification_id: Mapped[int] = mapped_column(Integer, nullable=False)
    aggregate_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), index=True, nullable=False)
    aggregate_version: Mapped[int] = mapped_column(Integer, nullable=False)
    event_type: Mapped[str] = mapped_column(String(20), nullable=False)
    event_occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    event_payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(String(20), default="PENDING", nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    processing_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)



class ProjectionTracking(Base):
    __tablename__ = "person_tracking"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    application_name: Mapped[str] = mapped_column(String(255), nullable=False)
    notification_id: Mapped[int] = mapped_column(BigInteger, nullable=False)

    __table_args__ = (
        UniqueConstraint("application_name", "notification_id", name="un_app_notification"),
    )

def init_read_db():
    Base.metadata.create_all(bind=engine)


class SQLAlchemyPersonView(SQLAlchemyTrackingRecorder):
    """Materialized View que implementa TrackingRecorder para o eventsourcing >= 9.5."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        init_read_db()

    def max_tracking_id(self, application_name: str) -> int | None:
        with SessionLocal() as session:
            stmt = select(func.max(ProjectionTracking.notification_id)).where(
                ProjectionTracking.application_name == application_name
            )
            return session.scalar(stmt)

    def insert_tracking(self, tracking: Tracking) -> None:
        with SessionLocal() as session:
            session.add(
                ProjectionTracking(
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
                ProjectionTracking(
                    application_name=tracking.application_name,
                    notification_id=tracking.notification_id,
                )
            )

            # Project read data
            session.add(
                PersonReadModel(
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
                ProjectionTracking(
                    application_name=tracking.application_name,
                    notification_id=tracking.notification_id,
                )
            )
            person = session.get(PersonReadModel, person_id)
            if person:
                person.name = new_name
            session.commit()