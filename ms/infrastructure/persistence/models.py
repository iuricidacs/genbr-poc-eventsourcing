from typing import Any
from uuid import UUID, uuid4
from datetime import datetime, timezone
from sqlalchemy.dialects.postgresql import UUID as PG_UUID, JSONB

from sqlalchemy import (
    BigInteger,
    Integer,
    String,
    Index,
    DateTime,
    Text,
    UniqueConstraint,
    LargeBinary,
    func
)

from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    mapped_column,
)

class Base(DeclarativeBase):
    pass

# ------------------------------
# SCHEMA: eventstore
# ------------------------------
class PersonEventModel(Base):

    __tablename__ = "person_events"

    __table_args__ = (
        Index(
            "ix_person_events_originator",
            "originator_id", "originator_version",
        ),
        {"schema": "eventstore"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)

    originator_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False,)

    originator_version: Mapped[int] = mapped_column(Integer, nullable=False,)

    topic: Mapped[str] = mapped_column(String(255), nullable=False,)

    state: Mapped[bytes] = mapped_column(LargeBinary, nullable=False,)

class PersonSnapshot(Base):

    __tablename__ = "person_snapshots"

    __table_args__ = (
        {"schema": "eventstore"},
    )

    originator_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True)

    originator_version: Mapped[int] = mapped_column(Integer, primary_key=True)

    topic: Mapped[str] = mapped_column(String(255), nullable=False)

    state: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)

# ------------------------------
# SCHEMA: outbox
# ------------------------------
class MessageModel(Base):

    __tablename__ = "message"

    __table_args__ = (
        Index("ix_person_messages_status_created", "status", "created_at"),
        UniqueConstraint("aggregate_id", "aggregate_version", name="un_aggregate"),
        {"schema": "outbox"},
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
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)

# ------------------------------
# SCHEMA: projection
# ------------------------------
class PersonModel(Base):

    __tablename__ = "person"
    __table_args__ = (
        {"schema": "projection"},
    )

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    name: Mapped[str] = mapped_column(String(255), nullable=False)

class NotificationTrackingModel(Base):

    __tablename__ = "notification_tracking"

    __table_args__ = (
        UniqueConstraint("application_name", "notification_id", name="un_app_notification"),
        {"schema": "projection"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)

    application_name: Mapped[str] = mapped_column(String(255), nullable=False)

    notification_id: Mapped[int] = mapped_column(BigInteger, nullable=False)