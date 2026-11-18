import os
import time
import asyncio
from uuid import UUID
from sqlalchemy import create_engine, String, Integer, BigInteger, select, func, UniqueConstraint
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker
from eventsourcing.persistence import Tracking
from eventsourcing_sqlalchemy.recorders import SQLAlchemyTrackingRecorder

# Reutiliza a URL do PostgreSQL com psycopg v3
DATABASE_URL = os.getenv(
    "SQLALCHEMY_URL",
    "postgresql+psycopg://postgres:genbrdb123@192.168.100.175:5432/eventsourcing_db",
)

engine = create_engine(DATABASE_URL, echo=False)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
async_engine = create_async_engine(DATABASE_URL, echo=False)
AsyncSessionLocal = async_sessionmaker(class_=AsyncSession, bind=async_engine, autoflush=False, autocommit=False, expire_on_commit=False)



class Base(DeclarativeBase):
    pass


class PersonReadModel(Base):
    __tablename__ = "person"

    id: Mapped[UUID] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)


class ProjectionTracking(Base):
    __tablename__ = "person_tracking"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    application_name: Mapped[str] = mapped_column(String(255), nullable=False)
    notification_id: Mapped[int] = mapped_column(BigInteger, nullable=False)

    __table_args__ = (
        UniqueConstraint("application_name", "notification_id", name="uq_app_notification"),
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

    def create_person(self, person_id: UUID, name: str, tracking: Tracking) -> None:
        with SessionLocal() as session:
            session.add(
                ProjectionTracking(
                    application_name=tracking.application_name,
                    notification_id=tracking.notification_id,
                )
            )
            session.add(PersonReadModel(id=person_id, name=name))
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