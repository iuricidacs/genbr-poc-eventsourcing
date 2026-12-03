import asyncio
import json
import logging
import os
import signal
import sys
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractExchange, AbstractRobustConnection
from sqlalchemy import (
    DateTime,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# --- Configuração de Logs ---
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("outbox_worker")

# --- Configurações via Variáveis de Ambiente ---
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+asyncpg://postgres:genbrdb123@192.168.100.175:5432/eventsourcing_db"
)
RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://genbrdb:genbrdb123@localhost:5672/%2F",
)

EXCHANGE_NAME = os.getenv("RABBITMQ_EXCHANGE", "person.events")
QUEUE_NAME = os.getenv("RABBITMQ_QUEUE", "person.storage")
ROUTING_KEY = os.getenv("RABBITMQ_ROUTING_KEY", "Person.Created")

BATCH_SIZE = int(os.getenv("OUTBOX_BATCH_SIZE", "50"))
POLL_INTERVAL_SECONDS = float(os.getenv("OUTBOX_POLL_INTERVAL", "2.0"))
MAX_ATTEMPTS = int(os.getenv("OUTBOX_MAX_ATTEMPTS", "5"))
STUCK_TIMEOUT_SECONDS = int(os.getenv("OUTBOX_STUCK_TIMEOUT", "300"))  # 5 minutos


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


# --- Model SQLAlchemy ---
class Base(DeclarativeBase):
    pass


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


# --- Publicador RabbitMQ ---
class AsyncRabbitMQPublisher:
    def __init__(self, amqp_url: str):
        self.amqp_url = amqp_url
        self.connection: AbstractRobustConnection | None = None
        self.channel: AbstractChannel | None = None
        self.exchange: AbstractExchange | None = None

    async def connect(self) -> None:
        if self.connection and not self.connection.is_closed:
            return

        logger.info("Conectando ao RabbitMQ...")
        self.connection = await aio_pika.connect_robust(self.amqp_url)
        self.channel = await self.connection.channel(publisher_confirms=True)

        self.exchange = await self.channel.declare_exchange(
            name=EXCHANGE_NAME,
            type=aio_pika.ExchangeType.TOPIC,
            durable=True,
        )
        queue = await self.channel.declare_queue(
            name=QUEUE_NAME,
            durable=True,
        )
        await queue.bind(exchange=self.exchange, routing_key=ROUTING_KEY)
        logger.info(
            "Topologia configurada | exchange=%s | queue=%s | routing_key=%s",
            EXCHANGE_NAME,
            QUEUE_NAME,
            ROUTING_KEY,
        )

    async def publish(self, message: PersonMessageModel) -> None:
        if not self.exchange or not self.connection or self.connection.is_closed:
            await self.connect()

        body = json.dumps(
            {
                "message_id": str(message.id),
                "application_name": message.application_name,
                "notification_id": message.notification_id,
                "aggregate_id": str(message.aggregate_id),
                "aggregate_version": message.aggregate_version,
                "event_type": message.event_type,
                "event_occurred_at": message.event_occurred_at.isoformat(),
                "payload": message.event_payload,
            },
            default=str,
        ).encode("utf-8")

        aio_message = aio_pika.Message(
            body=body,
            message_id=str(message.id),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            timestamp=message.event_occurred_at,
            type=message.event_type,
            headers={
                "aggregate_id": str(message.aggregate_id),
                "aggregate_version": message.aggregate_version,
            },
        )

        assert self.exchange is not None
        await self.exchange.publish(
            aio_message,
            routing_key=ROUTING_KEY,
            mandatory=True,
        )

    async def close(self) -> None:
        if self.connection and not self.connection.is_closed:
            await self.connection.close()
            logger.info("Conexão com RabbitMQ encerrada.")


# --- Worker Outbox ---
class AsyncOutboxWorker:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        publisher: AsyncRabbitMQPublisher,
    ):
        self.session_factory = session_factory
        self.publisher = publisher
        self._stop_event = asyncio.Event()

    def stop(self) -> None:
        logger.info("Sinal de encerramento recebido. Finalizando ciclo atual...")
        self._stop_event.set()

    async def recover_stuck_messages(self) -> None:
        """Devolve para PENDING mensagens presas em PROCESSING por queda abrupta do worker."""
        threshold = utcnow() - timedelta(seconds=STUCK_TIMEOUT_SECONDS)
        async with self.session_factory() as session:
            async with session.begin():
                stmt = (
                    update(PersonMessageModel)
                    .where(
                        PersonMessageModel.status == "PROCESSING",
                        PersonMessageModel.processing_started_at < threshold,
                    )
                    .values(
                        status="PENDING",
                        last_error="Recovered from stuck PROCESSING state",
                    )
                )
                result = await session.execute(stmt)
                if result.rowcount:
                    logger.warning(
                        "Recuperadas %s mensagens presas em PROCESSING.",
                        result.rowcount,
                    )

    async def process_batch(self) -> int:
        async with self.session_factory() as session:
            async with session.begin():
                stmt = (
                    select(PersonMessageModel)
                    .where(
                        PersonMessageModel.status == "PENDING",
                        PersonMessageModel.attempts < MAX_ATTEMPTS,
                    )
                    .order_by(PersonMessageModel.notification_id.asc())
                    .limit(BATCH_SIZE)
                    .with_for_update(skip_locked=True)
                )

                result = await session.scalars(stmt)
                messages = list(result.all())
                if not messages:
                    return 0

                now = utcnow()
                for msg in messages:
                    msg.status = "PROCESSING"
                    msg.processing_started_at = now
                    msg.attempts += 1

                for msg in messages:
                    try:
                        await self.publisher.publish(msg)
                        msg.status = "PUBLISHED"
                        msg.published_at = utcnow()
                        msg.last_error = None
                        logger.info(
                            "Evento publicado | id=%s | aggregate_id=%s | version=%s",
                            msg.id,
                            msg.aggregate_id,
                            msg.aggregate_version,
                        )
                    except Exception as exc:
                        logger.exception("Erro ao publicar mensagem id=%s", msg.id)
                        msg.last_error = str(exc)
                        msg.status = "FAILED" if msg.attempts >= MAX_ATTEMPTS else "PENDING"

                return len(messages)

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.stop)
            except NotImplementedError:
                signal.signal(sig, lambda *_: self.stop())

        await self.publisher.connect()
        logger.info("Worker standalone iniciado.")

        cycles = 0
        try:
            while not self._stop_event.is_set():
                try:
                    # Verifica mensagens travadas a cada ~30 ciclos
                    if cycles % 30 == 0:
                        await self.recover_stuck_messages()
                    cycles += 1
                    processed = await self.process_batch()
                    if processed < BATCH_SIZE:
                        try:
                            await asyncio.wait_for(
                                self._stop_event.wait(),
                                timeout=POLL_INTERVAL_SECONDS,
                            )
                        except asyncio.TimeoutError:
                            pass
                except Exception:
                    logger.exception("Erro inesperado no loop principal do worker.")
                    await asyncio.sleep(POLL_INTERVAL_SECONDS)
        finally:
            await self.publisher.close()
            logger.info("Worker standalone finalizado.")


async def main() -> None:
    engine = create_async_engine(
        DATABASE_URL,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=5,
    )
    session_factory = async_sessionmaker(bind=engine, expire_on_commit=False)
    publisher = AsyncRabbitMQPublisher(RABBITMQ_URL)
    worker = AsyncOutboxWorker(session_factory, publisher)
    try:
        await worker.run()
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
