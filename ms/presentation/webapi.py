import asyncio
import selectors
import sys

import uvicorn
from typing import AsyncGenerator
from dotenv import load_dotenv

from ms.infrastructure.persistence.models import PersonModel

if __name__ == "__main__": load_dotenv()
# Correção obrigatória para psycopg v3 async no Windows
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
from contextlib import asynccontextmanager
from typing import List
from uuid import UUID

from fastapi import FastAPI, HTTPException, Depends
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from eventsourcing.utils import get_topic
from ms.application.person_application import PersonApp
from ms.infrastructure.persistence.database import SessionLocal, AsyncSessionLocal, async_engine

app_instance: PersonApp | None = None


@asynccontextmanager
async def lifespan(fastapi_app: FastAPI):
    global app_instance
    # Inicializa a aplicação de Event Sourcing (conecta ao PostgreSQL via SQLAlchemy e psycopg3)
    # app_instance = PersonApp(env={
    #     "SQLALCHEMY_EVENTS_RECORD_TOPIC": get_topic(PersonStoredEvent),
    #     "SQLALCHEMY_TRACKING_RECORD_TOPIC":get_topic(ProjectionNotificationTracking)
    # })
    app_instance = PersonApp()
    yield
    # Encerramento limpo de recursos, se necessário
    app_instance = None
    await async_engine.dispose()


app = FastAPI(title="PoC - CQRS (EventSourcing + Projection + Outbox)", lifespan=lifespan)


# --- Schemas Pydantic ---
class PersonCreateRequest(BaseModel):
    name: str


class PersonNameChangeRequest(BaseModel):
    new_name: str


class PersonResponse(BaseModel):
    id: UUID
    name: str
    model_config = ConfigDict(from_attributes=True)


# --- Dependências ---
def get_people_app() -> PersonApp:
    if app_instance is None:
        raise HTTPException(status_code=500, detail="Aplicação não inicializada")
    return app_instance


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


async def get_async_db() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        yield session

# --- Endpoints de Comando (Escrita no Event Store) ---
@app.post("/persons", status_code=201)
def register_person(
    payload: PersonCreateRequest,
    es_app: PersonApp = Depends(get_people_app),
):
    person_id = es_app.register_person(name=payload.name)
    return {"id": person_id, "name": payload.name}


@app.patch("/persons/{person_id}/name")
def change_person_name(
    person_id: UUID,
    payload: PersonNameChangeRequest,
    es_app: PersonApp = Depends(get_people_app),
):
    try:
        es_app.change_person_name(person_id, payload.new_name)
        return {"status": "atualizado"}
    except Exception as e:
        raise HTTPException(status_code=404, detail="Pessoa não encontrada") from e


# --- Endpoints de Consulta (Leitura na Materialized View SQL) ---
@app.get("/persons", response_model=List[PersonResponse])
async def list_people_from_read_model(db: AsyncSession = Depends(get_async_db)):
    """Consulta rápida direto na tabela projetada pelo worker."""
    stmt = select(PersonModel)
    result = await db.scalars(stmt)
    return result.all()

@app.get("/persons/{person_id}", response_model=PersonResponse)
async def get_person_async(person_id: UUID, db: AsyncSession = Depends(get_async_db)):
    person = await db.get(PersonModel, person_id)
    if not person:
        raise HTTPException(status_code=404, detail="Pessoa não encontrada na projeção")
    return person


def create_loop() -> asyncio.AbstractEventLoop:
    if sys.platform == "win32":
        return asyncio.SelectorEventLoop(selectors.SelectSelector())
    return asyncio.new_event_loop()

async def main():
    config = uvicorn.Config("ms.presentation.webapi:app", host="127.0.0.1", port=5000, reload=False)
    server = uvicorn.Server(config)
    await server.serve()


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.run(main(), loop_factory=lambda: asyncio.SelectorEventLoop(selectors.SelectSelector()))
    else:
        asyncio.run(main())