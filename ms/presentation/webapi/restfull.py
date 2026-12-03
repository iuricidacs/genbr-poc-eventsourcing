import uuid

import uvicorn
from typing import Annotated
from dotenv import load_dotenv
if __name__ == "__main__": load_dotenv()

from contextlib import asynccontextmanager
from typing import List
from uuid import UUID

from fastapi import FastAPI, HTTPException, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from ms.presentation.webapi.schemas import PersonCreateRequest, PersonNameChangeRequest, PersonResponse
from ms.application.person_application import PersonApplication, PersonDTO
from ms.infrastructure.persistence.repositories.person_query_repository import PersonQueryRepository
from ms.infrastructure.persistence.repositories.person_command_repository import PersonCommandRepository
from ms.infrastructure.persistence.database import async_engine, get_async_session

# --- Dependências ---
def get_person_app() -> PersonApplication:
    if app_instance is None:
        raise HTTPException(status_code=500, detail="Aplicação não inicializada")
    return app_instance


app_instance: PersonApplication

@asynccontextmanager
async def lifespan(fastapi: FastAPI):
    global app_instance
    app_instance = PersonApplication(
        read_repository = PersonQueryRepository(),
        write_repository = PersonCommandRepository()
    )
    yield
    app_instance = None
    await async_engine.dispose()

api = FastAPI(title="PoC - CQRS (EventSourcing + Projection + Outbox)", lifespan=lifespan)

# -------------------------------------------
# Dependências
# -------------------------------------------
AsyncSessionDep = Annotated[AsyncSession, Depends(get_async_session)]
PersonApplicationDep = Annotated[PersonApplication, Depends(get_person_app)]

# -------------------------------------------
# Endpoints de Manipulação (COMMANDS)
# -------------------------------------------

@api.post("/persons", status_code=201)
def create_person(
    payload: PersonCreateRequest,
    app: PersonApplicationDep
):
    try:
        obj = PersonDTO(
            id=uuid.uuid4(),
            name=payload.name
        )
        app.create_person(obj=obj)
        return obj
    except Exception as e:
        raise HTTPException(status_code=404, detail="Erro ao adicionar pessoa") from e

@api.patch("/persons/{person_id}/name")
def change_person_name(
    id: UUID,
    payload: PersonNameChangeRequest,
    app: PersonApplicationDep
):
    try:
        return app.change_person_name(id, payload.new_name)
    except Exception as e:
        raise HTTPException(status_code=404, detail="Erro ao alterar o nome da pessoa") from e


# -------------------------------------------
# Endpoints de Consulta (QUERIES)
# -------------------------------------------

@api.get("/persons", response_model=List[PersonDTO])
async def list_persons(
        app: PersonApplicationDep,
        session: AsyncSessionDep
):
    await app.read_repository.set_session(session=session)
    return await app.list_persons()


@api.get("/persons/{person_id}", response_model=PersonResponse)
async def get_person(
        id: UUID,
        app: PersonApplicationDep,
        session: AsyncSessionDep
):
    await app.read_repository.set_session(session=session)
    person = await app.get_person_by_id(id=id)
    if not person:
        raise HTTPException(status_code=404, detail="Pessoa não encontrada")
    return person

# -------------------------------------------
# RUNNER
# -------------------------------------------
if __name__ == "__main__":
    uvicorn.run(api, host="127.0.0.1", port=5002)