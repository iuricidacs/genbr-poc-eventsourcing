from typing import List
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ms.domain.aggregate.person import Person
from ms.domain.repositories.person_query_repository import IPersonQueryRepository
from ms.infrastructure.persistence.models import PersonModel


class PersonQueryRepository(IPersonQueryRepository):

    def __init__(self) -> None:
        self.__session = None

    @staticmethod
    def __to_domain(obj: PersonModel) -> Person:
        return Person(
            id=obj.id,
            name=obj.name
        )

    async def set_session(self, session: AsyncSession):
        self.__session = session

    async def get(self, id) -> Person | None:
        stmt = select(PersonModel).where(PersonModel.id == str(id))
        result = await self.__session.execute(stmt)
        person = result.scalar_one_or_none()
        if not person: return None
        return self.__to_domain(person)

    async def list(self) -> List[Person]:
        stmt = select(PersonModel)
        result = await self.__session.scalars(stmt)
        return [self.__to_domain(item) for item in result]