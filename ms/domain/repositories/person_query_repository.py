from abc import ABC, abstractmethod
from typing import List
from uuid import UUID

from ms.domain.aggregate.person import Person


class IPersonQueryRepository(ABC):

    @abstractmethod
    async def set_session(self, session):
        pass

    @abstractmethod
    async def get(self, id: UUID):
        pass

    @abstractmethod
    async def list(self) -> List[Person]:
        pass