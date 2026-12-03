from abc import ABC, abstractmethod
from uuid import UUID

from ms.domain.aggregate.person import Person

class IPersonCommandRepository(ABC):

    @abstractmethod
    def create(self, obj: Person) -> None:
        pass

    @abstractmethod
    def change_name(self, id: UUID, new_name: str) -> Person:
        pass