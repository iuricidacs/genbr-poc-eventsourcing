from uuid import UUID, uuid4
from eventsourcing.domain import Aggregate, event

class Person(Aggregate):

    _id: UUID
    _name: str

    @event("Created")
    def __init__(self, name: str, id: UUID = uuid4()):
        super().__init__()
        self._id = id
        self._name = name

    @property
    def name(self) -> str:
        return self._name

    @name.setter
    @event("NameChanged")
    def name(self, value: str):
        self._name = value
