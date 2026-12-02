from uuid import UUID
from eventsourcing.domain import Aggregate, event


class Person(Aggregate):
    @event("Created")
    def __init__(self, name: str):
        super().__init__()

    @event("NameChanged")
    def change_name(self, new_name: str):
        self.name = new_name
