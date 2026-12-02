from abc import ABC, abstractmethod
from eventsourcing.domain import DomainEvent
from eventsourcing.persistence import Tracking
from eventsourcing_sqlalchemy.recorders import SQLAlchemyTrackingRecorder
from uuid import UUID

class PersonView (ABC, SQLAlchemyTrackingRecorder):

    @abstractmethod
    def max_tracking_id(self, application_name: str) -> int | None:
        pass

    @abstractmethod
    def insert_tracking(self, tracking: Tracking) -> None:
        pass

    @abstractmethod
    def wait(self, application_name: str, notification_id: int, timeout: float = 1.0) -> None:
        pass

    @abstractmethod
    def create_person(self, person_id: UUID, name: str, tracking: Tracking, event: DomainEvent | None = None) -> None:
        pass

    @abstractmethod
    def update_person_name(self, person_id: UUID, new_name: str, tracking: Tracking) -> None:
        pass