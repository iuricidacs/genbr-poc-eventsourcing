from eventsourcing.application import Application
from eventsourcing.persistence import AggregateRecorder, ApplicationRecorder
from eventsourcing.utils import get_topic
from eventsourcing_sqlalchemy.factory import Factory
from eventsourcing_sqlalchemy.models import SnapshotRecord, StoredEventRecord, NotificationTrackingRecord
from eventsourcing_sqlalchemy.recorders import (
    SQLAlchemyAggregateRecorder,
    SQLAlchemyApplicationRecorder,
)


class PersonStoredEventRecord(StoredEventRecord):
    __tablename__ = "person_events"

class PersonSnapshotRecord(SnapshotRecord):
    __tablename__ = "person_snapshots"

# 2. Crie uma Factory customizada apontando para os novos modelos
class CustomSQLAlchemyFactory(Factory):
    def application_recorder(self) -> ApplicationRecorder:
        recorder = SQLAlchemyApplicationRecorder(
            datastore=self.datastore,
            events_record_cls=CustomStoredEventRecord,
        )
        if self.env_create_table():
            recorder.create_table()
        return recorder

    def aggregate_recorder(self, purpose: str = "events") -> AggregateRecorder:
        recorder = SQLAlchemyAggregateRecorder(
            datastore=self.datastore,
            events_record_cls=CustomSnapshotRecord,
        )
        if self.env_create_table():
            recorder.create_table()
        return recorder
