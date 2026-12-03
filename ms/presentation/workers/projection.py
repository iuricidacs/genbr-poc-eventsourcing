import signal
from dotenv import load_dotenv
if __name__ == "__main__": load_dotenv()
from eventsourcing.dispatch import singledispatchmethod
from eventsourcing.domain import DomainEventProtocol
from eventsourcing.persistence import Tracking
from eventsourcing.projection import Projection, ProjectionRunner
from eventsourcing.utils import get_topic

from ms.application.person_application import PersonApplication
from ms.infrastructure.persistence.database import SQLAlchemyPersonView
from ms.domain.aggregate.person import Person


#os.environ["SQLALCHEMY_SCHEMA"] = "eventstore"
#os.environ["SQLALCHEMY_TRACKING_RECORD_TOPIC"] = get_topic(ProjectionNotificationTracking)

class PersonProjection(Projection[SQLAlchemyPersonView]):
    #name = "person"
    topics = (
        get_topic(Person.Created),
        get_topic(Person.NameChanged),
    )

    @singledispatchmethod
    def process_event(self, domain_event: DomainEventProtocol, tracking: Tracking) -> None:
        # Registra o tracking mesmo para eventos ignorados, evitando reprocessamento
        self.view.insert_tracking(tracking)

    @process_event.register
    def _(self, domain_event: Person.Created, tracking: Tracking) -> None:
        self.view.create_person(
            person_id=domain_event.originator_id,
            name=domain_event.name,
            tracking=tracking,
            event=domain_event,
        )
        print(f"[PROJECTION WORKER] Criado: {domain_event.name} (seq: {tracking.notification_id})")

    @process_event.register
    def _(self, domain_event: Person.NameChanged, tracking: Tracking) -> None:
        self.view.update_person_name(
            person_id=domain_event.originator_id,
            new_name=domain_event.new_name,
            tracking=tracking,
        )
        print(f"[PROJECTION WORKER] Atualizado: {domain_event.new_name} (seq: {tracking.notification_id})")


def run_worker():
    with ProjectionRunner(
        application_class=PersonApplication,
        projection_class=PersonProjection,
        view_class=SQLAlchemyPersonView,
    ) as runner:
        signal.signal(signal.SIGINT, lambda *args: runner.stop())
        signal.signal(signal.SIGTERM, lambda *args: runner.stop())
        print("Worker de projeção executando... Pressione Ctrl+C para parar.")
        runner.run_forever()


if __name__ == "__main__":
    run_worker()
