from eventsourcing.application import Application
from ms.domain.aggregate.person import Person
from ms.domain.repositories.person_command_repository import IPersonCommandRepository


class PersonCommandRepository(IPersonCommandRepository, Application):

    # Ativa a gravação de notificações (necessário para que o ProjectionRunner/Worker
    # consiga ler o log de eventos sequencialmente em segundo plano)
    is_notification_log_enabled = True

    # configura o prefixo do eventsourcing application
    name = "person"

    def create(self, obj: Person) -> None:
        self.save(obj)

    def change_name(self, id, new_name) -> Person:
        person: Person = self.repository.get(id)
        person.name = new_name
        self.save(person)
        return person
