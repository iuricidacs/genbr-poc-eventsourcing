from uuid import UUID
from eventsourcing.application import Application
from ms.domain.aggregate.person import Person

class PersonApplication(Application):

    # Ativa a gravação de notificações (necessário para que o ProjectionRunner/Worker
    # consiga ler o log de eventos sequencialmente em segundo plano)
    is_notification_log_enabled = True
    name = "person"

    def register_person(self, name: str) -> UUID:
        """Cria uma nova instância do agregado Person e salva o evento PersonCreated."""
        person = Person(name=name)
        self.save(person)
        return person.id

    def change_person_name(self, person_id: UUID, new_name: str) -> None:
        """Recupera o agregado pelo histórico de eventos, altera o nome e salva o novo evento."""
        person = self.repository.get(person_id)
        person.change_name(new_name)
        self.save(person)

    def get_person(self, person_id: UUID) -> dict:
        """Reconstrói o estado atual do agregado diretamente do Event Store (opcional, útil para debug)."""
        person = self.repository.get(person_id)
        return {"id": person.id, "name": person.name}
