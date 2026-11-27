# 1. Defina subclasses dos modelos ORM alterando o __tablename__
class CustomStoredEventRecord(StoredEventRecord):
    __tablename__ = "meus_eventos"


class CustomSnapshotRecord(SnapshotRecord):
    __tablename__ = "meus_snapshots"