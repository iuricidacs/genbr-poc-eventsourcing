from uuid import UUID

from pydantic import BaseModel, ConfigDict

class PersonCreateRequest(BaseModel):
    name: str

class PersonNameChangeRequest(BaseModel):
    new_name: str

class PersonResponse(BaseModel):
    id: UUID
    name: str
    model_config = ConfigDict(from_attributes=True)