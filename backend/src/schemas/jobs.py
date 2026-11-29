from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from src.domain.inputs import Payload


class BatchCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    label: str = Field(min_length=1, max_length=100)
    data: Payload


class RunCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    input_id: UUID


class CorrectionCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    data: Payload
    # Supplying the same key twice (e.g. after a lost response) returns the
    # existing revision and task instead of accepting another one.
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=64)
