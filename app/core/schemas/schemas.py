from pydantic import BaseModel, ConfigDict, field_validator
from typing import List, Optional, Literal
from datetime import datetime


class KafkaMetaModel(BaseModel):
    source: str
    priority: Literal['high', 'normal']


class KafkaMessageValidation(BaseModel):
    id: int
    active: bool
    recipient: str
    temperature: float
    description: str
    tags: List[str]
    meta: KafkaMetaModel
    message: str
    timestamp: float

    @field_validator('active', mode='before')
    @classmethod
    def validate_active(cls, v):
        if isinstance(v, str):
            v_lower = v.lower()
            if v_lower == 'true':
                return True
            elif v_lower == 'false':
                return False
        return v

    @field_validator('temperature', mode='before')
    @classmethod
    def validate_temperature(cls, v):
        if isinstance(v, str):
            try:
                return float(v)
            except ValueError:
                raise ValueError('temperature must be a valid number')
        return v

    model_config = ConfigDict(extra='forbid')


class MessageResponse(BaseModel):
    id: int
    topic: str
    partition: int
    offset: int
    key: Optional[int] = None
    value: dict
    timestamp: datetime
    full_name: str
    got_it: datetime
    is_valid: bool
    validation_errors: Optional[List[str]] = None

    model_config = ConfigDict(from_attributes=True)
