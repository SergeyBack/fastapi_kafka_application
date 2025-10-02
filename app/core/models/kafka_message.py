from sqlalchemy import JSON, String, DateTime, Boolean, Integer, Text
from sqlalchemy.orm import Mapped, mapped_column
from core.models.base import Base
from datetime import datetime
from typing import Optional


class KafkaMessage(Base):
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    topic: Mapped[str] = mapped_column(String(255), nullable=False)
    partition: Mapped[int] = mapped_column(Integer, nullable=False)
    offset: Mapped[int] = mapped_column(Integer, nullable=False)
    key: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    value: Mapped[dict] = mapped_column(JSON, nullable=False)  # Original message
    timestamp: Mapped[datetime] = mapped_column(DateTime, nullable=False)  # Kafka timestamp
    full_name: Mapped[str] = mapped_column(String(255), nullable=False, default="Это я freekazoid")
    got_it: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=datetime.utcnow)  # Processing time
    is_valid: Mapped[bool] = mapped_column(Boolean, nullable=False)  # Validation status
    validation_errors: Mapped[Optional[list]] = mapped_column(JSON, nullable=True)  # Validation errors
