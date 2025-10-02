from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, desc
from typing import Optional, List

from core.models.db_helper import db_helper
from core.models.kafka_message import KafkaMessage
from core.schemas.schemas import MessageResponse
from services.kafka_producer import kafka_producer

router = APIRouter()


@router.get("/messages", response_model=List[MessageResponse])
async def get_messages(
        validated: Optional[bool] = Query(None, description="Фильтрация по статусу валидации"),
        limit: int = Query(100, ge=1, le=1000, description="Количество сообщений дял получения (1-1000)"),
        db: AsyncSession = Depends(db_helper.session_getter)
):
    """
    Получить последние сообщения из БД с фильтром по количеству сообщений и типу сообшения
    """
    try:
        query = select(KafkaMessage).order_by(desc(KafkaMessage.got_it))

        if validated is not None:
            query = query.where(KafkaMessage.is_valid == validated)

        query = query.limit(limit)

        result = await db.execute(query)
        messages = result.scalars().all()

        return messages

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Ошибка получения сообщений: {str(e)}"
        )


@router.post("/send-test-message")
async def send_test_message():
    """Эндпоинт для ручной отправки тестового сообщения"""
    success = await kafka_producer.send_immediate_test_message()
    return {"status": "success" if success else "error"}


@router.get("producer-status")
async def get_producer_status():
    status = await kafka_producer.get_status()
    return status
