import asyncio
import json
import logging
from json import JSONDecodeError

from aiokafka import AIOKafkaConsumer
from pydantic import ValidationError
from datetime import datetime

from core.config import settings
from core.models.kafka_message import KafkaMessage
from core.schemas.schemas import KafkaMessageValidation
from core.models.db_helper import db_helper

logger = logging.getLogger(__name__)


class KafkaConsumerService:
    def __init__(self):
        self.consumer = None
        self.running = False

    async def create_consumer(self):
        """Создание Kafka consumer"""
        self.consumer = AIOKafkaConsumer(
            settings.kafka.topic,
            bootstrap_servers=settings.kafka.bootstrap_servers,
            group_id=settings.kafka.group_id,
            value_deserializer=self.safe_deserialize,
            enable_auto_commit=True,
        )

    def safe_deserialize(self, message_value):
        """Безопасно дессериализует сообщение из Kafka"""
        if message_value is None:
            logger.warning("🟡 Получено пустое сообщение (None)")
            return {"error": "Получено пустое сообщение"}
        try:
            decoded_message = message_value.decode('utf-8')
            if not decoded_message.strip():
                logger.warning("🟡 Получено сообщение с пустым JSON-содержимым")
                return {"error": "Пустой JSON"}
            return json.loads(decoded_message)

        except JSONDecodeError as e:
            logger.error(f"🔴 Ошибка декодирования JSON: {str(e)}. Сырые данные: {message_value}")
            return {"error": f"Некорректный JSON: {str(e)}", "raw_data": str(message_value)}
        except UnicodeDecodeError as e:
            logger.error(f"🔴 Ошибка кодирования Unicode: {str(e)}. raw_data: {message_value}")
            return {"error": f"Ошибка кодирования: {str(e)}", "raw_data": str(message_value)}
        except Exception as e:
            logger.error(f"🔴 Неожиданная ошибка при десериализации: {str(e)}. raw_data: {message_value}")
            return {"error": f"Неожиданная ошибка при десериализации: {str(e)}", "raw_data": str(message_value)}

    async def validate_message(self, raw_message: dict) -> tuple:
        """Валидация Pydantic"""
        if isinstance(raw_message, dict) and "error" in raw_message:
            logger.warning(f"🟡 Сообщение содержит ошибку десериализации: {raw_message['error']}")
            return None, [raw_message["error"]]
        try:
            validated_data = KafkaMessageValidation(**raw_message)
            logger.info("🟢 Сообщение успешно валидировано")
            return validated_data, None
        except ValidationError as e:
            errors = [f"{error['loc']}: {error['msg']}" for error in e.errors()]
            logger.warning(f"🟡 Ошибка валидации Pydantic: {errors}. Исходные данные: {raw_message}")
            return None, errors

    async def process_message(self, message):
        """Основной метод обработки сообщения"""
        try:
            logger.info(
                f"Raw message received: topic={message.topic}, partition={message.partition}, offset={message.offset}")
            if not hasattr(message, 'value') or message.value is None:
                validation_errors = ["Invalid message structure: missing value"]
                logger.error("🔴 Неверная структура сообщения")
                await self.save_message(message, None, validation_errors)
                return

            validated_data, validation_errors = await self.validate_message(message.value)
            await self.save_message(message, validated_data, validation_errors)

        except Exception as e:
            logger.error(f"🔴 Неожиданная ошибка при обработке сообщения: {e}")
            validation_errors = [f"Processing error: {str(e)}"]
            await self.save_message(message, None, validation_errors)

    async def save_message(self, message, validated_data, validation_errors):
        """Сохранить сообщение в PostgreSQL"""
        is_valid = validation_errors is None

        modified_value = message.value
        if is_valid:
            modified_value["recipient"] = "Это я freekazoid"

        db_message = KafkaMessage(
            topic=message.topic,
            partition=message.partition,
            offset=message.offset,
            key=message.key,
            value=modified_value,
            timestamp=datetime.fromtimestamp(message.timestamp / 1000),
            full_name="Это я freekazoid",
            got_it=datetime.utcnow(),
            is_valid=is_valid,
            validation_errors=validation_errors
        )

        async with db_helper.session_factory() as session:
            session.add(db_message)
            await session.commit()
        logger.info(
            f"Message saved: topic={message.topic}, partition={message.partition}, offset={message.offset}, valid={is_valid}")

    async def consume_messages(self):
        """Main message consumption loop"""
        await self.create_consumer()
        await self.consumer.start()
        self.running = True
        logger.info("🟢Kafka consumer started")
        try:
            async for message in self.consumer:
                await self.process_message(message)

        except Exception as e:
            logger.error(f"🔴Error in consumer: {e}")
        finally:
            self.running = False
            await self.consumer.stop()

    async def start(self):
        """Запуск консьюмера в BackgroundTask"""
        asyncio.create_task(self.consume_messages())

    async def stop(self):
        """Остановка Консьюмера"""
        if self.consumer:
            await self.consumer.stop()


kafka_consumer = KafkaConsumerService()
